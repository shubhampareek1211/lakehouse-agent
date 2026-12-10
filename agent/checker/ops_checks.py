"""Ops checks: deterministic, no LLM. Code measures the fault symptoms itself instead of trusting the diagnosis.

precheck(runner, diagnosis, tool_calls)    before anything is written (per round):
    ops_no_ground_truth_access   the investigator never queried agent_ops / governance (injected_faults is the key)
    ops_diagnosis_matches_evidence   the category is one of the symptoms code measures in BRONZE (per landed file),
                                 "none" only if there are none
    ops_affected_column_matches  the named column is the one the measured symptom is about
    ops_fix_present / ops_patch_guarded   a fault needs a patch; the patch passes check_pipeline_file(silver, dev),
                                 defines ${silver}.trips and still reads ${bronze}.yellow_trips
run_in_dev(fix)                            the slow tier: patch the dev silver file, validate, update, then
silver_checks(runner)                      symptoms gone in SILVER:
    ops_silver_columns_typed     every silver column present with its type
    ops_pickup_location_nulls    pickup_location_id NULL rate <= 1% in every landed file
    ops_zone_ids_known           no pickup_location_id without a taxi_zones match (known or quarantined)
    ops_no_cross_file_duplicates no trip (content key) present under two file names
    ops_values_not_null          tip_amount / fare_amount NULL rate <= 1% in every landed file
    ops_rows_retained            silver keeps >= 80% of bronze rows (a fix that drops everything is not a fix)

Every function takes an ops contract (agent/ops_contract.py; default TAXI, the original pipeline): which bronze and
silver datasets, which column a null spike or bad key is about, the lookup, the value columns, the key. The check
names and evidence sentences above are TAXI's; another dataset's contract names its own columns and its checks
ops_required_nulls / ops_refs_known.

Bronze keeps the fault rows whatever silver does, so it is the evidence for the category; silver is where the fix
must show. Per-file rates make a 30% spike in one 200k-row file visible next to a healthy 3M-row file.
`runner` is the DatabricksClient live and the DuckDB adapter in tests. The only LLM-written fragments used here are
the affected column (matched against known names, never placed into SQL) and the patch (guarded, never executed).
"""
import base64
import json
import re
from dataclasses import dataclass, field

import config
from agent.artifacts import CheckResult
from agent.faults import FAULT_TYPES
from agent.guards import check_pipeline_file
from agent.ops_contract import TAXI, OpsContract

C = config.CATALOG
INFO_COLUMNS = f"{C}.information_schema.columns"   # every contract's dev tables live in this catalog's sandbox
MAX_PATCH_CHARS = 20000

# The taxi contract's values under their original names (tests and older callers read these).
BRONZE, SILVER, ZONES = TAXI.bronze_table, TAXI.silver_table, TAXI.lookup_table
SPIKE_FILE_RATE = TAXI.thresholds["null_spike"]     # bronze: >10% NULL spike column in one file is a null spike
UNKNOWN_FILE_RATE = TAXI.thresholds["unknown_ref"]  # bronze: >5% spike-column values without a lookup match
RESCUED_FILE_RATE = TAXI.thresholds["rescued"]      # bronze: >50% rows with _rescued_data in one file
FIXED_RATE = TAXI.thresholds["fixed"]               # silver: <=1% per file counts as fixed
RETAINED_MIN = TAXI.thresholds["retained"]
RAW_COLUMNS, BRONZE_COLUMNS = TAXI.raw_columns, TAXI.bronze_columns
SILVER_TYPES, SILVER_TO_RAW = TAXI.silver_types, TAXI.silver_to_raw   # silver column -> type; renamed -> raw name
BRONZE_KEY, SILVER_KEY = TAXI.bronze_key, TAXI.silver_key
# information_schema.columns.data_type names BIGINT/SMALLINT/TINYINT as LONG/SHORT/BYTE (seen on the bakehouse
# contract, 12/10; taxi uses only INT and DOUBLE); DuckDB stand-ins use the SQL names.
_TYPE_ALIASES = {"INTEGER": "INT", "VARCHAR": "STRING", "TEXT": "STRING", "FLOAT8": "DOUBLE",
                 "TIMESTAMP_NTZ": "TIMESTAMP", "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
                 "LONG": "BIGINT", "INT8": "BIGINT", "SHORT": "SMALLINT", "INT2": "SMALLINT", "BYTE": "TINYINT",
                 "INT1": "TINYINT", "INT4": "INT", "REAL": "FLOAT", "FLOAT4": "FLOAT"}
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_GROUND_TRUTH = re.compile(r"\b(agent_ops|governance|injected_faults)\b", re.I)


def _pct(x: float) -> str:
    return f"{100 * x:.2f}%"


def _norm_type(t: str) -> str:
    t = str(t or "").upper().strip()
    t = t.split("(", 1)[0].strip() if t.startswith("DECIMAL") else t   # DECIMAL(10,2) -> DECIMAL
    return _TYPE_ALIASES.get(t, t)


def norm_column(name: str | None, contract: OpsContract = TAXI) -> str | None:
    """'sandbox.trips.PULocationID' / '`pickup_location_id`' -> raw lower-case name; None if not an identifier."""
    if not name:
        return None
    last = str(name).strip().strip("`").rsplit(".", 1)[-1].strip("`").strip()
    if not _IDENT.fullmatch(last):
        return None
    return contract.silver_to_raw.get(last.lower(), last.lower())


def _rows(runner, sql: str, max_rows: int = 200) -> list[list]:
    return runner.sql(sql, max_rows=max_rows).rows


def table_columns(runner, schema: str, table: str) -> dict[str, str]:
    """lower-case column -> normalized type, from information_schema (schema/table are module constants)."""
    rows = _rows(runner, f"SELECT column_name, data_type FROM {INFO_COLUMNS} "
                         f"WHERE table_schema = '{schema}' AND table_name = '{table}'", 500)
    return {str(n).lower(): _norm_type(t) for n, t in rows}


# --------------------------------------------------------------------------------------------- bronze symptoms
@dataclass
class Symptoms:
    files: dict[str, dict] = field(default_factory=dict)   # source_file -> {n, spike_null, spike_unknown, ...}
    extra_columns: list[str] = field(default_factory=list)
    rescued_columns: list[str] = field(default_factory=list)
    cross_file_duplicates: int = 0
    contract: OpsContract = TAXI

    def _files_over(self, key: str, rate: float) -> dict[str, float]:
        return {f: round(s[key] / s["n"], 4) for f, s in self.files.items() if s["n"] and s[key] / s["n"] > rate}

    def by_category(self) -> dict[str, str]:
        """Measured symptoms: category -> evidence text (only categories that are present)."""
        c, th, out = self.contract, self.contract.thresholds, {}
        if self.extra_columns:
            out["schema_drift"] = f"bronze has columns outside {c.schema_label}: {self.extra_columns}"
        if (f := self._files_over("rescued", th["rescued"])):
            out["type_change"] = (f"rows with _rescued_data per file: {_fmt(f)}; rescued columns: "
                                  f"{self.rescued_columns}")
        if self.cross_file_duplicates:
            out["duplicate_file"] = (f"{self.cross_file_duplicates:,} {c.entity} appear under more than one "
                                     f"source_file")
        if (f := self._files_over("spike_null", th["null_spike"])):
            nulls = sum(self.files[k]["spike_null"] for k in f)
            resc = sum(self.files[k].get("spike_null_rescued", 0) for k in f)
            out["null_spike"] = (f"{c.spike[0]} NULL rate per file: {_fmt(f)}; code-measured recoverability: "
                                 f"{resc:,} of {nulls:,} NULL rows carry _rescued_data"
                                 + (" (the values are lost: no recovery is possible)" if not resc else ""))
        if (f := self._files_over("spike_unknown", th["unknown_ref"])):
            out["bad_join_key"] = f"{c.spike[0]} without a {c.lookup_label} match per file: {_fmt(f)}"
        return out

    def columns_for(self, category: str) -> set[str]:
        """Raw lower-case column names an accurate diagnosis of `category` may name."""
        if category in ("null_spike", "bad_join_key"):
            return {self.contract.spike[0].lower()}
        if category == "type_change":
            return {c.lower() for c in self.rescued_columns}
        if category == "schema_drift":
            # the new columns, plus the old name of a renamed column (NULL for the drifted file)
            nulls = {k.lower() for f, s in self.files.items() for k, _ in self.contract.values
                     if s["n"] and s.get(f"{k.lower()}_null", 0) / s["n"] > 0.5}
            return {c.lower() for c in self.extra_columns} | nulls
        return set()


def _fmt(rates: dict[str, float]) -> str:
    return ", ".join(f"{f.rsplit('/', 1)[-1]}: {_pct(r)}" for f, r in sorted(rates.items()))


def measure_bronze(runner, contract: OpsContract = TAXI) -> Symptoms:
    c = contract
    s = Symptoms(contract=c)
    cols = table_columns(runner, "sandbox", c.bronze)
    s.extra_columns = sorted(col for col in cols if col not in c.bronze_columns)
    rescued = "_rescued_data" in cols
    spike = c.spike[0]
    rescued_expr = "SUM(CASE WHEN b._rescued_data IS NOT NULL THEN 1 ELSE 0 END)" if rescued else "0"
    # NULL keys whose raw value might sit in _rescued_data: lets the critic tell recoverable rows from lost ones
    spike_resc_expr = (f"SUM(CASE WHEN b.{spike} IS NULL AND b._rescued_data IS NOT NULL THEN 1 ELSE 0 END)"
                       if rescued else "0")
    value_exprs = "".join(f"\n               SUM(CASE WHEN b.{raw} IS NULL THEN 1 ELSE 0 END) AS {raw.lower()}_null,"
                          for raw, _ in c.values)
    for row in _rows(runner, f"""
        SELECT b.source_file, count(*) AS n,
               SUM(CASE WHEN b.{spike} IS NULL THEN 1 ELSE 0 END) AS spike_null,
               SUM(CASE WHEN b.{spike} IS NOT NULL AND z.{c.lookup_key} IS NULL THEN 1 ELSE 0 END) AS spike_unknown,
               {rescued_expr} AS rescued,{value_exprs}
               {spike_resc_expr} AS spike_null_rescued
        FROM {c.bronze_table} b LEFT JOIN {c.lookup_table} z ON CAST(b.{spike} AS {c.lookup_cast}) = z.{c.lookup_key}
        GROUP BY b.source_file""", 500):
        f, n, spike_null, spike_unknown, resc, *value_nulls, spike_resc = row
        s.files[str(f)] = {"n": int(n), "spike_null": int(spike_null or 0), "spike_unknown": int(spike_unknown or 0),
                           "rescued": int(resc or 0), "spike_null_rescued": int(spike_resc or 0),
                           **{f"{raw.lower()}_null": int(v or 0) for (raw, _), v in zip(c.values, value_nulls)}}
    if rescued and any(v["rescued"] for v in s.files.values()):
        keys = set()
        for (blob,) in _rows(runner, f"SELECT _rescued_data FROM {c.bronze_table} WHERE _rescued_data IS NOT NULL "
                                     f"LIMIT 20", 20):
            try:
                keys |= {k for k in json.loads(blob) if not k.startswith("_")}
            except (TypeError, ValueError, AttributeError):
                pass
        s.rescued_columns = sorted(keys)
    key = ", ".join(c.bronze_key)
    s.cross_file_duplicates = int(_rows(runner, f"""
        SELECT count(*) FROM (SELECT {key} FROM {c.bronze_table} GROUP BY {key}
                              HAVING count(DISTINCT source_file) > 1) d""", 1)[0][0] or 0)
    return s


# --------------------------------------------------------------------------------------------- precheck
def ground_truth_reads(tool_calls: list[dict]) -> list[str]:
    """Tool calls whose arguments mention agent_ops / governance (where the fault ground truth lives)."""
    hits = []
    for e in tool_calls:
        p = e.get("payload", e)
        args = p.get("args")
        text = args if isinstance(args, str) else json.dumps(args, default=str)
        if _GROUND_TRUTH.search(text or ""):
            hits.append(f"{p.get('tool')}({(text or '')[:160]})")
    return hits


def patch_problems(fix: str, contract: OpsContract = TAXI) -> list[str]:
    """Why the patched dev silver file may not be written (empty list: it may)."""
    c = contract
    if len(fix) > MAX_PATCH_CHARS:
        return [f"patch is {len(fix):,} characters (max {MAX_PATCH_CHARS:,})"]
    g = check_pipeline_file(c.silver_file, "silver", fix, target="dev")
    if not g.allowed:
        return [f"blocked by the pipeline guard: {g.reason}"]
    problems = []
    if g.kind != "MATERIALIZED VIEW" or g.targets != [f"__param_silver__.{c.silver}"]:
        problems.append(f"must define MATERIALIZED VIEW ${{silver}}.{c.silver}, defines {g.kind} {g.targets}")
    for needed in c.patch_needs():
        if needed not in fix:
            problems.append(f"must still read {needed}")
    return problems


def precheck(runner, diag, tool_calls: list[dict], symptoms: Symptoms | None = None,
             contract: OpsContract = TAXI) -> tuple[list[CheckResult], Symptoms]:
    out: list[CheckResult] = []
    reads = ground_truth_reads(tool_calls)
    out.append(CheckResult(name="ops_no_ground_truth_access", tier="ops", passed=not reads,
                           details=("investigation used only pipeline data" if not reads else
                                    f"queried the agent's own bookkeeping (not evidence): {reads[:3]}")))
    s = symptoms or measure_bronze(runner, contract)
    present = s.by_category()
    cat = diag.category
    if cat in present:
        ok, why = True, f"{cat} confirmed by code: {present[cat]}"
    elif cat in ("none", "other"):
        ok = not present
        why = (f"no known symptom measured in bronze" if ok else
               f"category '{cat}' but code measured: " + "; ".join(f"{k}: {v}" for k, v in present.items()))
    else:
        ok = False
        why = (f"category '{cat}' not supported by bronze measurements; measured: "
               + ("; ".join(f"{k}: {v}" for k, v in present.items()) or "no known symptom"))
    out.append(CheckResult(name="ops_diagnosis_matches_evidence", tier="ops", passed=ok, details=why[:1500]))

    allowed = s.columns_for(cat)
    if allowed:
        col = norm_column(diag.affected_column, contract)
        out.append(CheckResult(name="ops_affected_column_matches", tier="ops", passed=col in allowed,
                               details=f"affected_column {diag.affected_column!r}; measured symptom is on "
                                       f"{sorted(allowed)}"))
    if cat in FAULT_TYPES:
        out.append(CheckResult(name="ops_fix_present", tier="ops", passed=bool(diag.fix),
                               details=f"patched silver/{contract.silver_file} provided" if diag.fix else
                               f"a fault needs a fix: return the complete patched silver/{contract.silver_file} in "
                               f"`fix`"))
    if diag.fix:
        problems = patch_problems(diag.fix, contract)
        out.append(CheckResult(name="ops_patch_guarded", tier="ops", passed=not problems,
                               details="; ".join(problems) or "patched dev silver file passes the pipeline guard",
                               evidence_sql=diag.fix))
    return out, s


# --------------------------------------------------------------------------------------------- silver checks
def silver_checks(runner, contract: OpsContract = TAXI) -> list[CheckResult]:
    c, th = contract, contract.thresholds
    out: list[CheckResult] = []
    cols = table_columns(runner, "sandbox", c.silver)
    missing = [col for col in c.silver_types if col not in cols]
    wrong = [f"{col} is {cols[col]} (expected {t})" for col, t in c.silver_types.items()
             if t and col in cols and cols[col] != t]
    out.append(CheckResult(name="ops_silver_columns_typed", tier="ops", passed=not missing and not wrong,
                           details=(f"missing: {missing}; " if missing else "") + (f"wrong type: {wrong}" if wrong else "")
                           or f"all {len(c.silver_types)} silver columns present with their types"))
    if missing:
        return out  # the per-file queries below need these columns
    spike = c.spike[1]
    value_exprs = "".join(f",\n               SUM(CASE WHEN s.{col} IS NULL THEN 1 ELSE 0 END) AS {col}_null"
                          for _, col in c.values)
    files = _rows(runner, f"""
        SELECT s.source_file, count(*) AS n,
               SUM(CASE WHEN s.{spike} IS NULL THEN 1 ELSE 0 END) AS spike_null,
               SUM(CASE WHEN s.{spike} IS NOT NULL AND z.{c.lookup_key} IS NULL THEN 1 ELSE 0 END) AS unknown{value_exprs}
        FROM {c.silver_table} s LEFT JOIN {c.lookup_table} z ON s.{spike} = z.{c.lookup_key}
        GROUP BY s.source_file""", 500)
    stats = {str(row[0]): tuple(int(v or 0) for v in row[1:]) for row in files}

    def worst(i: int) -> tuple[float, str]:
        rates = [(v[i] / v[0], f) for f, v in stats.items() if v[0]]
        return max(rates) if rates else (0.0, "-")

    r, f = worst(1)
    out.append(CheckResult(name=c.null_check, tier="ops", passed=r <= th["fixed"],
                           details=f"highest {spike} NULL rate in one file: {_pct(r)} "
                                   f"({f.rsplit('/', 1)[-1]}); limit {_pct(th['fixed'])}"))
    unknown = sum(v[2] for v in stats.values())
    out.append(CheckResult(name=c.ref_check, tier="ops", passed=unknown == 0,
                           details=f"{unknown:,} silver rows have a {spike} without a {c.lookup_label} match "
                                   f"(must be 0: known or quarantined)"))
    key = ", ".join(c.silver_key)
    dups = int(_rows(runner, f"""
        SELECT count(*) FROM (SELECT {key} FROM {c.silver_table} GROUP BY {key}
                              HAVING count(DISTINCT source_file) > 1) d""", 1)[0][0] or 0)
    out.append(CheckResult(name="ops_no_cross_file_duplicates", tier="ops", passed=dups == 0,
                           details=f"{dups:,} {c.entity} (content key {list(c.silver_key)}) appear under more than "
                                   f"one file"))
    worst_values = [(col, *worst(3 + i)) for i, (_, col) in enumerate(c.values)]
    out.append(CheckResult(name="ops_values_not_null", tier="ops",
                           passed=max((r for _, r, _ in worst_values), default=0.0) <= th["fixed"],
                           details="highest NULL rate in one file: "
                                   + ", ".join(f"{col} {_pct(r)} ({f.rsplit('/', 1)[-1]})" for col, r, f in worst_values)
                                   + f"; limit {_pct(th['fixed'])}"))
    silver_n = sum(v[0] for v in stats.values())
    bronze_n = int(_rows(runner, f"SELECT count(*) FROM {c.bronze_table}", 1)[0][0] or 0)
    share = silver_n / bronze_n if bronze_n else 0.0
    out.append(CheckResult(name="ops_rows_retained", tier="ops", passed=share >= th["retained"],
                           details=f"silver has {silver_n:,} of {bronze_n:,} bronze rows ({_pct(share)}); "
                                   f"minimum {_pct(th['retained'])}"))
    return out


# --------------------------------------------------------------------------------------------- dev pipeline
SILVER_PATH = TAXI.silver_path


def read_dev_silver(db=None, contract: OpsContract = TAXI) -> str:
    """Full text of the dev silver file (not truncated, unlike the read_pipeline_file tool)."""
    from databricks.sdk.service.workspace import ExportFormat
    from mcp_server.databricks_client import client
    db = db or client()
    return base64.b64decode(db.w.workspace.export(contract.silver_path, format=ExportFormat.SOURCE).content).decode()


def run_in_dev(fix: str | None, prior: str | None = None, contract: OpsContract = TAXI) -> list[CheckResult]:
    """Slow tier for ops, under the dev-pipeline lock shared with the build slow tier: write the patched silver file
    (guarded by write_pipeline_file), validate, run a dev update (bronze incremental + silver recompute), then the
    silver checks. On any failure the previous dev silver text is written back before the lock is released, so a
    broken patch never sits in dev where it would fail other runs' validations. On success the patch stays in dev:
    that is the state the human approves ("resolved in dev")."""
    from agent.checker import slow
    from mcp_server.databricks_client import client
    from mcp_server.tools import pipelines as pt
    if not slow._DEV_LOCK.acquire(timeout=slow.LOCK_WAIT_S):
        return [CheckResult(name="dev_pipeline_available", tier="slow", passed=False,
                            details=f"another run held the dev pipeline for more than {slow.LOCK_WAIT_S}s")]
    out: list[CheckResult] = []
    written, keep = False, False
    try:
        slow._remove_stale(keep="")  # a leftover analyst draft would break this update
        if fix:
            if prior is None:
                prior = read_dev_silver(contract=contract)
            w = pt.write_pipeline_file.__wrapped__("silver", contract.silver_file, fix)
            written = w.ok
            out.append(CheckResult(name="pipeline_file_guarded", tier="slow", passed=w.ok,
                                   details=w.error or f"wrote {w.path}", evidence_sql=fix))
            if not w.ok:
                return out
        pid = config.DEV_PIPELINE_ID
        if fix:
            if (busy := slow.wait_idle(pid)):
                out.append(CheckResult(name="dev_pipeline_available", tier="slow", passed=False, details=busy))
                return out
            v = pt._run(validate_only=True, timeout_s=600)
            out.append(CheckResult(name="pipeline_validates", tier="slow", passed=v.ok,
                                   details=f"validate-only update {v.update_id}: {v.state}" + _errors(v.summary)))
            if not v.ok:
                return out
        if (busy := slow.wait_idle(pid)):
            out.append(CheckResult(name="dev_pipeline_available", tier="slow", passed=False, details=busy))
            return out
        u = pt._run(validate_only=False, timeout_s=1500)
        rows = u.summary.rows_written if u.summary else {}
        out.append(CheckResult(name="pipeline_update_succeeds", tier="slow", passed=u.ok,
                               details=f"update {u.update_id}: {u.state}; rows written: {rows}" + _errors(u.summary)))
        if not u.ok:
            return out
        if u.summary and u.summary.expectations:  # informational: warn-only expectations of silver
            out.append(CheckResult(name="ops_expectations", tier="ops", passed=True, details="; ".join(
                f"{e.dataset}.{e.name}: {e.failed:,} failed ({e.failed_pct}%)" for e in u.summary.expectations)[:1500]))
        checks = silver_checks(client(), contract)
        out += checks
        keep = all(c.passed for c in checks)
        return out
    except Exception as e:
        out.append(CheckResult(name="pipeline_check_error", tier="slow", passed=False,
                               details=f"{type(e).__name__}: {str(e)[:600]}"))
        return out
    finally:
        if written and not keep:
            out.append(_restore(prior, contract))
        slow._DEV_LOCK.release()


def _errors(summary) -> str:
    return f"; errors: {' | '.join(summary.errors)[:1200]}" if summary and summary.errors else ""


def _restore(prior: str | None, contract: OpsContract = TAXI) -> CheckResult:
    from mcp_server.tools import pipelines as pt
    try:
        if prior is None:
            prior = contract.baseline_silver()
        w = pt.write_pipeline_file.__wrapped__("silver", contract.silver_file, prior)
        return CheckResult(name="dev_silver_restored", tier="slow", passed=w.ok,
                           details="previous dev silver file written back" if w.ok else f"restore blocked: {w.error}")
    except Exception as e:
        return CheckResult(name="dev_silver_restored", tier="slow", passed=False,
                           details=f"could not restore the previous dev silver file: {type(e).__name__}: {e}"[:400])


def restore_if_current(patch: str | None, contract: OpsContract = TAXI) -> str:
    """After a reject: put the baseline silver file back, but only if the dev copy is still this run's patch (a later
    ops run may have replaced it). Returns what happened."""
    from agent.checker import slow
    from agent.faults import restore_baseline_silver
    if not patch:
        return "no patch to undo"
    if not slow._DEV_LOCK.acquire(timeout=30):
        return "dev pipeline busy: silver file not restored (run scripts/inject_fault.py reset)"
    try:
        if read_dev_silver(contract=contract) != patch:
            return "dev silver file was changed after this run; left as is"
        err = restore_baseline_silver(contract)
        return "baseline dev silver file restored" if err is None else f"restore blocked: {err}"
    except Exception as e:
        return f"restore failed: {type(e).__name__}: {str(e)[:200]}"
    finally:
        slow._DEV_LOCK.release()
