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

C = config.CATALOG
BRONZE = f"{C}.sandbox.yellow_trips"
SILVER = f"{C}.sandbox.trips"
ZONES = f"{C}.raw.taxi_zones"
INFO_COLUMNS = f"{C}.information_schema.columns"

SPIKE_FILE_RATE = 0.10      # bronze: a file with >10% NULL PULocationID has a null spike (healthy TLC files: 0%)
UNKNOWN_FILE_RATE = 0.05    # bronze: >5% pickup ids without a zone in one file
RESCUED_FILE_RATE = 0.50    # bronze: >50% rows with _rescued_data in one file
FIXED_RATE = 0.01           # silver: <=1% per file counts as fixed
RETAINED_MIN = 0.80
MAX_PATCH_CHARS = 20000

RAW_COLUMNS = ("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
               "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID", "payment_type", "fare_amount",
               "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
               "congestion_surcharge", "Airport_fee")
BRONZE_COLUMNS = {c.lower() for c in RAW_COLUMNS} | {"source_file", "source_file_ts", "_rescued_data"}
# silver column -> expected type (None: any), from pipelines/silver/trips.sql
SILVER_TYPES = {
    "vendor_id": "INT", "pickup_ts": "TIMESTAMP", "dropoff_ts": "TIMESTAMP", "pickup_date": "DATE",
    "trip_minutes": None, "passenger_count": "INT", "trip_distance": "DOUBLE", "ratecode_id": "INT",
    "store_and_fwd_flag": "STRING", "pickup_location_id": "INT", "dropoff_location_id": "INT", "payment_type": "INT",
    "fare_amount": "DOUBLE", "extra": "DOUBLE", "mta_tax": "DOUBLE", "tip_amount": "DOUBLE", "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE", "total_amount": "DOUBLE", "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE", "pickup_borough": "STRING", "pickup_zone": "STRING", "dropoff_borough": "STRING",
    "dropoff_zone": "STRING", "source_file": "STRING"}
# silver name <-> raw name (lower case), so either spelling of the affected column is accepted
SILVER_TO_RAW = {"vendor_id": "vendorid", "pickup_ts": "tpep_pickup_datetime", "dropoff_ts": "tpep_dropoff_datetime",
                 "ratecode_id": "ratecodeid", "pickup_location_id": "pulocationid",
                 "dropoff_location_id": "dolocationid"}
BRONZE_KEY = ("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
              "trip_distance", "total_amount")
SILVER_KEY = ("vendor_id", "pickup_ts", "dropoff_ts", "pickup_location_id", "dropoff_location_id", "trip_distance",
              "total_amount")
_TYPE_ALIASES = {"INTEGER": "INT", "VARCHAR": "STRING", "TEXT": "STRING", "FLOAT8": "DOUBLE",
                 "TIMESTAMP_NTZ": "TIMESTAMP", "TIMESTAMP WITH TIME ZONE": "TIMESTAMP"}
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_GROUND_TRUTH = re.compile(r"\b(agent_ops|governance|injected_faults)\b", re.I)


def _pct(x: float) -> str:
    return f"{100 * x:.2f}%"


def _norm_type(t: str) -> str:
    t = str(t or "").upper().strip()
    return _TYPE_ALIASES.get(t, t)


def norm_column(name: str | None) -> str | None:
    """'sandbox.trips.PULocationID' / '`pickup_location_id`' -> raw lower-case name; None if not an identifier."""
    if not name:
        return None
    last = str(name).strip().strip("`").rsplit(".", 1)[-1].strip("`").strip()
    if not _IDENT.fullmatch(last):
        return None
    return SILVER_TO_RAW.get(last.lower(), last.lower())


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
    files: dict[str, dict] = field(default_factory=dict)   # source_file -> {n, pu_null, pu_unknown, rescued, ...}
    extra_columns: list[str] = field(default_factory=list)
    rescued_columns: list[str] = field(default_factory=list)
    cross_file_duplicates: int = 0

    def _files_over(self, key: str, rate: float) -> dict[str, float]:
        return {f: round(s[key] / s["n"], 4) for f, s in self.files.items() if s["n"] and s[key] / s["n"] > rate}

    def by_category(self) -> dict[str, str]:
        """Measured symptoms: category -> evidence text (only categories that are present)."""
        out = {}
        if self.extra_columns:
            out["schema_drift"] = f"bronze has columns outside the TLC schema: {self.extra_columns}"
        if (f := self._files_over("rescued", RESCUED_FILE_RATE)):
            out["type_change"] = (f"rows with _rescued_data per file: {_fmt(f)}; rescued columns: "
                                  f"{self.rescued_columns}")
        if self.cross_file_duplicates:
            out["duplicate_file"] = f"{self.cross_file_duplicates:,} trips appear under more than one source_file"
        if (f := self._files_over("pu_null", SPIKE_FILE_RATE)):
            nulls = sum(self.files[k]["pu_null"] for k in f)
            resc = sum(self.files[k].get("pu_null_rescued", 0) for k in f)
            out["null_spike"] = (f"PULocationID NULL rate per file: {_fmt(f)}; code-measured recoverability: "
                                 f"{resc:,} of {nulls:,} NULL rows carry _rescued_data"
                                 + (" (the values are lost: no recovery is possible)" if not resc else ""))
        if (f := self._files_over("pu_unknown", UNKNOWN_FILE_RATE)):
            out["bad_join_key"] = f"PULocationID without a taxi_zones match per file: {_fmt(f)}"
        return out

    def columns_for(self, category: str) -> set[str]:
        """Raw lower-case column names an accurate diagnosis of `category` may name."""
        if category in ("null_spike", "bad_join_key"):
            return {"pulocationid"}
        if category == "type_change":
            return {c.lower() for c in self.rescued_columns}
        if category == "schema_drift":
            # the new columns, plus the old name of a renamed column (NULL for the drifted file)
            nulls = {k for f, s in self.files.items() for k in ("tip_amount", "fare_amount")
                     if s["n"] and s.get(f"{k}_null", 0) / s["n"] > 0.5}
            return {c.lower() for c in self.extra_columns} | nulls
        return set()


def _fmt(rates: dict[str, float]) -> str:
    return ", ".join(f"{f.rsplit('/', 1)[-1]}: {_pct(r)}" for f, r in sorted(rates.items()))


def measure_bronze(runner) -> Symptoms:
    s = Symptoms()
    cols = table_columns(runner, "sandbox", "yellow_trips")
    s.extra_columns = sorted(c for c in cols if c not in BRONZE_COLUMNS)
    rescued = "_rescued_data" in cols
    rescued_expr = "SUM(CASE WHEN b._rescued_data IS NOT NULL THEN 1 ELSE 0 END)" if rescued else "0"
    # NULL keys whose raw value might sit in _rescued_data: lets the critic tell recoverable rows from lost ones
    pu_resc_expr = ("SUM(CASE WHEN b.PULocationID IS NULL AND b._rescued_data IS NOT NULL THEN 1 ELSE 0 END)"
                    if rescued else "0")
    for f, n, pu_null, pu_unknown, resc, tip_null, fare_null, pu_resc in _rows(runner, f"""
        SELECT b.source_file, count(*) AS n,
               SUM(CASE WHEN b.PULocationID IS NULL THEN 1 ELSE 0 END) AS pu_null,
               SUM(CASE WHEN b.PULocationID IS NOT NULL AND z.location_id IS NULL THEN 1 ELSE 0 END) AS pu_unknown,
               {rescued_expr} AS rescued,
               SUM(CASE WHEN b.tip_amount IS NULL THEN 1 ELSE 0 END) AS tip_null,
               SUM(CASE WHEN b.fare_amount IS NULL THEN 1 ELSE 0 END) AS fare_null,
               {pu_resc_expr} AS pu_null_rescued
        FROM {BRONZE} b LEFT JOIN {ZONES} z ON CAST(b.PULocationID AS INT) = z.location_id
        GROUP BY b.source_file""", 500):
        s.files[str(f)] = {"n": int(n), "pu_null": int(pu_null or 0), "pu_unknown": int(pu_unknown or 0),
                           "rescued": int(resc or 0), "tip_amount_null": int(tip_null or 0),
                           "fare_amount_null": int(fare_null or 0), "pu_null_rescued": int(pu_resc or 0)}
    if rescued and any(v["rescued"] for v in s.files.values()):
        keys = set()
        for (blob,) in _rows(runner, f"SELECT _rescued_data FROM {BRONZE} WHERE _rescued_data IS NOT NULL LIMIT 20", 20):
            try:
                keys |= {k for k in json.loads(blob) if not k.startswith("_")}
            except (TypeError, ValueError, AttributeError):
                pass
        s.rescued_columns = sorted(keys)
    key = ", ".join(BRONZE_KEY)
    s.cross_file_duplicates = int(_rows(runner, f"""
        SELECT count(*) FROM (SELECT {key} FROM {BRONZE} GROUP BY {key}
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


def patch_problems(fix: str) -> list[str]:
    """Why the patched dev silver file may not be written (empty list: it may)."""
    if len(fix) > MAX_PATCH_CHARS:
        return [f"patch is {len(fix):,} characters (max {MAX_PATCH_CHARS:,})"]
    g = check_pipeline_file("trips.sql", "silver", fix, target="dev")
    if not g.allowed:
        return [f"blocked by the pipeline guard: {g.reason}"]
    problems = []
    if g.kind != "MATERIALIZED VIEW" or g.targets != ["__param_silver__.trips"]:
        problems.append(f"must define MATERIALIZED VIEW ${{silver}}.trips, defines {g.kind} {g.targets}")
    for needed in ("${bronze}.yellow_trips", "${zones_table}"):
        if needed not in fix:
            problems.append(f"must still read {needed}")
    return problems


def precheck(runner, diag, tool_calls: list[dict], symptoms: Symptoms | None = None) -> tuple[list[CheckResult], Symptoms]:
    out: list[CheckResult] = []
    reads = ground_truth_reads(tool_calls)
    out.append(CheckResult(name="ops_no_ground_truth_access", tier="ops", passed=not reads,
                           details=("investigation used only pipeline data" if not reads else
                                    f"queried the agent's own bookkeeping (not evidence): {reads[:3]}")))
    s = symptoms or measure_bronze(runner)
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
        col = norm_column(diag.affected_column)
        out.append(CheckResult(name="ops_affected_column_matches", tier="ops", passed=col in allowed,
                               details=f"affected_column {diag.affected_column!r}; measured symptom is on "
                                       f"{sorted(allowed)}"))
    if cat in FAULT_TYPES:
        out.append(CheckResult(name="ops_fix_present", tier="ops", passed=bool(diag.fix),
                               details="patched silver/trips.sql provided" if diag.fix else
                               "a fault needs a fix: return the complete patched silver/trips.sql in `fix`"))
    if diag.fix:
        problems = patch_problems(diag.fix)
        out.append(CheckResult(name="ops_patch_guarded", tier="ops", passed=not problems,
                               details="; ".join(problems) or "patched dev silver file passes the pipeline guard",
                               evidence_sql=diag.fix))
    return out, s


# --------------------------------------------------------------------------------------------- silver checks
def silver_checks(runner) -> list[CheckResult]:
    out: list[CheckResult] = []
    cols = table_columns(runner, "sandbox", "trips")
    missing = [c for c in SILVER_TYPES if c not in cols]
    wrong = [f"{c} is {cols[c]} (expected {t})" for c, t in SILVER_TYPES.items() if t and c in cols and cols[c] != t]
    out.append(CheckResult(name="ops_silver_columns_typed", tier="ops", passed=not missing and not wrong,
                           details=(f"missing: {missing}; " if missing else "") + (f"wrong type: {wrong}" if wrong else "")
                           or f"all {len(SILVER_TYPES)} silver columns present with their types"))
    if missing:
        return out  # the per-file queries below need these columns
    files = _rows(runner, f"""
        SELECT s.source_file, count(*) AS n,
               SUM(CASE WHEN s.pickup_location_id IS NULL THEN 1 ELSE 0 END) AS pu_null,
               SUM(CASE WHEN s.pickup_location_id IS NOT NULL AND z.location_id IS NULL THEN 1 ELSE 0 END) AS unknown,
               SUM(CASE WHEN s.tip_amount IS NULL THEN 1 ELSE 0 END) AS tip_null,
               SUM(CASE WHEN s.fare_amount IS NULL THEN 1 ELSE 0 END) AS fare_null
        FROM {SILVER} s LEFT JOIN {ZONES} z ON s.pickup_location_id = z.location_id
        GROUP BY s.source_file""", 500)
    stats = {str(f): (int(n), int(a or 0), int(b or 0), int(c or 0), int(d or 0)) for f, n, a, b, c, d in files}

    def worst(i: int) -> tuple[float, str]:
        rates = [(v[i] / v[0], f) for f, v in stats.items() if v[0]]
        return max(rates) if rates else (0.0, "-")

    r, f = worst(1)
    out.append(CheckResult(name="ops_pickup_location_nulls", tier="ops", passed=r <= FIXED_RATE,
                           details=f"highest pickup_location_id NULL rate in one file: {_pct(r)} "
                                   f"({f.rsplit('/', 1)[-1]}); limit {_pct(FIXED_RATE)}"))
    unknown = sum(v[2] for v in stats.values())
    out.append(CheckResult(name="ops_zone_ids_known", tier="ops", passed=unknown == 0,
                           details=f"{unknown:,} silver rows have a pickup_location_id without a taxi_zones match "
                                   f"(must be 0: known or quarantined)"))
    key = ", ".join(SILVER_KEY)
    dups = int(_rows(runner, f"""
        SELECT count(*) FROM (SELECT {key} FROM {SILVER} GROUP BY {key}
                              HAVING count(DISTINCT source_file) > 1) d""", 1)[0][0] or 0)
    out.append(CheckResult(name="ops_no_cross_file_duplicates", tier="ops", passed=dups == 0,
                           details=f"{dups:,} trips (content key {list(SILVER_KEY)}) appear under more than one file"))
    (rt, ft), (rf, ff) = worst(3), worst(4)
    out.append(CheckResult(name="ops_values_not_null", tier="ops", passed=max(rt, rf) <= FIXED_RATE,
                           details=f"highest NULL rate in one file: tip_amount {_pct(rt)} ({ft.rsplit('/', 1)[-1]}), "
                                   f"fare_amount {_pct(rf)} ({ff.rsplit('/', 1)[-1]}); limit {_pct(FIXED_RATE)}"))
    silver_n = sum(v[0] for v in stats.values())
    bronze_n = int(_rows(runner, f"SELECT count(*) FROM {BRONZE}", 1)[0][0] or 0)
    share = silver_n / bronze_n if bronze_n else 0.0
    out.append(CheckResult(name="ops_rows_retained", tier="ops", passed=share >= RETAINED_MIN,
                           details=f"silver has {silver_n:,} of {bronze_n:,} bronze rows ({_pct(share)}); "
                                   f"minimum {_pct(RETAINED_MIN)}"))
    return out


# --------------------------------------------------------------------------------------------- dev pipeline
SILVER_PATH = f"{config.DEV_ROOT}/silver/trips.sql"


def read_dev_silver(db=None) -> str:
    """Full text of the dev silver file (not truncated, unlike the read_pipeline_file tool)."""
    from databricks.sdk.service.workspace import ExportFormat
    from mcp_server.databricks_client import client
    db = db or client()
    return base64.b64decode(db.w.workspace.export(SILVER_PATH, format=ExportFormat.SOURCE).content).decode()


def run_in_dev(fix: str | None, prior: str | None = None) -> list[CheckResult]:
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
                prior = read_dev_silver()
            w = pt.write_pipeline_file.__wrapped__("silver", "trips.sql", fix)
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
        checks = silver_checks(client())
        out += checks
        keep = all(c.passed for c in checks)
        return out
    except Exception as e:
        out.append(CheckResult(name="pipeline_check_error", tier="slow", passed=False,
                               details=f"{type(e).__name__}: {str(e)[:600]}"))
        return out
    finally:
        if written and not keep:
            out.append(_restore(prior))
        slow._DEV_LOCK.release()


def _errors(summary) -> str:
    return f"; errors: {' | '.join(summary.errors)[:1200]}" if summary and summary.errors else ""


def _restore(prior: str | None) -> CheckResult:
    from mcp_server.tools import pipelines as pt
    try:
        if prior is None:
            from agent.faults import BASELINE_SILVER
            prior = BASELINE_SILVER.read_text()
        w = pt.write_pipeline_file.__wrapped__("silver", "trips.sql", prior)
        return CheckResult(name="dev_silver_restored", tier="slow", passed=w.ok,
                           details="previous dev silver file written back" if w.ok else f"restore blocked: {w.error}")
    except Exception as e:
        return CheckResult(name="dev_silver_restored", tier="slow", passed=False,
                           details=f"could not restore the previous dev silver file: {type(e).__name__}: {e}"[:400])


def restore_if_current(patch: str | None) -> str:
    """After a reject: put the baseline silver file back, but only if the dev copy is still this run's patch (a later
    ops run may have replaced it). Returns what happened."""
    from agent.checker import slow
    from agent.faults import restore_baseline_silver
    if not patch:
        return "no patch to undo"
    if not slow._DEV_LOCK.acquire(timeout=30):
        return "dev pipeline busy: silver file not restored (run scripts/inject_fault.py reset)"
    try:
        if read_dev_silver() != patch:
            return "dev silver file was changed after this run; left as is"
        err = restore_baseline_silver()
        return "baseline dev silver file restored" if err is None else f"restore blocked: {err}"
    except Exception as e:
        return f"restore failed: {type(e).__name__}: {str(e)[:200]}"
    finally:
        slow._DEV_LOCK.release()
