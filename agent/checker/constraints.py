"""Typed constraints -> deterministic checks. Code writes every check query; the LLM never does.

Each function takes a `Runner` (anything with .sql(statement) -> QueryResult-like with .rows / .error), the
fully qualified scratch table holding the materialized output, the source CTE, and the spec. Constraints about
source rows run against `src` (the builder's row-level CTE); constraints about the output run against scratch.

Every LLM-written fragment that ends up inside check SQL (spec predicates, column names) is validated first with
guards.check_expression or the identifier pattern; a fragment that fails is a failed check and is never executed.
"""
import re
from datetime import date
from typing import Protocol

import sqlglot
from sqlglot import exp

import config
from agent.artifacts import IDENT, BuildArtifacts, CheckResult
from agent.guards import check_expression, is_prod_table, is_prod_table_name
from agent.spec import (ColumnsPresent, Constraint, GrainUnique, Naming, NotNullKept, RequestSpec, RowsExcluded,
                        RowsKept, TimeRange, ValueRange)


class Runner(Protocol):
    def sql(self, statement: str, params: dict | None = None, max_rows: int = 50, raise_on_error: bool = True): ...


class UnsafeFragment(ValueError):
    """An LLM-written fragment failed validation; the check fails without running."""


def _src(art: BuildArtifacts, source_cte: str | None = None) -> str:
    return f"WITH src AS (\n{(source_cte or art.source_cte).strip().rstrip(';')}\n)\n"


def _one(runner: Runner, sql: str):
    r = runner.sql(sql, max_rows=5, raise_on_error=False)
    if getattr(r, "error", None):
        raise RuntimeError(r.error)
    return r.rows[0] if r.rows else None


def _cols(runner: Runner, relation_sql: str) -> list[str]:
    r = runner.sql(f"SELECT * FROM ({relation_sql}) AS _q LIMIT 0", max_rows=1, raise_on_error=False)
    if getattr(r, "error", None):
        raise RuntimeError(r.error)
    return [c.lower() for c in r.columns]


def safe_ident(name: str) -> str:
    n = (name or "").strip().lower()
    if not IDENT.fullmatch(n):
        raise UnsafeFragment(f"column name {name[:60]!r} is not a plain snake_case identifier")
    return n


def safe_expr(expr: str) -> str:
    res = check_expression(expr)
    if not res.allowed:
        raise UnsafeFragment(f"expression {expr[:80]!r} rejected: {res.reason}")
    return expr


def base_tables(spec: RequestSpec, art: BuildArtifacts | None = None) -> list[str]:
    """Prod base tables (<catalog>.(raw|bronze|silver|gold).<t>), lower case: the spec's source_tables (two-part
    `silver.trips` gets the catalog prefixed); only if the spec names no tables at all (legacy specs), the prod tables source_cte actually reads
    (sources_are_prod has already required those to be prod)."""
    out = []
    for t in spec.source_tables:
        t = t.strip().lower().replace("`", "")
        if t.count(".") == 1:
            t = f"{config.CATALOG}.{t}"
        if is_prod_table_name(t) and t not in out:
            out.append(t)
    if spec.source_tables or art is None:  # a spec that names only non-prod tables fails; no silent fallback
        return out
    try:
        tree = sqlglot.parse_one(art.source_cte, read="databricks")
    except sqlglot.errors.SqlglotError:
        return []
    for tbl in tree.find_all(exp.Table):
        if is_prod_table(tbl):
            name = ".".join(p.name.lower() for p in (tbl.args.get("catalog"), tbl.args.get("db"), tbl.this) if p)
            if name not in out:
                out.append(name)
    return out


def _with_column_nulled(source_cte: str, tables: list[str], column: str) -> tuple[str, int]:
    """source_cte with every reference to one of `tables` replaced by the same table where `column` is NULL on
    every row (same type, same alias). Returns the rewritten SQL and how many references were replaced."""
    tree = sqlglot.parse_one(source_cte, read="databricks")
    replaced = 0

    def swap(node: exp.Expression) -> exp.Expression:
        nonlocal replaced
        if isinstance(node, exp.Table) and is_prod_table(node) and \
                ".".join((node.catalog, node.db, node.name)).lower() in tables:
            alias = node.alias_or_name
            inner = sqlglot.parse_one(
                f"SELECT * EXCEPT ({column}), CASE WHEN FALSE THEN {column} END AS {column} "
                f"FROM {node.catalog}.{node.db}.{node.name}", read="databricks")
            replaced += 1
            return exp.Subquery(this=inner, alias=exp.TableAlias(this=exp.to_identifier(alias)))
        return node

    out = tree.transform(swap)
    return out.sql(dialect="databricks"), replaced


def _row_filters(spec: RequestSpec, base_cols: set[str]) -> list[str]:
    """The spec's own row-level rules, as predicates over the base table: rows_excluded and time_range on columns the
    base table has."""
    preds = []
    for c in spec.constraints:
        if isinstance(c, RowsExcluded):
            preds.append(f"NOT ({safe_expr(c.predicate)})")
        elif isinstance(c, TimeRange) and safe_ident(c.column) in base_cols:
            preds.append(f"CAST({c.column} AS DATE) BETWEEN DATE'{c.start}' AND DATE'{c.end}'")
    return preds


def _nulls_kept(runner: Runner, art: BuildArtifacts, spec: RequestSpec, column: str, name: str) -> CheckResult:
    """Counterfactual: run source_cte over the base table(s) with `column` set to NULL on every row. If src keeps
    null rows, nulling the column can't make it keep fewer rows; any filter on the column (IS NOT NULL, col > 0,
    keeping only some null rows) does. Robust to scoping filters the spec can't express (e.g. airports only)."""
    col = safe_ident(column)
    tables = base_tables(spec, art)
    if not tables:
        return CheckResult(name=name, passed=False,
                           details="spec.source_tables names no <catalog>.(raw|bronze|silver|gold) table to compare "
                                   "against")
    missing = [t for t in tables if col not in _cols(runner, f"SELECT * FROM {t}")]
    usable = [t for t in tables if t not in missing]
    if not usable:
        return CheckResult(name=name, passed=False, details=f"{col} is not a column of {tables}")
    nulled, replaced = _with_column_nulled(art.source_cte, usable, col)
    if not replaced:
        return CheckResult(name=name, passed=False,
                           details=f"source_cte does not read the spec's source table(s) {usable}")
    sql = (f"SELECT (WITH src AS ({art.source_cte.strip().rstrip(';')}) SELECT count(*) FROM src), "
           f"(WITH src AS ({nulled}) SELECT count(*) FROM src)")
    actual, if_null = (int(x or 0) for x in _one(runner, sql))
    try:
        nulls = f"{int(_one(runner, f'{_src(art)}SELECT count_if({col} IS NULL) FROM src')[0]):,}"
    except RuntimeError:
        nulls = "?"
    ok = if_null >= actual
    vacuous = (f" (VACUOUS: {col} has no NULLs in src, so this constraint cannot fail and proves nothing; if the "
               f"request meant placeholder values such as 'Unknown', the spec needs rows_kept)") if nulls == "0" else ""
    return CheckResult(name=name, passed=ok, evidence_sql=sql,
                       details=(f"src keeps {actual:,} rows ({nulls} with {col} NULL); with {col} NULL on every "
                                f"source row it would keep {if_null:,}{vacuous}"
                                + ("" if ok else f": source_cte drops rows because {col} is NULL. Remove any filter "
                                                 f"on {col} (incl. comparisons, which are false for NULL).")))


def _rows_kept(runner: Runner, art: BuildArtifacts, spec: RequestSpec, c: RowsKept, name: str) -> CheckResult:
    pred = safe_expr(c.predicate)
    m = re.fullmatch(r"\s*(\w+)\s+IS\s+NULL\s*", c.predicate, re.I)
    if m:
        return _nulls_kept(runner, art, spec, m.group(1), name)
    tables = base_tables(spec, art)
    if not tables:
        return CheckResult(name=name, passed=False,
                           details="spec.source_tables names no <catalog>.(raw|bronze|silver|gold) table to compare "
                                   "against")
    base = tables[0]
    base_cols = set(_cols(runner, f"SELECT * FROM {base}"))
    where = " AND ".join([f"({pred})", *_row_filters(spec, base_cols)])
    sql = (f"SELECT (WITH src AS ({art.source_cte.strip().rstrip(';')}) SELECT count(*) FROM src WHERE ({pred})), "
           f"(SELECT count(*) FROM {base} WHERE {where})")
    n_src, n_base = (int(x or 0) for x in _one(runner, sql))
    ok = n_src == n_base
    return CheckResult(name=name, passed=ok, evidence_sql=sql,
                       details=f"rows matching ({c.predicate}): {n_src:,} in src vs {n_base:,} in {base} after the "
                               f"spec's exclusions and time range (must be equal)"
                               + ("" if ok else ". If the request narrows rows further (e.g. one zone), add that "
                                                "narrowing to the spec as rows_excluded."))


def _months(start: date, end: date) -> int:
    return (end.year - start.year) * 12 + end.month - start.month + 1


def _source_periods(runner: Runner, c: TimeRange, spec: RequestSpec | None, monthly: bool):
    """(first, last, count) of the days (or month buckets) the spec's governed source tables have inside the range,
    measured with the time column's definition (or its own name). None when that can't be measured (a prose
    definition, a column only the build derives): then the calendar decides, as before."""
    if spec is None:
        return None
    try:
        expr = safe_expr(spec.definitions.get(c.column) or spec.definitions.get(c.column.lower()) or c.column)
    except UnsafeFragment:
        return None
    day = f"CAST({expr} AS DATE)"
    period = f"CAST(date_trunc('MONTH', {day}) AS DATE)" if monthly else day
    for t in base_tables(spec):
        r = runner.sql(f"SELECT min({period}), max({period}), count(DISTINCT {period}) FROM {t} "
                       f"WHERE {day} BETWEEN DATE '{c.start}' AND DATE '{c.end}'", max_rows=1, raise_on_error=False)
        if not getattr(r, "error", None) and r.rows and r.rows[0][0] is not None:
            return r.rows[0][0], r.rows[0][1], int(r.rows[0][2])
    return None


def _time_range(runner: Runner, c: TimeRange, art: BuildArtifacts, scratch: str, out_cols: list[str],
                grain: list[str], name: str, spec: RequestSpec | None = None) -> CheckResult:
    col = safe_ident(c.column)
    in_out = col in out_cols
    rel, prefix = (scratch, "") if in_out else ("src", _src(art))
    sql = (f"{prefix}SELECT CAST(min({col}) AS DATE), CAST(max({col}) AS DATE), count(DISTINCT CAST({col} AS DATE)), "
           f"count_if(day(CAST({col} AS DATE)) <> 1) FROM {rel}")
    lo, hi, n_days, not_first = _one(runner, sql)
    within = lo is not None and str(lo) >= str(c.start) and str(hi) <= str(c.end)
    details = f"{col} spans {lo} .. {hi}; required within {c.start} .. {c.end}"
    covered = True
    if within and in_out and col in [g.lower() for g in grain]:
        # a time grain column must also COVER the range: every day (or every month, for month buckets) present.
        # When the source itself has no data for part of the range (samples.bakehouse: "May 2024", but sales run
        # 1-17 May), every period the source has must be present instead: no build can invent the others.
        n_days = int(n_days)  # the warehouse returns strings; convert before comparing (not in the same tuple)
        monthly = int(not_first) == 0 and n_days > 1
        unit = "month buckets" if monthly else "days"
        if monthly:
            want, want_lo, want_hi = _months(c.start, c.end), c.start.replace(day=1), c.end.replace(day=1)
        else:
            want, want_lo, want_hi = (c.end - c.start).days + 1, c.start, c.end
        src = _source_periods(runner, c, spec, monthly)
        if src and src[2] < want:
            s_lo, s_hi, have = src
            covered = str(lo) == str(s_lo) and str(hi) == str(s_hi) and n_days == have
            details += (f"; {unit} present: {n_days} of {have} the source has in the range (the source has no data "
                        f"for {want - have} of the range's {want} {unit})")
        else:
            covered = str(lo) == str(want_lo) and str(hi) == str(want_hi) and n_days == want
            details += f"; {unit} present: {n_days} of {want}"
        if not covered:
            details += " (the time grain must cover the whole range: missing periods)"
    return CheckResult(name=name, passed=within and covered, evidence_sql=sql, details=details)


def check_constraint(runner: Runner, c: Constraint, art: BuildArtifacts, scratch: str, out_cols: list[str],
                     spec: RequestSpec) -> CheckResult:
    name = f"constraint_{c.kind}"
    try:
        if isinstance(c, RowsExcluded):
            pred = safe_expr(c.predicate)
            sql = f"{_src(art)}SELECT count(*) FROM src WHERE ({pred})"
            n = int(_one(runner, sql)[0])
            return CheckResult(name=name, passed=n == 0, evidence_sql=sql,
                               details=f"rows in src matching ({c.predicate}): {n:,} (must be 0)")
        if isinstance(c, RowsKept):
            return _rows_kept(runner, art, spec, c, name)
        if isinstance(c, NotNullKept):
            return _nulls_kept(runner, art, spec, c.column, name)
        if isinstance(c, TimeRange):
            return _time_range(runner, c, art, scratch, out_cols, spec.grain, name, spec)
        if isinstance(c, ValueRange):
            col = safe_ident(c.column)
            rel, prefix = (scratch, "") if col in out_cols else ("src", _src(art))
            sql = f"{prefix}SELECT min({col}), max({col}) FROM {rel}"
            lo, hi = _one(runner, sql)
            ok = (c.min is None or (lo is not None and float(lo) >= c.min)) and \
                 (c.max is None or (hi is not None and float(hi) <= c.max))
            return CheckResult(name=name, passed=ok, evidence_sql=sql,
                               details=f"{col} min={lo} max={hi}; required min={c.min} max={c.max}")
        if isinstance(c, ColumnsPresent):
            missing = [x for x in c.columns if x.lower() not in out_cols]
            return CheckResult(name=name, passed=not missing,
                               details=f"missing output columns: {missing}" if missing else "all present")
        if isinstance(c, GrainUnique):
            return grain_unique(runner, scratch, c.columns)
        if isinstance(c, Naming):
            raw = runner.sql(f"SELECT * FROM {scratch} LIMIT 0", max_rows=1, raise_on_error=False).columns
            bad = [x for x in raw if not re.fullmatch(r"[a-z][a-z0-9_]*", x)]
            return CheckResult(name=name, passed=not bad,
                               details=f"not snake_case: {bad}" if bad else "all output columns are snake_case")
    except UnsafeFragment as e:
        return CheckResult(name=name, passed=False, details=f"not run: {e}")
    except RuntimeError as e:
        return CheckResult(name=name, passed=False, details=f"check query failed: {str(e)[:500]}. If a column is "
                                                            f"missing from src, keep it in source_cte.")
    return CheckResult(name=name, passed=False, details=f"unsupported constraint {c.kind}")


def grain_unique(runner: Runner, scratch: str, grain: list[str]) -> CheckResult:
    """No two output rows share the same values of the grain columns."""
    try:
        cols = ", ".join(safe_ident(g) for g in grain)
    except UnsafeFragment as e:
        return CheckResult(name="grain_is_unique", passed=False, details=f"not run: {e}")
    sql = (f"SELECT (SELECT count(*) FROM {scratch}) AS total_rows, count(*) AS duplicated_keys FROM "
           f"(SELECT {cols} FROM {scratch} GROUP BY {cols} HAVING count(*) > 1) AS d")
    try:
        total, dupes = (int(x) for x in _one(runner, sql))
    except RuntimeError as e:
        return CheckResult(name="grain_is_unique", passed=False, evidence_sql=sql,
                           details=f"check query failed: {str(e)[:400]}")
    return CheckResult(name="grain_is_unique", passed=dupes == 0, evidence_sql=sql,
                       details=f"{total:,} rows; grain keys ({cols}) appearing more than once: {dupes:,}")


def spec_checks(runner: Runner, spec: RequestSpec, art: BuildArtifacts, scratch: str,
                out_cols: list[str]) -> list[CheckResult]:
    return [check_constraint(runner, c, art, scratch, out_cols, spec) for c in spec.constraints]
