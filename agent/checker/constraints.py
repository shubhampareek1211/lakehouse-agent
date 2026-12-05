"""Typed constraints -> deterministic checks. Code writes every check query; the LLM never does.

Each function takes a `Runner` (anything with .sql(statement) -> QueryResult-like with .rows / .error), the
fully qualified scratch table holding the materialized output, the source CTE, and the spec. Constraints about
source rows run against `src` (the builder's row-level CTE); constraints about the output run against scratch.
"""
import re
from typing import Protocol

from agent.artifacts import BuildArtifacts, CheckResult
from agent.spec import (ColumnsPresent, Constraint, GrainUnique, Naming, NotNullKept, RequestSpec, RowsExcluded,
                        RowsKept, TimeRange, ValueRange)


class Runner(Protocol):
    def sql(self, statement: str, params: dict | None = None, max_rows: int = 50, raise_on_error: bool = True): ...


def _src(art: BuildArtifacts) -> str:
    return f"WITH src AS (\n{art.source_cte.strip().rstrip(';')}\n)\n"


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


def check_constraint(runner: Runner, c: Constraint, art: BuildArtifacts, scratch: str, out_cols: list[str],
                     base_table: str | None) -> CheckResult:
    name = f"constraint_{c.kind}"
    try:
        if isinstance(c, RowsExcluded):
            sql = f"{_src(art)}SELECT count(*) FROM src WHERE ({c.predicate})"
            n = int(_one(runner, sql)[0])
            return CheckResult(name=name, passed=n == 0, evidence_sql=sql,
                               details=f"rows in src matching ({c.predicate}): {n:,} (must be 0)")
        if isinstance(c, RowsKept):
            sql = f"{_src(art)}SELECT count(*) FROM src WHERE ({c.predicate})"
            n = int(_one(runner, sql)[0])
            base_n = None
            if base_table:
                try:
                    base_n = int(_one(runner, f"SELECT count(*) FROM {base_table} WHERE ({c.predicate})")[0])
                except RuntimeError:
                    base_n = None
            ok = n > 0 or base_n == 0
            return CheckResult(name=name, passed=ok, evidence_sql=sql,
                               details=f"rows in src matching ({c.predicate}): {n:,}"
                                       + (f"; in {base_table}: {base_n:,}" if base_n is not None else ""))
        if isinstance(c, NotNullKept):
            sql = f"{_src(art)}SELECT count_if({c.column} IS NULL), count(*) FROM src"
            nulls, total = (int(x) for x in _one(runner, sql))
            base_nulls = None
            if nulls == 0 and base_table:
                try:
                    base_nulls = int(_one(runner, f"SELECT count_if({c.column} IS NULL) FROM {base_table}")[0])
                except RuntimeError:
                    base_nulls = None
            ok = nulls > 0 or base_nulls == 0
            return CheckResult(name=name, passed=ok, evidence_sql=sql,
                               details=f"src rows with {c.column} NULL: {nulls:,} of {total:,}"
                                       + (f"; {base_table} has {base_nulls:,}, so they were filtered out"
                                          if base_nulls else ""))
        if isinstance(c, TimeRange):
            in_out = c.column.lower() in out_cols
            rel = scratch if in_out else "src"
            prefix = "" if in_out else _src(art)
            sql = f"{prefix}SELECT CAST(min({c.column}) AS DATE), CAST(max({c.column}) AS DATE) FROM {rel}"
            lo, hi = _one(runner, sql)
            ok = lo is not None and str(lo) >= str(c.start) and str(hi) <= str(c.end)
            return CheckResult(name=name, passed=ok, evidence_sql=sql,
                               details=f"{c.column} spans {lo} .. {hi}; required within {c.start} .. {c.end}")
        if isinstance(c, ValueRange):
            in_out = c.column.lower() in out_cols
            rel, prefix = (scratch, "") if in_out else ("src", _src(art))
            sql = f"{prefix}SELECT min({c.column}), max({c.column}) FROM {rel}"
            lo, hi = _one(runner, sql)
            ok = (c.min is None or (lo is not None and float(lo) >= c.min)) and \
                 (c.max is None or (hi is not None and float(hi) <= c.max))
            return CheckResult(name=name, passed=ok, evidence_sql=sql,
                               details=f"{c.column} min={lo} max={hi}; required min={c.min} max={c.max}")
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
    except RuntimeError as e:
        return CheckResult(name=name, passed=False, details=f"check query failed: {str(e)[:500]}. If a column is "
                                                            f"missing from src, keep it in source_cte.")
    return CheckResult(name=name, passed=False, details=f"unsupported constraint {c.kind}")


def grain_unique(runner: Runner, scratch: str, grain: list[str]) -> CheckResult:
    """No two output rows share the same values of the grain columns."""
    cols = ", ".join(grain)
    sql = (f"SELECT (SELECT count(*) FROM {scratch}) AS total_rows, count(*) AS duplicated_keys FROM "
           f"(SELECT {cols} FROM {scratch} GROUP BY {cols} HAVING count(*) > 1) AS d")
    try:
        total, dupes = (int(x) for x in _one(runner, sql))
    except RuntimeError as e:
        return CheckResult(name="grain_is_unique", passed=False, evidence_sql=sql,
                           details=f"check query failed: {str(e)[:400]}")
    return CheckResult(name="grain_is_unique", passed=dupes == 0, evidence_sql=sql,
                       details=f"{total:,} rows; grain keys ({cols}) appearing more than once: {dupes:,}")


def spec_checks(runner: Runner, spec: RequestSpec, art: BuildArtifacts, scratch: str, out_cols: list[str],
                base_table: str | None) -> list[CheckResult]:
    return [check_constraint(runner, c, art, scratch, out_cols, base_table) for c in spec.constraints]
