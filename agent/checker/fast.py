"""Fast tier of the checker (brief §6): plain Python, no LLM, SQL warehouse only, seconds per round.

Order: uses_source_cte -> guard -> sql_compiles -> materializes -> expectations_pass -> schema_matches_spec ->
constraint_* -> row_count_reconciles -> grain_is_unique -> docs_coverage. Stops early if the query can't run.
`runner` is the DatabricksClient in production and a DuckDB adapter in the offline tests.
"""
import re

import sqlglot
from sqlglot import exp

import config
from agent.artifacts import BuildArtifacts, CheckResult
from agent.checker.constraints import Runner, _cols, _one, grain_unique, spec_checks
from agent.guards import check_sql
from agent.spec import RequestSpec

DEFAULT_WARN_LIMIT_PCT = 5.0  # a warn/drop expectation may fail at most this share of output rows


def scratch_name(run_id: str) -> str:
    return f"{config.CATALOG}.sandbox._scratch_{re.sub(r'[^a-z0-9_]', '_', run_id.lower())[:40]}"


def uses_source_cte(art: BuildArtifacts) -> CheckResult:
    """select_sql may read only from `src` and CTEs it defines itself (so every check on src is a check on the
    rows the output is built from)."""
    try:
        tree = sqlglot.parse_one(art.select_sql, read="databricks")
    except sqlglot.errors.SqlglotError as e:
        return CheckResult(name="uses_source_cte", passed=False, details=f"select_sql does not parse: {e}")
    own_ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    tables = {t.name.lower() if not t.db else ".".join(p for p in (t.catalog, t.db, t.name) if p).lower()
              for t in tree.find_all(exp.Table)}
    other = sorted(tables - own_ctes - {"src"})
    return CheckResult(name="uses_source_cte", passed="src" in tables and not other,
                       details=("select_sql reads only from src" if "src" in tables and not other else
                                f"select_sql must read only FROM src; it also reads {other or 'nothing named src'}. "
                                f"Move joins/filters on source tables into source_cte."))


def run_fast(runner: Runner, art: BuildArtifacts, spec: RequestSpec, run_id: str) -> list[CheckResult]:
    results: list[CheckResult] = []
    query = art.full_query()
    scratch = scratch_name(run_id)

    r = uses_source_cte(art)
    results.append(r)
    g = check_sql(query, "readonly")
    results.append(CheckResult(name="guard_readonly_query", passed=g.allowed,
                               details=g.reason or "query is a single read-only statement"))
    if not (r.passed and g.allowed):
        return results

    ex = runner.sql(f"EXPLAIN {query}", max_rows=5, raise_on_error=False)
    plan = "\n".join(str(row[0]) for row in (ex.rows or []))
    err = ex.error or (plan if any(m in plan for m in ("Error occurred during query planning", "AnalysisException"))
                       else None)
    results.append(CheckResult(name="sql_compiles", passed=err is None, evidence_sql=f"EXPLAIN {query}",
                               details=(err or "EXPLAIN succeeded")[:1500]))
    if err:
        return results

    ctas = f"CREATE OR REPLACE TABLE {scratch} AS\n{query}"
    mr = runner.sql(ctas, max_rows=1, raise_on_error=False)
    results.append(CheckResult(name="materializes", passed=mr.error is None, evidence_sql=ctas,
                               details=(mr.error or f"materialized into {scratch}")[:1500]))
    if mr.error:
        return results
    out_cols = _cols(runner, f"SELECT * FROM {scratch}")
    n_rows = int(_one(runner, f"SELECT count(*) FROM {scratch}")[0])
    results.append(CheckResult(name="output_not_empty", passed=n_rows > 0, details=f"{n_rows:,} output rows"))

    for e in art.expectations:
        sql = f"SELECT count_if(NOT ({e.expr})), count(*) FROM {scratch}"
        try:
            failed, total = (int(x) for x in _one(runner, sql))
            pct = 100 * failed / total if total else 0.0
            limit = 0.0 if e.action == "fail" else DEFAULT_WARN_LIMIT_PCT
            results.append(CheckResult(name=f"expectation_{e.name}", passed=pct <= limit, evidence_sql=sql,
                                       details=f"{failed:,} of {total:,} rows fail ({pct:.3f}%), limit {limit}% "
                                               f"for action={e.action}"))
        except RuntimeError as ex2:
            results.append(CheckResult(name=f"expectation_{e.name}", passed=False, evidence_sql=sql,
                                       details=f"expectation does not run on the output: {str(ex2)[:400]}"))

    missing = [c for c in spec.required_columns if c.lower() not in out_cols]
    results.append(CheckResult(name="schema_matches_spec", passed=not missing,
                               details=f"missing required columns: {missing}; output has {out_cols}" if missing
                               else f"all {len(spec.required_columns)} required columns present"))

    base = spec.source_tables[0] if spec.source_tables else None
    results += spec_checks(runner, spec, art, scratch, out_cols, base)

    if art.count_column:
        if art.count_column.lower() not in out_cols:
            results.append(CheckResult(name="row_count_reconciles", passed=False,
                                       details=f"count_column {art.count_column} is not an output column"))
        else:
            sql = (f"SELECT (SELECT sum({art.count_column}) FROM {scratch}), "
                   f"(WITH src AS ({art.source_cte.strip().rstrip(';')}) SELECT count(*) FROM src)")
            out_sum, src_rows = (int(x or 0) for x in _one(runner, sql))
            results.append(CheckResult(name="row_count_reconciles", passed=out_sum == src_rows, evidence_sql=sql,
                                       details=f"sum({art.count_column}) = {out_sum:,}; rows in src = {src_rows:,}"))

    if spec.grain:
        results.append(grain_unique(runner, scratch, spec.grain))

    undocumented = [c for c in out_cols if not art.column_comments.get(c, "").strip()
                    and not {k.lower(): v for k, v in art.column_comments.items()}.get(c, "").strip()]
    results.append(CheckResult(name="docs_coverage", passed=bool(art.table_comment.strip()) and not undocumented,
                               details=("table comment and all column comments present" if not undocumented
                                        and art.table_comment.strip() else
                                        f"missing table comment: {not art.table_comment.strip()}; "
                                        f"columns without a comment: {undocumented}")))
    return results


def drop_scratch(runner: Runner, run_id: str) -> None:
    runner.sql(f"DROP TABLE IF EXISTS {scratch_name(run_id)}", max_rows=1, raise_on_error=False)


def failed(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.passed]
