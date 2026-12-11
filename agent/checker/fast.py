"""Fast tier of the checker (brief §6): plain Python, no LLM, SQL warehouse only, seconds per round.

Order: uses_source_cte -> sources_are_prod -> guard -> sql_compiles -> materializes -> output_not_empty ->
docs_columns_exist -> expectation_* -> schema_matches_spec -> constraint_* -> row_count_reconciles ->
grain_is_unique -> output_profile, source_value_tails (informational) -> docs_coverage. Stops early if the query's shape is wrong or it can't run.
`runner` is the DatabricksClient in production and a DuckDB adapter in the offline tests.

The contract that makes source-row constraints meaningful: every filter lives in source_cte (row level, over prod
tables only), and select_sql only projects / aggregates `src`. So "src keeps the null rows" really means "the
output is built from them", and row counts reconcile exactly.
"""
import re

import sqlglot
from sqlglot import exp

import config
from agent.artifacts import BuildArtifacts, CheckResult
from agent.checker import plausibility
from agent.checker.constraints import Runner, _cols, _one, grain_unique, safe_expr, spec_checks, UnsafeFragment
from agent.guards import check_sql, governed_text, is_prod_table
from agent.spec import RequestSpec

_GENERATORS = (exp.Explode, exp.Posexplode, exp.Inline, exp.Unnest)


def scratch_name(run_id: str) -> str:
    return f"{config.CATALOG}.sandbox._scratch_{re.sub(r'[^a-z0-9_]', '_', run_id.lower())[:40]}"


def _fail(name: str, why: str) -> CheckResult:
    return CheckResult(name=name, passed=False, details=why)


def uses_source_cte(art: BuildArtifacts) -> CheckResult:
    """select_sql must be `SELECT <exprs> FROM src [GROUP BY ...] [ORDER BY ...]`: no WHERE / HAVING / QUALIFY /
    LIMIT, no JOIN, no WITH, no subquery, no LATERAL VIEW / explode, no set operation. Filters belong in source_cte,
    where the constraint checks can see them (review F7: a WHERE here, a nested `WITH src AS (... FROM src WHERE)`
    or a self-join used to slip past every source-row check)."""
    name = "uses_source_cte"
    try:
        statements = [s for s in sqlglot.parse(art.select_sql, read="databricks") if s is not None]
    except sqlglot.errors.SqlglotError as e:
        return _fail(name, f"select_sql does not parse: {str(e).splitlines()[0][:200]}")
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        return _fail(name, "select_sql must be exactly one SELECT (no set operations, no extra statements)")
    tree = statements[0]
    clauses = {k for k, v in tree.args.items() if v} - {"expressions", "from_", "from", "group", "order", "distinct"}
    if clauses:
        return _fail(name, f"select_sql may only SELECT ... FROM src [GROUP BY] [ORDER BY]; it uses {sorted(clauses)}. "
                           f"Put every filter (WHERE), join and row-level step in source_cte.")
    from_ = tree.args.get("from_") or tree.args.get("from")
    src = from_.this if from_ else None
    if not (isinstance(src, exp.Table) and isinstance(src.this, exp.Identifier) and src.name.lower() == "src"
            and not src.db and not src.catalog):
        return _fail(name, "select_sql must read FROM src")
    for node in tree.walk():
        if node is tree:
            continue
        if isinstance(node, (exp.Select, exp.Subquery, exp.Join, exp.With, exp.Lateral, exp.Values)) \
                or isinstance(node, _GENERATORS) or (isinstance(node, exp.Table) and node is not src):
            return _fail(name, f"select_sql may not contain {type(node).__name__} "
                               f"('{node.sql(dialect='databricks')[:80]}'); move it into source_cte")
    return CheckResult(name=name, passed=True, details="select_sql only projects/aggregates src")


def sources_are_prod(art: BuildArtifacts) -> CheckResult:
    """source_cte reads only <catalog>.(raw|bronze|silver|gold) tables (and CTEs it defines). Never sandbox: a
    sandbox table or view can be changed by the agent after approval, and the dev tables hold dev/fault data
    (review F2). No table functions (read_files, range, ...) and no IDENTIFIER()."""
    name = "sources_are_prod"
    try:
        statements = [s for s in sqlglot.parse(art.source_cte, read="databricks") if s is not None]
    except sqlglot.errors.SqlglotError as e:
        return _fail(name, f"source_cte does not parse: {str(e).splitlines()[0][:200]}")
    if len(statements) != 1:
        return _fail(name, "source_cte must be exactly one query")
    tree = statements[0]
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    prod, bad = set(), []
    for t in tree.find_all(exp.Table):
        if isinstance(t.this, exp.Identifier) and not t.db and t.name.lower() in ctes:
            continue
        if is_prod_table(t):
            prod.add(".".join((t.catalog, t.db, t.name)).lower())
        else:
            bad.append(t.sql(dialect="databricks")[:80])
    if bad:
        return _fail(name, f"source_cte may read only governed tables, fully qualified ({governed_text()}.<table>); "
                           f"not allowed: {bad}")
    if not prod:
        return _fail(name, "source_cte reads no prod table")
    return CheckResult(name=name, passed=True, details=f"reads {sorted(prod)}")


def _aggregated(art: BuildArtifacts) -> bool:
    """GROUP BY, or an aggregate outside a window (avg(x) OVER (...) keeps one row per src row)."""
    tree = sqlglot.parse_one(art.select_sql, read="databricks")
    return bool(tree.args.get("group")) or any(
        not agg.find_ancestor(exp.Window) for e in tree.expressions for agg in e.find_all(exp.AggFunc))


def run_fast(runner: Runner, art: BuildArtifacts, spec: RequestSpec, run_id: str) -> list[CheckResult]:
    results: list[CheckResult] = []
    query = art.full_query()
    scratch = scratch_name(run_id)
    src_sql = art.source_cte.strip().rstrip(";")

    shape = uses_source_cte(art)
    results.append(shape)
    sources = sources_are_prod(art)
    results.append(sources)
    g = check_sql(query, "readonly")
    results.append(CheckResult(name="guard_readonly_query", passed=g.allowed,
                               details=g.reason or "query is a single read-only statement"))
    if not (shape.passed and sources.passed and g.allowed):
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

    extra = sorted(set(art.column_comments) - set(out_cols))
    results.append(CheckResult(name="docs_columns_exist", passed=not extra,
                               details=f"column_comments for columns the output does not have: {extra}" if extra
                               else "every commented column exists in the output"))

    for e in art.expectations:
        # warn: informational. drop/fail: no output row may violate it, because the pipeline would drop rows (or
        # fail) and every check here ran on the un-dropped rows.
        name = f"expectation_{e.name}"
        try:
            expr = safe_expr(e.expr)
        except UnsafeFragment as ex2:
            results.append(_fail(name, f"not run: {ex2}"))
            continue
        sql = f"SELECT count_if(NOT ({expr})), count(*) FROM {scratch}"
        try:
            failed_n, total = (int(x) for x in _one(runner, sql))
            pct = 100 * failed_n / total if total else 0.0
            ok = e.action == "warn" or failed_n == 0
            results.append(CheckResult(name=name, passed=ok, evidence_sql=sql,
                                       details=f"{failed_n:,} of {total:,} output rows violate it ({pct:.3f}%); "
                                               + ("action=warn: informational" if e.action == "warn" else
                                                  f"action={e.action} allows 0 (the pipeline would "
                                                  f"{'drop those rows' if e.action == 'drop' else 'fail'})")))
        except RuntimeError as ex2:
            results.append(_fail(name, f"expectation does not run on the output: {str(ex2)[:400]}"))

    missing = [c for c in spec.required_columns if c.lower() not in out_cols]
    results.append(CheckResult(name="schema_matches_spec", passed=not missing,
                               details=f"missing required columns: {missing}; output has {out_cols}" if missing
                               else f"all {len(spec.required_columns)} required columns present"))

    results += spec_checks(runner, spec, art, scratch, out_cols)
    results.append(_row_count(runner, art, scratch, src_sql, out_cols))

    if spec.grain:
        results.append(grain_unique(runner, scratch, spec.grain))

    # Informational (always pass): plausibility evidence for the critic and the approver.
    results.append(plausibility.output_profile(runner, scratch, out_cols, spec.grain))
    results.append(plausibility.source_value_tails(runner, art))

    undocumented = [c for c in out_cols if not art.column_comments.get(c, "").strip()]
    results.append(CheckResult(name="docs_coverage", passed=bool(art.table_comment.strip()) and not undocumented,
                               details=("table comment and all column comments present" if not undocumented
                                        and art.table_comment.strip() else
                                        f"missing table comment: {not art.table_comment.strip()}; "
                                        f"columns without a comment: {undocumented}")))
    return results


def _row_count(runner: Runner, art: BuildArtifacts, scratch: str, src_sql: str, out_cols: list[str]) -> CheckResult:
    """Computed by code, not left to the builder: aggregated outputs must name the column that counts source rows
    and its sum must equal count(src); row-level outputs must have exactly count(src) rows."""
    if _aggregated(art):
        if not art.count_column:
            return _fail("count_column_required", "aggregated outputs must include a column counting source rows "
                                                  "(e.g. count(*) AS trip_count) and name it in count_column, so "
                                                  "the checker can reconcile the output with src")
        if art.count_column not in out_cols:
            return _fail("row_count_reconciles", f"count_column {art.count_column} is not an output column")
        sql = (f"SELECT (SELECT sum({art.count_column}) FROM {scratch}), "
               f"(WITH src AS ({src_sql}) SELECT count(*) FROM src)")
        label = f"sum({art.count_column})"
    else:
        sql = f"SELECT (SELECT count(*) FROM {scratch}), (WITH src AS ({src_sql}) SELECT count(*) FROM src)"
        label = "output rows"
    try:
        out_n, src_rows = (int(x or 0) for x in _one(runner, sql))
    except RuntimeError as e:
        return CheckResult(name="row_count_reconciles", passed=False, evidence_sql=sql,
                           details=f"check query failed: {str(e)[:400]}")
    return CheckResult(name="row_count_reconciles", passed=out_n == src_rows, evidence_sql=sql,
                       details=f"{label} = {out_n:,}; rows in src = {src_rows:,}")


def drop_scratch(runner: Runner, run_id: str) -> None:
    runner.sql(f"DROP TABLE IF EXISTS {scratch_name(run_id)}", max_rows=1, raise_on_error=False)


def failed(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.passed]
