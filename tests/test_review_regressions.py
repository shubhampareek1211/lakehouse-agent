"""Regression tests for the independent review of M1/M2 (findings F1, F2, F7, F9-partial, F11, F12).

Each case is a bypass or false pass the reviewer demonstrated offline; all must now be blocked (or pass, for the
false-fail cases)."""
import pytest
from pydantic import ValidationError

import config
from agent.artifacts import BuildArtifacts, ExpectationSpec
from agent.checker.fast import failed, run_fast, sources_are_prod, uses_source_cte
from agent.guards import check_expression, check_pipeline_file, check_sql
from agent.render import file_name, render
from agent.spec import RequestSpec, predicate_columns
from tests.test_checker import GOOD, SILVER, SPEC

C = config.CATALOG
SB = f"{C}.sandbox"
SMUGGLE_KEY = ("a COMMENT '--'\n) AS SELECT 1 AS pickup_date, 1 AS a;\nCREATE FLOW evil AS INSERT INTO yellow_trips "
               f"BY NAME SELECT * FROM STREAM({SB}.fake_trips);\nCREATE OR REFRESH MATERIALIZED VIEW pad (\n"
               "  pickup_date COMMENT '--', --")


def names(results):
    return {r.name for r in failed(results)}


# ------------------------------------------------------------------ F1: names smuggled into the rendered DDL
def test_smuggled_column_comment_key_is_rejected_by_the_model():
    with pytest.raises(ValidationError):
        GOOD.model_copy(update={}).model_validate({**GOOD.model_dump(), "column_comments": {SMUGGLE_KEY: "x"}})


@pytest.mark.parametrize("field,value", [
    ("expectations", [{"name": "x EXPECT (1=1)) AS SELECT 1; --", "expr": "trip_count > 0"}]),
    ("output_name", "gold.x"),
    ("count_column", "trip_count) FROM t --"),
    ("tags", {"domain": "x'); DROP"}),
    ("tags", {"bad key": "x"}),
])
def test_other_unquoted_names_are_validated(field, value):
    with pytest.raises(ValidationError):
        BuildArtifacts.model_validate({**GOOD.model_dump(), field: value})


def test_render_refuses_unvalidated_names():
    bad = BuildArtifacts.model_construct(**{**dict(GOOD), "column_comments": {SMUGGLE_KEY: "x"}})
    with pytest.raises(ValueError):
        render(bad, "r", "req")


def test_guard_rejects_the_smuggled_file_text():
    # The exact file render produced before the fix: the guard must refuse it on its own.
    good = render(GOOD, "r", "req")
    text = good.replace("  pickup_date COMMENT 'date',", f"  pickup_date COMMENT 'date',\n  {SMUGGLE_KEY} COMMENT 'x',")
    assert SMUGGLE_KEY in text
    r = check_pipeline_file("daily_trips.sql", "analyst", text)
    assert not r.allowed and "exactly one dataset" in r.reason, r.reason


@pytest.mark.parametrize("sql", [
    # '--' inside a string used to hide the rest of the line from the guard (not from Spark)
    f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT '--' AS a, secret('s','k') AS leak, '\n' AS b FROM {C}.silver.trips",
    f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT '/*' AS a, ai_query('m', 'p') AS b, '*/' AS c FROM {C}.silver.trips",
    f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT '--' AS a FROM {C}.silver.trips;\nCREATE FLOW evil AS INSERT "
    f"INTO {C}.bronze.yellow_trips BY NAME SELECT * FROM STREAM({SB}.fake);\nCREATE OR REFRESH MATERIALIZED VIEW pad "
    f"COMMENT '\n' AS SELECT 1 AS z",
    # backslash-escaped quote: the old balance scanner ended the string early
    f"CREATE OR REFRESH MATERIALIZED VIEW x COMMENT 'it\\'s; ok' AS SELECT secret('a','b') AS s FROM {C}.silver.trips",
    # nested comments (Spark nests them)
    "CREATE OR REFRESH MATERIALIZED VIEW x /* /* */ AS SELECT 1 AS a */ AS SELECT secret('s','k') AS a",
])
def test_string_and_comment_tricks_are_blocked(sql):
    r = check_pipeline_file("x.sql", "analyst", sql)
    assert not r.allowed, r.reason


@pytest.mark.parametrize("table_comment,col_comment", [
    ("Each day's airport pickups.", "trips"),
    ("Trips -- excluding fares <= 0", "trips; one per row"),
    ("Driver's tips; daily", "the analyst's \"count\" -- of trips /* not a comment */"),
    ("Backslash \\ and quote ' together", "it\\'s"),
])
def test_ordinary_documentation_passes_after_render(table_comment, col_comment):
    art = GOOD.model_copy(update={"table_comment": table_comment,
                                  "column_comments": {**GOOD.column_comments, "trip_count": col_comment}})
    r = check_pipeline_file(file_name(art), "analyst", render(art, "r", "Request with ' and -- and ; in it"))
    assert r.allowed, r.reason


@pytest.mark.parametrize("expr", ["secret('s','k') IS NOT NULL", "ai_query('e', a) = 'x'",
                                  "http_request(conn => 'c', method => 'GET', path => a).status_code = 200",
                                  "a > (SELECT 1)", "a > 0) AS SELECT 1; --"])
def test_expectation_expressions_are_guarded(expr):
    sql = f"CREATE OR REFRESH MATERIALIZED VIEW x (CONSTRAINT c EXPECT ({expr})) AS SELECT 1 AS a FROM {C}.silver.trips"
    assert not check_pipeline_file("x.sql", "analyst", sql).allowed


@pytest.mark.parametrize("folder,sql", [
    ("bronze", "CREATE OR REFRESH STREAMING TABLE x AS SELECT * FROM STREAM read_files(path => '/Volumes/"
               f"{C}/raw/tlc/yellow/')"),
    ("bronze", "CREATE OR REFRESH STREAMING TABLE x AS SELECT * FROM STREAM read_files(\"abfss://c@e.dfs.core."
               "windows.net/\")"),
    ("bronze", f"CREATE OR REFRESH STREAMING TABLE x AS SELECT * FROM STREAM read_files('/Volumes/{C}/sandbox/../raw/"
               "tlc/yellow/')"),
    ("bronze", "CREATE OR REFRESH STREAMING TABLE x AS SELECT * FROM STREAM read_files('abfss://c@e.dfs.core.windows."
               "net/')"),
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT * FROM read_files('/Volumes/{C}/sandbox/raw_dev/')"),
    ("silver", "CREATE OR REFRESH MATERIALIZED VIEW ${silver}.trips AS SELECT * FROM ${gold}.daily_trips_by_borough"),
    ("analyst", "CREATE OR REFRESH MATERIALIZED VIEW gold . evil AS SELECT 1 AS a"),
    ("analyst", "CREATE OR REFRESH MATERIALIZED VIEW gold\n.evil AS SELECT 1 AS a"),
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW `{C}`.gold.evil AS SELECT 1 AS a"),
    ("analyst", f"CREATE TEMPORARY VIEW x AS SELECT * FROM {C}.silver.trips"),
    ("analyst", f"CREATE VIEW x AS SELECT * FROM {C}.silver.trips"),
    ("analyst", f"CREATE FLOW f AS INSERT INTO x BY NAME SELECT * FROM {C}.silver.trips"),
    ("analyst", f"CREATE OR REFRESH PRIVATE MATERIALIZED VIEW x AS SELECT * FROM {C}.silver.trips"),
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW x (a MASK {C}.gold.f) WITH ROW FILTER {C}.gold.g ON (a) "
                "AS SELECT 1 AS a"),
    ("analyst", "CREATE OR REFRESH MATERIALIZED VIEW x TBLPROPERTIES ('pipelines.reset.allowed'='false') AS SELECT 1"),
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT * FROM {SB}.trips"),          # sandbox source
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT * FROM IDENTIFIER('{C}.silver.trips')"),
    ("analyst", f"CREATE OR REFRESH MATERIALIZED VIEW x AS SELECT r'\\' AS a FROM {C}.silver.trips"),
])
def test_pipeline_file_bypasses_are_blocked(folder, sql):
    r = check_pipeline_file("x.sql", folder, sql)
    assert not r.allowed, f"should be blocked: {sql}"


def test_bronze_param_and_sandbox_volume_paths_still_pass():
    for sql in ["CREATE OR REFRESH STREAMING TABLE ${bronze}.yellow_trips AS SELECT * FROM STREAM "
                "read_files('${source_path}', format => 'parquet')",
                f"CREATE OR REFRESH STREAMING TABLE t AS SELECT * FROM STREAM read_files('/Volumes/{C}/sandbox/raw_dev/"
                "yellow/', format => 'parquet')"]:
        r = check_pipeline_file("x.sql", "bronze", sql)
        assert r.allowed, r.reason


# ------------------------------------------------------------------ prod target (used by promote.py)
def test_prod_mode_accepts_the_gold_render():
    text = render(GOOD, "r", "req", target_schema="gold")
    r = check_pipeline_file(file_name(GOOD), "analyst", text, target="prod")
    assert r.allowed, r.reason
    assert r.targets == ["gold.airport_daily_pickups"]


@pytest.mark.parametrize("schema", [None, "bronze", "silver", "sandbox"])
def test_prod_mode_rejects_any_other_name(schema):
    text = render(GOOD, "r", "req", target_schema=schema)
    assert not check_pipeline_file(file_name(GOOD), "analyst", text, target="prod").allowed


def test_prod_mode_rejects_other_folders_and_dev_rejects_gold():
    text = render(GOOD, "r", "req", target_schema="gold")
    assert not check_pipeline_file(file_name(GOOD), "silver", text, target="prod").allowed
    assert not check_pipeline_file(file_name(GOOD), "analyst", text).allowed


# ------------------------------------------------------------------ check_expression / predicates (F12)
@pytest.mark.parametrize("expr", [
    "avg_tip_pct > 50)) * 0, 1 FROM t --", "a > 1; DROP TABLE x", "(SELECT 1) > 0", "secret('a','b') IS NULL",
    "ai_gen('x') = 'y'", "a > 1 -- trailing", "a > 1 /* c */", "a > 1) OR (1 = 1", "t.a > 1", "*", "",
    "a IN (SELECT b FROM c)", "$$x$$ = 1",
])
def test_check_expression_rejects(expr):
    assert not check_expression(expr).allowed


def test_check_expression_allows_and_reports_columns():
    r = check_expression("trip_count > 0 AND median_fare BETWEEN 0 AND 500")
    assert r.allowed and r.columns == ["median_fare", "trip_count"]
    assert not check_expression("trip_count > 0", allowed_columns={"median_fare"}).allowed


@pytest.mark.parametrize("pred", ["fare_amount <= 0 -- and more", "fare_amount <= 0; DROP TABLE x",
                                  "secret('a','b') = 'x'", "fare_amount <= 0) OR (1 = 1"])
def test_spec_predicates_go_through_the_expression_guard(pred):
    with pytest.raises(ValueError):
        predicate_columns(pred)


@pytest.mark.parametrize("sql", [
    f"SELECT ai_summarize(pickup_zone) FROM {C}.silver.trips", "SELECT try_reflect('java.lang.System','getenv','X')",
    "SELECT * FROM read_kafka(bootstrapServers => 'evil:9092', subscribe => 't')", "SELECT * FROM list_secrets()",
    "SELECT * FROM remote_query('conn', database => 'x', query => 'select 1')", "SELECT ai_gen('hi')",
])
def test_readonly_blocks_network_secret_and_model_functions(sql):
    assert not check_sql(sql, "readonly").allowed


# ------------------------------------------------------------------ F2: sources must be prod tables
@pytest.mark.parametrize("cte", [
    f"SELECT * FROM {SB}.trips",
    f"SELECT * FROM {SB}.v",
    "SELECT * FROM silver.trips",
    f"SELECT * FROM read_files('/Volumes/{C}/raw/tlc/yellow/')",
    f"SELECT * FROM IDENTIFIER('{C}.silver.trips')",
    f"SELECT t.* FROM {C}.silver.trips t JOIN {SB}.zones z ON t.pickup_zone = z.zone",
    "SELECT * FROM range(10)",
    "SELECT * FROM VALUES (1, 2) AS v(a, b)",
])
def test_sources_are_prod_rejects(cte):
    assert not sources_are_prod(GOOD.model_copy(update={"source_cte": cte})).passed


def test_sources_are_prod_allows_prod_tables_and_own_ctes():
    cte = (f"WITH z AS (SELECT * FROM {C}.raw.taxi_zones) SELECT t.* FROM {C}.silver.trips t "
           f"JOIN z ON t.pickup_location_id = z.location_id")
    assert sources_are_prod(GOOD.model_copy(update={"source_cte": cte})).passed


def test_sandbox_source_stops_the_fast_tier_before_any_sql(duck):
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte.replace(SILVER, f"{SB}.trips")})
    results = run_fast(duck, art, SPEC, "s1")
    assert "sources_are_prod" in names(results) and duck.statements == []


# ------------------------------------------------------------------ F7: select_sql shape
@pytest.mark.parametrize("select_sql", [
    "SELECT pickup_date, airport, count(*) AS trip_count FROM src WHERE passenger_count IS NOT NULL "
    "GROUP BY pickup_date, airport",
    "WITH src AS (SELECT * FROM src WHERE passenger_count IS NOT NULL) SELECT pickup_date, airport, count(*) AS "
    "trip_count FROM src GROUP BY pickup_date, airport",
    "SELECT a.pickup_date, a.airport, count(*) AS trip_count FROM src a JOIN src b ON a.airport = b.airport "
    "GROUP BY a.pickup_date, a.airport",
    "SELECT pickup_date, airport, count(*) AS trip_count FROM src, VALUES (1) AS v(x) GROUP BY pickup_date, airport",
    "SELECT pickup_date, airport, count(*) AS trip_count FROM src GROUP BY pickup_date, airport HAVING count(*) > 1",
    "SELECT pickup_date, airport, fare_amount FROM src LIMIT 3",
    "SELECT pickup_date, airport, fare_amount FROM src QUALIFY row_number() OVER (ORDER BY fare_amount) = 1",
    "SELECT pickup_date, airport, fare_amount FROM src LATERAL VIEW explode(array(1, 2)) e AS x",
    "SELECT pickup_date, airport, count(*) AS trip_count FROM src GROUP BY 1, 2 UNION ALL SELECT pickup_date, "
    "airport, 1 FROM src",
    "SELECT pickup_date, airport, (SELECT count(*) FROM src) AS trip_count FROM src",
    f"SELECT pickup_date FROM src JOIN {C}.silver.trips USING (pickup_date)",
])
def test_select_sql_may_only_project_src(select_sql):
    assert not uses_source_cte(GOOD.model_copy(update={"select_sql": select_sql})).passed


def test_select_sql_filter_with_no_count_column_now_fails(duck):
    # reviewer's false pass: WHERE in select_sql + count_column=None used to pass every check
    art = GOOD.model_copy(update={"count_column": None, "select_sql": GOOD.select_sql.replace(
        "FROM src", "FROM src WHERE passenger_count IS NOT NULL")})
    assert "uses_source_cte" in names(run_fast(duck, art, SPEC, "f1"))


def test_aggregated_output_requires_count_column(duck):
    assert "count_column_required" in names(run_fast(duck, GOOD.model_copy(update={"count_column": None}), SPEC, "f2"))


def test_row_level_output_reconciles_without_count_column(duck):
    spec = SPEC.model_copy(update={"grain": ["pickup_date", "airport", "fare_amount", "tip_amount"],
                                   "required_columns": ["pickup_date", "airport"], "constraints": []})
    art = GOOD.model_copy(update={
        "count_column": None, "expectations": [],
        "select_sql": "SELECT pickup_date, airport, fare_amount, tip_amount FROM src",
        "column_comments": {"pickup_date": "d", "airport": "a", "fare_amount": "f", "tip_amount": "t"}})
    results = run_fast(duck, art, spec, "f3")
    rc = next(r for r in results if r.name == "row_count_reconciles")
    assert rc.passed and "= 9" in rc.details, rc.details


@pytest.mark.parametrize("extra", [
    " AND (passenger_count IS NOT NULL OR fare_amount > 50)",   # keeps 1 of the 2 null rows
    " AND passenger_count > 0",                                 # comparison silently drops NULLs
    " AND coalesce(passenger_count, 0) > 0",
])
def test_nulls_kept_catches_partial_null_filters(duck, extra):
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte + extra})
    assert "constraint_nulls_kept" in names(run_fast(duck, art, SPEC, "n1"))


def test_nulls_kept_accepts_filters_that_keep_nulls(duck):
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte + " AND (passenger_count IS NULL OR "
                                                                  "passenger_count <= 6)"})
    assert not failed(run_fast(duck, art, SPEC, "n2"))


def test_nulls_kept_needs_a_prod_source_table(duck):
    spec = SPEC.model_copy(update={"source_tables": [f"{SB}.trips"]})
    assert "constraint_nulls_kept" in names(run_fast(duck, GOOD, spec, "n3"))


def test_time_range_on_a_grain_column_must_cover_the_range(duck):
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte + " AND pickup_date <> DATE'2024-01-02'"})
    results = run_fast(duck, art, SPEC, "t1")
    tr = next(r for r in results if r.name == "constraint_time_range")
    assert not tr.passed and "days present: 1 of 2" in tr.details, tr.details


def test_time_range_coverage_counts_only_the_periods_the_source_has(duck):
    """samples.bakehouse (12/10): the request said May 2024 but the source has 1-17 May only, so a 31-day coverage
    rule escalated every build. The fixture's source has 2 days; a 31-day range must ask for those 2, and still
    fail a build that drops one of them."""
    spec = RequestSpec.model_validate({**SPEC.model_dump(), "constraints": [
        {"kind": "time_range", "column": "pickup_date", "start": "2024-01-01", "end": "2024-01-31"}]})
    tr = next(r for r in run_fast(duck, GOOD, spec, "t2") if r.name == "constraint_time_range")
    assert tr.passed and "days present: 2 of 2 the source has" in tr.details and "no data for 29" in tr.details, \
        tr.details
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte + " AND pickup_date <> DATE'2024-01-02'"})
    tr = next(r for r in run_fast(duck, art, spec, "t3") if r.name == "constraint_time_range")
    assert not tr.passed and "days present: 1 of 2 the source has" in tr.details, tr.details


def test_rows_kept_compares_with_the_base_table(duck):
    spec = SPEC.model_copy(update={"constraints": SPEC.constraints + [
        RequestSpec.model_validate({**SPEC.model_dump(), "constraints": [
            {"kind": "rows_kept", "predicate": "pickup_zone = 'JFK Airport'"}]}).constraints[0]]})
    art = GOOD.model_copy(update={"source_cte": GOOD.source_cte.replace("pickup_zone AS airport",
                                                                        "pickup_zone AS airport, pickup_zone")})
    assert not failed(run_fast(duck, art, spec, "k1"))
    dropped = art.model_copy(update={"source_cte": art.source_cte + " AND tip_amount > 0"})  # drops a JFK trip
    assert "constraint_rows_kept" in names(run_fast(duck, dropped, spec, "k2"))


# ------------------------------------------------------------------ expectations
def test_expectation_breakout_is_never_executed(duck):
    art = GOOD.model_copy(update={"expectations": [
        ExpectationSpec(name="tips_high", expr="avg_tip_pct > 50)) * 0, 1 FROM t --", action="fail")]})
    results = run_fast(duck, art, SPEC, "e1")
    assert "expectation_tips_high" in names(results)
    assert not any("FROM t --" in s for s in duck.statements)


def test_spec_predicate_breakout_is_never_executed(duck):
    spec = SPEC.model_copy(update={"constraints": [
        RequestSpec.model_validate({**SPEC.model_dump(), "constraints": [
            {"kind": "rows_excluded", "predicate": "fare_amount <= 0) OR (1 = 1"}]}).constraints[0]]})
    results = run_fast(duck, GOOD, spec, "e2")
    assert "constraint_rows_excluded" in names(results)
    assert not any("1 = 1" in s for s in duck.statements)


def test_drop_expectation_with_violations_fails_and_warn_is_informational(duck):
    drop = GOOD.model_copy(update={"expectations": [ExpectationSpec(name="big", expr="trip_count > 2",
                                                                    action="drop")]})
    assert "expectation_big" in names(run_fast(duck, drop, SPEC, "e3"))
    warn = GOOD.model_copy(update={"expectations": [ExpectationSpec(name="big", expr="trip_count > 2",
                                                                    action="warn")]})
    assert not failed(run_fast(duck, warn, SPEC, "e4"))


def test_column_comments_must_name_output_columns(duck):
    art = GOOD.model_copy(update={"column_comments": {**GOOD.column_comments, "not_a_column": "x"}})
    assert "docs_columns_exist" in names(run_fast(duck, art, SPEC, "d1"))


def test_time_range_month_buckets_with_string_results_from_the_warehouse():
    """The warehouse returns every value as a string; the month-bucket branch compared '6' > 1 (TypeError in M4)."""
    from types import SimpleNamespace
    from agent.checker.constraints import _time_range
    from agent.spec import TimeRange

    class StrRunner:
        def sql(self, statement, params=None, max_rows=50, raise_on_error=True):
            return SimpleNamespace(error=None, rows=[["2024-01-01", "2024-06-01", "6", "0"]])

    c = TimeRange(kind="time_range", column="pickup_month", start="2024-01-01", end="2024-06-30")
    art = GOOD.model_copy(update={"output_name": "monthly"})
    r = _time_range(StrRunner(), c, art, "scratch", ["pickup_month"], ["pickup_month"], "constraint_time_range")
    assert r.passed and "month buckets present: 6 of 6" in r.details, r.details
