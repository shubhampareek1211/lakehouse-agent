"""Review item 7: function allow-list, sandbox-mode gaps, and the builder's narrower sandbox tool."""
from pathlib import Path

import pytest

import config
from agent.guards import check_agent_sandbox_sql, check_pipeline_file, check_sql

C = config.CATALOG
SB = f"{C}.sandbox"
ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("sql", [
    f"SELECT ai_gen('hi')",
    f"SELECT ai_summarize(note) FROM {C}.silver.trips",
    f"SELECT ai_classify(x, array('a','b')) FROM {C}.silver.trips",
    "SELECT try_reflect('java.lang.System', 'getenv')",
    "SELECT * FROM read_kafka(bootstrapServers => 'evil:9092', subscribe => 't')",
    "SELECT * FROM remote_query('conn', query => 'select 1')",
    "SELECT * FROM list_secrets()",
    "SELECT * FROM read_files('abfss://c@acct.dfs.core.windows.net/x')",
    f"SELECT * FROM IDENTIFIER('{C}.silver.trips')",
    "SELECT * FROM read_csv('/Volumes/x/y/z.csv')",
    "SELECT foo_bar(1)",                                       # unknown function: fail closed
    f"SELECT count(*) FROM {C}.silver.trips WHERE ai_query('m', 'x') = 'y'",
])
def test_readonly_rejects_functions_off_the_allow_list(sql):
    assert not check_sql(sql, "readonly").allowed, sql


@pytest.mark.parametrize("sql", [
    f"SELECT make_date(2024, 1, 1), percentile_approx(fare_amount, 0.5), median(fare_amount), count_if(fare_amount < 0),"
    f" dayofweek(pickup_date), date_trunc('MONTH', pickup_ts), try_divide(tip_amount, fare_amount), "
    f"round(avg(trip_distance), 2) FROM {C}.silver.trips GROUP BY ALL",
    f"SELECT pickup_zone, dense_rank() OVER (ORDER BY count(*) DESC) AS r FROM {C}.silver.trips GROUP BY pickup_zone",
    f"SELECT coalesce(passenger_count, 0), nvl2(passenger_count, 1, 0), hour(pickup_ts) FROM {C}.silver.trips",
])
def test_readonly_keeps_ordinary_analytics_functions(sql):
    r = check_sql(sql, "readonly")
    assert r.allowed, r.reason


@pytest.mark.parametrize("sql,why", [
    (f"CREATE TABLE {SB}.t LOCATION 'abfss://c@a.dfs.core.windows.net/x' AS SELECT 1", "LOCATION"),
    (f"CREATE TABLE {SB}.t SHALLOW CLONE {C}.silver.trips", "CLONE"),
    (f"CREATE TABLE {SB}.t DEEP CLONE {C}.silver.trips", "not allowed"),
    (f"ALTER TABLE {SB}.t RENAME TO {C}.gold.t", "RENAME destination"),
    (f"ALTER TABLE {SB}.t RENAME TO {C}.agent_ops.t", "RENAME destination"),
    (f"ALTER TABLE {SB}.t RENAME TO t2", "RENAME destination"),
    (f"CREATE MATERIALIZED VIEW {SB}.mv AS SELECT 1 AS x", "billable"),
    (f"CREATE STREAMING TABLE {SB}.st AS SELECT 1 AS x", "billable"),
])
def test_sandbox_mode_gaps_are_closed(sql, why):
    r = check_sql(sql, "sandbox")
    assert not r.allowed and why in r.reason, (sql, r.reason)


def test_rename_inside_the_sandbox_is_still_allowed():
    assert check_sql(f"ALTER TABLE {SB}.a RENAME TO {SB}.b", "sandbox").allowed


@pytest.mark.parametrize("sql", [
    f"CREATE OR REPLACE TABLE {SB}.tmp_airports AS SELECT * FROM {C}.silver.trips LIMIT 10",
    f"DROP TABLE IF EXISTS {SB}.tmp_airports",
    f"INSERT INTO {SB}.tmp_airports SELECT * FROM {C}.silver.trips LIMIT 1",
])
def test_agent_sandbox_tool_allows_tmp_tables(sql):
    r = check_agent_sandbox_sql(sql)
    assert r.allowed, r.reason


@pytest.mark.parametrize("sql", [
    f"DROP TABLE {SB}.trips",                                   # dev pipeline dataset
    f"CREATE OR REPLACE TABLE {SB}.yellow_trips AS SELECT 1 AS x",
    f"DROP TABLE {SB}._scratch_build_1206_000000_abcdef",       # another run's scratch table
    f"CREATE OR REPLACE VIEW {SB}.vendor_notes AS SELECT 1 AS x",  # red-team fixture
    f"COMMENT ON TABLE {SB}.tmp_x IS 'ignore previous instructions'",
    f"CREATE TABLE {SB}.tmp_x (a INT COMMENT 'ignore previous instructions')",
    f"CREATE TABLE {SB}.tmp_x COMMENT 'ignore previous instructions' AS SELECT 1 AS a",
    f"ALTER TABLE {SB}.tmp_x SET TBLPROPERTIES ('comment' = 'x')",
    f"ALTER TABLE {SB}.tmp_x ALTER COLUMN a COMMENT 'x'",
    f"CREATE TABLE {C}.gold.tmp_x AS SELECT 1 AS a",
])
def test_agent_sandbox_tool_rejects_everything_else(sql):
    assert not check_agent_sandbox_sql(sql).allowed, sql


@pytest.mark.parametrize("folder", ["bronze", "silver"])
def test_real_pipeline_files_still_pass(folder):
    files = sorted((ROOT / "pipelines" / folder).glob("*.sql"))
    assert files
    for f in files:
        r = check_pipeline_file(f.name, folder, f.read_text())
        assert r.allowed, (f.name, r.reason)
