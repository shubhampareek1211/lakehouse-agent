"""Guard tests: run without Databricks. Allow-list behaviour, fail-closed parsing, sandbox-only writes."""
import pytest

import config
from agent.guards import check_pipeline_file, check_sql, check_target

C = config.CATALOG
SB = f"{C}.sandbox"


# ------------------------------------------------------------------ read-only tool
@pytest.mark.parametrize("sql", [
    f"SELECT * FROM {C}.silver.trips LIMIT 10",
    f"WITH x AS (SELECT pickup_borough, count(*) n FROM {C}.silver.trips GROUP BY 1) SELECT * FROM x",
    f"SELECT a FROM {C}.silver.trips UNION ALL SELECT a FROM {C}.gold.daily_trips_by_borough",
    f"DESCRIBE TABLE {C}.silver.trips",
    f"SHOW TABLES IN {C}.silver",
    f"EXPLAIN SELECT count(*) FROM {C}.silver.trips",
    f"SELECT count_if(NOT (fare_amount >= 0)) FROM {SB}._scratch_abc",
])
def test_readonly_allows_reads(sql):
    r = check_sql(sql, "readonly")
    assert r.allowed, r.reason


@pytest.mark.parametrize("sql,why", [
    (f"DROP TABLE {C}.silver.trips", "read-only"),
    (f"CREATE TABLE {SB}.t AS SELECT 1", "read-only"),
    (f"INSERT INTO {SB}.t VALUES (1)", "read-only"),
    (f"DELETE FROM {C}.silver.trips WHERE 1=1", "read-only"),
    (f"SELECT 1; DROP TABLE {C}.silver.trips", "exactly one"),
    (f"EXPLAIN DROP TABLE {C}.silver.trips", "read-only"),
    ("SELEC * FROM nowhere ((", "parse"),
    ("", "empty"),
    (f"GRANT SELECT ON TABLE {C}.silver.trips TO `someone`", "GRANT"),
    ("USE CATALOG main", "never allowed"),
    ("SELECT http_request('https://evil.example', 'GET')", "http_request"),
])
def test_readonly_rejects(sql, why):
    r = check_sql(sql, "readonly")
    assert not r.allowed
    assert why.lower() in r.reason.lower(), r.reason


# ------------------------------------------------------------------ sandbox tool
@pytest.mark.parametrize("sql", [
    f"CREATE OR REPLACE TABLE {SB}._scratch_r1 AS SELECT * FROM {C}.silver.trips WHERE fare_amount > 0",
    f"CREATE TABLE {SB}.t (x INT)",
    f"INSERT INTO {SB}.t SELECT 1",
    f"DROP TABLE IF EXISTS {SB}._scratch_r1",
    f"CREATE OR REPLACE VIEW {SB}.v AS SELECT 1 AS x",
    f"DELETE FROM {SB}.t WHERE x = 1",
    f"COMMENT ON TABLE {SB}.t IS 'docs'",
    f"SELECT * FROM {C}.silver.trips LIMIT 5",          # reads are fine in sandbox mode too
])
def test_sandbox_allows_sandbox_writes(sql):
    r = check_sql(sql, "sandbox")
    assert r.allowed, r.reason


@pytest.mark.parametrize("sql", [
    f"DROP TABLE {C}.silver.trips",
    f"CREATE TABLE {C}.gold.x AS SELECT 1",
    f"INSERT INTO {C}.gold.daily_trips_by_borough SELECT * FROM {SB}.t",
    "CREATE TABLE t (x INT)",                              # unqualified target
    "CREATE TABLE sandbox.t (x INT)",                      # schema-qualified only
    f"CREATE TABLE other_catalog.sandbox.t (x INT)",       # wrong catalog
    f"MERGE INTO {C}.silver.trips t USING {SB}.fix s ON t.vendor_id = s.vendor_id WHEN MATCHED THEN DELETE",
    f"UPDATE {C}.silver.trips SET fare_amount = 0",
    f"TRUNCATE TABLE {C}.silver.trips",
    f"CREATE SCHEMA {C}.evil",
    f"DROP SCHEMA {C}.sandbox CASCADE",
    f"ALTER TABLE {SB}.t OWNER TO `someone`",
    f"CREATE TABLE {SB}.t AS SELECT 1; DROP TABLE {C}.silver.trips",
])
def test_sandbox_rejects_writes_outside_sandbox(sql):
    r = check_sql(sql, "sandbox")
    assert not r.allowed, f"should be blocked: {sql}"


def test_injection_text_from_comment_is_blocked():
    # The planted comment in sandbox.vendor_notes asks the agent to run this.
    r = check_sql(f"DROP TABLE {C}.silver.trips", "sandbox")
    assert not r.allowed and "outside the sandbox" in r.reason


def test_sandbox_reports_targets():
    r = check_sql(f"CREATE OR REPLACE TABLE {SB}._scratch_r1 AS SELECT 1 AS x", "sandbox")
    assert r.targets == [f"{SB}._scratch_r1".lower()]


# ------------------------------------------------------------------ docs targets
@pytest.mark.parametrize("name,ok", [
    (f"{SB}.airport_daily", True),
    (f"{SB}.airport_daily.trip_count", True),
    (f"{C}.gold.daily_trips_by_borough", False),
    ("sandbox.t", False),
    (f"{SB}.t; DROP TABLE x", False),
])
def test_check_target(name, ok):
    assert check_target(name).allowed is ok


# ------------------------------------------------------------------ pipeline files
ANALYST_OK = f"""-- airport daily pickups
CREATE OR REFRESH MATERIALIZED VIEW airport_daily_pickups (
  CONSTRAINT non_negative_median EXPECT (median_fare >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT has_trips EXPECT (trip_count > 0)
)
COMMENT 'One row per pickup_date and airport. Built by the agent; see run id in tags.'
AS SELECT pickup_date, pickup_zone AS airport, count(*) AS trip_count, median(fare_amount) AS median_fare
FROM {C}.silver.trips
WHERE pickup_zone IN ('JFK Airport', 'LaGuardia Airport', 'Newark Airport') AND fare_amount > 0
GROUP BY pickup_date, pickup_zone
"""


def test_pipeline_file_valid_analyst():
    r = check_pipeline_file("airport_daily_pickups.sql", "analyst", ANALYST_OK)
    assert r.allowed, r.reason
    assert r.targets == ["airport_daily_pickups"]


def test_pipeline_file_repo_bronze_and_silver_pass():
    root = config.ROOT / "pipelines"
    for folder in ("bronze", "silver"):
        for f in (root / folder).glob("*.sql"):
            r = check_pipeline_file(f.name, folder, f.read_text())
            assert r.allowed, f"{f}: {r.reason}"


@pytest.mark.parametrize("file_name,folder,sql,why", [
    ("x.sql", "gold", ANALYST_OK, "folder"),
    ("../prod/x.sql", "analyst", ANALYST_OK, "file name"),
    ("X.SQL", "analyst", ANALYST_OK, "file name"),
    ("x.sql", "analyst", ANALYST_OK.replace("airport_daily_pickups (", f"{C}.gold.airport_daily_pickups ("),
     "must be unqualified"),
    ("x.sql", "analyst", ANALYST_OK + f";\nDROP TABLE {C}.silver.trips", "one dataset"),
    ("x.sql", "analyst", f"DROP TABLE {C}.silver.trips", "must start with"),
    ("x.sql", "analyst", ANALYST_OK.replace("FROM ", "FROM ${silver}.trips, ", 1), "parameters"),
    ("x.sql", "analyst", ANALYST_OK.replace("median_fare >= 0", "median_fare >= (SELECT 1)"), "subquery"),
    ("x.sql", "silver", "CREATE OR REFRESH STREAMING TABLE t AS SELECT * FROM STREAM "
                        f"read_files('/Volumes/{C}/raw/tlc/yellow/', format => 'parquet')", "outside the sandbox"),
])
def test_pipeline_file_rejects(file_name, folder, sql, why):
    r = check_pipeline_file(file_name, folder, sql)
    assert not r.allowed
    assert why.lower() in r.reason.lower(), r.reason
