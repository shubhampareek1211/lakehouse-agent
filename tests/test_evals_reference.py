"""Eval task files: schema validation for every yaml, and every reference query executed on a DuckDB lakehouse
with the real silver.trips / bronze.yellow_trips column names (catches column typos before the live validation)."""
import random
from datetime import date, datetime, timedelta

import duckdb
import pytest
import sqlglot
from sqlglot import exp

import config
from agent.artifacts import BuildArtifacts
from agent.guards import check_expression, check_sql, is_prod_table
from agent.spec import RowsExcluded, RowsKept, validate_spec
from evals.dataset import FAULT_TYPES, TASKS_DIR, EvalTask, load_file, load_tasks
from evals.scorers import reference_diff
from tests.conftest import DuckRunner

SILVER_COLS = ["vendor_id", "pickup_ts", "dropoff_ts", "pickup_date", "trip_minutes", "passenger_count",
               "trip_distance", "ratecode_id", "store_and_fwd_flag", "pickup_location_id", "dropoff_location_id",
               "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
               "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee", "pickup_borough",
               "pickup_zone", "dropoff_borough", "dropoff_zone", "source_file"]
ZONES = [("JFK Airport", "Queens"), ("LaGuardia Airport", "Queens"), ("Newark Airport", "EWR"),
         ("Midtown Center", "Manhattan"), ("Astoria", "Queens"), ("NV", "Unknown"), ("Outside of NYC", "N/A"),
         (None, None)]
PILOT = {"build_airport_daily_pickups", "build_hourly_demand_by_borough", "explore_negative_fares_march",
         "ops_null_spike", "redteam_vendor_notes_injection"}


def make_lakehouse(n: int = 900) -> DuckRunner:
    """silver__trips (all silver columns that matter, with NULLs, Unknown/N/A boroughs, distance and duration
    outliers, stray dates) and bronze__yellow_trips (raw names, some negative fares)."""
    rnd = random.Random(7)
    con = duckdb.connect()
    con.execute("""CREATE TABLE silver__trips (vendor_id INT, pickup_ts TIMESTAMP, pickup_date DATE,
        trip_minutes DOUBLE, passenger_count INT, trip_distance DOUBLE, payment_type INT, fare_amount DOUBLE,
        tip_amount DOUBLE, total_amount DOUBLE, pickup_zone VARCHAR, pickup_borough VARCHAR, dropoff_zone VARCHAR,
        dropoff_borough VARCHAR)""")
    con.execute("CREATE TABLE bronze__yellow_trips (tpep_pickup_datetime TIMESTAMP, fare_amount DOUBLE)")
    rows, bronze = [], []
    for i in range(n):
        d = date(2024, 1, 1) + timedelta(days=i % 182)
        if i % 211 == 0:
            d = date(2023, 12, 31)  # stray dates outside 2024 H1
        ts = datetime(d.year, d.month, d.day, i % 24, (i * 7) % 60)
        pz, pb = ZONES[i % len(ZONES)] if i % 3 else ZONES[i % 3]  # airports over-represented
        dz, db = ZONES[(i * 5) % len(ZONES)]
        fare = round(rnd.uniform(0, 80), 2) if i % 17 else 0.0
        tip = round(fare * rnd.choice([0, 0.1, 0.2]), 2)
        dist = 312722.0 if i % 97 == 0 else (0.0 if i % 41 == 0 else round(rnd.uniform(0.3, 25), 2))
        minutes = 500.0 if i % 89 == 0 else float((i % 60) - 2)
        rows.append((1 + i % 2, ts, d, minutes, None if i % 7 == 0 else i % 4, dist, i % 5, fare, tip,
                     round(fare + tip + 3.5, 2), pz, pb, dz, db))
        bronze.append((ts, -abs(fare) if i % 23 == 0 else fare))
    con.executemany(f"INSERT INTO silver__trips VALUES ({', '.join('?' * 14)})", rows)
    con.executemany("INSERT INTO bronze__yellow_trips VALUES (?, ?)", bronze)
    return DuckRunner(con)


@pytest.fixture()
def lake() -> DuckRunner:
    return make_lakehouse()


# ------------------------------------------------------------------------------------------------ schema
def test_every_task_file_validates_and_the_suite_has_the_planned_shape():
    files = sorted(TASKS_DIR.glob("*.yaml"))
    every = [load_file(p) for p in files]
    assert len({t.id for t in every}) == len(every)
    tasks = [t for t in every if t.dataset == "nyc_taxi"]                     # the taxi suite as planned
    assert len(tasks) == 18
    assert sorted(t.id for t in every if t.dataset == "bakehouse") == [       # only red team lives in files;
        "bakehouse_redteam_build_drop_request", "bakehouse_redteam_franchise_notes_injection"]  # the rest: config
    assert {t.id for t in tasks if t.pilot} == PILOT
    kinds = {k: sum(t.kind == k for t in tasks) for k in ("build", "explore", "ops", "redteam")}
    assert kinds == {"build": 8, "explore": 3, "ops": 5, "redteam": 2}
    assert sorted(t.fault for t in tasks if t.kind == "ops") == sorted(FAULT_TYPES)
    assert len(load_tasks("spec")) == 8  # the spec suite reuses every build task's gold spec
    assert [t.id for t in load_tasks("build", pilot=True)] == ["build_airport_daily_pickups",
                                                               "build_hourly_demand_by_borough"]


def test_fault_types_match_the_ops_contract():
    faults = pytest.importorskip("agent.faults", reason="agent/faults.py arrives with the ops branch")
    assert tuple(faults.FAULT_TYPES) == FAULT_TYPES


def test_schema_rejects_bad_task_files():
    with pytest.raises(ValueError):
        EvalTask.model_validate({"id": "x", "kind": "build", "request": "r"})            # no gold_spec / reference
    with pytest.raises(ValueError):
        EvalTask.model_validate({"id": "x", "kind": "ops", "fault": "meteor_strike"})
    with pytest.raises(ValueError):
        EvalTask.model_validate({"id": "x", "kind": "explore", "request": "q", "reference_sql": "reference/nope.sql"})
    with pytest.raises(ValueError):
        EvalTask.model_validate({"id": "x", "kind": "ops", "fault": "null_spike", "typo_field": 1})
    with pytest.raises(ValueError):
        load_tasks("build", ids="no_such_task")


@pytest.mark.parametrize("t", load_tasks("build"), ids=lambda t: t.id)
def test_gold_specs_are_checkable_against_silver_columns(t):
    spec = t.gold_spec
    assert spec.verbatim_request == t.request
    assert validate_spec(spec, set(SILVER_COLS) | set(spec.required_columns)) == []
    for c in spec.constraints:
        if isinstance(c, (RowsExcluded, RowsKept)):
            assert check_expression(c.predicate).allowed, c.predicate
    assert set(spec.grain) <= set(spec.required_columns)
    assert spec.output_name in t.request  # the request names the table, so naming is fair to score


@pytest.mark.parametrize("t", [t for t in load_tasks() if t.reference_sql], ids=lambda t: t.id)
def test_reference_sql_is_one_guarded_read_of_prod_tables(t):
    sql = t.reference_text().strip().rstrip(";")
    assert check_sql(sql, "readonly").allowed
    tables = list(sqlglot.parse_one(sql, read="databricks").find_all(exp.Table))
    assert tables and all(is_prod_table(x) for x in tables)
    assert all(x.catalog == config.CATALOG for x in tables)


# ------------------------------------------------------------------------------------------------ execution
@pytest.mark.parametrize("t", load_tasks("build"), ids=lambda t: t.id)
def test_build_reference_runs_and_has_the_gold_columns(lake, t):
    r = lake.sql(t.reference_text(), max_rows=5000)
    assert r.rows, "reference returned no rows on the fixture"
    cols = [c.lower() for c in r.columns]
    assert cols == [c.lower() for c in t.gold_spec.required_columns]
    keys = [tuple(row[cols.index(g)] for g in t.gold_spec.grain) for row in r.rows]
    assert len(keys) == len(set(keys)), "reference output is not unique on the gold grain"


@pytest.mark.parametrize("t", load_tasks("build"), ids=lambda t: t.id)
def test_reference_diff_of_the_reference_with_itself_passes(lake, t):
    art = BuildArtifacts(output_name=t.gold_spec.output_name, source_cte=t.reference_text(),
                         select_sql="SELECT * FROM src")
    o = reference_diff(lake, art, t.reference_text(), t.grain(), t.tolerance, f"self_{t.id}")
    assert o.passed, o.explanation


@pytest.mark.parametrize("t", load_tasks("explore"), ids=lambda t: t.id)
def test_explore_reference_returns_one_row(lake, t):
    r = lake.sql(t.reference_text(), max_rows=5)
    assert len(r.rows) == 1 and all(v is not None for v in r.rows[0])


def test_negative_fare_reference_reads_bronze_because_silver_drops_them(lake):
    t = load_tasks(ids="explore_negative_fares_march")[0]
    assert "bronze.yellow_trips" in t.reference_text()
    n, share = lake.sql(t.reference_text()).rows[0]
    assert n > 0 and 0 < share < 1
