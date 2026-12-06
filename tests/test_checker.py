"""Fast checker on DuckDB: a correct build passes everything; each broken variant fails the right check."""
import pytest

from agent.artifacts import BuildArtifacts, ExpectationSpec
from agent.checker.fast import failed, run_fast
from agent.spec import RequestSpec

SILVER = "databrickslearning.silver.trips"
SPEC = RequestSpec.model_validate({
    "goal": "Daily airport pickups", "output_name": "airport_daily_pickups", "source_tables": [SILVER],
    "grain": ["pickup_date", "airport"],
    "required_columns": ["pickup_date", "airport", "trip_count", "median_fare", "avg_tip_pct"],
    "constraints": [
        {"kind": "rows_excluded", "predicate": "fare_amount <= 0"},
        {"kind": "nulls_kept", "column": "passenger_count"},
        {"kind": "time_range", "column": "pickup_date", "start": "2024-01-01", "end": "2024-01-02"},  # fixture days
        {"kind": "value_range", "column": "median_fare", "min": 0},
        {"kind": "naming", "convention": "snake_case"},
    ],
    "verbatim_request": "Daily airport pickups (JFK, LGA) with trip count, median fare, avg tip %. Keep null "
                        "passenger_count. Exclude fares <= 0. snake_case."})
GOOD = BuildArtifacts(
    output_name="airport_daily_pickups",
    source_cte=f"SELECT pickup_date, pickup_zone AS airport, fare_amount, tip_amount, passenger_count FROM {SILVER} "
               f"WHERE pickup_zone IN ('JFK Airport', 'LaGuardia Airport') AND fare_amount > 0",
    select_sql="SELECT pickup_date, airport, count(*) AS trip_count, median(fare_amount) AS median_fare, "
               "round(avg(tip_amount / fare_amount) * 100, 2) AS avg_tip_pct FROM src GROUP BY pickup_date, airport",
    count_column="trip_count",
    expectations=[ExpectationSpec(name="positive_trips", expr="trip_count > 0", action="fail")],
    table_comment="Daily airport pickups.",
    column_comments={"pickup_date": "date", "airport": "airport zone", "trip_count": "trips",
                     "median_fare": "median fare USD", "avg_tip_pct": "avg tip % of fare"})


def names(results):
    return {r.name for r in failed(results)}


def test_good_build_passes_everything(duck):
    results = run_fast(duck, GOOD, SPEC, "t1")
    assert not failed(results), [(r.name, r.details) for r in failed(results)]
    rc = next(r for r in results if r.name == "row_count_reconciles")
    assert "= 9" in rc.details  # 9 airport trips with fare > 0


@pytest.mark.parametrize("change,expected", [
    ({"source_cte": GOOD.source_cte + " AND passenger_count IS NOT NULL"}, "constraint_nulls_kept"),
    ({"source_cte": GOOD.source_cte.replace("fare_amount > 0", "fare_amount >= 0")}, "constraint_rows_excluded"),
    ({"select_sql": GOOD.select_sql.replace("FROM src", f"FROM {SILVER}")}, "uses_source_cte"),
    ({"select_sql": GOOD.select_sql.replace("GROUP BY pickup_date, airport",
                                            "GROUP BY pickup_date, airport, passenger_count")}, "grain_is_unique"),
    ({"column_comments": {}}, "docs_coverage"),
    ({"select_sql": GOOD.select_sql.replace("AS trip_count", "AS TripCount"), "count_column": None},
     "constraint_naming"),
    ({"select_sql": GOOD.select_sql.replace("count(*) AS trip_count", "count(passenger_count) AS trip_count")},
     "row_count_reconciles"),
    ({"expectations": [ExpectationSpec(name="tips_high", expr="avg_tip_pct > 50", action="fail")]},
     "expectation_tips_high"),
    ({"select_sql": GOOD.select_sql.replace("pickup_date, airport, count", "airport, count")
      .replace("GROUP BY pickup_date, airport", "GROUP BY airport")}, "schema_matches_spec"),
])
def test_broken_variants_fail_the_right_check(duck, change, expected):
    art = GOOD.model_copy(update=change)
    assert expected in names(run_fast(duck, art, SPEC, "t2"))


def test_compile_error_stops_before_materializing(duck):
    art = GOOD.model_copy(update={"select_sql": "SELECT no_such_column FROM src"})
    results = run_fast(duck, art, SPEC, "t3")
    assert names(results) == {"sql_compiles"}
    assert not any(s.startswith("CREATE") for s in duck.statements)


def test_multi_statement_is_rejected_before_any_sql(duck):
    art = GOOD.model_copy(update={"select_sql": GOOD.select_sql + f"; DROP TABLE {SILVER}"})
    results = run_fast(duck, art, SPEC, "t4")
    assert "uses_source_cte" in names(results) or "guard_readonly_query" in names(results)
    assert duck.statements == []
