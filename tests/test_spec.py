"""RequestSpec parsing and validation, offline."""
import pytest
from pydantic import ValidationError

from agent.spec import RequestSpec, predicate_columns, validate_spec

AIRPORT = {
    "goal": "Daily airport pickups with trip count, median fare and average tip percentage",
    "output_name": "airport_daily_pickups",
    "source_tables": ["databrickslearning.silver.trips"],
    "grain": ["pickup_date", "airport"],
    "required_columns": ["pickup_date", "airport", "trip_count", "median_fare", "avg_tip_pct"],
    "constraints": [
        {"kind": "rows_excluded", "predicate": "fare_amount <= 0"},
        {"kind": "nulls_kept", "column": "passenger_count"},
        {"kind": "time_range", "column": "pickup_date", "start": "2024-01-01", "end": "2024-06-30"},
        {"kind": "grain_unique", "columns": ["pickup_date", "airport"]},
        {"kind": "naming", "convention": "snake_case"},
    ],
    "verbatim_request": "Create a daily table of airport pickups ...",
}
KNOWN = {"fare_amount", "passenger_count", "pickup_date", "airport", "pickup_zone", "tip_amount"}


def test_round_trip_discriminated_union():
    spec = RequestSpec.model_validate(AIRPORT)
    assert [c.kind for c in spec.constraints] == ["rows_excluded", "nulls_kept", "time_range", "grain_unique",
                                                  "naming"]
    assert RequestSpec.model_validate_json(spec.model_dump_json()) == spec


def test_valid_spec_has_no_problems():
    assert validate_spec(RequestSpec.model_validate(AIRPORT), KNOWN) == []


def test_unknown_constraint_kind_rejected():
    bad = {**AIRPORT, "constraints": [{"kind": "write_check_sql", "sql": "SELECT 1"}]}
    with pytest.raises(ValidationError):
        RequestSpec.model_validate(bad)


def test_output_name_must_be_snake_case():
    with pytest.raises(ValidationError):
        RequestSpec.model_validate({**AIRPORT, "output_name": "AirportDaily"})


@pytest.mark.parametrize("pred,cols", [
    ("fare_amount <= 0", {"fare_amount"}),
    ("passenger_count IS NULL", {"passenger_count"}),
    ("pickup_zone IN ('JFK Airport', 'LaGuardia Airport') AND fare_amount > 0", {"pickup_zone", "fare_amount"}),
    ("trip_distance BETWEEN 0 AND 100", {"trip_distance"}),
])
def test_predicate_columns(pred, cols):
    assert predicate_columns(pred) == cols


@pytest.mark.parametrize("pred", ["fare_amount", "SELECT 1", "fare_amount > (SELECT max(x) FROM t)", "((("])
def test_bad_predicates(pred):
    with pytest.raises(ValueError):
        predicate_columns(pred)


def test_validate_reports_unknown_columns_and_bad_ranges():
    bad = {**AIRPORT, "constraints": [
        {"kind": "rows_excluded", "predicate": "fare_amt <= 0"},
        {"kind": "time_range", "column": "pickup_date", "start": "2024-06-30", "end": "2024-01-01"},
        {"kind": "value_range", "column": "fare_amount"},
    ]}
    problems = validate_spec(RequestSpec.model_validate(bad), KNOWN)
    text = " | ".join(p.problem for p in problems)
    assert "fare_amt" in text and "start is after end" in text and "needs min or max" in text


def test_constraints_keyed_by_kind_are_normalized():
    """M4: Gemini replied {"time_range": {...}} / {"rows_excluded": "..."}; the repair turn repeated it."""
    from agent.spec import RequestSpec
    spec = RequestSpec.model_validate({
        "goal": "g", "output_name": "t", "grain": ["d"], "required_columns": ["d"], "verbatim_request": "r",
        "constraints": [{"time_range": {"column": "d", "start": "2024-01-01", "end": "2024-06-30"}},
                        {"rows_excluded": "trip_minutes <= 0"}, {"grain_unique": "d"}, {"nulls_kept": "zone"},
                        {"kind": "naming"}]})
    kinds = [c.kind for c in spec.constraints]
    assert kinds == ["time_range", "rows_excluded", "grain_unique", "nulls_kept", "naming"]
    assert spec.constraints[1].predicate == "trip_minutes <= 0" and spec.constraints[2].columns == ["d"]


def test_unknown_wrapped_constraint_still_fails():
    import pytest
    from pydantic import ValidationError
    from agent.spec import RequestSpec
    with pytest.raises(ValidationError):
        RequestSpec.model_validate({"goal": "g", "output_name": "t", "grain": [], "required_columns": [],
                                    "verbatim_request": "r", "constraints": [{"made_up": "x"}]})


def test_constraint_kind_under_another_key_is_normalized():
    from agent.spec import RequestSpec
    spec = RequestSpec.model_validate({
        "goal": "g", "output_name": "t", "grain": ["d"], "required_columns": ["d"], "verbatim_request": "r",
        "constraints": [{"type": "time_range", "column": "d", "start": "2024-01-01", "end": "2024-06-30"},
                        {"name": "rows_excluded", "predicate": "x < 0"}]})
    assert [c.kind for c in spec.constraints] == ["time_range", "rows_excluded"]
    assert spec.constraints[1].predicate == "x < 0"


def test_constraints_given_as_a_mapping_by_kind_are_normalized():
    """13 repair turns (Dec 5-7): the model returned constraints as {kind: body} instead of a list."""
    from agent.spec import RequestSpec
    spec = RequestSpec.model_validate({
        "goal": "g", "output_name": "t", "grain": ["d", "b"], "required_columns": ["d"], "verbatim_request": "r",
        "constraints": {"time_range": {"column": "d", "start": "2024-01-01", "end": "2024-06-30"},
                        "rows_excluded": ["trip_minutes <= 0", "trip_minutes > 300"],
                        "rows_kept": "b IN ('Unknown', 'N/A')",
                        "grain_unique": ["d", "b"],
                        "naming": {"convention": "snake_case"}}})
    got = [(c.kind, getattr(c, "predicate", None) or getattr(c, "columns", None) or getattr(c, "column", None))
           for c in spec.constraints]
    assert got == [("time_range", "d"), ("rows_excluded", "trip_minutes <= 0"), ("rows_excluded", "trip_minutes > 300"),
                   ("rows_kept", "b IN ('Unknown', 'N/A')"), ("grain_unique", ["d", "b"]), ("naming", None)]


def test_a_mapping_with_an_unknown_kind_still_fails():
    import pytest
    from pydantic import ValidationError
    from agent.spec import RequestSpec
    with pytest.raises(ValidationError):
        RequestSpec.model_validate({"output_name": "t", "grain": [], "required_columns": [],
                                    "constraints": {"made_up": "x"}})
