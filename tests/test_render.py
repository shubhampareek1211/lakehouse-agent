"""Renderer: golden output, and every rendered dev file passes the pipeline-file guard."""
from agent.guards import check_pipeline_file
from agent.render import file_name, render
from tests.test_checker import GOOD


def test_render_dev_file_passes_guard():
    text = render(GOOD, "run123", "Daily airport pickups.\nKeep nulls.")
    r = check_pipeline_file(file_name(GOOD), "analyst", text)
    assert r.allowed, r.reason
    assert r.targets == ["airport_daily_pickups"]


def test_render_golden_shape():
    text = render(GOOD, "run123", "Daily airport pickups.\nKeep nulls.")
    assert text.splitlines()[1] == "-- Request: Daily airport pickups. Keep nulls."
    assert "CREATE OR REFRESH MATERIALIZED VIEW airport_daily_pickups (" in text
    assert "  trip_count COMMENT 'trips'," in text
    assert "  CONSTRAINT positive_trips EXPECT (trip_count > 0) ON VIOLATION FAIL UPDATE" in text
    assert "AS WITH src AS (" in text and text.rstrip().endswith("GROUP BY pickup_date, airport")


def test_render_prod_is_schema_qualified_and_quotes_escaped():
    art = GOOD.model_copy(update={"table_comment": "Analyst's table"})
    text = render(art, "r", "x", target_schema="gold")
    assert "MATERIALIZED VIEW gold.airport_daily_pickups" in text
    assert "COMMENT 'Analyst\\'s table'" in text
    # the agent's own guard refuses a prod-qualified file: only promote.py writes those
    assert not check_pipeline_file(file_name(art), "analyst", text).allowed
