"""Phase 2 of the data-agnostic plan: choosing a dataset in the app (cookie lh_dataset), samples, runs, ops and
History following it. Offline."""
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import datasets, orchestrator
from agent.datasets import DatasetConfig

BAKE = {
    "id": "bakehouse", "title": "Bakehouse retail sales", "sources": ["samples.bakehouse"],
    "prefer": [{"table": "samples.bakehouse.sales_transactions", "about": "one row per sale"}],
    "gold_prefix": "bakehouse_",
    "examples": {
        "requests": [{"id": "daily_revenue", "label": "Daily revenue by shop",
                      "request": "Create a daily table of revenue by franchise for May 2024."}],
        "questions": [{"id": "busiest_shop", "label": "Busiest shop in May",
                       "question": "Which franchise had the most sales in May 2024, and how many?"}]},
}


@pytest.fixture
def two(monkeypatch):
    reg = dict(datasets._registry)
    reg["bakehouse"] = DatasetConfig.model_validate(BAKE)
    monkeypatch.setattr(datasets, "_registry", reg)
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    app_mod._tickets.clear()
    app_mod._cache.clear()
    return TestClient(app_mod.app)


def pick(c, dataset_id):
    r = c.post("/api/dataset", json={"id": dataset_id})
    assert r.status_code == 200, r.text
    return r


def test_the_header_picker_lists_every_dataset_and_switching_sets_the_cookie(two, _session_memory_offline):
    html = two.get("/").text
    assert 'id="datasetPick" class="input" data-current="nyc_taxi"' in html
    assert '<option value="bakehouse">Bakehouse retail sales</option>' in html
    r = pick(two, "bakehouse")
    assert r.json() == {"current": "bakehouse", "title": "Bakehouse retail sales"}
    assert "lh_dataset=bakehouse" in r.headers["set-cookie"] and "HttpOnly" in r.headers["set-cookie"]
    assert 'data-current="bakehouse"' in two.get("/").text
    assert [k for _, k, _, _ in _session_memory_offline] == ["dataset_selected"]
    assert two.post("/api/dataset", json={"id": "nope"}).status_code == 404


def test_samples_and_the_welcome_follow_the_dataset(two):
    build = two.get("/build").text
    assert "airport pickups (JFK, LGA, EWR)" in build                      # taxi by default, as before
    assert "<span>NYC TLC yellow-taxi lakehouse on Azure Databricks.</span>" in build   # the footer, unchanged
    pick(two, "bakehouse")
    build, explore, home = two.get("/build").text, two.get("/explore").text, two.get("/").text
    assert "Create a daily table of revenue by franchise for May 2024." in build and "airport" not in build
    assert "<span>Bakehouse retail sales lakehouse on Azure Databricks.</span>" in build and "yellow-taxi lake" not in build
    assert "Which franchise had the most sales in May 2024" in explore
    assert "You are working on <strong>Bakehouse retail sales</strong>" in home
    assert "keep the sample request (daily revenue by shop)" in home
    assert "Run an ops drill" not in home                                  # no ops contract, no ops task


def test_runs_take_the_dataset_from_the_cookie(two, monkeypatch):
    seen = []

    async def propose_spec(text, session_id=None, dataset_id=None):
        seen.append(dataset_id)
        return SimpleNamespace(run_id="build_1209_120000_abcdef", spec=SimpleNamespace(
            model_dump=lambda mode=None: {"output_name": "t"})), []
    monkeypatch.setattr(orchestrator, "propose_spec", propose_spec)
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    monkeypatch.setattr(app_mod, "_free_name", lambda name: (name, None))
    two.post("/api/spec", json={"request": "daily revenue"})
    pick(two, "bakehouse")
    two.post("/api/spec", json={"request": "daily revenue"})
    assert seen == ["nyc_taxi", "bakehouse"]


def test_ops_is_refused_for_a_dataset_without_a_contract(two, monkeypatch):
    from agent import faults
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    monkeypatch.setattr(faults, "inject", lambda *a, **k: pytest.fail("must not plant"))
    pick(two, "bakehouse")
    r = two.post("/api/ops/inject", json={"fault_type": "null_spike"})
    assert r.status_code == 409 and "no ops data contract" in r.json()["detail"]
    assert two.post("/api/ops/reset", json={}).status_code == 409
    t = two.post("/api/stream-ticket", json={"purpose": "ops"}).json()["ticket"]
    assert two.get(f"/api/ops/run?ticket={t}").status_code == 409
    page = two.get("/ops").text
    assert "has no ops data contract yet" in page and "initOps()" not in page
    assert datasets.supports_ops("nyc_taxi") and not datasets.supports_ops("bakehouse")


def test_the_data_page_and_api_describe_each_dataset(two):
    page = two.get("/datasets").text
    assert 'aria-current="page">Data</a>' in page and "Bakehouse retail sales" in page
    assert 'data-use="bakehouse"' in page and "In use" in page
    assert "databrickslearning.gold.bakehouse_&lt;name&gt;" in page or f"{config.CATALOG}.gold.bakehouse_" in page
    api = two.get("/api/datasets").json()
    assert api["current"] == "nyc_taxi"
    assert {d["id"]: d["ops"] for d in api["datasets"]} == {"nyc_taxi": True, "bakehouse": False}


def test_history_filters_by_dataset_and_old_runs_count_as_the_default(monkeypatch):
    calls = []
    monkeypatch.setattr(orchestrator, "client", lambda *a: SimpleNamespace(
        sql=lambda st, params=None, **k: calls.append((st, params)) or SimpleNamespace(
            rows=[["explore_1", "explore", "answered", "ts", '{"request": "q"}']])))
    out = orchestrator.history(10, dataset="nyc_taxi")
    st, params = calls[0]
    assert "coalesce(nullif(get_json_object(payload, '$.dataset'), ''), :default_dataset) = :dataset" in st
    assert params["dataset"] == "nyc_taxi" and params["default_dataset"] == "nyc_taxi"
    assert out[0]["dataset"] == "nyc_taxi"                                 # a run from before datasets existed
