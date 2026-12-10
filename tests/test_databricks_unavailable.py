"""When Databricks can't be reached (the 12/10 outage: the Azure plan lapsed and the warehouse refused every
statement), the endpoints that read agent_ops answer 503 with one plain message instead of an unhandled 500.
/health stays free; /health?deep=1 reports whether the warehouse answers."""
from types import SimpleNamespace

import pytest
import requests
from databricks.sdk.errors.platform import BadRequest
from fastapi.testclient import TestClient

import app as app_mod
import mcp_server.databricks_client as dbc

RUN = "build_1210_231734_e48e26"


def _warehouse_down(*a, **k):
    raise BadRequest("The request could not be processed by the warehouse.")


@pytest.fixture
def c(monkeypatch):
    app_mod._cache.clear()
    app_mod._deep_health.clear()
    monkeypatch.setattr(app_mod.config, "KILL_SWITCH", False)
    return TestClient(app_mod.app)


def _is_down(r):
    return r.status_code == 503 and r.json()["detail"] == app_mod.DATABRICKS_DOWN


# ------------------------------------------------------------------------------------------- read endpoints
def test_history_answers_503_and_the_failure_is_not_cached(monkeypatch, c):
    import agent.orchestrator as orch
    monkeypatch.setattr(orch, "history", _warehouse_down)
    assert _is_down(c.get("/api/runs"))
    assert _is_down(c.get("/api/runs?mode=build&q=vendor"))
    monkeypatch.setattr(orch, "history", lambda *a, **k: [{"run_id": "x"}])   # the warehouse is back
    assert c.get("/api/runs").json() == [{"run_id": "x"}]


def test_home_answers_503(monkeypatch, c):
    import agent.orchestrator as orch
    monkeypatch.setattr(orch, "history", _warehouse_down)
    assert _is_down(c.get("/api/home"))


def test_run_record_answers_503(monkeypatch, c):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=_warehouse_down))
    assert _is_down(c.get(f"/api/runs/{RUN}"))


@pytest.mark.parametrize("err", [dbc.SqlError("statement timed out after 300s"),
                                 requests.exceptions.ConnectionError("Max retries exceeded"),
                                 TimeoutError("timed out")])
def test_failed_statements_and_network_errors_also_answer_503(monkeypatch, c, err):
    def raise_err(*a, **k):
        raise err
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=raise_err))
    assert _is_down(c.get(f"/api/runs/{RUN}"))


def test_live_actions_answer_503_when_the_budget_cant_be_read(monkeypatch, c):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(scalar=_warehouse_down))
    assert _is_down(c.post("/api/stream-ticket", json={"purpose": "explore"}))


def test_4xx_answers_are_unchanged(monkeypatch, c):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: (_ for _ in ()).throw(AssertionError("queried")))
    assert c.get("/api/runs?before=yesterday").status_code == 400
    assert c.get("/api/runs/not_a_run").status_code == 404
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=lambda *a, **k: SimpleNamespace(rows=[])))
    assert c.get(f"/api/runs/{RUN}").status_code == 404           # a missing run is still 404, not 503


def test_programming_errors_are_not_disguised_as_databricks_down(monkeypatch, c):
    import agent.orchestrator as orch

    def bug(*a, **k):
        raise TypeError("a bug, not an outage")
    monkeypatch.setattr(orch, "history", bug)
    with pytest.raises(TypeError):
        c.get("/api/runs")


def test_the_warning_names_the_endpoint_and_drops_hosts(monkeypatch, c, caplog):
    def down(*a, **k):
        raise requests.exceptions.ConnectionError(
            "HTTPSConnectionPool(host='dbc-123.cloud.databricks.com', port=443): Max retries exceeded with url: "
            "https://dbc-123.cloud.databricks.com/api/2.0/sql/statements")
    import agent.orchestrator as orch
    monkeypatch.setattr(orch, "history", down)
    with caplog.at_level("WARNING", logger="lakehouse"):
        assert _is_down(c.get("/api/runs"))
    lines = [r.getMessage() for r in caplog.records if "Databricks unavailable" in r.getMessage()]
    assert len(lines) == 1 and lines[0].startswith("history:") and "dbc-123" not in lines[0]


# ------------------------------------------------------------------------------------------- health
def test_plain_health_never_touches_databricks(monkeypatch, c):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: (_ for _ in ()).throw(AssertionError("queried")))
    r = c.get("/health")
    assert r.status_code == 200 and r.json() == {"ok": True}


def test_deep_health_ok_and_cached(monkeypatch, c):
    calls = []
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(
        sql=lambda st, *a, **k: calls.append((st, k.get("timeout_s"))) or SimpleNamespace(rows=[["1"]])))
    for _ in range(3):
        r = c.get("/health?deep=1")
        assert r.status_code == 200 and r.json() == {"status": "ok", "databricks": "ok"}
    assert calls == [("SELECT 1", app_mod.DEEP_HEALTH_TIMEOUT_S)]            # three probes, one statement


def test_deep_health_degraded_cached_and_without_hosts(monkeypatch, c):
    calls = []

    def down(*a, **k):
        calls.append(1)
        raise requests.exceptions.ConnectionError("HTTPSConnectionPool(host='dbc-123.cloud.databricks.com', port=443)")
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=down))
    for _ in range(2):
        r = c.get("/health?deep=1")
        assert r.status_code == 503
        body = r.json()
        assert body["status"] == "degraded" and body["databricks"] == "unavailable"
        assert body["detail"].startswith("ConnectionError:") and "dbc-123" not in body["detail"]
    assert len(calls) == 1                                                  # a dead warehouse isn't hammered


def test_deep_health_reports_the_warehouse_refusal(monkeypatch, c):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=_warehouse_down))
    r = c.get("/health?deep=1")
    assert r.status_code == 503 and "could not be processed by the warehouse" in r.json()["detail"]


def test_deep_health_cache_expires(monkeypatch, c):
    ok = SimpleNamespace(sql=lambda *a, **k: SimpleNamespace(rows=[["1"]]))
    monkeypatch.setattr(dbc, "client", lambda *a, **k: SimpleNamespace(sql=_warehouse_down))
    assert c.get("/health?deep=1").status_code == 503
    monkeypatch.setattr(dbc, "client", lambda *a, **k: ok)
    assert c.get("/health?deep=1").status_code == 503                      # still cached
    t0, value = app_mod._deep_health["probe"]
    app_mod._deep_health["probe"] = (t0 - app_mod.DEEP_HEALTH_TTL_S - 1, value)
    assert c.get("/health?deep=1").status_code == 200                      # the next probe sees it's back
