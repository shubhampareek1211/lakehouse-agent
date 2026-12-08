"""Review item 8: public history/replay must not wake the warehouse on every request."""
from fastapi.testclient import TestClient

import app as app_mod
import mcp_server.databricks_client as dbc


def test_history_is_served_from_cache_until_the_app_writes(monkeypatch):
    import agent.orchestrator as orch
    calls = []
    monkeypatch.setattr(orch, "history", lambda limit, *filters: calls.append(limit) or [{"run_id": "x"}])
    app_mod._cache.clear()
    c = TestClient(app_mod.app)
    for _ in range(5):
        assert c.get("/api/runs").json() == [{"run_id": "x"}]
    assert len(calls) == 1                      # five viewers, one query
    monkeypatch.setattr(dbc, "_write_generation", dbc._write_generation + 1)   # the app wrote something
    c.get("/api/runs")
    assert len(calls) == 2


def test_malformed_run_ids_never_reach_the_warehouse(monkeypatch):
    monkeypatch.setattr(dbc, "client", lambda *a, **k: (_ for _ in ()).throw(AssertionError("queried")))
    app_mod._cache.clear()
    c = TestClient(app_mod.app)
    for rid in ["random", "build_1", "x" * 300, "build_1205_173551_188DA8"]:
        assert c.get(f"/api/runs/{rid}").status_code == 404


def test_write_statements_bump_the_generation():
    class Fake(dbc.DatabricksClient):
        def __init__(self):
            pass
    before = dbc.write_generation()
    try:
        Fake().sql("INSERT INTO x VALUES (1)")
    except Exception:
        pass                                     # no real client: only the counter matters
    assert dbc.write_generation() == before + 1
    try:
        Fake().sql("  select 1")
    except Exception:
        pass
    assert dbc.write_generation() == before + 1
