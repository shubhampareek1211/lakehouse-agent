"""Ops routes in app.py: inject/reset/decisions without passcodes (daily budget + kill switch), the one-time "ops"
stream ticket, status, the page, and what each action leaves in the session's memory."""
import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import faults, promote

RID = "ops_1206_190248_04802d"
SID = "s_" + "a" * 22
REAL_CHECK_LIVE = app_mod._check_live


@pytest.fixture
def c(monkeypatch):
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    app_mod._tickets.clear()
    app_mod._cache.clear()
    app_mod._dev_status.clear()
    client = TestClient(app_mod.app)
    client.cookies.set("lh_session", SID)
    return client


def test_inject_and_reset_need_no_passcode_and_are_remembered(c, monkeypatch, _session_memory_offline):
    calls = []
    monkeypatch.setattr(faults, "inject", lambda t, seed=0, dataset_id=None: calls.append(("inject", t, seed, dataset_id))
                        or {"fault_type": t, "file": "/Volumes/x/fault_1.parquet"})
    monkeypatch.setattr(faults, "reset", lambda dataset_id=None: calls.append(("reset", dataset_id)) or {"removed_files": ["a", "b"]})
    r = c.post("/api/ops/inject", json={"fault_type": "null_spike", "seed": 4})
    assert r.status_code == 200 and calls == [("inject", "null_spike", 4, "nyc_taxi")]
    assert c.post("/api/ops/inject", json={"fault_type": "rm_rf"}).status_code == 400
    assert c.post("/api/ops/reset", json={}).status_code == 200 and calls[-1] == ("reset", "nyc_taxi")
    assert [(k, p) for _, k, p, _ in _session_memory_offline] == [
        ("fault_injected", {"fault_type": "null_spike", "file": "fault_1.parquet"}), ("fault_reset", {"removed": 2})]


def test_inject_and_reset_count_toward_the_daily_budget(c, monkeypatch):
    def over():
        raise app_mod.HTTPException(429, "limit")
    monkeypatch.setattr(app_mod, "_check_live", over)
    monkeypatch.setattr(faults, "inject", lambda *a, **k: pytest.fail("must not plant over budget"))
    monkeypatch.setattr(faults, "reset", lambda *a, **k: pytest.fail("must not reset over budget"))
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike"}).status_code == 429
    assert c.post("/api/ops/reset", json={}).status_code == 429


def test_inject_is_off_with_the_kill_switch_and_busy_pipeline_is_409(c, monkeypatch):
    def busy(t, seed=0, dataset_id=None):
        raise faults.FaultError("the dev pipeline is busy")
    monkeypatch.setattr(faults, "inject", busy)
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike"}).status_code == 409
    import mcp_server.databricks_client as dbc
    from types import SimpleNamespace
    monkeypatch.setattr(app_mod, "_check_live", REAL_CHECK_LIVE)
    monkeypatch.setattr(dbc, "client", lambda *a: SimpleNamespace(scalar=lambda *a, **k: 0))
    monkeypatch.setattr(config, "KILL_SWITCH", True)
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike"}).status_code == 503


def test_status_lists_active_faults_and_the_dev_pipeline(c, monkeypatch):
    monkeypatch.setattr(faults, "active_faults", lambda ds="nyc_taxi": [{"fault_type": "null_spike", "file": "/x/fault_1.parquet"}])
    monkeypatch.setattr(app_mod, "_dev_pipeline_status", lambda which="dev": {"state": "IDLE", "updates": []})
    s = c.get("/api/ops/status").json()
    assert s["faults"][0]["fault_type"] == "null_spike" and s["dev"]["state"] == "IDLE"
    assert s["fault_types"] == list(faults.FAULT_TYPES)


def test_status_survives_a_warehouse_error(c, monkeypatch):
    def broken(ds="nyc_taxi"):
        raise RuntimeError("warehouse down")
    monkeypatch.setattr(faults, "active_faults", broken)
    monkeypatch.setattr(app_mod, "_dev_pipeline_status", lambda which="dev": {"error": "x"})
    s = c.get("/api/ops/status").json()
    assert s["faults"] == [] and "faults_error" in s


def test_ops_stream_needs_an_ops_ticket_once(c, monkeypatch):
    seen = []

    async def fake_run_ops(request, emit=None, use_critic=True, run_slow_tier=True, session_id=None, dataset_id=None):
        seen.append((request, use_critic, session_id))
        assert dataset_id == "nyc_taxi"
        await emit({"type": "run", "run_id": RID})
    import agent.orchestrator as orch
    monkeypatch.setattr(orch, "run_ops", fake_run_ops)
    assert c.get("/api/ops/run").status_code == 403                                   # no ticket
    t = c.post("/api/stream-ticket", json={"purpose": "explore"}).json()["ticket"]
    assert c.get(f"/api/ops/run?ticket={t}").status_code == 403                       # explore ticket
    t = c.post("/api/stream-ticket", json={"purpose": "ops"}).json()["ticket"]
    r = c.get(f"/api/ops/run?ticket={t}&critic=false&request=zones%20look%20odd")
    assert r.status_code == 200 and RID in r.text and seen == [("zones look odd", False, SID)]   # the run is ours
    assert c.get(f"/api/ops/run?ticket={t}").status_code == 403                       # single use


def test_ops_decisions_need_no_passcode_record_the_session_and_map_refusals(c, monkeypatch, _session_memory_offline):
    def refuse(*a, **k):
        raise promote.PromotionRefused("hash mismatch")
    approvers = []
    monkeypatch.setattr(promote, "approve_ops", refuse)
    monkeypatch.setattr(promote, "reject_ops", lambda run_id, approver, note="": approvers.append(approver)
                        or {"status": "rejected"})
    assert c.post(f"/api/ops/runs/{RID}/approve", json={"artifact_hash": "h"}).status_code == 409
    r = c.post(f"/api/ops/runs/{RID}/reject", json={"approver": "  Dana   K "})
    assert r.status_code == 200 and r.json()["status"] == "rejected"
    assert approvers == ["Dana K (session aaaaaaaa)"]          # the name plus a short session label, never the id
    assert [(k, rid) for _, k, _, rid in _session_memory_offline] == [("rejected", RID)]   # a refusal isn't recorded
    assert c.post("/api/ops/runs/not-a-run/approve", json={}).status_code == 404


def test_ops_page_offers_every_fault_type(c):
    html = c.get("/ops").text
    assert all(f'value="{f}"' in html for f in faults.FAULT_TYPES) and "initOps()" in html
