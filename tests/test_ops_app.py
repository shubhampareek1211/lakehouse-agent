"""Ops routes in app.py: passcodes on inject/reset/decisions, the one-time "ops" stream ticket, status, the page."""
import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import faults, promote

RID = "ops_1206_190248_04802d"


@pytest.fixture
def c(monkeypatch):
    monkeypatch.setattr(config, "APPROVE_PASSCODE", "approve-pw")
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    monkeypatch.setattr(app_mod, "_check_live", lambda passcode: None)
    app_mod._tickets.clear()
    app_mod._cache.clear()
    app_mod._dev_status.clear()
    return TestClient(app_mod.app)


def test_inject_and_reset_need_the_approval_passcode(c, monkeypatch):
    calls = []
    monkeypatch.setattr(faults, "inject", lambda t, seed=0: calls.append(("inject", t, seed)) or {"fault_type": t})
    monkeypatch.setattr(faults, "reset", lambda: calls.append(("reset",)) or {"removed_files": []})
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike"}).status_code == 403
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike", "passcode": "run-pw"}).status_code == 403
    assert c.post("/api/ops/reset", json={}).status_code == 403
    assert calls == []
    r = c.post("/api/ops/inject", json={"fault_type": "null_spike", "seed": 4, "passcode": "approve-pw"})
    assert r.status_code == 200 and calls == [("inject", "null_spike", 4)]
    assert c.post("/api/ops/inject", json={"fault_type": "rm_rf", "passcode": "approve-pw"}).status_code == 400
    assert c.post("/api/ops/reset", json={"passcode": "approve-pw"}).status_code == 200 and calls[-1] == ("reset",)


def test_inject_is_off_with_the_kill_switch_and_busy_pipeline_is_409(c, monkeypatch):
    def busy(t, seed=0):
        raise faults.FaultError("the dev pipeline is busy")
    monkeypatch.setattr(faults, "inject", busy)
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike", "passcode": "approve-pw"}).status_code == 409
    monkeypatch.setattr(config, "KILL_SWITCH", True)
    assert c.post("/api/ops/inject", json={"fault_type": "null_spike", "passcode": "approve-pw"}).status_code == 503


def test_status_lists_active_faults_and_the_dev_pipeline(c, monkeypatch):
    monkeypatch.setattr(faults, "active_faults", lambda: [{"fault_type": "null_spike", "file": "/x/fault_1.parquet"}])
    monkeypatch.setattr(app_mod, "_dev_pipeline_status", lambda which="dev": {"state": "IDLE", "updates": []})
    s = c.get("/api/ops/status").json()
    assert s["faults"][0]["fault_type"] == "null_spike" and s["dev"]["state"] == "IDLE"
    assert s["fault_types"] == list(faults.FAULT_TYPES)


def test_status_survives_a_warehouse_error(c, monkeypatch):
    def broken():
        raise RuntimeError("warehouse down")
    monkeypatch.setattr(faults, "active_faults", broken)
    monkeypatch.setattr(app_mod, "_dev_pipeline_status", lambda which="dev": {"error": "x"})
    s = c.get("/api/ops/status").json()
    assert s["faults"] == [] and "faults_error" in s


def test_ops_stream_needs_an_ops_ticket_once(c, monkeypatch):
    seen = []

    async def fake_run_ops(request, emit=None, use_critic=True, run_slow_tier=True):
        seen.append((request, use_critic))
        await emit({"type": "run", "run_id": RID})
    import agent.orchestrator as orch
    monkeypatch.setattr(orch, "run_ops", fake_run_ops)
    assert c.get("/api/ops/run").status_code == 403                                   # no ticket
    t = c.post("/api/stream-ticket", json={"purpose": "explore", "passcode": "pw"}).json()["ticket"]
    assert c.get(f"/api/ops/run?ticket={t}").status_code == 403                       # explore ticket
    t = c.post("/api/stream-ticket", json={"purpose": "ops", "passcode": "pw"}).json()["ticket"]
    r = c.get(f"/api/ops/run?ticket={t}&critic=false&request=zones%20look%20odd")
    assert r.status_code == 200 and RID in r.text and seen == [("zones look odd", False)]
    assert c.get(f"/api/ops/run?ticket={t}").status_code == 403                       # single use


def test_ops_decisions_use_the_approval_passcode_and_map_refusals(c, monkeypatch):
    def refuse(*a, **k):
        raise promote.PromotionRefused("hash mismatch")
    monkeypatch.setattr(promote, "approve_ops", refuse)
    monkeypatch.setattr(promote, "reject_ops", lambda run_id, approver, note="": {"status": "rejected"})
    assert c.post(f"/api/ops/runs/{RID}/approve", json={"artifact_hash": "h"}).status_code == 403
    assert c.post(f"/api/ops/runs/{RID}/approve", json={"artifact_hash": "h", "passcode": "approve-pw"}).status_code == 409
    r = c.post(f"/api/ops/runs/{RID}/reject", json={"passcode": "approve-pw"})
    assert r.status_code == 200 and r.json()["status"] == "rejected"


def test_ops_page_offers_every_fault_type(c):
    html = c.get("/ops").text
    assert all(f'value="{f}"' in html for f in faults.FAULT_TYPES) and "initOps()" in html
