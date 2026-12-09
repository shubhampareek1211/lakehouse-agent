"""Fixes from the independent review of 12/9 (before the demo): request size caps, a budget that evals don't use
up, rollback that works after the day's limit, build-reject refusing ops runs, full tool-call args for audits, the
configured critic's name on the Build page, and the home page's welcome for a new session. All offline."""
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import promote
from agent.context import RunContext, StateError
from agent.runner import ARGS_CHARS, _short

RID = "build_1209_120000_abcdef"


@pytest.fixture
def c(monkeypatch):
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    app_mod._tickets.clear()
    return TestClient(app_mod.app)


def test_overlong_requests_are_refused_before_anything_runs(c, monkeypatch):
    import agent.orchestrator as orch
    monkeypatch.setattr(app_mod, "_check_live", lambda: pytest.fail("no budget check for a refused request"))
    monkeypatch.setattr(orch, "propose_spec", lambda *a, **k: pytest.fail("must not extract a spec"))
    long = "x" * (app_mod.MAX_REQUEST_CHARS + 1)
    r = c.post("/api/spec", json={"request": long})
    assert r.status_code == 400 and "2,000 characters" in r.json()["detail"]
    assert c.post("/api/spec", json={"request": "   "}).status_code == 400
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    t = c.post("/api/stream-ticket", json={"purpose": "explore"}).json()["ticket"]
    assert c.get("/api/explore", params={"q": long, "ticket": t}).status_code == 400
    assert t in app_mod._tickets                      # refused before the ticket was used: the person can retry
    t = c.post("/api/stream-ticket", json={"purpose": "ops"}).json()["ticket"]
    assert c.get("/api/ops/run", params={"request": long, "ticket": t}).status_code == 400


def test_eval_runs_dont_use_up_the_public_daily_budget(monkeypatch):
    import mcp_server.databricks_client as dbc
    sql = []
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    monkeypatch.setattr(dbc, "client", lambda *a: SimpleNamespace(scalar=lambda st, *a, **k: sql.append(st) or 0))
    app_mod._check_live()
    assert "coalesce(get_json_object(payload, '$.session_id'), '') <> 'eval'" in sql[0]


def test_rollback_ignores_the_budget_but_stops_with_the_kill_switch(c, monkeypatch):
    monkeypatch.setattr(app_mod, "_check_live", lambda: pytest.fail("rollback must not check the budget"))
    monkeypatch.setattr(promote, "rollback", lambda run_id: {"status": "rolled_back"})
    assert c.post(f"/api/runs/{RID}/rollback", json={}).json() == {"status": "rolled_back"}
    monkeypatch.setattr(config, "KILL_SWITCH", True)
    assert c.post(f"/api/runs/{RID}/rollback", json={}).status_code == 503


def test_the_build_reject_refuses_an_ops_run(monkeypatch):
    from tests.test_state import FakeDB
    db = FakeDB()
    monkeypatch.setattr("agent.context.client", lambda identity="agent": db)
    monkeypatch.setattr(promote, "client", lambda identity="agent": db)
    ctx = RunContext.new("ops", "dev looks off")
    ctx.set_status("investigating")
    ctx.set_status("awaiting_approval")
    ctx.flush()
    with pytest.raises(StateError):
        promote.reject(ctx.run_id, "someone")
    assert db.governance == [] and db.status(ctx.run_id) == "awaiting_approval"   # nothing recorded


def test_tool_call_args_are_kept_whole_for_the_audits():
    query = "SELECT " + "x, " * 1000 + f"1 FROM {config.CATALOG}.agent_ops.injected_faults"
    assert len(query) > 600 and "agent_ops.injected_faults" in _short({"sql": query}, ARGS_CHARS)


def test_the_build_page_names_the_configured_critic(c, monkeypatch):
    monkeypatch.setattr(config, "CRITIC_MODEL", "vertex_ai/deepseek-ai/deepseek-v4.1-flash-maas")
    assert "A second model (DeepSeek)" in c.get("/build").text
    monkeypatch.setattr(config, "CRITIC_MODEL", "vertex_ai/gemini-3.1-pro-preview")
    assert "A second model (Gemini 3.1 Pro)" in c.get("/build").text


def test_home_has_a_welcome_for_a_new_session(c):
    html = c.get("/").text
    assert 'id="welcome"' in html and "Start here" in html and "/history?status=promoted" in html
    for page in ("/build", "/explore", "/ops"):
        assert 'maxlength="2000"' in c.get(page).text
