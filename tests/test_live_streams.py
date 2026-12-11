"""Live runs are not tied to a connection: background task + in-memory event log, resumable, many subscribers.
Plus the redesign's API additions: History filters and paging, computed cost, /api/home, and page state."""
import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent.llm import Usage

MINE = "s_" + "m" * 22   # a well-formed session id (agent/session_memory.SESSION_RE)
RID = "build_1206_190248_04802d"


def _events(body: str) -> list[dict]:
    return [json.loads(line[6:]) for line in body.splitlines() if line.startswith("data: ")]


async def _drain(resp, stop_after=None) -> list[dict]:
    out = []
    async for chunk in resp.body_iterator:
        out += _events(chunk if isinstance(chunk, str) else chunk.decode())
        if stop_after and len(out) >= stop_after:
            await resp.body_iterator.aclose()  # the browser went away
            break
    return out


def test_a_run_outlives_its_subscriber_and_resumes_after_the_last_event():
    async def go():
        gate = asyncio.Event()

        async def work(emit):
            await emit({"type": "stage", "text": "one"})
            await gate.wait()
            await emit({"type": "stage", "text": "two"})
            await emit({"type": "done", "status": "awaiting_approval"})

        st = app_mod._start_stream("build", work, RID)
        first = await _drain(app_mod._subscribe(st), stop_after=2)  # hello + event 1, then disconnect
        assert first[0]["type"] == "stream" and first[0]["sid"] == st.sid and first[1]["text"] == "one"
        gate.set()
        for _ in range(50):
            if st.done:
                break
            await asyncio.sleep(0.01)
        assert st.done and [e["type"] for e in st.events] == ["stage", "stage", "done", "end"]
        assert all(e["ts"] for e in st.events) and [e["i"] for e in st.events] == [1, 2, 3, 4]
        resumed = await _drain(app_mod._subscribe(st, after=1))
        assert [e.get("text") or e["type"] for e in resumed] == ["stream", "two", "done", "end"]
        again = await _drain(app_mod._subscribe(st))  # a second subscriber sees everything
        assert len(again) == 5
    asyncio.run(go())


def test_watch_endpoint_resumes_from_after_or_last_event_id(monkeypatch):
    app_mod._streams.clear()

    async def make():
        async def work(emit):
            for k in range(3):
                await emit({"type": "stage", "text": f"s{k}"})
        st = app_mod._start_stream("explore", work, None, MINE)
        while not st.done:
            await asyncio.sleep(0.01)
        return st
    st = asyncio.run(make())
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", MINE)
    assert c.get("/api/streams/nope").status_code == 404
    assert [e.get("text") for e in _events(c.get(f"/api/streams/{st.sid}?after=2").text)][1:] == ["s2", None]
    r = c.get(f"/api/streams/{st.sid}", headers={"Last-Event-ID": "1"})
    assert [e.get("text") for e in _events(r.text)][1:3] == ["s1", "s2"] and "id: 2" in r.text
    live = c.get("/api/live").json()
    assert live[0]["sid"] == st.sid and live[0]["done"] is True and live[0]["mode"] == "explore"
    other = TestClient(app_mod.app)
    other.cookies.set("lh_session", "s_" + "z" * 22)
    assert other.get("/api/live").json() == []                            # another session doesn't see it
    assert other.get(f"/api/streams/{st.sid}?after=2").status_code == 200  # but may watch it by its id (free)


def test_finished_streams_expire():
    async def go():
        async def work(emit):
            await emit({"type": "stage", "text": "x"})
        st = app_mod._start_stream("explore", work)
        while not st.done:
            await asyncio.sleep(0.01)
        st.ended -= app_mod.STREAM_KEEP_S + 1
        app_mod._prune_streams()
        assert st.sid not in app_mod._streams
    asyncio.run(go())


class _HistoryDB:
    def __init__(self):
        self.calls = []

    def sql(self, st, params=None, max_rows=50, raise_on_error=True):
        self.calls.append((st, params))
        payload = {"request": "r", "usage": {"tokens": {config.BUILDER_MODEL: {"in": 1_000_000, "out": 0, "calls": 1}},
                                             "total_tokens": 1_000_000, "dollars": None}}
        return SimpleNamespace(rows=[[RID, "build", "promoted", "2026-12-06 21:39:00", json.dumps(payload)]], error=None)


def test_history_filters_and_pages_with_bound_parameters(monkeypatch):
    from agent import orchestrator as orch
    db = _HistoryDB()
    monkeypatch.setattr(orch, "client", lambda *a: db)
    monkeypatch.setattr("agent.llm.PRICES", {config.BUILDER_MODEL: {"input": 1.5, "output": 9.0}})
    out = orch.history(25, before="2026-12-07 02:00:00", mode="build", status="promoted", q="Borough'; DROP")
    st, params = db.calls[0]
    assert ":before" in st and ":mode" in st and ":status" in st and ":q" in st and "DROP" not in st
    assert params == {"before": "2026-12-07 02:00:00", "mode": "build", "status": "promoted", "q": "%borough'; drop%"}
    assert out[0]["usage"]["dollars"] == 1.5  # priced from tokens: the run recorded none


def test_priced_keeps_recorded_dollars_and_skips_unknown_models(monkeypatch):
    monkeypatch.setattr("agent.llm.PRICES", {"m": {"input": 1.0, "output": 2.0}})
    assert Usage.priced({"tokens": {"m": {"in": 10, "out": 0}}, "dollars": 0.42})["dollars"] == 0.42
    assert Usage.priced({"tokens": {"x": {"in": 10, "out": 0}}, "dollars": None})["dollars"] is None
    assert Usage.priced(None) is None


def test_runs_api_validates_filters(monkeypatch):
    from agent import orchestrator as orch
    seen = []
    monkeypatch.setattr(orch, "history", lambda *a: seen.append(a) or [])
    app_mod._cache.clear()
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", MINE)
    assert c.get("/api/runs?before=yesterday").status_code == 400
    assert c.get("/api/runs?mode=hack&status=nope&q=%20").status_code == 200
    assert seen[-1] == (50, None, None, None, None, None, None)            # everyone's runs by default
    c.get("/api/runs?limit=25&mode=ops&status=resolved&before=2026-12-07%2002:43:12.13")
    assert seen[-1] == (25, "2026-12-07 02:43:12.13", "ops", "resolved", None, None, None)
    c.get("/api/runs?mine=1")
    assert seen[-1] == (50, None, None, None, None, MINE, None)            # only this session's
    c.get("/api/runs?dataset=nyc_taxi")
    assert seen[-1][-1] == "nyc_taxi"
    app_mod._cache.clear()
    c.get("/api/runs?dataset=not_a_dataset")
    assert seen[-1][-1] is None                                            # unknown datasets are ignored


def test_home_summarises_the_newest_result_of_each_kind(monkeypatch):
    from agent import orchestrator as orch
    runs = [{"run_id": "explore_1207_030112_be4066", "mode": "explore", "status": "answered", "ts": "t3", "request": "q"},
            {"run_id": "ops_1207_023415_35f74e", "mode": "ops", "status": "awaiting_approval", "ts": "t2", "request": "o"},
            {"run_id": RID, "mode": "build", "status": "promoted", "ts": "t1", "request": "b"}]
    asked = []
    monkeypatch.setattr(orch, "history", lambda limit, session=None: asked.append(session) or runs)
    slow = {"type": "checks", "tier": "slow", "checks": [{"name": "pipeline_update_succeeds", "passed": True,
            "details": "update u: COMPLETED; rows written: {'cat.sandbox.t': 48}"}]}
    recs = {
        RID: {"run_id": RID, "status": "promoted", "ts": "t1", "summary": {"result": {"output_name": "t"}},
              "column_comments": {"a": "x"}, "expectations": [{}, {}],
              "events": [{"type": "artifacts", "artifacts": {"select_sql": "SELECT a FROM src"}},
                         {"type": "checks", "tier": "fast", "checks": [{"name": "grain_is_unique", "passed": True, "details": "ok"}]},
                         {"type": "critic", "verdict": "approve"}, slow]},
        "ops_1207_023415_35f74e": {"run_id": "ops_1207_023415_35f74e", "status": "awaiting_approval", "ts": "t2",
                                   "summary": {"result": {"diagnosis": {"category": "null_spike"}}},
                                   "events": [{"type": "checks", "tier": "ops", "checks": [
                                       {"name": "ops_diagnosis_matches_evidence", "passed": True, "details": "30.11%"}]}]},
        "explore_1207_030112_be4066": {"run_id": "explore_1207_030112_be4066", "status": "answered", "ts": "t3",
                                       "summary": {"request": "q", "result": {"answer": {"answer": "58,464", "numbers": [58464]}, "verified": True}},
                                       "events": []}}
    monkeypatch.setattr(app_mod, "_run_record", lambda rid: recs[rid])
    app_mod._cache.clear()
    app_mod._streams.clear()
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", MINE)
    h = c.get("/api/home").json()
    assert asked == [MINE]                                                 # home shows this session's runs only
    assert h["waiting"]["run_id"] == "ops_1207_023415_35f74e" and h["latest"]["mode"] == "explore"
    b = h["build"]
    assert b["rows_in_dev"] == 48 and b["critic"] == "approve" and b["expectations"] == 2 and b["select_sql"].startswith("SELECT")
    assert [c["where"] for c in b["checks"]] == ["SQL warehouse", "Dev pipeline"]
    assert h["ops"]["measured"] == "30.11%" and h["explore"]["numbers"] == [58464] and h["live"] is None


def test_pages_mark_the_current_nav_item_and_reject_bad_run_ids():
    c = TestClient(app_mod.app)
    for path, label in [("/", "Home"), ("/build", "Build"), ("/explore", "Explore"), ("/history", "History")]:
        html = c.get(path).text
        assert f'aria-current="page">{label}</a>' in html, path
        assert html.count('aria-current="page"') == 1
    assert c.get("/runs/not-a-run").status_code == 404
    run = c.get(f"/runs/{RID}").text
    assert f'data-run-id="{RID}"' in run and 'aria-current="page">History</a>' in run
    build = c.get("/build").text
    assert build.count('data-try="req"') == 3 and 'type="password"' not in build  # live runs need no passcode
    assert 'type="password"' not in c.get("/explore").text
    ops = c.get("/ops").text
    import re
    radios = re.findall(r'<input type="radio" name="fault"[^>]*>', ops)
    assert len(radios) == 5 and sum(r.endswith(" checked>") for r in radios) == 1  # checked only when true


def test_live_actions_need_no_passcode_but_keep_the_kill_switch_and_one_daily_budget(monkeypatch):
    import mcp_server.databricks_client as dbc
    monkeypatch.setattr(config, "KILL_SWITCH", False)
    monkeypatch.setattr(config, "MAX_LIVE_RUNS_PER_DAY", 2)
    counts, sql = iter([0, 2]), []
    monkeypatch.setattr(dbc, "client", lambda *a: SimpleNamespace(
        scalar=lambda st, *a, **k: sql.append(st) or next(counts)))
    app_mod._check_live()                                       # no passcode: fine
    with pytest.raises(app_mod.HTTPException) as e:
        app_mod._check_live()                                   # daily budget reached
    assert e.value.status_code == 429
    # one budget: runs started, prod updates (promotions, rollbacks) and fault plants/resets
    assert all(w in sql[0] for w in ("'created'", "'building'", "'promoting'", "'rolled_back'", "injected_faults"))
    monkeypatch.setattr(config, "KILL_SWITCH", True)
    with pytest.raises(app_mod.HTTPException) as e:
        app_mod._check_live()
    assert e.value.status_code == 503
    assert not hasattr(config, "APPROVE_PASSCODE") and not hasattr(config, "RUN_PASSCODE")


def test_a_taken_table_name_gets_a_free_suffix(monkeypatch):
    import agent.promote as promote
    import mcp_server.databricks_client as dbc
    taken = {"daily_airport_pickups", "daily_airport_pickups_2"}
    monkeypatch.setattr(dbc, "client", lambda *a: None)
    monkeypatch.setattr(promote, "name_collision", lambda n, db=None: "exists" if n in taken else None)
    assert app_mod._free_name("hourly_demand") == ("hourly_demand", None)
    name, note = app_mod._free_name("daily_airport_pickups")
    assert name == "daily_airport_pickups_3" and "daily_airport_pickups is taken" in note


def test_only_drafts_can_be_discarded(monkeypatch):
    import agent.context as ctxmod
    seen = []

    def fake_transition(run_id, allowed, to, update=None, **extra):
        seen.append((run_id, allowed, to))
        if run_id.endswith("000000"):
            raise ctxmod.StateError(run_id, "promoted", to)
    monkeypatch.setattr(ctxmod, "transition", fake_transition)
    c = TestClient(app_mod.app)
    assert c.post(f"/api/runs/{RID}/discard").json() == {"status": "discarded"}
    assert seen[0] == (RID, {"created", "awaiting_spec_confirmation"}, "discarded")
    assert c.post("/api/runs/build_1206_000000_000000/discard").status_code == 409
    assert c.post("/api/runs/x/discard").status_code == 404
    assert "discarded" in ctxmod.TRANSITIONS["awaiting_spec_confirmation"] and not ctxmod.TRANSITIONS.get("discarded")


def test_history_hides_discarded_drafts_unless_asked(monkeypatch):
    from agent import orchestrator as orch
    db = _HistoryDB()
    monkeypatch.setattr(orch, "client", lambda *a: db)
    orch.history(10)
    orch.history(10, status="discarded")
    assert "status <> 'discarded'" in db.calls[0][0] and "status <> 'discarded'" not in db.calls[1][0]


def test_home_waits_only_on_decisions_not_on_drafts(monkeypatch):
    from agent import orchestrator as orch
    runs = [{"run_id": "build_1207_035803_4504f2", "mode": "build", "status": "awaiting_spec_confirmation", "ts": "t9"},
            {"run_id": RID, "mode": "build", "status": "promoted", "ts": "t1"}]
    monkeypatch.setattr(orch, "history", lambda limit, session=None: runs)
    monkeypatch.setattr(app_mod, "_run_record", lambda rid: {"run_id": rid, "status": "promoted", "ts": "t1",
                                                              "summary": {"result": {}}, "events": []})
    app_mod._cache.clear()
    h = TestClient(app_mod.app).get("/api/home").json()
    assert h["waiting"] is None and h["latest"]["run_id"] == RID and h["build"]["run_id"] == RID
