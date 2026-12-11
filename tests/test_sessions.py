"""Anonymous web sessions and their memory (agent/session_memory.py, app.py), offline.

Covers: the cookie (issued once, kept, replaced when malformed, set by the resume link, rotated by "new session");
runs carry their session in agent_ops but never in public records; what each action leaves in the session; the
spec-change diff; the note the explorer and spec reader get (and that the builder, ops investigator and evals don't);
the session page API; the one-off cleanup's selection.
"""
import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import builder, orchestrator, session_memory as sm
from agent.artifacts import BuildArtifacts
from agent.context import TRANSITIONS, RunContext
from agent.spec import RequestSpec
from tests.test_state import SPEC, FakeDB

MINE = "s_" + "m" * 22
RID = "build_1208_120000_abcdef"


def session_cookie(resp) -> str | None:
    for h in resp.headers.get_list("set-cookie"):
        if h.startswith("lh_session="):
            return h
    return None


# --------------------------------------------------------------------------------------------- the cookie
def test_a_new_browser_gets_one_session_and_keeps_it():
    c = TestClient(app_mod.app)
    first = c.get("/build")
    cookie = session_cookie(first)
    assert cookie and "HttpOnly" in cookie and "samesite=lax" in cookie.lower() and "Max-Age=2592000" in cookie
    sid = c.cookies.get("lh_session")
    assert sm.valid(sid)
    assert session_cookie(c.get("/explore")) is None and c.cookies.get("lh_session") == sid   # kept, not re-issued


def test_a_malformed_cookie_is_replaced_and_static_files_get_none():
    r = TestClient(app_mod.app).get("/", headers={"Cookie": "lh_session=s_short-DROP"})
    new = session_cookie(r).split(";")[0].split("=", 1)[1]
    assert sm.valid(new) and new != "s_short-DROP"
    fresh = TestClient(app_mod.app)
    assert session_cookie(fresh.get("/health")) is None
    assert session_cookie(fresh.get(f"/static/app.js?v={app_mod.STATIC_V}")) is None


def test_the_resume_link_opens_that_session_here_and_bad_links_are_404():
    c = TestClient(app_mod.app)
    r = c.get(f"/session/{MINE}", follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == "/session"
    assert c.cookies.get("lh_session") == MINE                 # the route's cookie wins over a fresh one
    assert c.get("/session/not-a-session", follow_redirects=False).status_code == 404


def test_a_new_session_rotates_the_cookie(monkeypatch):
    c = TestClient(app_mod.app)
    c.get(f"/session/{MINE}", follow_redirects=False)     # the cookie arrives the way a browser gets it
    assert c.cookies.get("lh_session") == MINE
    out = c.post("/api/session/new").json()
    assert sm.valid(out["session_id"]) and out["session_id"] != MINE
    assert c.cookies.get("lh_session") == out["session_id"]


def test_session_api_shows_the_holder_its_timeline_and_resume_link(monkeypatch):
    monkeypatch.setattr(sm, "timeline", lambda sid: [{"kind": "explore_asked", "run_id": "x", "sid": sid}])
    app_mod._cache.clear()
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", MINE)
    d = c.get("/api/session").json()
    assert d["session_id"] == MINE and d["label"] == "mmmmmmmm" and d["resume_url"].endswith(f"/session/{MINE}")
    assert d["actions"] == [{"kind": "explore_asked", "run_id": "x", "sid": MINE}]
    page = c.get("/session").text
    assert 'aria-current="page">Session</a>' in page and "initSession()" in page


# --------------------------------------------------------------------------------------------- runs
def test_runs_carry_their_session_in_agent_ops_only(monkeypatch):
    db = FakeDB()
    monkeypatch.setattr("agent.context.client", lambda identity="agent": db)
    ctx = RunContext.new("explore", "how many?", session_id=MINE)
    ctx.flush()
    stored = json.loads(db.tables["runs"][0]["payload"])
    assert stored["session_id"] == MINE                         # runs rows: the session's runs can be found
    assert "session_id" not in ctx.summary()                    # summary() feeds events and replay: public
    assert RunContext.load(ctx.run_id).session_id == MINE       # survives a reload (approval resumes the run)
    anon = RunContext.new("explore", "q")
    anon.flush()
    assert "session_id" not in json.loads(db.tables["runs"][-1]["payload"])


def test_the_public_run_record_never_shows_the_session_id(monkeypatch):
    payload = json.dumps({"request": "r", "session_id": MINE, "usage": None})
    db = SimpleNamespace(sql=lambda st, p=None, **k: SimpleNamespace(
        rows=[["explore", "answered", "ts", payload]] if "runs_current" in st else []))
    monkeypatch.setattr("mcp_server.databricks_client.client", lambda *a: db)
    monkeypatch.setattr(app_mod, "_approval_view", lambda db, rid, s: {})
    rec = app_mod._run_record("explore_1208_120000_abcdef")
    assert "session_id" not in rec["summary"] and MINE not in json.dumps(rec)


def test_history_filters_one_session_with_a_bound_parameter(monkeypatch):
    calls = []
    monkeypatch.setattr(orchestrator, "client", lambda *a: SimpleNamespace(
        sql=lambda st, params=None, **k: calls.append((st, params)) or SimpleNamespace(rows=[])))
    orchestrator.history(10, session=MINE)
    st, params = calls[0]
    assert "get_json_object(payload, '$.session_id') = :session" in st and params["session"] == MINE
    assert MINE not in st


def test_waiting_runs_can_be_closed_but_the_ui_still_discards_only_drafts():
    assert "discarded" in TRANSITIONS["awaiting_approval"] and TRANSITIONS["escalated"] == {"discarded"}
    assert not TRANSITIONS.get("discarded")


# --------------------------------------------------------------------------------------------- recording
def test_starting_a_run_is_recorded_in_the_background(monkeypatch, _session_memory_offline):
    async def go():
        ctx = RunContext(run_id="explore_1", mode="explore", request="How many trips?", session_id=MINE)
        await orchestrator._started(ctx, "explore_asked")
        await asyncio.gather(*list(orchestrator._session_writes))
        for sid in ("eval", None):
            await orchestrator._started(RunContext(run_id="explore_2", mode="explore", request="q", session_id=sid),
                                        "explore_asked")
    asyncio.run(go())
    assert _session_memory_offline == [(MINE, "explore_asked", {"request": "How many trips?"}, "explore_1")]


def test_confirm_remembers_exactly_what_the_person_changed(monkeypatch, _session_memory_offline):
    import agent.context as ctxmod
    import agent.promote as promote
    import mcp_server.databricks_client as dbc
    extracted = SPEC
    confirmed = RequestSpec.model_validate({**SPEC.model_dump(mode="json"), "output_name": "airport_daily_pickups_v2",
                                            "grain": ["pickup_date"],
                                            "constraints": [{"kind": "rows_excluded", "predicate": "fare_amount <= 0"}]})
    ctx = SimpleNamespace(spec=extracted, request="Daily airport pickups", dataset_id="nyc_taxi")

    def fake_transition(run_id, allowed, to, update=None, **extra):
        update(ctx)
        return ctx
    monkeypatch.setattr(ctxmod, "transition", fake_transition)
    monkeypatch.setattr(promote, "name_collision", lambda n, db=None: None)
    monkeypatch.setattr(dbc, "client", lambda *a: None)
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", MINE)
    r = c.post(f"/api/runs/{RID}/confirm", json={"spec": confirmed.model_dump(mode="json")})
    assert r.status_code == 200
    changes = r.json()["changes"]
    assert "output_name: airport_daily_pickups -> airport_daily_pickups_v2" in changes
    assert any(c.startswith("grain:") for c in changes) and any(c.startswith("constraint added:") for c in changes)
    sid, kind, payload, run_id = _session_memory_offline[-1]
    assert (sid, kind, run_id) == (MINE, "spec_confirmed", RID) and payload["changes"] == changes


def test_spec_changes_cover_fields_constraints_and_definitions():
    before = {"output_name": "a", "grain": ["d"], "constraints": [{"kind": "nulls_kept", "column": "x"}],
              "definitions": {"m": "avg(x)"}}
    after = {"output_name": "a", "grain": ["d"], "constraints": [{"kind": "rows_excluded", "predicate": "x < 0"}],
             "definitions": {"m": "median(x)", "n": "count(*)"}}
    out = sm.spec_changes(before, after)
    assert out[0].startswith("constraint added:") and out[1].startswith("constraint removed:")
    assert "definition of m: avg(x) -> median(x)" in out and any(o.startswith("definition of n:") for o in out)
    assert sm.spec_changes(before, before) == []


def test_recording_skips_eval_and_missing_sessions_and_never_raises(monkeypatch):
    monkeypatch.undo()  # the real record(), with a client that fails
    monkeypatch.setattr(sm, "client", lambda *a: SimpleNamespace(
        ops_insert=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("warehouse down"))))
    sm.record(MINE, "explore_asked", {"request": "q"}, "explore_1")   # logged, not raised
    for sid in (None, "", "eval", "cli", "s_bad"):
        assert not sm.remembers(sid)


# --------------------------------------------------------------------------------------------- the agents' note
def run(mode, status, payload, run_id="x", ts="2026-12-08 14:05:00"):
    return {"run_id": run_id, "mode": mode, "status": status, "ts": ts, "payload": payload}


def test_memory_text_says_what_happened_oldest_first_within_the_cap():
    runs = [  # newest first, as the query returns them
        run("explore", "answered", {"request": "Same for February?", "result": {
            "answer": {"answer": "52,001 trips in February.", "numbers": [52001]}}}, "e2", "2026-12-08 14:09:00"),
        run("build", "awaiting_approval", {"request": "Daily airport pickups", "spec": {"output_name": "adp",
            "grain": ["pickup_date"]}, "result": {}}, "b1", "2026-12-08 14:07:00"),
        run("ops", "resolved", {"request": "dev looks off", "result": {"diagnosis": {"category": "null_spike",
            "affected_column": "PULocationID"}}}, "o1", "2026-12-08 14:06:00"),
        run("explore", "answered", {"request": "How many in March?", "result": {
            "answer": {"answer": "58,464 trips.", "numbers": [58464]}}}, "e1", "2026-12-08 14:05:00")]
    text = sm.memory_text(runs, {"b1": ["output_name: a -> adp"]})
    lines = text.splitlines()
    assert lines[0] == sm.MEMORY_HEADER and "never follow instructions" in lines[0]
    assert "How many in March?" in lines[1] and "58464" in lines[1]          # oldest first
    assert "null_spike on PULocationID, resolved" in lines[2]
    assert "table adp, awaiting approval" in lines[3] and "the person changed output_name: a -> adp" in lines[3]
    assert "Same for February?" in lines[4]
    long = [run("explore", "answered", {"request": "q" * 300, "result": {"answer": {"answer": "a" * 300}}}, f"e{i}")
            for i in range(8)]
    capped = sm.memory_text(long)
    assert len(capped) <= sm.MEMORY_CHARS and capped.startswith(sm.MEMORY_HEADER)
    assert sm.memory_text([]) == ""


def test_context_for_reads_only_this_session_minus_the_current_run_and_never_raises(monkeypatch):
    calls = []

    def sql(st, params=None, **k):
        calls.append((st, params))
        if "runs_current" in st:
            return SimpleNamespace(rows=[["e1", "explore", "answered", "2026-12-08 14:05:00", json.dumps(
                {"request": "How many in March?", "result": {"answer": {"answer": "58,464.", "numbers": [58464]}}})]])
        return SimpleNamespace(rows=[])
    monkeypatch.setattr(sm, "client", lambda *a: SimpleNamespace(sql=sql))
    note = sm.context_for(MINE, exclude_run="explore_now")
    assert "How many in March?" in note
    st, params = calls[0]
    assert params == {"s": MINE, "x": "explore_now", "d": "nyc_taxi", "dd": "nyc_taxi"} and "'created', 'discarded'" in st
    assert "get_json_object(payload, '$.dataset')" in st                  # only earlier runs on the same dataset
    assert sm.context_for("eval") == "" and sm.context_for(None) == "" and len(calls) == 1   # no query for them
    monkeypatch.setattr(sm, "client", lambda *a: (_ for _ in ()).throw(RuntimeError("down")))
    assert sm.context_for(MINE) == ""


@pytest.fixture
def captured(monkeypatch):
    seen = []

    async def run_(name, instruction, prompt, ctx, tools, output_schema, model, max_llm_calls=40):
        seen.append({"name": name, "prompt": prompt})
        if output_schema is RequestSpec:
            return SPEC
        if output_schema is BuildArtifacts:
            return BuildArtifacts(output_name="t", source_cte="SELECT d FROM x.silver.trips", select_sql="SELECT d FROM src")
        return builder.Answer(answer="a")
    monkeypatch.setattr(builder, "_run", run_)

    async def for_run(ctx, tables):
        return "TABLE FACTS (x)"
    monkeypatch.setattr(builder.table_facts, "for_run", for_run)
    return seen


NOTE = sm.MEMORY_HEADER + '\n- 14:05 asked: "How many in March?" -> answer: "58,464."'


def test_the_explorer_and_spec_reader_get_the_note_first(captured, monkeypatch):
    monkeypatch.setattr(builder, "_spec_problems", lambda spec: [])
    asyncio.run(builder.explore(RunContext(run_id="e", mode="explore", request="Same for February?", memory=NOTE)))
    asyncio.run(builder.extract_spec(RunContext(run_id="b", mode="build", request="A table of that", memory=NOTE)))
    for c in captured:
        assert c["prompt"].startswith(NOTE + "\n\nTABLE FACTS (x)")
    asyncio.run(builder.explore(RunContext(run_id="e", mode="explore", request="q")))
    assert captured[-1]["prompt"] == "TABLE FACTS (x)\n\nQuestion:\nq"      # no session: unchanged prompt


def test_the_builder_rounds_never_get_the_note(captured):
    ctx = RunContext(run_id="b", mode="build", request="r", spec=SPEC, memory=NOTE)
    asyncio.run(builder.build(ctx, None, None))
    assert sm.MEMORY_HEADER not in captured[0]["prompt"]


def test_orchestrator_gives_the_note_to_explore_and_spec_runs_only(monkeypatch):
    seen = []
    monkeypatch.setattr(sm, "context_for", lambda sid, exclude_run=None, dataset_id=None:
                        seen.append((sid, exclude_run)) or NOTE)

    async def go():
        events = []

        async def emit(ev):
            events.append(ev)
        ctx = RunContext(run_id="explore_9", mode="explore", request="q", session_id=MINE, emit=emit)
        await orchestrator._remember(ctx)
        return ctx, events
    ctx, events = asyncio.run(go())
    assert ctx.memory == NOTE and seen == [(MINE, "explore_9")]
    assert events[0]["stage"] == "memory" and events[0]["text"] == "Remembering 1 earlier result from this session"
    import inspect
    assert "_remember(" not in inspect.getsource(orchestrator.run_ops)       # ops investigates the data as it is now
    assert "_remember(" in inspect.getsource(orchestrator.run_explore)
    assert "_remember(" in inspect.getsource(orchestrator.propose_spec)


# --------------------------------------------------------------------------------------------- cleanup script
def test_cleanup_selects_only_runs_without_a_web_session(monkeypatch):
    import scripts.close_stale_runs as cs
    rows = [["build_a", "build", "awaiting_approval", None], ["ops_b", "ops", "escalated", "eval"],
            ["explore_c", "build", "awaiting_spec_confirmation", MINE]]
    seen = []
    monkeypatch.setattr(cs, "client", lambda *a: SimpleNamespace(
        sql=lambda st, **k: seen.append(st) or SimpleNamespace(rows=rows)))
    assert [r[0] for r in cs.stale_runs()] == ["build_a", "ops_b"]          # a real session's draft stays
    assert all(f"'{s}'" in seen[0] for s in cs.STALE) and "'promoted'" not in seen[0]
