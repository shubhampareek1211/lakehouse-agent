"""Lakehouse Agent web app (FastAPI + Jinja2 + plain JS) and the MCP server at /mcp.

Pages:  /  (this session's work)   /build   /explore   /ops   /history   /session   /runs/{id}
Sessions: every browser gets an anonymous session (cookie lh_session, agent/session_memory.py): its runs and actions
        are stored in agent_ops and shown back on / and /session; the explorer and spec reader also get a short note
        of earlier results. GET /session/{id} resumes a session elsewhere (whoever holds the id is the session).
No passcodes (owner's decision, 12/8): the kill switch and one daily budget gate everything that spends credits;
        approvals stay bound to the exact file shown (artifact_hash) and are recorded with the session that made them.
API:    POST /api/spec                 extract a typed spec from a request
        POST /api/runs/{id}/confirm    store the human-confirmed spec (what the person changed is remembered)
        GET  /api/runs/{id}/build      SSE: start the generator/critic loop and stream it; the service runs
                                       with CPU always on, so the run continues if the browser goes away
        GET  /api/explore              SSE: answer a data question
        GET  /api/streams/{sid}?after=N  watch or resume a live run (free: watching spends nothing); runs
                                       execute as background tasks, never tied to a connection
        GET  /api/live, /api/home      this session's live streams; the home page's summary of its newest results
        GET  /api/runs, /api/runs/{id} history (filters mode/status/q, mine=1 for this session, paging with
                                       before=<ts>) and one run's full record (replay is free), including the exact
                                       prod file an approval would ship and its artifact_hash
        POST /api/runs/{id}/approve | /reject | /rollback
                                       human decision; approve must send the artifact_hash it was shown and
                                       promotes to prod
        POST /api/ops/inject | /reset  fault injection into DEV source data / undo it (billable dev pipeline updates)
        GET  /api/ops/status           active faults + dev pipeline status (cached)
        GET  /api/ops/run              SSE: an ops investigation (stream ticket, purpose "ops")
        POST /api/ops/runs/{id}/approve | /reject   ops decision: resolved in dev, nothing to prod
        GET  /api/session, POST /api/session/new   this session's timeline and resume link; start a new session
        GET  /health, /health?deep=1   the process is up; deep also runs SELECT 1 on the warehouse (200 or 503)
Run states move only along agent.context.TRANSITIONS; a request that doesn't fit the current state gets 409.
When Databricks can't be reached, the endpoints that read agent_ops answer 503 with DATABRICKS_DOWN, not a 500.
"""
import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sys
import time
from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

import config
from agent import datasets, session_memory
from mcp_server.server import mcp_app

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
log = logging.getLogger("lakehouse")
WEB = Path(__file__).parent / "web"

app = FastAPI(title="Lakehouse Agent", lifespan=mcp_app.lifespan)
app.mount("/mcp", mcp_app)
app.mount("/static", StaticFiles(directory=WEB / "static"), name="static")
templates = Jinja2Templates(directory=WEB / "templates")

# The sample requests and "Try" buttons come from the dataset's config (config/datasets/<id>.yaml, `examples`).
SAMPLES, TRY = datasets.samples()  # the default dataset's: tests and anything without a request
# Ops page: what each planted fault does, in words (agent/faults.py make_fault).
FAULT_INFO = {
    "schema_drift": ("Schema drift", "tip_amount is renamed to tip_amt and a new column appears in one file"),
    "type_change": ("Type change", "fare_amount arrives as text in one file"),
    "duplicate_file": ("Duplicate file", "the same trips land a second time under a new file name"),
    "null_spike": ("Null spike", "30% of PULocationID values are missing in one file"),
    "bad_join_key": ("Bad join key", "PULocationID values that match no taxi zone"),
}


@app.middleware("http")
async def mcp_auth(request: Request, call_next):
    """/mcp needs `Authorization: Bearer <MCP_TOKEN>`. Also serve /mcp without the trailing slash (MCP clients
    don't follow a redirect on POST)."""
    path = request.scope["path"]
    if path == "/mcp" or path.startswith("/mcp/"):
        sent = request.headers.get("authorization", "")
        if not config.MCP_TOKEN or not hmac.compare_digest(sent, f"Bearer {config.MCP_TOKEN}"):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        if path == "/mcp":
            request.scope["path"] = "/mcp/"
            request.scope["raw_path"] = b"/mcp/"
    return await call_next(request)


# ------------------------------------------------------------------------------------------------- sessions
SESSION_COOKIE = "lh_session"
SESSION_MAX_AGE_S = 30 * 86400
_NO_SESSION_PATHS = ("/mcp", "/static", "/health")


def _set_session_cookie(resp, request: Request, sid: str) -> None:
    resp.set_cookie(SESSION_COOKIE, sid, max_age=SESSION_MAX_AGE_S, httponly=True, samesite="lax",
                    secure=request.url.scheme == "https", path="/")


@app.middleware("http")
async def web_session(request: Request, call_next):
    """Every browser gets an anonymous session id (a random capability, like the cricket app's conversation UUIDs).
    Nothing is stored for it until the person does something, so crawlers leave no rows."""
    if request.scope["path"].startswith(_NO_SESSION_PATHS):
        return await call_next(request)
    sid = request.cookies.get(SESSION_COOKIE)
    fresh = not session_memory.valid(sid)
    if fresh:
        sid = session_memory.new_id()
    request.state.session_id = sid
    resp = await call_next(request)
    # a route that set the cookie itself (resume link, new session) wins over the fresh id
    if fresh and not any(h.startswith(f"{SESSION_COOKIE}=") for h in resp.headers.getlist("set-cookie")):
        _set_session_cookie(resp, request, sid)
    return resp


def _sid(request: Request) -> str | None:
    return getattr(request.state, "session_id", None)


DATASET_COOKIE = "lh_dataset"


def _dataset(request: Request) -> datasets.DatasetConfig:
    """The dataset this browser works on (cookie lh_dataset; an unknown or missing id means the default)."""
    try:
        return datasets.get(request.cookies.get(DATASET_COOKIE) or None)
    except KeyError:
        return datasets.get()


def _check_ops(request: Request) -> datasets.DatasetConfig:
    ds = _dataset(request)
    if not datasets.supports_ops(ds.id):
        raise HTTPException(409, f"{ds.title} has no ops data contract yet, so there is nothing to plant or "
                                 f"investigate. Switch to a dataset with ops on the Data page.")
    return ds


def _remember(request: Request, kind: str, payload: dict | None = None, run_id: str | None = None) -> None:
    """Record one of the person's actions in their session, off the request path (never fails the action)."""
    task = asyncio.get_running_loop().run_in_executor(None, session_memory.record, _sid(request), kind, payload,
                                                      run_id)
    _background.add(task)
    task.add_done_callback(_background.discard)


# ------------------------------------------------------------------------------------------------- guards
MAX_REQUEST_CHARS = 2000  # a build request, question or ops report (each one goes into every model turn)


def _check_kill_switch() -> None:
    if config.KILL_SWITCH:
        raise HTTPException(503, "Live runs are switched off. Replay a recorded run from History.")


def _check_request(text: str) -> str:
    text = (text or "").strip()
    if not text:
        raise HTTPException(400, "Empty request")
    if len(text) > MAX_REQUEST_CHARS:
        raise HTTPException(400, f"Please keep it under {MAX_REQUEST_CHARS:,} characters (this one has {len(text):,}).")
    return text


def _check_live() -> None:
    """Everything that spends credits. No passcodes since 12/8 (the project owner's decision): the kill switch and
    one daily budget are the gates. The budget counts today's runs started (spec extractions, questions and ops runs
    write 'created', builds 'building'), prod pipeline updates (promotions and rollbacks) and fault-table changes
    (each plant or reset starts a dev pipeline update; faults.reset writes a row even when nothing was planted).
    Eval runs (session 'eval') don't use up the public budget."""
    _check_kill_switch()
    from mcp_server.databricks_client import client
    a = config.AGENT_OPS
    with _databricks_guard("daily budget"):
        n = client().scalar(
            f"SELECT (SELECT count(*) FROM {a}.runs "
            f"WHERE status IN ('created', 'building', 'promoting', 'rolled_back') "
            f"AND ts >= current_date() AND coalesce(get_json_object(payload, '$.session_id'), '') <> 'eval') "
            f"+ (SELECT count(*) FROM {a}.injected_faults WHERE ts >= current_date())") or 0
    if int(n) >= config.MAX_LIVE_RUNS_PER_DAY:
        raise HTTPException(429, f"Today's limit of {config.MAX_LIVE_RUNS_PER_DAY} live actions is reached. "
                                 f"Replay a recorded run from History, or come back tomorrow.")


def _approver(body: "Decision", request: Request) -> str:
    """Who decided, as recorded in governance.approvals: the name typed plus a short session label (never the whole
    session id, which is the session's capability)."""
    name = " ".join((body.approver or "").split())[:60] or "analyst"
    return f"{name} (session {session_memory.short(_sid(request))})"


_background: set[asyncio.Task] = set()  # running streams keep a strong reference until they finish

# Live runs are not tied to a connection. Each run executes as a background task that appends its events to an
# in-memory log; any number of subscribers read it (the Build page, the home page, a reloaded tab), and a dropped
# connection resumes after the last event it showed (?after=N or Last-Event-ID). Starting a run needs a one-time
# ticket; watching one does not: it spends nothing, and the same events are public replay once flushed. The home
# page and /api/live show only the streams of the viewer's own session.
STREAM_KEEP_S = 1800   # finished streams stay readable this long (then the run page reads agent_ops)
MAX_STREAMS = 50


class LiveStream:
    def __init__(self, mode: str, run_id: str | None = None, session_id: str | None = None):
        self.sid = secrets.token_urlsafe(9)
        self.mode, self.run_id, self.session_id = mode, run_id, session_id
        self.events: list[dict] = []
        self.done, self.started, self.ended = False, time.time(), None
        self.cond = asyncio.Condition()

    async def add(self, event: dict) -> None:
        ev = {**event}
        ev.setdefault("ts", datetime.now(timezone.utc).isoformat())
        if ev.get("type") == "run" and ev.get("run_id"):
            self.run_id = ev["run_id"]
        async with self.cond:
            ev["i"] = len(self.events) + 1
            self.events.append(ev)
            self.cond.notify_all()

    def view(self) -> dict:
        last = next((e for e in reversed(self.events) if e.get("type") not in ("tool_result", "end")), None)
        return {"sid": self.sid, "mode": self.mode, "run_id": self.run_id, "done": self.done, "n": len(self.events),
                "started": self.started, "last": last}


_streams: "OrderedDict[str, LiveStream]" = OrderedDict()


def _prune_streams() -> None:
    now = time.time()
    for sid in [k for k, v in _streams.items() if v.done and v.ended and now - v.ended > STREAM_KEEP_S]:
        _streams.pop(sid, None)
    while len(_streams) > MAX_STREAMS:
        oldest = next((k for k, v in _streams.items() if v.done), None)
        if oldest is None:
            break
        _streams.pop(oldest)


def _start_stream(mode: str, work, run_id: str | None = None, session_id: str | None = None) -> LiveStream:
    """Start `work(emit)` as a background task feeding a new LiveStream. A failure becomes an error event."""
    _prune_streams()
    st = LiveStream(mode, run_id, session_id)

    async def runner():
        try:
            await work(st.add)
        except Exception as e:
            log.exception("run failed")
            await st.add({"type": "error", "message": f"{type(e).__name__}: {str(e)[:400]}"})
        finally:
            await st.add({"type": "end"})
            st.done, st.ended = True, time.time()

    task = asyncio.create_task(runner())
    _background.add(task)
    task.add_done_callback(_background.discard)
    _streams[st.sid] = st
    return st


def _live_for(run_id: str) -> LiveStream | None:
    return next((v for v in reversed(_streams.values()) if v.run_id == run_id), None)


def _subscribe(st: LiveStream, after: int = 0) -> StreamingResponse:
    """Server-sent events of one stream from event number `after` + 1: first a `stream` event (sid, mode, run id;
    no SSE id, so Last-Event-ID keeps pointing at real events), then each event with `id: <i>`, ending at `end`."""
    async def gen():
        hello = {"type": "stream", "sid": st.sid, "mode": st.mode, "run_id": st.run_id, "after": after}
        yield f"data: {json.dumps(hello)}\n\n"
        i = max(0, after)
        while True:
            async with st.cond:
                if len(st.events) <= i:
                    try:
                        await asyncio.wait_for(st.cond.wait(), timeout=15)
                    except asyncio.TimeoutError:
                        pass
                new = st.events[i:]
            if not new:
                yield ": keep-alive\n\n"
                continue
            for ev in new:
                i = ev["i"]
                yield f"id: {i}\ndata: {json.dumps(ev, default=str)}\n\n"
                if ev["type"] == "end":
                    return

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def _sse(work, mode: str, run_id: str | None = None, session_id: str | None = None) -> StreamingResponse:
    return _subscribe(_start_stream(mode, work, run_id, session_id))


@app.get("/api/streams/{sid}")
async def api_stream(sid: str, request: Request, after: int = 0):
    """Watch (or resume) a live run: events after number `after` (or the Last-Event-ID header), then live."""
    st = _streams.get(sid)
    if not st:
        raise HTTPException(404, "This live stream has ended and expired. Open the run page for its full record.")
    last = request.headers.get("last-event-id", "")
    if last.isdigit():
        after = max(after, int(last))
    return _subscribe(st, after)


@app.get("/api/live")
async def api_live(request: Request):
    """This session's streams in this process, newest first: running ones, and finished ones still in memory."""
    _prune_streams()
    return [v.view() for v in reversed(_streams.values()) if v.session_id == _sid(request)]


# ------------------------------------------------------------------------------------------------- pages
def _static_version() -> str:
    """Content hash of the front-end files. Pages link /static/app.js?v=<this>, so a browser never runs a cached
    app.js from an older deploy (that once sent approvals without the artifact hash)."""
    h = hashlib.sha256()
    for f in sorted((WEB / "static").rglob("*")):  # files only: static/fonts/ is a folder
        if f.is_file():
            h.update(f.relative_to(WEB).as_posix().encode() + f.read_bytes())
    return h.hexdigest()[:12]


STATIC_V = _static_version()


def _critic_label() -> str:
    from agent.critic import label  # the configured critic's display name (not a hard-coded one)
    return label(config.CRITIC_MODEL)


def _page(request: Request, name: str, **ctx) -> HTMLResponse:
    ds = _dataset(request)
    samples, try_ = datasets.samples(ds.id)
    resp = templates.TemplateResponse(request, name, {
        "samples": samples, "try": try_, "catalog": config.CATALOG, "token_budget": config.TOKEN_BUDGET,
        "static_v": STATIC_V, "critic_label": _critic_label(), "dataset": ds, "datasets": datasets.all(),
        "dataset_ops": datasets.supports_ops(ds.id), **ctx})
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return _page(request, "index.html", active="home")


@app.get("/build", response_class=HTMLResponse)
async def build_page(request: Request):
    return _page(request, "build.html", active="build")


@app.get("/explore", response_class=HTMLResponse)
async def explore_page(request: Request):
    return _page(request, "explore.html", active="explore")


@app.get("/ops", response_class=HTMLResponse)
async def ops_page(request: Request):
    from agent.faults import FAULT_TYPES
    from agent.ops import DEFAULT_REQUEST
    from agent.ops_contract import for_dataset
    c = for_dataset(_dataset(request).id)
    info = _fault_info(c) if c else {}
    faults = [(f, *info.get(f, (f.replace("_", " ").capitalize(), ""))) for f in FAULT_TYPES]
    source = ("a real January 2024 file" if c is None or c.builtin
              else f"a landed {c.title} file ({c.entity})")
    return _page(request, "ops.html", active="ops", fault_types=FAULT_TYPES, faults=faults,
                 ops_request=DEFAULT_REQUEST, ops_source=source)


def _fault_info(c) -> dict:
    """What each fault does to this dataset, in words (taxi's hand-written text; others from the contract)."""
    if c.builtin:
        return FAULT_INFO
    old, new = c.drift_rename
    return {"schema_drift": ("Schema drift", f"{old} is renamed to {new} and a new column appears in one file"),
            "type_change": ("Type change", f"{c.type_change} arrives as text in one file"),
            "duplicate_file": ("Duplicate file", f"the same {c.entity} land a second time under a new file name"),
            "null_spike": ("Null spike", f"{c.spike_share:.0%} of {c.spike[0]} values are missing in one file"),
            "bad_join_key": ("Bad join key", f"{c.spike[0]} values that match no {c.lookup_label} row")}


@app.get("/history", response_class=HTMLResponse)
async def history_page(request: Request):
    return _page(request, "history.html", active="history")


@app.get("/datasets", response_class=HTMLResponse)
async def datasets_page(request: Request):
    return _page(request, "datasets.html", active="datasets",
                 configs=[datasets.public(d) for d in datasets.all()])


@app.get("/api/datasets")
async def api_datasets(request: Request):
    return {"current": _dataset(request).id, "datasets": [datasets.public(d) for d in datasets.all()]}


class DatasetChoice(BaseModel):
    id: str


@app.post("/api/dataset")
async def api_dataset(body: DatasetChoice, request: Request):
    """Work on another dataset in this browser. Only committed configs can be chosen."""
    try:
        ds = datasets.get(body.id)
    except KeyError:
        raise HTTPException(404, "unknown dataset")
    resp = JSONResponse({"current": ds.id, "title": ds.title})
    resp.set_cookie(DATASET_COOKIE, ds.id, max_age=SESSION_MAX_AGE_S, httponly=True, samesite="lax",
                    secure=request.url.scheme == "https", path="/")
    _remember(request, "dataset_selected", {"dataset": ds.id, "title": ds.title})
    return resp


@app.get("/session", response_class=HTMLResponse)
async def session_page(request: Request):
    return _page(request, "session.html", active="session")


@app.get("/session/{session_id}")
async def resume_session(request: Request, session_id: str):
    """The resume link: open this session in this browser (whoever holds the id is the session)."""
    if not session_memory.valid(session_id):
        raise HTTPException(404, "That is not a session link.")
    resp = RedirectResponse("/session", status_code=303)
    _set_session_cookie(resp, request, session_id)
    return resp


@app.get("/runs/{run_id}", response_class=HTMLResponse)
async def run_page(request: Request, run_id: str):
    if not RUN_ID.fullmatch(run_id):
        raise HTTPException(404, "run not found")
    return _page(request, "run.html", run_id=run_id, active="ops" if run_id.startswith("ops_") else "history")


# ------------------------------------------------------------------------------------------------- API
class SpecRequest(BaseModel):
    request: str


class ConfirmRequest(BaseModel):
    spec: dict


class NameTaken(ValueError):
    """The confirmed table name already exists in prod."""


class Decision(BaseModel):
    approver: str = "analyst"
    note: str = ""


@app.post("/api/spec")
async def api_spec(body: SpecRequest, request: Request):
    text = _check_request(body.request)
    _check_live()
    from agent.orchestrator import propose_spec
    ctx, problems = await propose_spec(text, session_id=_sid(request), dataset_id=_dataset(request).id)
    spec = ctx.spec.model_dump(mode="json")
    name, note = await asyncio.to_thread(_free_name, spec["output_name"])
    spec["output_name"] = name
    return {"run_id": ctx.run_id, "spec": spec, "problems": problems, "name_note": note}


def _free_name(name: str) -> tuple[str, str | None]:
    """The spec's table name, or the first free `<name>_2` .. `<name>_9` when it is taken in prod (an existing gold
    table or prod analyst file), so Confirm doesn't fail on a name the person never chose."""
    from agent.promote import name_collision
    from mcp_server.databricks_client import client
    why = name_collision(name, client())
    if not why:
        return name, None
    for k in range(2, 10):
        cand = f"{name}_{k}"
        if not name_collision(cand, client()):
            return cand, f"{name} is taken ({why}), so this spec uses {cand}. Change it if you like."
    return name, f"{name} is taken ({why}). Choose another table name."


@app.post("/api/runs/{run_id}/discard")
async def api_discard(run_id: str, request: Request):
    """Drop an unconfirmed spec draft (a newer extraction replaced it). Only drafts; nothing else changes."""
    from agent.context import StateError, transition
    if not RUN_ID.fullmatch(run_id):
        raise HTTPException(404, "run not found")
    try:
        await asyncio.to_thread(transition, run_id, {"created", "awaiting_spec_confirmation"}, "discarded")
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "draft_discarded", {}, run_id)
    return {"status": "discarded"}


@app.post("/api/runs/{run_id}/confirm")
async def api_confirm(run_id: str, body: ConfirmRequest, request: Request):
    _check_live()
    from agent.context import StateError, transition
    from agent.promote import name_collision
    from agent.spec import RequestSpec, validate_spec
    from mcp_server.databricks_client import client
    try:
        spec = RequestSpec.model_validate(body.spec)
    except Exception as e:
        raise HTTPException(400, f"Spec is not valid: {e}")
    problems = [f"{p.where}: {p.problem}" for p in validate_spec(spec)]
    if problems:
        raise HTTPException(400, "; ".join(problems))

    changes: list[str] = []
    final: dict = {}

    def set_spec(ctx):
        # the run's dataset decides the gold prefix (a renamed table keeps it); the name is then checked against prod
        name = datasets.gold_name(ctx.dataset_id, spec.output_name)
        if (why := name_collision(name, client())):
            raise NameTaken(f"output_name: {why}; choose another name")
        before = ctx.spec.model_dump(mode="json") if ctx.spec else None
        ctx.spec = spec.model_copy(update={"verbatim_request": ctx.request, "output_name": name})  # request: never edited
        changes.extend(session_memory.spec_changes(before, ctx.spec.model_dump(mode="json")))  # what the person changed
        final["output_name"] = name
    try:
        await asyncio.to_thread(transition, run_id, {"created", "awaiting_spec_confirmation", "spec_confirmed"},
                                "spec_confirmed", set_spec)
    except NameTaken as e:
        raise HTTPException(400, str(e))
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "spec_confirmed", {"output_name": final["output_name"], "changes": changes[:20]}, run_id)
    return {"ok": True, "changes": changes, "output_name": final["output_name"]}


# Live streams use EventSource, which can only GET. Starting one costs credits, so the page first POSTs for a
# one-time ticket (valid 60 s, bound to one purpose: "build:<run_id>", "explore" or "ops"; the daily budget is
# checked there) and opens the stream with it: a link or a crawler can't start a run by itself.
TICKET_TTL_S = 60
_tickets: dict[str, tuple[str, float]] = {}


class TicketRequest(BaseModel):
    purpose: str


@app.post("/api/stream-ticket")
async def api_stream_ticket(body: TicketRequest):
    if not (body.purpose in ("explore", "ops") or re.fullmatch(r"build:[a-z]+_\d{4}_\d{6}_[0-9a-f]{6}", body.purpose)):
        raise HTTPException(400, "unknown purpose")
    _check_live()
    now = time.monotonic()
    for k in [k for k, (_, exp) in _tickets.items() if exp < now]:
        _tickets.pop(k, None)
    ticket = secrets.token_urlsafe(24)
    _tickets[ticket] = (body.purpose, now + TICKET_TTL_S)
    return {"ticket": ticket}


def _use_ticket(ticket: str | None, purpose: str) -> None:
    got = _tickets.pop(ticket or "", None)  # single use
    if not got or got[0] != purpose or got[1] < time.monotonic():
        raise HTTPException(403, "Missing, expired or already-used stream ticket. Start the run again.")


@app.get("/api/runs/{run_id}/build")
async def api_build(run_id: str, request: Request, ticket: str | None = None, critic: bool = True):
    _use_ticket(ticket, f"build:{run_id}")
    from agent.context import StateError
    from agent.orchestrator import run_build, start_build
    try:  # 'building' is written and flushed before streaming starts, so a second request gets 409
        ctx = await asyncio.to_thread(start_build, run_id)
    except StateError as e:
        raise HTTPException(409, f"{e}. Confirm the spec first; a run is built once.")
    except KeyError:
        raise HTTPException(404, "run not found")

    _remember(request, "build_started", {"critic": critic, "output_name": ctx.spec.output_name if ctx.spec else None},
              run_id)

    async def work(emit):
        await run_build(run_id, ctx.spec, emit=emit, use_critic=critic, ctx=ctx)
    return _sse(work, "build", run_id, _sid(request))


@app.get("/api/explore")
async def api_explore(q: str, request: Request, ticket: str | None = None):
    q = _check_request(q)
    _use_ticket(ticket, "explore")
    from agent.orchestrator import run_explore
    sid, ds = _sid(request), _dataset(request).id

    async def work(emit):
        await run_explore(q, emit=emit, session_id=sid, dataset_id=ds)
    return _sse(work, "explore", None, sid)


# History/replay are public and must not keep the serverless warehouse awake (review item 8): responses are cached
# until this process writes anything (write_generation changes), or for CACHE_MAX_AGE_S at most (writes from other
# processes, e.g. scripts). Malformed run ids are rejected without a query; "not found" is cached too.
CACHE_MAX_AGE_S = 1800
_cache: "OrderedDict[str, tuple[int, float, int, object]]" = OrderedDict()
RUN_ID = re.compile(r"[a-z]+_\d{4}_\d{6}_[0-9a-f]{6}")


# Databricks unavailable (the warehouse's plan lapsed or its owner stopped it, a quota, the network): the endpoints that
# read agent_ops answer 503 with one plain message instead of an unhandled 500, and log one warning line. Only
# Databricks/warehouse/network errors are mapped; any other exception is a bug and still surfaces as a 500.
DATABRICKS_DOWN = ("Databricks is unavailable right now (the SQL warehouse can't be reached). "
                   "Your runs are safe; try again in a few minutes.")


def _databricks_errors() -> tuple[type[BaseException], ...]:
    from databricks.sdk.errors import DatabricksError
    from requests.exceptions import RequestException

    from mcp_server.databricks_client import SqlError
    return DatabricksError, SqlError, RequestException, ConnectionError, TimeoutError


def _short_reason(e: BaseException, n: int = 160) -> str:
    """One line for logs and /health?deep=1: hosts and URLs dropped (credentials never appear in these errors)."""
    msg = re.sub(r"https?://\S+|host='[^']*'", "<host>", str(e) or type(e).__name__)
    return " ".join(msg.split())[:n]


@contextmanager
def _databricks_guard(what: str):
    """Wrap a Databricks read (sync code or an awaited thread): its Databricks failure becomes 503 DATABRICKS_DOWN.
    HTTPExceptions (404, 429, ...) pass through unchanged."""
    try:
        yield
    except HTTPException:
        raise
    except _databricks_errors() as e:
        log.warning("%s: Databricks unavailable (%s: %s)", what, type(e).__name__, _short_reason(e))
        raise HTTPException(503, DATABRICKS_DOWN) from None


def _cached(key: str, compute, fresh_s: float = 0):
    """`fresh_s`: serve a hit younger than this even if the app wrote since (a live run writes all the time)."""
    from mcp_server.databricks_client import write_generation
    gen, now = write_generation(), time.monotonic()
    hit = _cache.get(key)
    if hit and (hit[0] == gen or now - hit[1] < fresh_s) and now - hit[1] < CACHE_MAX_AGE_S:
        _cache.move_to_end(key)
        status, value = hit[2], hit[3]
    else:
        try:
            status, value = 200, compute()
        except HTTPException as e:
            status, value = e.status_code, e.detail
        _cache[key] = (gen, now, status, value)
        while len(_cache) > 500:
            _cache.popitem(last=False)
    if status != 200:
        raise HTTPException(status, value)
    return value


MODES = ("build", "explore", "ops")


@app.get("/api/runs")
async def api_runs(request: Request, limit: int = 50, before: str | None = None, mode: str | None = None,
                   status: str | None = None, q: str | None = None, mine: bool = False, dataset: str | None = None):
    """History, newest first. Filters: mode, status, q (words), mine (this session's runs only), dataset; `before` =
    the oldest ts already shown (paging)."""
    from agent.context import TRANSITIONS
    from agent.orchestrator import history
    limit = max(1, min(limit, 200))
    mode = mode if mode in MODES else None
    statuses = set(TRANSITIONS) | {t for nxt in TRANSITIONS.values() for t in nxt}
    status = status if status in statuses else None
    if before and not re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T][\d:.]+", before):
        raise HTTPException(400, "before must be a run timestamp")
    q = (q or "").strip()[:100] or None
    session = _sid(request) if mine else None
    dataset = dataset if dataset in {d.id for d in datasets.all()} else None
    key = f"runs:{limit}:{before}:{mode}:{status}:{q}:{session}:{dataset}"
    with _databricks_guard("history"):
        return await asyncio.to_thread(_cached, key,
                                       lambda: history(limit, before, mode, status, q, session, dataset))


@app.get("/api/runs/{run_id}")
async def api_run(run_id: str):
    if not RUN_ID.fullmatch(run_id):
        raise HTTPException(404, "run not found")
    with _databricks_guard("run record"):
        record = dict(await asyncio.to_thread(_cached, f"run:{run_id}", lambda: _run_record(run_id)))
    live = _live_for(run_id)
    record["live"] = live.view() if live else None
    return record


def _run_record(run_id: str) -> dict:
    """One run's full record from agent_ops (cached by the callers)."""
    from agent.llm import Usage
    from mcp_server.databricks_client import client
    db, p = client(), {"r": run_id}
    run = db.sql(f"SELECT mode, status, CAST(ts AS STRING), payload FROM {config.AGENT_OPS}.runs_current "
                 f"WHERE run_id = :r", p, max_rows=1).rows
    if not run:
        raise HTTPException(404, "run not found")
    events = db.sql(f"SELECT seq, CAST(ts AS STRING), kind, payload FROM {config.AGENT_OPS}.events WHERE run_id = :r "
                    f"AND kind NOT IN ('mcp_call') ORDER BY seq", p, max_rows=2000).rows
    status_rows = db.sql(f"SELECT seq, CAST(ts AS STRING), status FROM {config.AGENT_OPS}.runs WHERE run_id = :r "
                         f"ORDER BY seq", p, max_rows=200).rows
    decision = db.sql(f"SELECT decision, approver, CAST(ts AS STRING) FROM {config.GOVERNANCE}.approvals_current "
                      f"WHERE run_id = :r", p, max_rows=1).rows  # trusted table (promoter-sp writes only)
    summary = json.loads(run[0][3])
    summary.pop("session_id", None)  # public record: the session id is that session's capability
    summary["usage"] = Usage.priced(summary.get("usage"))
    return {"run_id": run_id, "mode": run[0][0], "status": run[0][1], "ts": run[0][2],
            "summary": summary, **_approval_view(db, run_id, summary),
            "events": [{"seq": int(s), "ts": ts, "type": k, **json.loads(pl)} for s, ts, k, pl in events],
            "statuses": [{"seq": int(s), "ts": ts, "status": st} for s, ts, st in status_rows],
            "decision": ({"decision": decision[0][0], "approver": decision[0][1], "ts": decision[0][2]}
                         if decision else None)}


# ------------------------------------------------------------------------------------------------- home
WAITING = ("awaiting_approval", "escalated")      # waiting on a person's decision (drafts are not)
DRAFTS = ("created", "awaiting_spec_confirmation", "discarded")
BUILT = ("awaiting_approval", "promoting", "promoted", "promote_failed", "rolled_back", "rejected")


def _last(events: list[dict], kind: str, **match) -> dict | None:
    return next((e for e in reversed(events) if e.get("type") == kind
                 and all(e.get(k) == v for k, v in match.items())), None)


def _rows_written(checks: list[dict]) -> int | None:
    c = next((c for c in checks if c.get("name") == "pipeline_update_succeeds"), None)
    m = re.search(r"rows written: \{[^}]*?:\s*(\d+)", (c or {}).get("details", ""))
    return int(m.group(1)) if m else None


def _slim_build(rec: dict) -> dict:
    ev, res = rec["events"], rec["summary"].get("result") or {}
    art = (_last(ev, "artifacts") or {}).get("artifacts") or {}
    fast_ = (_last(ev, "checks", tier="fast") or {}).get("checks") or []
    slow_ = (_last(ev, "checks", tier="slow") or {}).get("checks") or []
    return {"run_id": rec["run_id"], "status": rec["status"], "ts": rec["ts"],
            "output_name": res.get("output_name") or art.get("output_name"),
            "select_sql": art.get("select_sql"), "critic": (_last(ev, "critic") or {}).get("verdict"),
            "checks": [{**c, "where": "SQL warehouse"} for c in fast_] + [{**c, "where": "Dev pipeline"} for c in slow_],
            "rows_in_dev": _rows_written(slow_), "promotion": res.get("promotion"),
            "column_comments": rec.get("column_comments") or art.get("column_comments") or {},
            "expectations": len(rec.get("expectations") or art.get("expectations") or [])}


def _slim_ops(rec: dict) -> dict:
    res = rec["summary"].get("result") or {}
    checks = [c for e in rec["events"] if e.get("type") == "checks" for c in e.get("checks", [])]
    measured = next((c["details"] for c in reversed(checks) if c.get("name") == "ops_diagnosis_matches_evidence"), None)
    last = (_last(rec["events"], "checks") or {}).get("checks") or []
    where = {"ops": "Ops checks", "slow": "Dev pipeline"}
    return {"run_id": rec["run_id"], "status": rec["status"], "ts": rec["ts"], "diagnosis": res.get("diagnosis"),
            "measured": measured, "verified_in_dev": res.get("verified_in_dev"),
            "checks": [{**c, "where": where.get(c.get("tier"), "Ops checks")} for c in last],
            "checks_passed": sum(bool(c.get("passed")) for c in last), "checks_total": len(last)}


def _slim_explore(rec: dict) -> dict:
    res = rec["summary"].get("result") or {}
    ans = res.get("answer") or {}
    return {"run_id": rec["run_id"], "status": rec["status"], "ts": rec["ts"], "request": rec["summary"].get("request"),
            "answer": ans.get("answer"), "numbers": ans.get("numbers") or [], "verified": res.get("verified")}


def _home(session_id: str | None) -> dict:
    """What the home page shows for one session: its newest run, its run waiting on a person, and its newest result
    of each kind. A new visitor's home is empty."""
    from agent.orchestrator import history
    runs = history(60, session=session_id) if session_id else []

    def pick(mode: str, statuses: tuple) -> dict | None:
        return next((r for r in runs if r["mode"] == mode and r["status"] in statuses), None)

    def record(r: dict | None) -> dict | None:
        return _cached(f"run:{r['run_id']}", lambda: _run_record(r["run_id"])) if r else None

    waiting = next((r for r in runs if r["status"] in WAITING), None)
    b = record(waiting if waiting and waiting["mode"] == "build" and waiting["status"] in BUILT else pick("build", BUILT))
    o = record(waiting if waiting and waiting["mode"] == "ops" else pick("ops", ("awaiting_approval", "resolved", "rejected")))
    x = record(pick("explore", ("answered", "answered_unverified")))
    return {"latest": next((r for r in runs if r["status"] not in DRAFTS), None), "waiting": waiting,
            "build": _slim_build(b) if b else None, "ops": _slim_ops(o) if o else None,
            "explore": _slim_explore(x) if x else None}


HOME_FRESH_S = 30  # the home summary may lag a live run by this much; the live part comes from the stream


@app.get("/api/home")
async def api_home(request: Request):
    sid = _sid(request)
    with _databricks_guard("home"):
        view = dict(await asyncio.to_thread(_cached, f"home:{sid}", lambda: _home(sid), HOME_FRESH_S))
    _prune_streams()
    view["live"] = next((v.view() for v in reversed(_streams.values()) if not v.done and v.session_id == sid), None)
    return view


# ------------------------------------------------------------------------------------------------- session
@app.get("/api/session")
async def api_session(request: Request):
    """This session: its id (shown only to its holder), the resume link and its timeline, newest first."""
    sid = _sid(request)
    try:
        actions = await asyncio.to_thread(_cached, f"session:{sid}", lambda: session_memory.timeline(sid))
    except Exception as e:  # e.g. the warehouse is starting, or agent_ops.session_actions doesn't exist yet
        log.warning("session timeline failed: %s", str(e)[:200])
        raise HTTPException(503, "Your session's history can't be read right now. Your runs are safe; try again.")
    return {"session_id": sid, "label": session_memory.short(sid),
            "resume_url": f"{str(request.base_url).rstrip('/')}/session/{sid}", "actions": actions}


@app.post("/api/session/new")
async def api_session_new(request: Request):
    """Start a new session in this browser (an empty home). The old one stays stored and opens with its link."""
    sid = session_memory.new_id()
    resp = JSONResponse({"session_id": sid, "label": session_memory.short(sid)})
    _set_session_cookie(resp, request, sid)
    return resp


def _approval_view(db, run_id: str, summary: dict) -> dict:
    """What the approver must see: the exact prod file, expectations, docs and tags, and the hash binding them."""
    h = (summary.get("result") or {}).get("artifact_hash")
    if not h:
        return {"artifact_hash": None}
    from agent.artifacts import BuildArtifacts
    from agent.promote import prod_text
    rows = db.sql(f"SELECT payload FROM {config.AGENT_OPS}.artifacts WHERE run_id = :r AND kind = 'build' "
                  f"ORDER BY seq DESC LIMIT 1", {"r": run_id}, max_rows=1).rows
    if not rows:
        return {"artifact_hash": h}
    payload = json.loads(rows[0][0])
    payload.pop("artifact_hash", None)
    try:
        art = BuildArtifacts.model_validate(payload)
    except Exception as e:  # stored before a validator tightened: show why, never approvable
        return {"artifact_hash": None, "rendered_prod_file": f"-- artifacts no longer valid: {str(e)[:300]}"}
    try:
        rendered = prod_text(art, run_id, summary.get("request", ""))
    except Exception as e:
        rendered = f"-- could not render: {e}"
    return {"artifact_hash": h, "rendered_prod_file": rendered,
            "expectations": [e.model_dump() for e in art.expectations], "column_comments": art.column_comments,
            "table_comment": art.table_comment, "tags": art.tags}


class Approval(Decision):
    artifact_hash: str = ""


# Decisions need no passcode (owner's decision, 12/8): anyone with the URL may decide. What stays: approve must send
# the artifact_hash of the exact file it was shown (a guard against approving a stale page; the hash is public, so
# it is not access control), promote refuses names already in prod, approve counts toward the daily budget, approve
# and rollback stop with the kill switch (rollback ignores the budget, so a bad promotion can always be undone), and
# every decision is recorded with the session that made it.
def _check_run_id(run_id: str) -> None:
    if not RUN_ID.fullmatch(run_id):
        raise HTTPException(404, "run not found")


@app.post("/api/runs/{run_id}/approve")
async def api_approve(run_id: str, body: Approval, request: Request):
    _check_run_id(run_id)
    _check_live()
    from agent import promote
    try:
        out = await asyncio.to_thread(promote.approve, run_id, body.artifact_hash, _approver(body, request), body.note)
    except PermissionError as e:  # PromotionRefused: wrong state, hash mismatch, guard, name collision
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "approved", {"approver": body.approver, "artifact_hash": body.artifact_hash[:12],
                                    "status": (out or {}).get("status") if isinstance(out, dict) else None}, run_id)
    return out


@app.post("/api/runs/{run_id}/reject")
async def api_reject(run_id: str, body: Decision, request: Request):
    _check_run_id(run_id)
    from agent import promote
    from agent.context import StateError
    try:
        out = await asyncio.to_thread(promote.reject, run_id, _approver(body, request), body.note)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "rejected", {"approver": body.approver}, run_id)
    return out


@app.post("/api/runs/{run_id}/rollback")
async def api_rollback(run_id: str, body: Decision, request: Request):
    _check_run_id(run_id)
    _check_kill_switch()  # not the budget: undoing a bad promotion must work after the day's limit is reached
    from agent import promote
    from agent.context import StateError
    try:
        out = await asyncio.to_thread(promote.rollback, run_id)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "rolled_back", {"approver": body.approver}, run_id)
    return out


# ------------------------------------------------------------------------------------------------- ops
class FaultRequest(BaseModel):
    fault_type: str
    seed: int = 0


class OpsReset(BaseModel):
    pass


@app.post("/api/ops/inject")
async def api_ops_inject(body: FaultRequest, request: Request):
    """Planting a fault starts a billable dev pipeline update: the kill switch and the daily budget gate it."""
    from agent import faults
    ds = _check_ops(request)
    if body.fault_type not in faults.FAULT_TYPES:
        raise HTTPException(400, f"fault_type must be one of {', '.join(faults.FAULT_TYPES)}")
    _check_live()
    try:
        out = await asyncio.to_thread(faults.inject, body.fault_type, seed=int(body.seed), dataset_id=ds.id)
    except faults.FaultError as e:
        raise HTTPException(409, str(e))
    _remember(request, "fault_injected", {"fault_type": body.fault_type,
                                          "file": str((out or {}).get("file") or "").split("/")[-1]})
    return out


@app.post("/api/ops/reset")
async def api_ops_reset(body: OpsReset, request: Request):
    ds = _check_ops(request)
    _check_live()
    from agent import faults
    try:
        out = await asyncio.to_thread(faults.reset, dataset_id=ds.id)
    except faults.FaultError as e:
        raise HTTPException(409, str(e))
    _remember(request, "fault_reset", {"removed": len((out or {}).get("removed_files") or [])})
    return out


DEV_STATUS_TTL_S = 10
_dev_status: dict = {}


def _dev_pipeline_status(which: str = "dev") -> dict:
    """Pipelines REST API (does not wake the SQL warehouse), cached a few seconds against page polling."""
    now = time.monotonic()
    hit = _dev_status.get(which)
    if hit and hit[0] + DEV_STATUS_TTL_S > now:
        return hit[1]
    from mcp_server.tools.pipelines import get_pipeline_status
    try:
        s = get_pipeline_status.__wrapped__(which)
        value = {"name": getattr(s, "name", None), "state": s.state, "updates": [u.model_dump() for u in s.updates[:3]],
                 "last_error": s.last_error}
    except Exception as e:
        value = {"error": f"{type(e).__name__}: {str(e)[:200]}"}
    _dev_status[which] = (now, value)
    return value


@app.get("/api/ops/status")
async def api_ops_status(request: Request):
    from agent import faults
    try:  # the warehouse query is cached like History (until this process writes, or 30 min); errors are not cached
        ds = _dataset(request).id
        view: dict = {"faults": await asyncio.to_thread(_cached, f"ops:faults:{ds}", lambda: faults.active_faults(ds))}
    except Exception as e:
        view = {"faults": [], "faults_error": f"could not read faults: {type(e).__name__}"}
    dev, prod = await asyncio.gather(asyncio.to_thread(_dev_pipeline_status, "dev"),
                                     asyncio.to_thread(_dev_pipeline_status, "prod"))
    return {**view, "fault_types": list(faults.FAULT_TYPES), "dev": dev, "prod": prod}


@app.get("/api/ops/run")
async def api_ops_run(req: Request, ticket: str | None = None, request: str = "", critic: bool = True):
    request = _check_request(request) if request.strip() else ""
    ds = _check_ops(req).id
    _use_ticket(ticket, "ops")
    from agent.orchestrator import run_ops
    sid = _sid(req)

    async def work(emit):
        await run_ops(request[:2000], emit=emit, use_critic=critic, session_id=sid, dataset_id=ds)
    return _sse(work, "ops", None, sid)


@app.post("/api/ops/runs/{run_id}/approve")
async def api_ops_approve(run_id: str, body: Approval, request: Request):
    _check_run_id(run_id)
    from agent import promote
    try:
        out = await asyncio.to_thread(promote.approve_ops, run_id, body.artifact_hash, _approver(body, request),
                                      body.note)
    except PermissionError as e:  # PromotionRefused: wrong mode/state, hash mismatch
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "approved", {"approver": body.approver, "artifact_hash": body.artifact_hash[:12]}, run_id)
    return out


@app.post("/api/ops/runs/{run_id}/reject")
async def api_ops_reject(run_id: str, body: Decision, request: Request):
    _check_run_id(run_id)
    from agent import promote
    from agent.context import StateError
    try:
        out = await asyncio.to_thread(promote.reject_ops, run_id, _approver(body, request), body.note)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    _remember(request, "rejected", {"approver": body.approver}, run_id)
    return out


DEEP_HEALTH_TTL_S = 30      # success and failure are both cached: a monitor can't keep the warehouse awake or hammer it
DEEP_HEALTH_TIMEOUT_S = 25  # waking a stopped serverless warehouse can take most of this
_deep_health: dict = {}


def _probe_databricks() -> tuple[int, dict]:
    """SELECT 1 as agent-sp (the app's own identity). Any failure, even missing credentials, means "unavailable"."""
    now = time.monotonic()
    hit = _deep_health.get("probe")
    if hit and now - hit[0] < DEEP_HEALTH_TTL_S:
        return hit[1]
    from mcp_server.databricks_client import client
    try:
        client().sql("SELECT 1", max_rows=1, timeout_s=DEEP_HEALTH_TIMEOUT_S)
        value = (200, {"status": "ok", "databricks": "ok"})
    except Exception as e:
        reason = f"{type(e).__name__}: {_short_reason(e)}"
        log.warning("deep health: Databricks unavailable (%s)", reason)
        value = (503, {"status": "degraded", "databricks": "unavailable", "detail": reason})
    _deep_health["probe"] = (now, value)
    return value


@app.get("/health")  # Cloud Run reserves paths ending in "z" (Pulse learned this with /healthz)
async def health(deep: bool = False):
    """Plain: the process is up (no Databricks call; Cloud Run's probe). deep=1: also SELECT 1 on the warehouse, so a
    monitor or the smoke test can tell "app up, Databricks down" apart. It wakes the warehouse; cached 30 s."""
    if not deep:
        return {"ok": True}
    status, body = await asyncio.to_thread(_probe_databricks)
    return JSONResponse(body, status_code=status)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), proxy_headers=True,
                forwarded_allow_ips="*")
