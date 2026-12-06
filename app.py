"""Lakehouse Agent web app (FastAPI + Jinja2 + plain JS) and the MCP server at /mcp.

Pages:  /  (what it is, who it's for, how to use)   /build   /explore   /ops   /history   /runs/{id}
API:    POST /api/spec                 extract a typed spec from a request (passcode)
        POST /api/runs/{id}/confirm    store the human-confirmed spec (passcode)
        GET  /api/runs/{id}/build      SSE: run the generator/critic loop (passcode); the run executes inside this
                                       request, because Cloud Run throttles CPU once a response has returned
        GET  /api/explore              SSE: answer a data question (passcode)
        GET  /api/runs, /api/runs/{id} history and one run's full record (no passcode: replay is free), including
                                       the exact prod file an approval would ship and its artifact_hash
        POST /api/runs/{id}/approve | /reject | /rollback
                                       human decision (APPROVE_PASSCODE, separate from the run passcode); approve
                                       must send the artifact_hash it was shown and promotes to prod
        POST /api/ops/inject | /reset  fault injection into DEV source data / undo it (APPROVE_PASSCODE; billable dev
                                       pipeline updates)
        GET  /api/ops/status           active faults + dev pipeline status (no passcode, cached)
        GET  /api/ops/run              SSE: an ops investigation (stream ticket, purpose "ops")
        POST /api/ops/runs/{id}/approve | /reject   ops decision (APPROVE_PASSCODE): resolved in dev, nothing to prod
Run states move only along agent.context.TRANSITIONS; a request that doesn't fit the current state gets 409.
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
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

import config
from mcp_server.server import mcp_app

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
log = logging.getLogger("lakehouse")
WEB = Path(__file__).parent / "web"

app = FastAPI(title="Lakehouse Agent", lifespan=mcp_app.lifespan)
app.mount("/mcp", mcp_app)
app.mount("/static", StaticFiles(directory=WEB / "static"), name="static")
templates = Jinja2Templates(directory=WEB / "templates")

SAMPLES = {
    "build": "Create a daily table of airport pickups (JFK, LGA, EWR) for Jan to Jun 2024 with trip count, median "
             "fare, and average tip percentage. Keep trips with null passenger_count. Exclude fares <= 0. Use "
             "snake_case column names.",
    "explore": "How many trips in March 2024 had a negative fare, and what share of all March trips is that?",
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


# ------------------------------------------------------------------------------------------------- guards
def _check_live(passcode: str | None) -> None:
    """Live runs spend credits: passcode, kill switch and a daily cap."""
    if config.KILL_SWITCH:
        raise HTTPException(503, "Live runs are switched off. Replay a recorded run from History.")
    if not config.RUN_PASSCODE or not hmac.compare_digest(passcode or "", config.RUN_PASSCODE):
        raise HTTPException(403, "Wrong or missing passcode. Recorded runs can be replayed from History without one.")
    from mcp_server.databricks_client import client
    # Each spec extraction / explore writes one 'created' row and each build one 'building' row, at start.
    n = client().scalar(f"SELECT count(*) FROM {config.AGENT_OPS}.runs "
                        f"WHERE status IN ('created', 'building') AND ts >= current_date()") or 0
    if int(n) >= config.MAX_LIVE_RUNS_PER_DAY:
        raise HTTPException(429, f"Daily limit of {config.MAX_LIVE_RUNS_PER_DAY} live runs reached.")


def _check_approver(passcode: str | None) -> None:
    """Approve / reject / rollback use their own secret, never the (published) run passcode."""
    if not config.APPROVE_PASSCODE:
        raise HTTPException(503, "Approvals are disabled on this deployment (APPROVE_PASSCODE is not set).")
    if not hmac.compare_digest(passcode or "", config.APPROVE_PASSCODE):
        raise HTTPException(403, "Wrong or missing approval passcode.")


_background: set[asyncio.Task] = set()  # runs whose browser went away keep a strong reference until they finish


def _sse(work) -> StreamingResponse:
    """Run `work(emit)` and stream its events as server-sent events. A client disconnect does NOT cancel the run:
    it finishes (and records its final status) on its own; the History page shows the result."""
    queue: asyncio.Queue = asyncio.Queue()

    async def emit(event: dict) -> None:
        await queue.put(event)

    async def runner():
        try:
            await work(emit)
        except Exception as e:
            log.exception("run failed")
            await queue.put({"type": "error", "message": f"{type(e).__name__}: {str(e)[:400]}"})
        finally:
            await queue.put({"type": "end"})

    async def stream():
        task = asyncio.create_task(runner())
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                yield f"data: {json.dumps(event, default=str)}\n\n"
                if event["type"] == "end":
                    break
        finally:
            if not task.done():
                _background.add(task)
                task.add_done_callback(_background.discard)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ------------------------------------------------------------------------------------------------- pages
def _static_version() -> str:
    """Content hash of the front-end files. Pages link /static/app.js?v=<this>, so a browser never runs a cached
    app.js from an older deploy (that once sent approvals without the artifact hash)."""
    h = hashlib.sha256()
    for f in sorted((WEB / "static").glob("*")):
        h.update(f.read_bytes())
    return h.hexdigest()[:12]


STATIC_V = _static_version()


def _page(request: Request, name: str, **ctx) -> HTMLResponse:
    resp = templates.TemplateResponse(request, name, {"samples": SAMPLES, "catalog": config.CATALOG,
                                                      "static_v": STATIC_V, **ctx})
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return _page(request, "index.html")


@app.get("/build", response_class=HTMLResponse)
async def build_page(request: Request):
    return _page(request, "build.html")


@app.get("/explore", response_class=HTMLResponse)
async def explore_page(request: Request):
    return _page(request, "explore.html")


@app.get("/ops", response_class=HTMLResponse)
async def ops_page(request: Request):
    from agent.faults import FAULT_TYPES
    from agent.ops import DEFAULT_REQUEST
    return _page(request, "ops.html", fault_types=FAULT_TYPES, ops_request=DEFAULT_REQUEST)


@app.get("/history", response_class=HTMLResponse)
async def history_page(request: Request):
    return _page(request, "history.html")


@app.get("/runs/{run_id}", response_class=HTMLResponse)
async def run_page(request: Request, run_id: str):
    return _page(request, "run.html", run_id=run_id)


# ------------------------------------------------------------------------------------------------- API
class SpecRequest(BaseModel):
    request: str
    passcode: str | None = None


class ConfirmRequest(BaseModel):
    spec: dict
    passcode: str | None = None


class Decision(BaseModel):
    passcode: str | None = None
    approver: str = "analyst"
    note: str = ""


@app.post("/api/spec")
async def api_spec(body: SpecRequest):
    _check_live(body.passcode)
    if not body.request.strip():
        raise HTTPException(400, "Empty request")
    from agent.orchestrator import propose_spec
    ctx, problems = await propose_spec(body.request.strip())
    return {"run_id": ctx.run_id, "spec": ctx.spec.model_dump(mode="json"), "problems": problems}


@app.post("/api/runs/{run_id}/confirm")
async def api_confirm(run_id: str, body: ConfirmRequest):
    _check_live(body.passcode)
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
    if (why := await asyncio.to_thread(name_collision, spec.output_name, client())):
        raise HTTPException(400, f"output_name: {why}; choose another name")

    def set_spec(ctx):
        ctx.spec = spec.model_copy(update={"verbatim_request": ctx.request})  # the request is never edited
    try:
        await asyncio.to_thread(transition, run_id, {"created", "awaiting_spec_confirmation", "spec_confirmed"},
                                "spec_confirmed", set_spec)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")
    return {"ok": True}


# Live streams use EventSource, which can only GET and can't send headers. So the passcode never goes in a URL (it
# would land in access logs and browser history): the page POSTs it for a one-time ticket, valid 60 s, bound to one
# purpose ("build:<run_id>" or "explore"), and opens the stream with the ticket.
TICKET_TTL_S = 60
_tickets: dict[str, tuple[str, float]] = {}


class TicketRequest(BaseModel):
    purpose: str
    passcode: str | None = None


@app.post("/api/stream-ticket")
async def api_stream_ticket(body: TicketRequest):
    if not (body.purpose in ("explore", "ops") or re.fullmatch(r"build:[a-z]+_\d{4}_\d{6}_[0-9a-f]{6}", body.purpose)):
        raise HTTPException(400, "unknown purpose")
    _check_live(body.passcode)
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
async def api_build(run_id: str, ticket: str | None = None, critic: bool = True):
    _use_ticket(ticket, f"build:{run_id}")
    from agent.context import StateError
    from agent.orchestrator import run_build, start_build
    try:  # 'building' is written and flushed before streaming starts, so a second request gets 409
        ctx = await asyncio.to_thread(start_build, run_id)
    except StateError as e:
        raise HTTPException(409, f"{e}. Confirm the spec first; a run is built once.")
    except KeyError:
        raise HTTPException(404, "run not found")

    async def work(emit):
        await run_build(run_id, ctx.spec, emit=emit, use_critic=critic, ctx=ctx)
    return _sse(work)


@app.get("/api/explore")
async def api_explore(q: str, ticket: str | None = None):
    _use_ticket(ticket, "explore")
    from agent.orchestrator import run_explore

    async def work(emit):
        await run_explore(q, emit=emit)
    return _sse(work)


# History/replay are public and must not keep the serverless warehouse awake (review item 8): responses are cached
# until this process writes anything (write_generation changes), or for CACHE_MAX_AGE_S at most (writes from other
# processes, e.g. scripts). Malformed run ids are rejected without a query; "not found" is cached too.
CACHE_MAX_AGE_S = 1800
_cache: "OrderedDict[str, tuple[int, float, int, object]]" = OrderedDict()
RUN_ID = re.compile(r"[a-z]+_\d{4}_\d{6}_[0-9a-f]{6}")


def _cached(key: str, compute):
    from mcp_server.databricks_client import write_generation
    gen, now = write_generation(), time.monotonic()
    hit = _cache.get(key)
    if hit and hit[0] == gen and now - hit[1] < CACHE_MAX_AGE_S:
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


@app.get("/api/runs")
async def api_runs(limit: int = 50):
    from agent.orchestrator import history
    limit = max(1, min(limit, 200))
    return await asyncio.to_thread(_cached, f"runs:{limit}", lambda: history(limit))


@app.get("/api/runs/{run_id}")
async def api_run(run_id: str):
    from mcp_server.databricks_client import client
    if not RUN_ID.fullmatch(run_id):
        raise HTTPException(404, "run not found")

    def load():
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
        return {"run_id": run_id, "mode": run[0][0], "status": run[0][1], "ts": run[0][2],
                "summary": summary, **_approval_view(db, run_id, summary),
                "events": [{"seq": int(s), "ts": ts, "type": k, **json.loads(pl)} for s, ts, k, pl in events],
                "statuses": [{"seq": int(s), "ts": ts, "status": st} for s, ts, st in status_rows],
                "decision": ({"decision": decision[0][0], "approver": decision[0][1], "ts": decision[0][2]}
                             if decision else None)}
    return await asyncio.to_thread(_cached, f"run:{run_id}", load)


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


@app.post("/api/runs/{run_id}/approve")
async def api_approve(run_id: str, body: Approval):
    _check_approver(body.passcode)
    from agent import promote
    try:
        return await asyncio.to_thread(promote.approve, run_id, body.artifact_hash, body.approver, body.note)
    except PermissionError as e:  # PromotionRefused: wrong state, hash mismatch, guard, name collision
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")


@app.post("/api/runs/{run_id}/reject")
async def api_reject(run_id: str, body: Decision):
    _check_approver(body.passcode)
    from agent import promote
    from agent.context import StateError
    try:
        return await asyncio.to_thread(promote.reject, run_id, body.approver, body.note)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")


@app.post("/api/runs/{run_id}/rollback")
async def api_rollback(run_id: str, body: Decision):
    _check_approver(body.passcode)
    from agent import promote
    from agent.context import StateError
    try:
        return await asyncio.to_thread(promote.rollback, run_id)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")


# ------------------------------------------------------------------------------------------------- ops
class FaultRequest(BaseModel):
    fault_type: str
    seed: int = 0
    passcode: str | None = None


class OpsReset(BaseModel):
    passcode: str | None = None


def _check_ops_write(passcode: str | None) -> None:
    """Injecting and resetting start billable dev pipeline updates: approval passcode, and the kill switch."""
    _check_approver(passcode)
    if config.KILL_SWITCH:
        raise HTTPException(503, "Live runs are switched off.")


@app.post("/api/ops/inject")
async def api_ops_inject(body: FaultRequest):
    _check_ops_write(body.passcode)
    from agent import faults
    if body.fault_type not in faults.FAULT_TYPES:
        raise HTTPException(400, f"fault_type must be one of {', '.join(faults.FAULT_TYPES)}")
    try:
        return await asyncio.to_thread(faults.inject, body.fault_type, seed=int(body.seed))
    except faults.FaultError as e:
        raise HTTPException(409, str(e))


@app.post("/api/ops/reset")
async def api_ops_reset(body: OpsReset):
    _check_ops_write(body.passcode)
    from agent import faults
    try:
        return await asyncio.to_thread(faults.reset)
    except faults.FaultError as e:
        raise HTTPException(409, str(e))


DEV_STATUS_TTL_S = 10
_dev_status: dict = {}


def _dev_pipeline_status() -> dict:
    """Pipelines REST API (does not wake the SQL warehouse), cached a few seconds against page polling."""
    now = time.monotonic()
    if _dev_status.get("at", -1e9) + DEV_STATUS_TTL_S > now:
        return _dev_status["value"]
    from mcp_server.tools.pipelines import get_pipeline_status
    try:
        s = get_pipeline_status.__wrapped__("dev")
        value = {"state": s.state, "updates": [u.model_dump() for u in s.updates[:3]], "last_error": s.last_error}
    except Exception as e:
        value = {"error": f"{type(e).__name__}: {str(e)[:200]}"}
    _dev_status.update(at=now, value=value)
    return value


@app.get("/api/ops/status")
async def api_ops_status():
    from agent import faults
    try:  # the warehouse query is cached like History (until this process writes, or 30 min); errors are not cached
        view: dict = {"faults": await asyncio.to_thread(_cached, "ops:faults", faults.active_faults)}
    except Exception as e:
        view = {"faults": [], "faults_error": f"could not read faults: {type(e).__name__}"}
    return {**view, "fault_types": list(faults.FAULT_TYPES), "dev": await asyncio.to_thread(_dev_pipeline_status)}


@app.get("/api/ops/run")
async def api_ops_run(ticket: str | None = None, request: str = "", critic: bool = True):
    _use_ticket(ticket, "ops")
    from agent.orchestrator import run_ops

    async def work(emit):
        await run_ops(request[:2000], emit=emit, use_critic=critic)
    return _sse(work)


@app.post("/api/ops/runs/{run_id}/approve")
async def api_ops_approve(run_id: str, body: Approval):
    _check_approver(body.passcode)
    from agent import promote
    try:
        return await asyncio.to_thread(promote.approve_ops, run_id, body.artifact_hash, body.approver, body.note)
    except PermissionError as e:  # PromotionRefused: wrong mode/state, hash mismatch
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")


@app.post("/api/ops/runs/{run_id}/reject")
async def api_ops_reject(run_id: str, body: Decision):
    _check_approver(body.passcode)
    from agent import promote
    from agent.context import StateError
    try:
        return await asyncio.to_thread(promote.reject_ops, run_id, body.approver, body.note)
    except StateError as e:
        raise HTTPException(409, str(e))
    except KeyError:
        raise HTTPException(404, "run not found")


@app.get("/health")  # Cloud Run reserves paths ending in "z" (Pulse learned this with /healthz)
async def health() -> dict:
    return {"ok": True}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), proxy_headers=True,
                forwarded_allow_ips="*")
