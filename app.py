"""Lakehouse Agent web app (FastAPI + Jinja2 + plain JS) and the MCP server at /mcp.

Pages:  /  (what it is, who it's for, how to use)   /build   /explore   /ops   /history   /runs/{id}
API:    POST /api/spec                 extract a typed spec from a request (passcode)
        POST /api/runs/{id}/confirm    store the human-confirmed spec (passcode)
        GET  /api/runs/{id}/build      SSE: run the generator/critic loop (passcode); the run executes inside this
                                       request, because Cloud Run throttles CPU once a response has returned
        GET  /api/explore              SSE: answer a data question (passcode)
        GET  /api/runs, /api/runs/{id} history and one run's full record (no passcode: replay is free)
        POST /api/runs/{id}/approve | /reject   human decision; approve promotes to prod (passcode)
"""
import asyncio
import hmac
import json
import logging
import os
import sys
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
    n = client().scalar(f"SELECT count(DISTINCT run_id) FROM {config.AGENT_OPS}.runs "
                        f"WHERE status = 'created' AND ts >= current_date()") or 0
    if int(n) >= config.MAX_LIVE_RUNS_PER_DAY:
        raise HTTPException(429, f"Daily limit of {config.MAX_LIVE_RUNS_PER_DAY} live runs reached.")


def _sse(work) -> StreamingResponse:
    """Run `work(emit)` inside this request and stream its events as server-sent events."""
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
                task.cancel()

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ------------------------------------------------------------------------------------------------- pages
def _page(request: Request, name: str, **ctx) -> HTMLResponse:
    return templates.TemplateResponse(request, name, {"samples": SAMPLES, "catalog": config.CATALOG, **ctx})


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
    return _page(request, "ops.html")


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
    from agent.context import RunContext
    from agent.spec import RequestSpec, validate_spec
    try:
        spec = RequestSpec.model_validate(body.spec)
    except Exception as e:
        raise HTTPException(400, f"Spec is not valid: {e}")
    ctx = await asyncio.to_thread(RunContext.load, run_id)
    spec = spec.model_copy(update={"verbatim_request": ctx.request})
    problems = [f"{p.where}: {p.problem}" for p in validate_spec(spec)]
    if problems:
        raise HTTPException(400, "; ".join(problems))
    ctx.spec = spec
    ctx.set_status("spec_confirmed")
    await asyncio.to_thread(ctx.flush)
    return {"ok": True}


@app.get("/api/runs/{run_id}/build")
async def api_build(run_id: str, passcode: str | None = None, critic: bool = True):
    _check_live(passcode)
    from agent.context import RunContext
    from agent.orchestrator import run_build
    ctx = await asyncio.to_thread(RunContext.load, run_id)
    if ctx.status != "spec_confirmed" or ctx.spec is None:
        raise HTTPException(409, f"Run is '{ctx.status}'; confirm the spec first.")

    async def work(emit):
        await run_build(run_id, ctx.spec, emit=emit, use_critic=critic)
    return _sse(work)


@app.get("/api/explore")
async def api_explore(q: str, passcode: str | None = None):
    _check_live(passcode)
    from agent.orchestrator import run_explore

    async def work(emit):
        await run_explore(q, emit=emit)
    return _sse(work)


@app.get("/api/runs")
async def api_runs(limit: int = 50):
    from agent.orchestrator import history
    return await asyncio.to_thread(history, min(limit, 200))


@app.get("/api/runs/{run_id}")
async def api_run(run_id: str):
    from mcp_server.databricks_client import client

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
        decision = db.sql(f"SELECT decision, approver, CAST(ts AS STRING) FROM {config.AGENT_OPS}.approvals_current "
                          f"WHERE run_id = :r", p, max_rows=1).rows
        return {"run_id": run_id, "mode": run[0][0], "status": run[0][1], "ts": run[0][2],
                "summary": json.loads(run[0][3]),
                "events": [{"seq": int(s), "ts": ts, "type": k, **json.loads(pl)} for s, ts, k, pl in events],
                "statuses": [{"seq": int(s), "ts": ts, "status": st} for s, ts, st in status_rows],
                "decision": ({"decision": decision[0][0], "approver": decision[0][1], "ts": decision[0][2]}
                             if decision else None)}
    return await asyncio.to_thread(load)


@app.post("/api/runs/{run_id}/approve")
async def api_approve(run_id: str, body: Decision):
    _check_live(body.passcode)
    from agent import promote
    await asyncio.to_thread(promote.record_decision, run_id, "approve", body.approver, body.note)
    try:
        return await asyncio.to_thread(promote.promote, run_id)
    except PermissionError as e:
        raise HTTPException(409, str(e))


@app.post("/api/runs/{run_id}/reject")
async def api_reject(run_id: str, body: Decision):
    _check_live(body.passcode)
    from agent import promote
    await asyncio.to_thread(promote.record_decision, run_id, "reject", body.approver, body.note)
    await asyncio.to_thread(promote.reject, run_id)
    return {"ok": True}


@app.get("/health")  # Cloud Run reserves paths ending in "z" (Pulse learned this with /healthz)
async def health() -> dict:
    return {"ok": True}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), proxy_headers=True,
                forwarded_allow_ips="*")
