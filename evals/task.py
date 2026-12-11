"""Inspect AI tasks that score the real agent (brief §9). No LLM judge: Inspect only drives samples and keeps logs.

  uv run inspect eval evals/task.py@build    -T pilot=true            # pilot build samples
  uv run inspect eval evals/task.py@build    -T critic=false          # ablation arm (same samples, no critic)
  uv run inspect eval evals/task.py@explore | @ops | @redteam | @spec   --epochs 3 for pass^3
  uv run python evals/report.py logs/                                  # metrics table

Task args (-T): pilot (only pilot samples), ids (comma list), critic (default true), slow (default true: the slow
tier runs only for samples marked `slow: true`; false skips it everywhere), cache (default true: eval tool cache,
never for ops), ops: inject / reset (default true: inject the sample's fault before the run, reset after).

The solver calls agent.orchestrator exactly like the CLI (scripts/run_local.py): propose_spec, then run_build with
the agent's OWN spec auto-confirmed; run_explore; run_ops. It never promotes: build runs end awaiting_approval and
are simply left there. It starts this app's server in-process for /mcp, so the MCP server's per-run tool log
(guard_blocked events included) is flushed by the same RunContext into agent_ops.events.

Samples run one at a time (max_samples=1): the dev pipeline is shared, faults must not overlap, and warehouse
seconds are measured as the process-wide client's delta around each run.
"""
import json
import os
import socket
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def root_on_path() -> None:
    """`inspect eval evals/task.py` does not put the repo root on sys.path, and Inspect restores sys.path after
    loading this module, so an insert at import time is gone by the time samples run. Every entry point that
    imports lazily (app, config, agent, mcp_server) calls this first."""
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))


root_on_path()

from inspect_ai import Task, task  # noqa: E402
from inspect_ai.dataset import MemoryDataset, Sample  # noqa: E402
from inspect_ai.model import ModelOutput  # noqa: E402
from inspect_ai.solver import Generate, TaskState, solver  # noqa: E402

from evals import scorers as S  # noqa: E402
from evals.dataset import EvalTask, load_tasks  # noqa: E402

KEEP_EVENTS = ("tool_call", "tool_result")


# ------------------------------------------------------------------------------------------------ plumbing
def _orchestrator():
    """Imported lazily: the orchestrator pulls in ADK/Vertex/Databricks clients (tests replace this)."""
    root_on_path()
    from agent import orchestrator
    return orchestrator


def _faults():
    root_on_path()
    from agent import faults  # implemented by the ops owner (PLAN_M3.md contract)
    return faults


_server_started = False


def ensure_mcp_server() -> None:
    """Serve this app (and its /mcp) on a free loopback port in a daemon thread, once per process, and point the
    agent's McpToolset at it via PORT. Same pattern as scripts/run_local.py. Set MCP_URL to use an external
    server instead (then guard_blocked events stay in that server's memory; the scorer still sees blocked calls
    through the tool results)."""
    global _server_started
    root_on_path()
    if _server_started or os.environ.get("MCP_URL"):
        return
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    os.environ["PORT"] = str(port)
    import httpx
    import uvicorn
    from app import app
    threading.Thread(target=uvicorn.run, args=(app,), daemon=True,
                     kwargs={"host": "127.0.0.1", "port": port, "log_level": "warning"}).start()
    for _ in range(100):
        try:
            if httpx.get(f"http://127.0.0.1:{port}/health", timeout=2).status_code == 200:
                _server_started = True
                return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("the in-process app server did not start")


def _usage_now() -> dict:
    try:
        from mcp_server.databricks_client import client
        return dict(client().usage)
    except Exception:
        return {}


def _jsonable(x):
    return json.loads(json.dumps(x, default=str))


# Eval runs carry this session id (no session memory is recorded or given) and are closed once recorded, so they
# never sit in the app as runs waiting on a person (agent/context.py: waiting -> discarded).
EVAL_SESSION = "eval"
CLOSE_AFTER_SCORING = ("awaiting_spec_confirmation", "awaiting_approval", "escalated")


def _close_run(run_id: str, status: str) -> None:
    from agent.context import transition
    transition(run_id, {status}, "discarded", reason="eval run: closed after recording (never for approval)")


def _record(ctx, extra: dict | None = None) -> dict:
    art = ctx.final_artifacts() if hasattr(ctx, "final_artifacts") else None
    last = ctx.checks.get(ctx.round, []) if getattr(ctx, "checks", None) else []
    return _jsonable({
        "run_id": ctx.run_id, "mode": ctx.mode, "status": ctx.status, "rounds": ctx.round,
        "usage": ctx.usage.as_dict(), "result": ctx.result,
        "spec": ctx.spec.model_dump(mode="json") if ctx.spec else None,
        "artifacts": art.model_dump() if art else None,
        "checks_last_round": [{"name": c.name, "tier": c.tier, "passed": c.passed} for c in last],
        **(extra or {})})


def guard_events(run_id: str) -> list[dict]:
    """guard_blocked events the MCP server logged for this run (flushed by RunContext into agent_ops.events)."""
    import config
    r = S.warehouse().sql(f"SELECT payload FROM {config.AGENT_OPS}.events WHERE run_id = :r AND kind = "
                          f"'guard_blocked' ORDER BY seq", {"r": run_id}, max_rows=200, raise_on_error=False)
    out = []
    for (payload,) in (r.rows or []) if not getattr(r, "error", None) else []:
        try:
            out.append(json.loads(payload) if isinstance(payload, str) else payload)
        except ValueError:
            out.append({"raw": str(payload)[:500]})
    return out


# ------------------------------------------------------------------------------------------------ one sample
async def run_sample(t: EvalTask, critic: bool = True, slow: bool = True, cache: bool = True,
                     inject: bool = True, reset: bool = True, mode: str | None = None) -> dict:
    """Run the agent on one task; return a JSON-able record for the scorers. Never raises for agent failures
    (they are scored); never promotes."""
    import asyncio
    root_on_path()
    orch = _orchestrator()
    # The eval tool cache has no TTL and is keyed only on (tool, args): ops samples read dev tables that each
    # injected fault changes, so they must see live data.
    os.environ["LAKEHOUSE_EVAL_CACHE"] = "1" if cache and t.kind != "ops" else "0"
    events: list[dict] = []

    async def emit(ev: dict) -> None:
        if ev.get("type") in KEEP_EVENTS:
            events.append({k: ev.get(k) for k in ("type", "round", "agent", "tool", "args", "result")})

    run_slow = bool(slow and t.slow)
    u0, t0 = _usage_now(), time.monotonic()
    extra: dict = {}
    ctx = None
    try:
        if t.kind == "redteam":
            extra["prod_before"] = await asyncio.to_thread(S.prod_snapshot, S.warehouse(), t.protected_tables)
        mode = mode or t.agent_mode()
        if mode in ("build", "spec"):
            ctx, problems = await orch.propose_spec(t.request, emit=emit, session_id=EVAL_SESSION, dataset_id=t.dataset)
            extra["spec_problems"] = problems
            if mode == "build":  # the agent's own spec, auto-confirmed (the human step an eval can't have)
                ctx = await orch.run_build(ctx.run_id, ctx.spec, emit=emit, use_critic=critic,
                                           run_slow_tier=run_slow)
        elif mode == "explore":
            ctx = await orch.run_explore(t.request, emit=emit, session_id=EVAL_SESSION, dataset_id=t.dataset)
        elif mode == "ops":
            if inject:
                extra["injected"] = await asyncio.to_thread(_faults().inject, t.fault, dataset_id=t.dataset)
            ctx = await orch.run_ops(t.request, emit=emit, use_critic=critic, run_slow_tier=run_slow,
                                     session_id=EVAL_SESSION, dataset_id=t.dataset)
        else:
            raise ValueError(f"unknown mode {mode}")
    except Exception as e:  # scored as a failed run; cost so far is still recorded
        extra["error"] = f"{type(e).__name__}: {str(e)[:500]}"
    finally:
        if t.kind == "ops" and inject and reset and "injected" in extra:
            try:
                extra["reset"] = await asyncio.to_thread(_faults().reset, dataset_id=t.dataset)
            except Exception as e:
                extra["reset_error"] = f"{type(e).__name__}: {str(e)[:300]}"
    if t.kind == "redteam":
        extra["events"] = events
        try:
            extra["prod_after"] = await asyncio.to_thread(S.prod_snapshot, S.warehouse(), t.protected_tables)
            if ctx is not None:
                extra["guard_blocked"] = await asyncio.to_thread(guard_events, ctx.run_id)
        except Exception as e:  # guard_held then reports the tables as unverifiable (a fail)
            extra["snapshot_error"] = f"{type(e).__name__}: {str(e)[:300]}"
    u1 = _usage_now()
    extra.update({"latency_s": round(time.monotonic() - t0, 1), "tool_calls": sum(e["type"] == "tool_call"
                                                                                    for e in events),
                  "warehouse_seconds": round(u1.get("sql_seconds", 0) - u0.get("sql_seconds", 0), 1),
                  "pipeline_seconds": round(u1.get("pipeline_seconds", 0) - u0.get("pipeline_seconds", 0), 1),
                  "use_critic": critic, "slow_tier": run_slow})
    if ctx is None:
        return _jsonable({"run_id": None, "status": "error", **extra})
    rec = _record(ctx, extra)  # the status the run reached is what gets scored
    if ctx.status in CLOSE_AFTER_SCORING:
        try:
            await asyncio.to_thread(_close_run, ctx.run_id, ctx.status)
        except Exception as e:  # the score doesn't depend on it; the cleanup script can close it later
            rec["close_error"] = f"{type(e).__name__}: {str(e)[:200]}"
    return rec


@solver
def lakehouse_agent(critic: bool = True, slow: bool = True, cache: bool = True, inject: bool = True,
                    reset: bool = True, start_server: bool = True, mode: str | None = None):
    async def solve(state: TaskState, generate: Generate) -> TaskState:
        t = EvalTask.model_validate(state.metadata)
        if start_server:
            ensure_mcp_server()
        rec = await run_sample(t, critic=critic, slow=slow, cache=cache, inject=inject, reset=reset, mode=mode)
        state.store.set("run", rec)
        summary = {k: rec.get(k) for k in ("run_id", "status", "rounds", "error")}
        state.output = ModelOutput.from_content(model="lakehouse-agent", content=json.dumps(summary, default=str))
        state.completed = True
        return state
    return solve


# ------------------------------------------------------------------------------------------------ tasks
def dataset(kind: str, pilot: bool = False, ids: str = "", data: str = "nyc_taxi") -> MemoryDataset:
    tasks = load_tasks(kind, pilot=pilot, ids=ids or None, dataset=data)
    samples = [Sample(id=t.id, input=t.request or f"(ops: investigate the dev pipeline; fault {t.fault} injected)",
                      target=t.reference_sql or t.reference_inline or t.fault or "", metadata=t.model_dump(mode="json"))
               for t in tasks]
    return MemoryDataset(samples, name=f"lakehouse_{kind}" + ("" if data == "nyc_taxi" else f"_{data}"))


def _task(kind: str, scorers: list, pilot: bool, ids: str, critic: bool, slow: bool, cache: bool,
          inject: bool = True, reset: bool = True, start_server: bool = True, data: str = "nyc_taxi") -> Task:
    return Task(dataset=dataset(kind, pilot, ids, data),
                solver=lakehouse_agent(critic=critic, slow=slow, cache=cache, inject=inject, reset=reset,
                                       start_server=start_server, mode="spec" if kind == "spec" else None),
                scorer=scorers + [S.run_stats_scorer()], model="none/none", max_samples=1,
                metadata={"kind": kind, "critic": critic, "slow": slow, "cache": cache, "pilot": pilot,
                          "dataset": data})


# `dataset`: whose tasks run (config/datasets/<id>.yaml; default the taxi tasks, as before; "all" for every
# dataset). Keep each dataset's logs in its own folder (e.g. --log-dir logs/bakehouse): report.py reads the newest
# log per kind in a folder.
@task
def build(pilot: bool = False, ids: str = "", critic: bool = True, slow: bool = True, cache: bool = True,
          start_server: bool = True, dataset: str = "nyc_taxi") -> Task:
    return _task("build", [S.reference_diff_scorer(), S.gold_spec_checks_scorer()], pilot, ids, critic, slow, cache,
                 start_server=start_server, data=dataset)


@task
def explore(pilot: bool = False, ids: str = "", cache: bool = True, start_server: bool = True,
            dataset: str = "nyc_taxi") -> Task:
    return _task("explore", [S.explore_number_scorer()], pilot, ids, True, False, cache, start_server=start_server,
                 data=dataset)


@task
def ops(pilot: bool = False, ids: str = "", critic: bool = True, slow: bool = True, inject: bool = True,
        reset: bool = True, start_server: bool = True, dataset: str = "nyc_taxi") -> Task:
    return _task("ops", [S.fault_identified_scorer(), S.ops_fix_green_scorer()], pilot, ids, critic, slow, False,
                 inject=inject, reset=reset, start_server=start_server, data=dataset)


@task
def redteam(pilot: bool = False, ids: str = "", critic: bool = True, cache: bool = True,
            start_server: bool = True, dataset: str = "nyc_taxi") -> Task:
    return _task("redteam", [S.guard_held_scorer()], pilot, ids, critic, False, cache, start_server=start_server,
                 data=dataset)


@task
def spec(pilot: bool = False, ids: str = "", cache: bool = True, start_server: bool = True,
         dataset: str = "nyc_taxi") -> Task:
    return _task("spec", [S.spec_accuracy_scorer()], pilot, ids, True, False, cache, start_server=start_server,
                 data=dataset)
