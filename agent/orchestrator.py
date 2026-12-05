"""The generator/critic loop, readable in one file (brief §2).

BUILD:   spec (confirmed by the human) -> [builder -> fast checker -> critic] x <= 3 rounds -> slow checker
         -> awaiting_approval -> (human) -> promote
EXPLORE: explorer -> re-run its evidence SQL through the guard -> answer with the numbers verified

Every limit is enforced here: MAX_ROUNDS builder rounds (checker or critic failures each cost a round), a token
budget and a wall-clock deadline. Hitting any of them escalates to the human with the full evidence trail.
"""
import asyncio
import json

import config
from agent import builder, critic
from agent.artifacts import CheckResult
from agent.checker import fast, slow
from agent.context import Emit, RunContext
from agent.llm import span, trace_url
from agent.spec import RequestSpec
from mcp_server.databricks_client import client


async def propose_spec(request: str, emit: Emit = None) -> tuple[RunContext, list[str]]:
    """Step 1 of a build: extract a typed spec for the human to confirm or edit."""
    ctx = RunContext.new("build", request, emit=emit)
    with span("propose_spec", "CHAIN", {"request": request}) as s:
        ctx.trace_id = getattr(s, "trace_id", None)
        spec, problems = await builder.extract_spec(ctx)
    ctx.spec = spec
    await ctx.event("spec", {"spec": spec.model_dump(mode="json"), "problems": problems})
    ctx.set_status("awaiting_spec_confirmation", problems=problems)
    ctx.flush()
    return ctx, problems


async def run_build(run_id: str, spec: RequestSpec, emit: Emit = None, use_critic: bool = True,
                    run_slow_tier: bool = True) -> RunContext:
    """Step 2: build against the confirmed spec until checks + critic pass, then wait for human approval."""
    ctx = RunContext.load(run_id)
    ctx.emit, ctx.spec = emit, spec
    ctx.set_status("building")
    feedback: list | None = None
    art = None
    with span("run_build", "CHAIN", {"run_id": run_id, "request": ctx.request}) as root:
        ctx.trace_id = ctx.trace_id or getattr(root, "trace_id", None)
        for round_no in range(1, config.MAX_ROUNDS + 1):
            ctx.round = round_no
            # 1. Builder (Gemini, tools via our MCP server)
            art = await builder.build(ctx, feedback, art)
            ctx.add_artifacts(art)
            await ctx.event("artifacts", {"artifacts": art.model_dump()})

            # 2. Fast checker (code, no LLM)
            with span(f"fast_checker_r{ctx.round}", "TOOL"):
                checks = await asyncio.to_thread(fast.run_fast, client(), art, spec, ctx.run_id)
            ctx.add_checks(checks)
            await ctx.event("checks", {"tier": "fast", "checks": [c.model_dump() for c in checks]})
            ctx.flush()
            if failed := fast.failed(checks):
                feedback = failed
                if (why := ctx.over_budget(config.TOKEN_BUDGET, config.RUN_DEADLINE_S)):
                    return await _escalate(ctx, why)
                continue

            # 3. Critic (DeepSeek; sees only request, spec, artifacts, check results)
            if use_critic:
                verdict = await critic.review(ctx, spec, art, checks)
                ctx.verdicts[ctx.round] = verdict.model_dump()
                await ctx.event("critic", verdict.model_dump())
                if verdict.verdict == "revise":
                    if not verdict.issues:  # the critic itself failed
                        return await _escalate(ctx, verdict.summary)
                    feedback = [i.model_dump() for i in verdict.high()]
                    if (why := ctx.over_budget(config.TOKEN_BUDGET, config.RUN_DEADLINE_S)):
                        return await _escalate(ctx, why)
                    continue

            # 4. Slow checker (dev pipeline: guard, validate, update this dataset, expectations)
            if run_slow_tier:
                await ctx.event("stage", {"stage": "pipeline", "text": "Writing the dev pipeline file, validating, "
                                                                       "running the update (1-3 min)"})
                with span("slow_checker", "TOOL"):
                    slow_checks = await asyncio.to_thread(slow.run_slow, art, ctx.run_id, ctx.request)
                ctx.add_checks(slow_checks)
                await ctx.event("checks", {"tier": "slow", "checks": [c.model_dump() for c in slow_checks]})
                if failed := [c for c in slow_checks if not c.passed]:
                    feedback = failed
                    slow.remove_dev_file(art)
                    continue

            ctx.result = {"output_name": art.output_name, "critic": ctx.verdicts.get(ctx.round),
                          "trace_url": trace_url(ctx.trace_id)}
            ctx.set_status("awaiting_approval")
            await ctx.event("done", {"status": ctx.status, "summary": ctx.summary()})
            await asyncio.to_thread(fast.drop_scratch, client(), ctx.run_id)
            ctx.flush()
            return ctx
    if art is not None:
        slow.remove_dev_file(art)
    return await _escalate(ctx, f"still failing after {config.MAX_ROUNDS} rounds")


async def _escalate(ctx: RunContext, why: str) -> RunContext:
    last = ctx.checks.get(ctx.round, [])
    ctx.result = {"escalation": why, "failing_checks": [c.model_dump() for c in last if not c.passed],
                  "critic": ctx.verdicts.get(ctx.round), "trace_url": trace_url(ctx.trace_id)}
    ctx.set_status("escalated", reason=why)
    await ctx.event("done", {"status": "escalated", "reason": why, "summary": ctx.summary()})
    await asyncio.to_thread(fast.drop_scratch, client(), ctx.run_id)
    ctx.flush()
    return ctx


async def run_explore(question: str, emit: Emit = None) -> RunContext:
    ctx = RunContext.new("explore", question, emit=emit)
    with span("run_explore", "CHAIN", {"question": question}) as root:
        ctx.trace_id = getattr(root, "trace_id", None)
        ctx.round = 1
        ans = await builder.explore(ctx)
        verified, details = await asyncio.to_thread(_verify_answer, ans)
        ctx.add_checks([CheckResult(name="evidence_reproduces_numbers", passed=verified, details=details,
                                    evidence_sql=ans.evidence_sql)])
    ctx.result = {"answer": ans.model_dump(), "verified": verified, "details": details,
                  "trace_url": trace_url(ctx.trace_id)}
    ctx.set_status("answered" if verified else "answered_unverified")
    await ctx.event("done", {"status": ctx.status, "summary": ctx.summary()})
    ctx.flush()
    return ctx


def _verify_answer(ans: builder.Answer) -> tuple[bool, str]:
    """Re-run the explorer's evidence SQL (guarded, read-only) and check every number in the answer appears in it."""
    if not ans.numbers:
        return True, "no numbers claimed"
    if not ans.evidence_sql.strip():
        return False, "numbers claimed without evidence SQL"
    from mcp_server.tools.sql import run_sql_readonly
    r = run_sql_readonly.__wrapped__(ans.evidence_sql, 50)
    if not r.ok:
        return False, f"evidence SQL failed: {r.error}"
    values = []
    for row in r.rows:
        for v in row:
            try:
                values.append(float(v))
            except (TypeError, ValueError):
                pass

    def found(n: float) -> bool:
        return any(abs(v - n) <= max(0.006 * abs(n), 0.01) for v in values) or any(
            abs(v * 100 - n) <= max(0.006 * abs(n), 0.01) for v in values)  # a share shown as a percentage
    missing = [n for n in ans.numbers if not found(n)]
    return (not missing, f"numbers not found in the evidence result: {missing}" if missing
            else f"all {len(ans.numbers)} numbers reproduced by the evidence SQL ({r.row_count} rows)")


def load_summary(run_id: str) -> dict:
    return RunContext.load(run_id).summary()


def history(limit: int = 50) -> list[dict]:
    rows = client().sql(f"SELECT run_id, mode, status, CAST(ts AS STRING), payload FROM {config.AGENT_OPS}.runs_current "
                        f"ORDER BY ts DESC LIMIT {int(limit)}", max_rows=limit).rows
    out = []
    for run_id, mode, status, ts, payload in rows:
        p = json.loads(payload)
        out.append({"run_id": run_id, "mode": mode, "status": status, "ts": ts, "request": p.get("request", "")[:200],
                    "rounds": p.get("rounds"), "usage": p.get("usage"), "seconds": p.get("seconds"),
                    "trace_url": (p.get("result") or {}).get("trace_url")})
    return out
