"""The generator/critic loop, readable in one file (brief §2).

BUILD:   spec (confirmed by the human) -> table facts (code, once) -> [builder -> fast checker -> critic] x <= 3
         rounds -> slow checker
         -> awaiting_approval -> (human) -> promote
EXPLORE: explorer -> re-run its evidence SQL through the guard -> answer with the numbers verified
OPS:     [investigator -> ops prechecks (category vs code's bronze measurements, patch guard) -> critic -> patch
         applied in dev + silver symptom checks] x <= 3 rounds -> awaiting_approval -> (human) -> resolved in dev

Every limit is enforced here: MAX_ROUNDS builder rounds (checker or critic failures each cost a round), a token
budget and a deadline on active time, checked before every phase; each LLM phase also gets the remaining time as
its timeout. Hitting any of them escalates to the human with the full evidence trail.
"""
import asyncio
import json

import config
from agent import builder, critic, datasets, ops, session_memory, table_facts
from agent.artifacts import CheckResult
from agent.checker import fast, ops_checks, slow
from agent.context import TRANSITIONS, Emit, RunContext, StateError, artifact_hash, transition
from agent.llm import span, trace_url
from agent.spec import RequestSpec
from mcp_server.databricks_client import client


_session_writes: set = set()  # strong references to in-flight session-memory writes


async def _started(ctx: RunContext, kind: str) -> None:
    """Record in the person's session that they started this run (no-op without a web session). In the background:
    the run doesn't wait for the insert, and session_memory.record never raises."""
    if not session_memory.remembers(ctx.session_id):
        return
    task = asyncio.create_task(asyncio.to_thread(session_memory.record, ctx.session_id, kind,
                                                 {"request": ctx.request[:1000]}, ctx.run_id))
    _session_writes.add(task)
    task.add_done_callback(_session_writes.discard)


async def _remember(ctx: RunContext) -> None:
    """Give the run its session's note (explorer and spec reader only; agent/session_memory.py)."""
    ctx.memory = await asyncio.to_thread(session_memory.context_for, ctx.session_id, ctx.run_id, ctx.dataset_id)
    if ctx.memory:
        n = sum(line.startswith("- ") for line in ctx.memory.splitlines())
        await ctx.event("stage", {"stage": "memory", "text": f"Remembering {n} earlier result{'s' if n != 1 else ''} "
                                                             f"from this session"})


async def propose_spec(request: str, emit: Emit = None, session_id: str | None = None,
                       dataset_id: str | None = None) -> tuple[RunContext, list[str]]:
    """Step 1 of a build: extract a typed spec for the human to confirm or edit."""
    ctx = RunContext.new("build", request, emit=emit, session_id=session_id, dataset_id=dataset_id)
    await asyncio.to_thread(ctx.flush)  # the 'created' row counts toward the daily cap right away
    await _started(ctx, "spec_requested")
    try:
        await _remember(ctx)
        with span("propose_spec", "CHAIN", {"request": request}) as s:
            ctx.trace_id = getattr(s, "trace_id", None)
            spec, problems = await builder.extract_spec(ctx)
    except BaseException as e:
        await _fail(ctx, e)
        raise
    # the dataset's gold prefix (e.g. bakehouse_), so two datasets can never promote to the same table name
    spec = spec.model_copy(update={"output_name": datasets.gold_name(ctx.dataset_id, spec.output_name)})
    ctx.spec = spec
    await ctx.event("spec", {"spec": spec.model_dump(mode="json"), "problems": problems})
    ctx.set_status("awaiting_spec_confirmation", problems=problems)
    await asyncio.to_thread(ctx.flush)
    return ctx, problems


def start_build(run_id: str, spec: RequestSpec | None = None) -> RunContext:
    """Move a confirmed run to 'building' (flushed) under the run lock. Blocking. A second caller gets StateError,
    so the same run can never be built twice in parallel. With `spec`, confirms it first (CLI path)."""
    def set_spec(ctx: RunContext) -> None:
        if spec is not None:
            ctx.spec = spec.model_copy(update={"verbatim_request": ctx.request})
            if ctx.status == "awaiting_spec_confirmation":
                ctx.set_status("spec_confirmed")
        if ctx.spec is None:
            raise StateError(run_id, ctx.status, "building")
    allowed = {"spec_confirmed"} | ({"awaiting_spec_confirmation"} if spec is not None else set())
    return transition(run_id, allowed, "building", update=set_spec)


async def run_build(run_id: str, spec: RequestSpec | None = None, emit: Emit = None, use_critic: bool = True,
                    run_slow_tier: bool = True, ctx: RunContext | None = None) -> RunContext:
    """Step 2: build against the confirmed spec until checks + critic pass, then wait for human approval.

    `ctx` is a run already moved to 'building' by start_build() (the web app does that before streaming).
    Whatever happens (exception, cancellation, limits), the run ends in awaiting_approval, escalated or failed,
    and its scratch table is dropped."""
    if ctx is None:
        ctx = await asyncio.to_thread(start_build, run_id, spec)
    ctx.emit = emit
    try:
        return await _build_loop(ctx, use_critic, run_slow_tier)
    except BaseException as e:  # includes cancellation: never leave a run in 'building'
        await _fail(ctx, e)
        raise
    finally:
        try:
            await asyncio.shield(asyncio.to_thread(fast.drop_scratch, client(), ctx.run_id))
        except BaseException:
            pass


def _token_budget(ctx: RunContext) -> int:
    return config.OPS_TOKEN_BUDGET if ctx.mode == "ops" else config.TOKEN_BUDGET


def _over(ctx: RunContext, llm: bool) -> str | None:
    """Tokens gate only phases that call an LLM; every phase is gated by the run's time limit."""
    return ctx.over_budget(_token_budget(ctx) if llm else float("inf"), config.RUN_DEADLINE_S)


async def _phase(ctx: RunContext, what: str, coro, floor_s: float = 5.0, llm: bool = True):
    """Run one phase with the run's remaining time as its timeout. Returns (result, None) or (None, reason).
    llm=False marks a code-only phase (checks, waiting): a spent token budget does not stop it."""
    if (why := _over(ctx, llm)):
        coro.close()
        return None, f"{why} before {what}"
    remaining = ctx.remaining(config.RUN_DEADLINE_S)
    if remaining < floor_s:
        coro.close()
        return None, f"not enough time left for {what} ({remaining:.0f}s of {config.RUN_DEADLINE_S}s)"
    try:
        return await asyncio.wait_for(coro, timeout=remaining), None
    except asyncio.TimeoutError:
        return None, f"time limit exceeded ({config.RUN_DEADLINE_S}s) during {what}"


async def _build_loop(ctx: RunContext, use_critic: bool, run_slow_tier: bool) -> RunContext:
    spec = ctx.spec
    feedback: list | None = None
    art = None
    with span("run_build", "CHAIN", {"run_id": ctx.run_id, "request": ctx.request}) as root:
        ctx.trace_id = ctx.trace_id or getattr(root, "trace_id", None)
        # 0. Table facts (code, no LLM): the spec's tables described and profiled ONCE, for every builder round, so
        #    the builder doesn't spend tool calls rediscovering them (agent/table_facts.py)
        if not ctx.facts:
            facts, why = await _phase(ctx, "table facts",
                                      table_facts.for_run(ctx, table_facts.build_tables(spec, ctx.dataset_id)), llm=False)
            if why:
                return await _escalate(ctx, why)
            ctx.facts = facts or ""
        for round_no in range(1, config.MAX_ROUNDS + 1):
            ctx.round = round_no
            # 1. Builder (Gemini, tools via our MCP server)
            new_art, why = await _phase(ctx, "builder", builder.build(ctx, feedback, art))
            if why:
                return await _escalate(ctx, why)
            art = new_art
            if art.output_name != spec.output_name:  # the confirmed spec decides the name, not the builder
                await ctx.event("warn", {"text": f"builder named the output '{art.output_name}'; using the "
                                                 f"confirmed name '{spec.output_name}'"})
                art = art.model_copy(update={"output_name": spec.output_name})
            ctx.add_artifacts(art)
            await ctx.event("artifacts", {"artifacts": art.model_dump()})

            # 2. Fast checker (code, no LLM)
            with span(f"fast_checker_r{ctx.round}", "TOOL"):
                checks, why = await _phase(ctx, "fast checker",
                                           asyncio.to_thread(fast.run_fast, client(), art, spec, ctx.run_id),
                                           llm=False)
            if why:
                return await _escalate(ctx, why)
            ctx.add_checks(checks)
            await ctx.event("checks", {"tier": "fast", "checks": [c.model_dump() for c in checks]})
            await asyncio.to_thread(ctx.flush)
            if failed := fast.failed(checks):
                feedback = failed
                continue

            # 3. Critic (Gemini 3.1 Pro, DeepSeek fallback; sees only request, spec, artifacts, check results)
            if use_critic:
                verdict, why = await _phase(ctx, "critic", critic.review(ctx, spec, art, checks))
                if why:
                    return await _escalate(ctx, why)
                ctx.verdicts[ctx.round] = verdict.model_dump()
                await ctx.event("critic", verdict.model_dump())
                if verdict.verdict == "revise":
                    if not verdict.issues:  # the critic itself failed
                        return await _escalate(ctx, verdict.summary)
                    feedback = [i.model_dump() for i in verdict.high()]
                    continue

            # 4. Slow checker (dev pipeline: guard, validate, update this dataset, expectations). It has its own
            #    pipeline timeouts and cleans up its dev file itself, so it is not cut short mid-update.
            if run_slow_tier:
                if (why := _over(ctx, llm=False)):
                    return await _escalate(ctx, f"{why} before the pipeline check")
                await ctx.event("stage", {"stage": "pipeline", "text": "Writing the dev pipeline file, validating, "
                                                                       "running the update (1-3 min)"})
                with span("slow_checker", "TOOL"):
                    slow_checks = await asyncio.to_thread(slow.run_slow, art, ctx.run_id, ctx.request)
                ctx.add_checks(slow_checks)
                await ctx.event("checks", {"tier": "slow", "checks": [c.model_dump() for c in slow_checks]})
                if failed := [c for c in slow_checks if not c.passed]:
                    feedback = failed
                    continue

            h = artifact_hash(art, ctx.run_id)
            ctx.result = {"output_name": art.output_name, "artifact_hash": h, "critic": ctx.verdicts.get(ctx.round),
                          "trace_url": trace_url(ctx.trace_id)}
            ctx.set_status("awaiting_approval", artifact_hash=h)
            await ctx.event("done", {"status": ctx.status, "summary": ctx.summary()})
            await asyncio.to_thread(ctx.flush)
            return ctx
    return await _escalate(ctx, f"still failing after {config.MAX_ROUNDS} rounds")


async def _escalate(ctx: RunContext, why: str, extra: dict | None = None) -> RunContext:
    last = ctx.checks.get(ctx.round, [])
    ctx.result = {"escalation": why, "failing_checks": [c.model_dump() for c in last if not c.passed],
                  "critic": ctx.verdicts.get(ctx.round), "trace_url": trace_url(ctx.trace_id), **(extra or {})}
    ctx.set_status("escalated", reason=why)
    await ctx.event("done", {"status": "escalated", "reason": why, "summary": ctx.summary()})
    await asyncio.to_thread(ctx.flush)
    return ctx


async def _fail(ctx: RunContext, e: BaseException) -> None:
    """Record an unexpected exception (or cancellation) as status 'failed', if the run is still in progress."""
    if "failed" not in TRANSITIONS.get(ctx.status, set()):
        return
    why = "cancelled" if isinstance(e, asyncio.CancelledError) else f"{type(e).__name__}: {str(e)[:300]}"
    ctx.result = {**ctx.result, "error": why, "trace_url": trace_url(ctx.trace_id)}
    try:
        ctx.set_status("failed", reason=why)
        await asyncio.shield(asyncio.to_thread(ctx.flush))
    except BaseException:
        pass


async def run_explore(question: str, emit: Emit = None, session_id: str | None = None,
                      dataset_id: str | None = None) -> RunContext:
    ctx = RunContext.new("explore", question, emit=emit, session_id=session_id, dataset_id=dataset_id)
    await asyncio.to_thread(ctx.flush)  # the 'created' row counts toward the daily cap right away
    await _started(ctx, "explore_asked")
    try:
        await _remember(ctx)
        with span("run_explore", "CHAIN", {"question": question}) as root:
            ctx.trace_id = getattr(root, "trace_id", None)
            ctx.round = 1
            ans, why = await _phase(ctx, "explorer", builder.explore(ctx))
            if why:
                raise TimeoutError(why)
            verified, details = await asyncio.to_thread(_verify_answer, ans, question)
            ctx.add_checks([CheckResult(name="evidence_reproduces_numbers", passed=verified, details=details,
                                        evidence_sql=ans.evidence_sql)])
    except BaseException as e:
        await _fail(ctx, e)
        raise
    ctx.result = {"answer": ans.model_dump(), "verified": verified, "details": details,
                  "trace_url": trace_url(ctx.trace_id)}
    ctx.set_status("answered" if verified else "answered_unverified")
    await ctx.event("done", {"status": ctx.status, "summary": ctx.summary()})
    await asyncio.to_thread(ctx.flush)
    return ctx


def _verify_answer(ans: builder.Answer, question: str = "") -> tuple[bool, str]:
    """Code decides whether the answer is supported (agent/verify.py): the evidence SQL must read a prod table, and
    every number in the answer TEXT (plus the model's `numbers`) must appear in its result at the written precision."""
    from agent import verify
    claims = verify.claims_to_verify(ans.answer, ans.numbers, question)
    if not claims:
        return True, "the answer states no numbers to verify"
    problem = verify.evidence_problem(ans.evidence_sql)
    if problem:
        return False, problem
    from mcp_server.tools.sql import run_sql_readonly
    r = run_sql_readonly.__wrapped__(ans.evidence_sql, 50)
    if not r.ok:
        return False, f"evidence SQL failed: {r.error}"
    if r.truncated:
        return False, f"evidence result has more than {r.row_count} rows; it must be small enough to compare in full"
    found, missing = verify.match(claims, r.columns, r.rows)
    if missing:
        return False, f"not found in the evidence result: {missing} (matched: {found})"
    return True, f"all {len(claims)} numbers reproduced by the evidence SQL: " + "; ".join(found)


# ------------------------------------------------------------------------------------------------- ops
async def run_ops(request: str | None = None, emit: Emit = None, use_critic: bool = True,
                  run_slow_tier: bool = True, session_id: str | None = None,
                  dataset_id: str | None = None) -> RunContext:
    """Investigate the dev pipeline, name the fault with evidence, fix it in dev, and wait for a human.

    Same loop shape and limits as a build. Ends in awaiting_approval, escalated or failed; ctx.result["diagnosis"]
    holds the latest diagnosis in every case (contract in PLAN_M3.md). Without the slow tier the patch is guarded
    and reviewed but not applied, and the result says so (verified_in_dev: false)."""
    # no session memory for ops: the investigator works from the data as it is now, not from earlier runs
    ctx = RunContext.new("ops", (request or "").strip()[:2000] or ops.DEFAULT_REQUEST, emit=emit,
                         session_id=session_id, dataset_id=dataset_id)
    await asyncio.to_thread(ctx.flush)  # the 'created' row counts toward the daily cap right away
    await _started(ctx, "ops_started")
    try:
        await ctx.event("run", {"run_id": ctx.run_id, "mode": "ops"})
        ctx.set_status("investigating")
        await asyncio.to_thread(ctx.flush)
        return await _ops_loop(ctx, use_critic, run_slow_tier)
    except BaseException as e:  # includes cancellation: never leave a run in 'investigating'
        await _fail(ctx, e)
        raise


def _ops_extra(diag: "ops.Diagnosis | None") -> dict:
    return {"diagnosis": diag.public(), "patch": diag.fix} if diag else {"diagnosis": None}


def _dev_silver_text(contract=None) -> tuple[str, str | None]:
    """The dev silver file the investigator starts from (and the base of the patch diff), plus a warning."""
    from agent.ops_contract import TAXI
    c = contract or TAXI
    try:
        return ops_checks.read_dev_silver(contract=c), None
    except Exception as e:
        return c.baseline_silver(), f"could not read the dev silver file ({type(e).__name__}); using the baseline copy"


def _wait_dev_idle() -> str | None:
    try:
        return slow.wait_idle(config.DEV_PIPELINE_ID)
    except Exception as e:
        return f"dev pipeline state unknown: {type(e).__name__}: {str(e)[:200]}"


async def _ops_loop(ctx: RunContext, use_critic: bool, run_slow_tier: bool) -> RunContext:
    feedback: list | None = None
    diag: ops.Diagnosis | None = None
    symptoms = None  # bronze measurements: the slow tier never changes bronze's fault rows, so measure once
    contract = ops.contract_of(ctx)  # the dataset's tables, columns and checks (agent/ops_contract.py)
    with span("run_ops", "CHAIN", {"run_id": ctx.run_id, "request": ctx.request}) as root:
        ctx.trace_id = getattr(root, "trace_id", None)
        # An update started by the fault injection must finish first, or the fault is not in the tables yet.
        await ctx.event("stage", {"stage": "pipeline", "text": "Waiting for the dev pipeline to be idle"})
        busy, why = await _phase(ctx, "waiting for the dev pipeline", asyncio.to_thread(_wait_dev_idle),
                                    llm=False)
        if why:
            return await _escalate(ctx, why, _ops_extra(diag))
        if busy:
            await ctx.event("warn", {"text": busy})
        silver_text, warn = await asyncio.to_thread(_dev_silver_text, contract)
        if warn:
            await ctx.event("warn", {"text": warn})
        for round_no in range(1, config.MAX_ROUNDS + 1):
            ctx.round = round_no
            # 1. Investigator (Gemini, read-only tools via our MCP server)
            new_diag, why = await _phase(ctx, "investigator", ops.investigate(ctx, feedback, diag, silver_text))
            if why:
                return await _escalate(ctx, why, _ops_extra(diag))
            diag = new_diag
            ops.record_diagnosis(ctx, diag)
            ctx.result = {**ctx.result, **_ops_extra(diag)}
            await ctx.event("diagnosis", {"diagnosis": diag.public(), "notes": diag.notes,
                                          "diff": ops.patch_diff(silver_text, diag.fix,
                                                                 silver_file=contract.silver_file)})

            # 2. Ops prechecks (code, no LLM): ground truth untouched, category vs bronze, patch guarded
            calls = [e for e in ctx._events if e["kind"] == "tool_call"]  # this round's (earlier ones are flushed)
            with span(f"ops_precheck_r{ctx.round}", "TOOL"):
                res, why = await _phase(ctx, "ops checks",
                                        asyncio.to_thread(ops_checks.precheck, client(), diag, calls, symptoms,
                                                          contract=contract),
                                        llm=False)
            if why:
                return await _escalate(ctx, why, _ops_extra(diag))
            pre, symptoms = res
            ctx.add_checks(pre)
            await ctx.event("checks", {"tier": "ops", "checks": [c.model_dump() for c in pre]})
            await asyncio.to_thread(ctx.flush)
            if any(c.name == "ops_no_ground_truth_access" and not c.passed for c in pre):
                # a later round would still carry what was read: stop and let a human look
                return await _escalate(ctx, "the investigator queried the agent's own bookkeeping "
                                            "(agent_ops / governance)", _ops_extra(diag))
            if failed := [c for c in pre if not c.passed]:
                feedback = failed
                continue

            # 3. Critic (DeepSeek; sees the request, diagnosis, patch diff and check results)
            if use_critic:
                verdict, why = await _phase(ctx, "critic", ops.review(ctx, diag, pre, silver_text))
                if why:
                    return await _escalate(ctx, why, _ops_extra(diag))
                ctx.verdicts[ctx.round] = verdict.model_dump()
                await ctx.event("critic", verdict.model_dump())
                if verdict.verdict == "revise":
                    if not verdict.issues:  # the critic itself failed
                        return await _escalate(ctx, verdict.summary, _ops_extra(diag))
                    feedback = [i.model_dump() for i in verdict.high()]
                    continue

            # 4. Slow tier: the patch runs in the dev pipeline and code measures the symptom in silver. It holds the
            #    dev-pipeline lock and has its own pipeline timeouts, so it is not cut short mid-update.
            if run_slow_tier:
                if (why := _over(ctx, llm=False)):
                    return await _escalate(ctx, f"{why} before the pipeline check", _ops_extra(diag))
                await ctx.event("stage", {"stage": "pipeline", "text": "Applying the patch in the dev pipeline, "
                                                                       "validating, updating (2-5 min)"})
                with span("ops_slow_checker", "TOOL"):
                    slow_checks = await asyncio.to_thread(ops_checks.run_in_dev, diag.fix, contract=contract)
                ctx.add_checks(slow_checks)
                await ctx.event("checks", {"tier": "slow", "checks": [c.model_dump() for c in slow_checks]})
                if failed := [c for c in slow_checks if not c.passed]:
                    feedback = failed
                    continue

            h = ops.ops_hash(ctx.run_id, diag.public(), diag.fix)
            ctx.result = {**_ops_extra(diag), "patch_diff": ops.patch_diff(silver_text, diag.fix,
                                                                           silver_file=contract.silver_file),
                          "artifact_hash": h, "verified_in_dev": run_slow_tier,
                          "critic": ctx.verdicts.get(ctx.round), "trace_url": trace_url(ctx.trace_id)}
            ctx.set_status("awaiting_approval", artifact_hash=h)
            await ctx.event("done", {"status": ctx.status, "summary": ctx.summary()})
            await asyncio.to_thread(ctx.flush)
            return ctx
    return await _escalate(ctx, f"still failing after {config.MAX_ROUNDS} rounds", _ops_extra(diag))


def load_summary(run_id: str) -> dict:
    return RunContext.load(run_id).summary()


def history(limit: int = 50, before: str | None = None, mode: str | None = None, status: str | None = None,
            q: str | None = None, session: str | None = None, dataset: str | None = None) -> list[dict]:
    """Newest runs first. `before` (a ts from an earlier page) pages back; mode/status/q filter (q: words in the
    request or result, case-insensitive); `session` keeps one web session's runs. Values are bound as parameters."""
    from agent.llm import Usage
    where, params = [], {}
    if before:
        where.append("ts < CAST(:before AS TIMESTAMP)")
        params["before"] = before
    if mode:
        where.append("mode = :mode")
        params["mode"] = mode
    if status:
        where.append("status = :status")
        params["status"] = status
    else:
        where.append("status <> 'discarded'")  # drafts replaced by a newer spec; shown only when asked for
    if q and q.strip():
        where.append("lower(payload) LIKE :q")
        params["q"] = f"%{q.strip().lower()[:100]}%"
    if session:
        where.append("get_json_object(payload, '$.session_id') = :session")
        params["session"] = session
    if dataset:  # runs from before datasets existed are the default dataset's
        where.append("coalesce(nullif(get_json_object(payload, '$.dataset'), ''), :default_dataset) = :dataset")
        params.update(dataset=dataset, default_dataset=datasets.default_id())
    cond = f"WHERE {' AND '.join(where)} " if where else ""
    rows = client().sql(f"SELECT run_id, mode, status, CAST(ts AS STRING), payload FROM {config.AGENT_OPS}.runs_current "
                        f"{cond}ORDER BY ts DESC LIMIT {int(limit)}", params or None, max_rows=limit).rows
    out = []
    for run_id, mode_, status_, ts, payload in rows:
        p = json.loads(payload)
        out.append({"run_id": run_id, "mode": mode_, "status": status_, "ts": ts, "request": p.get("request", "")[:200],
                    "dataset": p.get("dataset") or datasets.default_id(),
                    "rounds": p.get("rounds"), "usage": Usage.priced(p.get("usage")), "seconds": p.get("seconds"),
                    "trace_url": (p.get("result") or {}).get("trace_url")})
    return out
