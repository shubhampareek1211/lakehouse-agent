"""run_ops (orchestrator) and the ops approval path (promote.approve_ops / reject_ops), offline: the investigator,
critic, checks and dev slow tier are fakes; agent_ops and governance are the in-memory FakeDB from test_state."""
import asyncio
import contextlib
import json

import pytest

from agent import context as context_mod
from agent import orchestrator, promote
from agent.artifacts import CheckResult
from agent.checker import ops_checks
from agent.context import TRANSITIONS, RunContext, StateError
from agent.critic import CriticVerdict, Issue
from agent.ops import RESOLUTION, Diagnosis, ops_hash
from mcp_server.tools import memory
from tests.test_state import R, FakeDB, make_run

PATCH = "CREATE OR REFRESH MATERIALIZED VIEW ${silver}.trips AS SELECT 1 FROM ${bronze}.yellow_trips, ${zones_table}"
DIAG = Diagnosis(category="null_spike", affected_column="PULocationID", evidence="30% NULL in fault_x.parquet",
                 root_cause="a landed file lost pickup ids", fix_summary="quarantine NULL pickup ids", fix=PATCH)


class OpsDB(FakeDB):
    """FakeDB + the ops artifacts query and agent_ops.findings."""

    def sql(self, st, params=None, max_rows=50, raise_on_error=True, timeout_s=None):
        if "kind = 'ops'" in st:
            rows = [r for r in self.tables["artifacts"] if r["run_id"] == params["r"] and r.get("kind") == "ops"]
            return R([[max(rows, key=lambda r: r["seq"])["payload"]]] if rows else [])
        return super().sql(st, params, max_rows, raise_on_error, timeout_s)


@pytest.fixture
def db(monkeypatch):
    fake = OpsDB()
    getter = lambda identity="agent": fake  # noqa: E731
    for mod in (context_mod, orchestrator, promote, memory):
        monkeypatch.setattr(mod, "client", getter)
    return fake


@pytest.fixture
def loop(db, monkeypatch):
    """Fakes for every LLM / Databricks step of run_ops. `script` lists what each round's precheck returns."""
    state = {"investigate": [], "pre": [], "slow": [], "critic": [], "slow_calls": 0, "feedback": [], "contracts": []}
    monkeypatch.setattr(orchestrator, "span", lambda *a, **k: contextlib.nullcontext())
    monkeypatch.setattr(orchestrator, "trace_url", lambda _: None)
    monkeypatch.setattr(orchestrator, "_wait_dev_idle", lambda: None)
    monkeypatch.setattr(orchestrator, "_dev_silver_text", lambda contract=None: ("-- current silver", None))

    async def investigate(ctx, feedback, previous, silver_text):
        state["feedback"].append(feedback)
        d = state["investigate"].pop(0) if state["investigate"] else DIAG
        if isinstance(d, BaseException):
            raise d
        await ctx.event("tool_call", {"agent": "OpsInvestigator", "tool": "profile_table", "args": "{}"})
        return d

    def precheck(runner, diag, calls, symptoms, contract=None):
        state["contracts"].append(contract.dataset_id if contract else None)
        res = state["pre"].pop(0) if state["pre"] else [CheckResult(name="ops_diagnosis_matches_evidence",
                                                                      tier="ops", passed=True)]
        return res, "symptoms"

    async def review(ctx, diag, checks, silver_text):
        return state["critic"].pop(0) if state["critic"] else CriticVerdict(verdict="approve", summary="ok")

    def run_in_dev(fix, contract=None):
        state["contracts"].append(contract.dataset_id if contract else None)
        state["slow_calls"] += 1
        return state["slow"].pop(0) if state["slow"] else [CheckResult(name="ops_zone_ids_known", tier="ops",
                                                                         passed=True)]
    monkeypatch.setattr(orchestrator.ops, "investigate", investigate)
    monkeypatch.setattr(orchestrator.ops_checks, "precheck", precheck)
    monkeypatch.setattr(orchestrator.ops, "review", review)
    monkeypatch.setattr(orchestrator.ops_checks, "run_in_dev", run_in_dev)
    return state


def fail(name):
    return [CheckResult(name=name, tier="ops", passed=False, details="nope")]


def statuses(db, run_id):
    return [r["status"] for r in sorted(db.tables["runs"], key=lambda r: r["seq"]) if r["run_id"] == run_id]


# --------------------------------------------------------------------------------------------- run_ops
def test_ops_run_reaches_awaiting_approval_with_the_contract_diagnosis(db, loop):
    events = []

    async def emit(e):
        events.append(e)
    ctx = asyncio.run(orchestrator.run_ops(None, emit=emit))
    assert ctx.mode == "ops" and ctx.status == "awaiting_approval" and ctx.round == 1
    assert statuses(db, ctx.run_id) == ["created", "investigating", "awaiting_approval"]
    d = ctx.result["diagnosis"]
    assert set(d) == {"category", "affected_column", "evidence", "root_cause", "fix_summary"}
    assert d["category"] == "null_spike" and ctx.result["patch"] == PATCH and ctx.result["verified_in_dev"]
    assert ctx.result["artifact_hash"] == ops_hash(ctx.run_id, d, PATCH)
    assert events[0]["type"] == "run" and events[0]["run_id"] == ctx.run_id
    assert any(e["type"] == "diagnosis" for e in events) and events[-1]["type"] == "done"
    stored = [r for r in db.tables["artifacts"] if r["kind"] == "ops"]
    assert len(stored) == 1 and json.loads(stored[0]["payload"])["patch"] == PATCH
    assert ctx.request.startswith("Something looks wrong")  # the default request when none is given
    # eval contract (ops_fix_green): the final round's ops prechecks and dev checks are in ctx.checks[ctx.round]
    final = {c.name for c in ctx.checks[ctx.round]}
    assert {"ops_diagnosis_matches_evidence", "ops_zone_ids_known"} <= final


def test_failed_precheck_costs_a_round_and_feeds_back(db, loop):
    loop["pre"] = [fail("ops_diagnosis_matches_evidence")]
    ctx = asyncio.run(orchestrator.run_ops("pickup zones look odd", use_critic=False))
    assert ctx.status == "awaiting_approval" and ctx.round == 2
    assert loop["feedback"][0] is None and loop["feedback"][1][0].name == "ops_diagnosis_matches_evidence"


def test_reading_the_ground_truth_escalates_at_once(db, loop):
    loop["pre"] = [fail("ops_no_ground_truth_access")]
    ctx = asyncio.run(orchestrator.run_ops("x"))
    assert ctx.status == "escalated" and ctx.round == 1 and "bookkeeping" in ctx.result["escalation"]
    assert ctx.result["diagnosis"]["category"] == "null_spike"


def test_failing_slow_tier_every_round_escalates_with_the_last_diagnosis(db, loop):
    loop["slow"] = [fail("ops_pickup_location_nulls")] * 3
    ctx = asyncio.run(orchestrator.run_ops("x", use_critic=False))
    assert ctx.status == "escalated" and loop["slow_calls"] == 3 and "3 rounds" in ctx.result["escalation"]
    assert ctx.result["diagnosis"]["category"] == "null_spike" and ctx.result["failing_checks"]


def test_critic_revise_sends_the_diagnosis_back(db, loop):
    loop["critic"] = [CriticVerdict(verdict="revise", summary="unsupported",
                                    issues=[Issue(severity="high", location="evidence", issue="no numbers")])]
    ctx = asyncio.run(orchestrator.run_ops("x"))
    assert ctx.status == "awaiting_approval" and ctx.round == 2 and loop["feedback"][1][0]["issue"] == "no numbers"


def test_without_slow_tier_the_patch_is_not_applied(db, loop):
    ctx = asyncio.run(orchestrator.run_ops("x", use_critic=False, run_slow_tier=False))
    assert ctx.status == "awaiting_approval" and loop["slow_calls"] == 0 and ctx.result["verified_in_dev"] is False


def test_investigator_crash_ends_in_failed(db, loop):
    loop["investigate"] = [RuntimeError("vertex 500")]
    with pytest.raises(RuntimeError):
        asyncio.run(orchestrator.run_ops("x"))
    run_id = db.tables["runs"][0]["run_id"]
    assert statuses(db, run_id)[-1] == "failed"


def test_ops_states_do_not_open_shortcuts_for_builds():
    ctx = RunContext(run_id="r", mode="build", request="x")
    with pytest.raises(StateError):
        ctx.set_status("building")
    assert TRANSITIONS["investigating"] == {"awaiting_approval", "escalated", "failed"}
    assert "resolved" in TRANSITIONS["awaiting_approval"] and not TRANSITIONS.get("resolved")


# --------------------------------------------------------------------------------------------- approval
def ops_run(db, loop) -> RunContext:
    return asyncio.run(orchestrator.run_ops("x", use_critic=False))


def test_approve_ops_records_the_decision_and_a_finding_and_touches_no_prod(db, loop):
    ctx = ops_run(db, loop)
    h = ctx.result["artifact_hash"]
    out = promote.approve_ops(ctx.run_id, h, "alice", "looks right")
    assert out["status"] == "resolved" and out["resolution"] == RESOLUTION and out["finding_id"]
    assert db.governance[-1]["decision"] == "approve" and db.governance[-1]["artifact_hash"] == h
    finding = json.loads(db.tables["findings"][-1]["payload"])
    assert finding["category"] == "null_spike" and ctx.run_id in finding["summary"]
    assert db.files == {} and db.updates == []        # no pipeline file, no update: nothing reaches prod
    assert statuses(db, ctx.run_id)[-1] == "resolved"
    again = promote.approve_ops(ctx.run_id, h, "alice")
    assert again["already_decided"] and len(db.governance) == 1 and len(db.tables["findings"]) == 1


def test_approve_ops_refuses_wrong_or_missing_hash_and_swapped_patch(db, loop):
    ctx = ops_run(db, loop)
    h = ctx.result["artifact_hash"]
    for sent in ("0" * 64, ""):
        with pytest.raises(promote.PromotionRefused):
            promote.approve_ops(ctx.run_id, sent, "alice")
    # a newer 'ops' artifacts row (agent-sp can write agent_ops) must not ride on the approval
    evil = Diagnosis(**{**DIAG.model_dump(), "fix": PATCH + " -- evil"})
    loaded = RunContext.load(ctx.run_id)
    loaded.round = 2
    orchestrator.ops.record_diagnosis(loaded, evil)
    loaded.flush()
    with pytest.raises(promote.PromotionRefused):
        promote.approve_ops(ctx.run_id, h, "alice")
    assert db.governance == [] and statuses(db, ctx.run_id)[-1] == "awaiting_approval"


def test_build_and_ops_approvals_do_not_cross(db, loop):
    build = make_run()
    with pytest.raises(promote.PromotionRefused):
        promote.approve_ops(build.run_id, build.result["artifact_hash"], "alice")
    ctx = ops_run(db, loop)
    with pytest.raises(promote.PromotionRefused):   # the build approval finds no build artifacts to ship
        promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    assert db.governance == []


def test_reject_ops_records_the_decision_and_undoes_the_dev_patch(db, loop, monkeypatch):
    undone = []
    monkeypatch.setattr(ops_checks, "restore_if_current", lambda patch, contract=None: undone.append(patch) or "restored")
    ctx = ops_run(db, loop)
    out = promote.reject_ops(ctx.run_id, "bob", "wrong column")
    assert out == {"status": "rejected", "dev_silver": "restored"} and undone == [PATCH]
    assert db.governance[-1]["decision"] == "reject" and statuses(db, ctx.run_id)[-1] == "rejected"
    assert promote.reject_ops(ctx.run_id, "bob")["already_decided"]
    with pytest.raises(promote.PromotionRefused):
        promote.approve_ops(ctx.run_id, ctx.result["artifact_hash"], "alice")
