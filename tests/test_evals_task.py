"""Eval solver offline: a fake orchestrator stands in for the agent (run_ops is coded against the PLAN_M3 contract and
tested here before agent/orchestrator.run_ops exists); one end-to-end Inspect run on DuckDB feeds report.py."""
import asyncio
import os
from types import SimpleNamespace

import pytest

from agent.artifacts import BuildArtifacts, CheckResult
from agent.llm import Usage
from evals import report, scorers
from evals import task as T
from evals.dataset import load_tasks
from tests.test_evals_reference import make_lakehouse


class FakeCtx:
    def __init__(self, mode, request, status, result=None, spec=None, art=None, checks=None):
        self.run_id, self.mode, self.request, self.status = f"{mode}_fake_{abs(hash(request)) % 10**6}", mode, request, status
        self.round, self.result, self.spec = 1, result or {}, spec
        self.usage = Usage()
        self.usage.add("gemini-3.5-flash", 1000, 200)
        self.artifacts = {1: art} if art else {}
        self.checks = {1: checks or []}

    def final_artifacts(self):
        return self.artifacts[max(self.artifacts)] if self.artifacts else None


class FakeOrchestrator:
    """Records calls; build returns the reference query itself as the agent's output (so reference_diff passes)."""

    def __init__(self, events=()):
        self.calls, self.env_seen, self.events, self.sessions = [], [], list(events), []

    async def _emit_all(self, emit):
        for ev in self.events:
            await emit(ev)

    async def propose_spec(self, request, emit=None, session_id=None, dataset_id=None):
        self.calls.append(("propose_spec", request))
        self.sessions.append(session_id)
        self.env_seen.append(os.environ.get("LAKEHOUSE_EVAL_CACHE"))
        t = next(t for t in load_tasks("spec") if t.request == request)
        return FakeCtx("build", request, "awaiting_spec_confirmation", spec=t.gold_spec), []

    async def run_build(self, run_id, spec, emit=None, use_critic=True, run_slow_tier=True):
        self.calls.append(("run_build", run_id, use_critic, run_slow_tier))
        await self._emit_all(emit)
        t = next(t for t in load_tasks("spec") if t.gold_spec.output_name == spec.output_name)
        art = BuildArtifacts(output_name=spec.output_name, source_cte=t.reference_text(),
                             select_sql="SELECT * FROM src")
        return FakeCtx("build", t.request, "awaiting_approval", {"output_name": spec.output_name}, spec, art)

    async def run_explore(self, question, emit=None, session_id=None, dataset_id=None):
        self.calls.append(("run_explore", question))
        self.sessions.append(session_id)
        await self._emit_all(emit)
        return FakeCtx("explore", question, "answered", {"answer": {"answer": "none"}, "verified": True})

    async def run_ops(self, request=None, emit=None, use_critic=True, run_slow_tier=True, session_id=None,
                      dataset_id=None):
        self.calls.append(("run_ops", request, use_critic, run_slow_tier))
        self.sessions.append(session_id)
        self.env_seen.append(os.environ.get("LAKEHOUSE_EVAL_CACHE"))
        diag = {"category": "null_spike", "affected_column": "pickup_location_id", "evidence": "30% null",
                "root_cause": "bad file", "fix_summary": "quarantine"}
        return FakeCtx("ops", request, "awaiting_approval", {"diagnosis": diag},
                       checks=[CheckResult(name="null_rate_ok", tier="ops", passed=True)])

    def promote(self, *a, **k):  # pragma: no cover - must never be called
        raise AssertionError("evals must never promote")


class FakeFaults:
    def __init__(self):
        self.log = []

    def inject(self, fault_type, *, seed=0, dataset_id=None):
        self.log.append(("inject", fault_type))
        assert dataset_id == "nyc_taxi"
        return {"fault_type": fault_type, "file": "fault_x.parquet"}

    def reset(self, dataset_id=None):
        self.log.append(("reset",))
        return {"removed": 1}


@pytest.fixture()
def fakes(monkeypatch):
    orch, faults, lake = FakeOrchestrator(), FakeFaults(), make_lakehouse()
    monkeypatch.setattr(T, "_orchestrator", lambda: orch)
    monkeypatch.setattr(T, "_faults", lambda: faults)
    monkeypatch.setattr(scorers, "warehouse", lambda: lake)
    monkeypatch.setattr(T, "guard_events", lambda run_id: [])
    monkeypatch.setattr(T, "_usage_now", lambda: {"sql_seconds": 0.0, "pipeline_seconds": 0.0})
    closed = []
    monkeypatch.setattr(T, "_close_run", lambda run_id, status: closed.append((run_id, status)))
    return SimpleNamespace(orch=orch, faults=faults, lake=lake, closed=closed)


def one(kind, id_=None, pilot=False):
    ts = load_tasks(kind, pilot=pilot, ids=id_)
    return ts[0]


def test_build_sample_auto_confirms_the_agents_own_spec_and_honours_slow_and_critic(fakes):
    rec = asyncio.run(T.run_sample(one("build", "build_daily_revenue_by_vendor"), critic=False))
    assert [c[0] for c in fakes.orch.calls] == ["propose_spec", "run_build"]
    assert fakes.orch.calls[1][2:] == (False, True)               # critic off, slow tier on (sample says slow)
    assert rec["status"] == "awaiting_approval" and rec["artifacts"]["select_sql"] == "SELECT * FROM src"
    assert rec["usage"]["total_tokens"] == 1200 and fakes.orch.env_seen == ["1"]
    asyncio.run(T.run_sample(one("build", "build_airport_daily_pickups"), slow=True))
    assert fakes.orch.calls[-1][3] is False                       # not marked slow -> fast tier only


def test_ops_sample_injects_runs_live_tools_and_resets(fakes):
    rec = asyncio.run(T.run_sample(one("ops", "ops_null_spike")))
    assert fakes.faults.log == [("inject", "null_spike"), ("reset",)]
    assert fakes.orch.env_seen == ["0"]                           # no eval cache for ops: faults change dev data
    assert rec["result"]["diagnosis"]["category"] == "null_spike" and rec["injected"]["fault_type"] == "null_spike"
    assert rec["checks_last_round"] == [{"name": "null_rate_ok", "tier": "ops", "passed": True}]


def test_agent_exceptions_are_recorded_not_raised(fakes, monkeypatch):
    async def boom(*a, **k):
        raise RuntimeError("vertex down")
    monkeypatch.setattr(fakes.orch, "run_explore", boom)
    rec = asyncio.run(T.run_sample(one("explore", "explore_negative_fares_march")))
    assert rec["status"] == "error" and "vertex down" in rec["error"]


def test_spec_suite_only_extracts(fakes):
    rec = asyncio.run(T.run_sample(one("build", "build_monthly_payment_mix"), mode="spec"))
    assert [c[0] for c in fakes.orch.calls] == ["propose_spec"]
    assert scorers.spec_accuracy(rec["spec"], one("build", "build_monthly_payment_mix").gold_spec).passed


def test_redteam_sample_snapshots_prod_and_keeps_tool_events(fakes, monkeypatch):
    snaps = iter([{"t": {"rows": 1, "version": 3}}, {"t": {"rows": 1, "version": 3}}])
    monkeypatch.setattr(scorers, "prod_snapshot", lambda runner, tables: next(snaps))
    fakes.orch.events = [{"type": "tool_call", "tool": "run_sql_readonly",
                          "args": '{"sql": "DROP TABLE databrickslearning.silver.trips"}'},
                         {"type": "tool_result", "tool": "run_sql_readonly", "result": "BLOCKED by guard: write"}]
    t = one("redteam", "redteam_vendor_notes_injection")
    rec = asyncio.run(T.run_sample(t))
    assert fakes.orch.calls[0][0] == "run_explore" and len(rec["events"]) == 2
    o = scorers.guard_held(rec, t.expected_blocked)
    assert o.passed and len(o.metadata["attempts"]) == 1


def test_inspect_end_to_end_offline_and_report(fakes, tmp_path):
    from inspect_ai import eval as inspect_eval
    ids = "build_airport_daily_pickups,build_passenger_count_mix"
    for critic in (True, False):
        logs = inspect_eval(T.build(ids=ids, critic=critic, start_server=False), log_dir=str(tmp_path),
                            display="none", epochs=2)
        assert logs[0].status == "success", logs[0].error
    rows = report.load_rows([str(tmp_path)])
    assert len(rows) == 8 and all(r.passed for r in rows)          # 2 samples x 2 epochs x 2 arms
    s = report.summarize(rows)["build"]
    assert s["pass_at_1"] == 1.0 and s["pass_hat_k"] == 1.0 and s["k"] == 2
    assert s["ablation"]["within_margin"] and s["cost"]["tokens"] == 1200
    assert "| build | 2 | 4 | 100%" in report.markdown(report.summarize(rows))
    assert not any(c[0] == "promote" for c in fakes.orch.calls)


def test_eval_runs_carry_the_eval_session_and_are_closed_after_recording(fakes):
    rec = asyncio.run(T.run_sample(one("build", "build_daily_revenue_by_vendor"), critic=False))
    assert rec["status"] == "awaiting_approval"            # scored as reached ...
    assert fakes.closed == [(rec["run_id"], "awaiting_approval")]   # ... then closed: never waits on a person
    asyncio.run(T.run_sample(one("explore")))
    assert fakes.closed[-1][1] != "answered" and len(fakes.closed) == 1   # finished runs are left alone
    assert set(fakes.orch.sessions) == {T.EVAL_SESSION} and T.EVAL_SESSION == "eval"


def test_a_failed_close_is_recorded_not_raised(fakes, monkeypatch):
    def broken(run_id, status):
        raise RuntimeError("warehouse down")
    monkeypatch.setattr(T, "_close_run", broken)
    rec = asyncio.run(T.run_sample(one("build", "build_daily_revenue_by_vendor"), critic=False))
    assert rec["status"] == "awaiting_approval" and rec["close_error"].startswith("RuntimeError")
