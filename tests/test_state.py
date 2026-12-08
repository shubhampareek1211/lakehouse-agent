"""Run state machine, persistence and orchestrator limits, offline (an in-memory stand-in for agent_ops)."""
import asyncio
import contextlib
import json
import re
from collections import defaultdict
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import config
from agent import context as context_mod
from agent import orchestrator
from agent.artifacts import BuildArtifacts, CheckResult
from agent.context import TRANSITIONS, RunContext, StateError, artifact_hash, transition
from agent.spec import RequestSpec


def R(rows, error=None):
    return SimpleNamespace(rows=rows, columns=[], row_count=len(rows), truncated=False, error=error)


class FakeDB:
    """Just enough of DatabricksClient for agent_ops, governance, workspace files and pipelines."""

    def __init__(self):
        self.tables = defaultdict(list)
        self.governance: list[dict] = []
        self.files: dict[str, str] = {}
        self.gold: set[str] = set()
        self.comments: dict[str, dict[str, str]] = {}
        self.dropped: list[str] = []
        self.update_state = "COMPLETED"
        self.updates: list[dict] = []
        self.fail_insert_once: str | None = None
        self.w = SimpleNamespace(pipelines=SimpleNamespace(start_update=self._start_update))

    def _start_update(self, pipeline_id, refresh_selection=None, **_):
        self.updates.append({"pipeline": pipeline_id, "selection": refresh_selection})
        return SimpleNamespace(update_id=f"u{len(self.updates)}")

    def ops_insert(self, table, rows):
        if self.fail_insert_once == table:
            self.fail_insert_once = None
            raise RuntimeError("warehouse hiccup")
        for r in rows:
            r = dict(r)
            r.setdefault("ts", datetime.now(timezone.utc).isoformat())
            if isinstance(r.get("payload"), (dict, list)):
                r["payload"] = json.dumps(r["payload"], default=str)
            self.tables[table].append(r)

    def _latest(self, table, run_id, pred=lambda r: True):
        rows = [r for r in self.tables[table] if r["run_id"] == run_id and pred(r)]
        return max(rows, key=lambda r: r["seq"]) if rows else None

    def sql(self, st, params=None, max_rows=50, raise_on_error=True, timeout_s=None):
        params = params or {}
        if st.startswith("INSERT INTO") and "governance.approvals" in st:
            self.governance.append(dict(params))
            return R([])
        if "governance.approvals_current" in st:
            rows = [g for g in self.governance if g["run_id"] == params["r"]]
            if not rows:
                return R([])
            g = rows[-1]
            if "approver" in st.split("FROM")[0]:
                return R([[g["decision"], g["approver"], "ts"]])
            return R([[g["decision"], g["artifact_hash"]]])
        if "runs_current" in st:
            r = self._latest("runs", params["r"])
            if r is None:
                return R([])
            return R([[r["status"]]] if st.startswith("SELECT status") else [[r["mode"], r["status"], r["payload"]]])
        if "max(s)" in st:
            seqs = [r["seq"] for t in ("runs", "events", "artifacts", "checks") for r in self.tables[t]
                    if r["run_id"] == params["r"]]
            return R([[max(seqs) if seqs else None]])
        if ".artifacts WHERE run_id" in st:
            r = self._latest("artifacts", params["r"], lambda r: r.get("kind") == "build")
            return R([[r["round"], r["payload"]]] if r else [])
        if "information_schema.tables" in st:
            return R([[1 if params["n"] in self.gold else 0]])
        if st.startswith("ALTER MATERIALIZED VIEW"):
            m = re.match(r"ALTER MATERIALIZED VIEW (\S+) ALTER COLUMN (\w+) COMMENT '(.*)'$", st, re.S)
            if m:
                self.comments.setdefault(m.group(1), {})[m.group(2)] = m.group(3).replace("\\'", "'")
            return R([])
        if st.startswith("DROP MATERIALIZED VIEW IF EXISTS "):
            self.dropped.append(st.split()[-1])
            self.gold.discard(st.split(".")[-1])
            return R([])
        if st.startswith("DESCRIBE TABLE"):
            cols = self.comments.get(st.split()[-1], {})
            return R([[c, "string", t] for c, t in cols.items()])
        if st.startswith("SELECT count(*) FROM"):
            return R([[42]])
        raise AssertionError(f"unexpected SQL in test: {st[:120]}")

    def scalar(self, st, params=None):
        rows = self.sql(st, params).rows
        return rows[0][0] if rows else None

    def list_files(self, folder):
        return [p for p in self.files if p.startswith(folder + "/")]

    def write_file(self, path, text):
        self.files[path] = text

    def delete_file(self, path):
        del self.files[path]

    def start_update(self, pipeline_id, validate_only=False, full_refresh=False):
        return self._start_update(pipeline_id).update_id

    def wait_update(self, pipeline_id, update_id, timeout_s=1200):
        return self.update_state

    # helpers for assertions
    def status(self, run_id):
        return self._latest("runs", run_id)["status"]


SPEC = RequestSpec.model_validate({
    "goal": "Daily airport pickups", "output_name": "airport_daily_pickups",
    "source_tables": [f"{config.CATALOG}.silver.trips"], "grain": ["pickup_date", "airport"],
    "required_columns": ["pickup_date", "airport", "trip_count"], "constraints": [],
    "verbatim_request": "Daily airport pickups"})

ART = BuildArtifacts(
    output_name="airport_daily_pickups",
    source_cte=f"SELECT pickup_date, pickup_zone AS airport FROM {config.CATALOG}.silver.trips",
    select_sql="SELECT pickup_date, airport, count(*) AS trip_count FROM src GROUP BY pickup_date, airport",
    count_column="trip_count", table_comment="Daily airport pickups.",
    column_comments={"pickup_date": "date", "airport": "zone", "trip_count": "trips"})


@pytest.fixture
def db(monkeypatch):
    fake = FakeDB()
    getter = lambda identity="agent": fake  # noqa: E731
    monkeypatch.setattr(context_mod, "client", getter)
    monkeypatch.setattr(orchestrator, "client", getter)
    return fake


def make_run(status: str = "awaiting_approval", art: BuildArtifacts = ART) -> RunContext:
    """Walk a run through the real state machine up to `status`."""
    ctx = RunContext.new("build", "Daily airport pickups")
    ctx.set_status("awaiting_spec_confirmation")
    ctx.spec = SPEC
    ctx.set_status("spec_confirmed")
    if status == "spec_confirmed":
        ctx.flush()
        return ctx
    ctx.set_status("building")
    ctx.round = 1
    ctx.add_artifacts(art)
    h = artifact_hash(art, ctx.run_id)
    ctx.result = {"artifact_hash": h}
    ctx.set_status("awaiting_approval", artifact_hash=h)
    ctx.flush()
    return ctx


# --------------------------------------------------------------------------------------------- state machine
def test_transition_table_rejects_skips():
    ctx = RunContext(run_id="r", mode="build", request="x")
    with pytest.raises(StateError):
        ctx.set_status("building")          # created -> building skips confirmation
    with pytest.raises(StateError):
        ctx.set_status("promoted")
    assert "promoting" in TRANSITIONS["awaiting_approval"]
    assert TRANSITIONS.get("rejected", set()) == set() and TRANSITIONS.get("rolled_back", set()) == set()


def test_confirm_on_promoted_run_is_refused(db):
    ctx = make_run()
    ctx.set_status("promoting")
    ctx.set_status("promoted")
    ctx.flush()
    with pytest.raises(StateError):
        transition(ctx.run_id, {"created", "awaiting_spec_confirmation", "spec_confirmed"}, "spec_confirmed")
    assert db.status(ctx.run_id) == "promoted"


def test_start_build_only_once(db):
    ctx = make_run("spec_confirmed")
    started = orchestrator.start_build(ctx.run_id)
    assert started.status == "building" and db.status(ctx.run_id) == "building"   # flushed before streaming
    with pytest.raises(StateError):
        orchestrator.start_build(ctx.run_id)


def test_usage_and_elapsed_restored_on_load(db):
    ctx = make_run("spec_confirmed")
    ctx.usage.add("gemini", 1000, 500)
    ctx.started -= 42  # pretend 42 s of active time so far
    ctx.set_status("spec_confirmed")
    ctx.flush()
    back = RunContext.load(ctx.run_id)
    assert back.usage.total_tokens == 1500
    assert back.elapsed() >= 42
    assert back.spec.output_name == SPEC.output_name


def test_load_ignores_hash_key_and_returns_latest_build(db):
    ctx = make_run()
    back = RunContext.load(ctx.run_id)
    assert back.final_artifacts() == ART
    assert artifact_hash(back.final_artifacts(), ctx.run_id) == back.result["artifact_hash"]


def test_flush_retry_after_partial_failure_does_not_duplicate(db):
    ctx = RunContext.new("build", "x")
    for i in range(3):
        asyncio.run(ctx.event("stage", {"text": str(i)}))
    db.fail_insert_once = "events"
    with pytest.raises(RuntimeError):
        ctx.flush()                    # runs written, events failed
    ctx.flush()                        # retry writes only what is still pending
    assert len(db.tables["runs"]) == 1
    seqs = [r["seq"] for r in db.tables["events"]]
    assert len(seqs) == 3 and len(set(seqs)) == 3


# --------------------------------------------------------------------------------------------- orchestrator
@pytest.fixture
def offline_loop(monkeypatch):
    monkeypatch.setattr(orchestrator, "span", lambda *a, **k: contextlib.nullcontext())
    monkeypatch.setattr(orchestrator, "trace_url", lambda _: None)
    monkeypatch.setattr(orchestrator.fast, "drop_scratch", lambda *a, **k: None)
    monkeypatch.setattr(orchestrator.fast, "run_fast",
                        lambda *a, **k: [CheckResult(name="materializes", passed=True)])


def test_output_name_forced_to_spec(db, offline_loop, monkeypatch):
    async def build(ctx, feedback, previous):
        return ART.model_copy(update={"output_name": "something_else"})
    monkeypatch.setattr(orchestrator.builder, "build", build)
    ctx = make_run("spec_confirmed")
    events = []

    async def emit(e):
        events.append(e)
    out = asyncio.run(orchestrator.run_build(ctx.run_id, emit=emit, use_critic=False, run_slow_tier=False,
                                             ctx=orchestrator.start_build(ctx.run_id)))
    assert out.status == "awaiting_approval"
    assert out.final_artifacts().output_name == SPEC.output_name
    assert any(e["type"] == "warn" for e in events)
    assert out.result["artifact_hash"] == artifact_hash(out.final_artifacts(), ctx.run_id)


def test_builder_exception_ends_in_failed_not_building(db, offline_loop, monkeypatch):
    async def build(ctx, feedback, previous):
        raise RuntimeError("vertex 500")
    monkeypatch.setattr(orchestrator.builder, "build", build)
    ctx = make_run("spec_confirmed")
    with pytest.raises(RuntimeError):
        asyncio.run(orchestrator.run_build(ctx.run_id, use_critic=False, run_slow_tier=False,
                                           ctx=orchestrator.start_build(ctx.run_id)))
    assert db.status(ctx.run_id) == "failed"


def test_deadline_checked_before_builder(db, offline_loop, monkeypatch):
    called = []

    async def build(ctx, feedback, previous):
        called.append(1)
        return ART
    monkeypatch.setattr(orchestrator.builder, "build", build)
    ctx = make_run("spec_confirmed")
    started = orchestrator.start_build(ctx.run_id)
    started.started -= config.RUN_DEADLINE_S + 1
    out = asyncio.run(orchestrator.run_build(ctx.run_id, use_critic=False, run_slow_tier=False, ctx=started))
    assert out.status == "escalated" and not called


def test_slow_builder_is_cut_off_at_the_deadline(db, offline_loop, monkeypatch):
    async def build(ctx, feedback, previous):
        await asyncio.sleep(30)
        return ART
    monkeypatch.setattr(orchestrator.builder, "build", build)
    ctx = make_run("spec_confirmed")
    started = orchestrator.start_build(ctx.run_id)
    started.started -= config.RUN_DEADLINE_S - 6   # 6 s left
    out = asyncio.run(orchestrator.run_build(ctx.run_id, use_critic=False, run_slow_tier=False, ctx=started))
    assert out.status == "escalated" and "during builder" in out.result["escalation"]


def test_table_facts_are_measured_once_and_every_round_gets_them(db, offline_loop, monkeypatch):
    """Round 1 fails a fast check, round 2 passes: one measurement, the same TABLE FACTS in both builder rounds."""
    measured, seen = [], []

    async def for_run(ctx, tables):
        measured.append(list(tables))
        return "TABLE FACTS (build)"

    async def build(ctx, feedback, previous):
        seen.append(ctx.facts)
        return ART
    results = iter([[CheckResult(name="materializes", passed=False, details="boom")],
                    [CheckResult(name="materializes", passed=True)]])
    monkeypatch.setattr(orchestrator.table_facts, "for_run", for_run)
    monkeypatch.setattr(orchestrator.builder, "build", build)
    monkeypatch.setattr(orchestrator.fast, "run_fast", lambda *a, **k: next(results))
    ctx = make_run("spec_confirmed")
    out = asyncio.run(orchestrator.run_build(ctx.run_id, use_critic=False, run_slow_tier=False,
                                             ctx=orchestrator.start_build(ctx.run_id)))
    assert out.status == "awaiting_approval" and out.round == 2
    assert seen == ["TABLE FACTS (build)", "TABLE FACTS (build)"]
    assert measured == [[SPEC.source_tables[0], f"{config.CATALOG}.raw.taxi_zones"]]
