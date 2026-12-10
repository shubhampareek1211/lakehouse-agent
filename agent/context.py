"""RunContext: live state of one run, persisted append-only to <catalog>.agent_ops (brief §6).

Never UPDATEs: every status change is a new `runs` row; current state is read through the *_current views.
Events (including tool calls the MCP server attributed to this run) are buffered and flushed in one INSERT per
table at round boundaries. RunContext.load() rebuilds a run from agent_ops so approve/reject works on a fresh
Cloud Run instance.

State machine: every status change goes through set_status(), which refuses transitions not in TRANSITIONS.
Decisions that must not race (confirm, start build, approve, reject, rollback) go through transition(), which
re-reads the status from agent_ops under a per-run lock. The lock is in-process: correct because the service runs
with Cloud Run --max-instances 1 (and one uvicorn worker). More instances would need a DB-side compare-and-set.
"""
import hashlib
import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from agent.artifacts import BuildArtifacts, CheckResult
from agent.llm import Usage
from agent.spec import RequestSpec
from mcp_server.databricks_client import client
from mcp_server.tools.common import drain_run_log

Emit = Callable[[dict], Awaitable[None]] | None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# Allowed status transitions (brief §6). Anything else is a bug or a race and raises StateError.
# Ops runs have no spec to confirm, so they get their own working status ('investigating') instead of 'building'
# (created -> building would let a build skip confirmation), and end in 'resolved' (fixed in dev, nothing promoted).
TRANSITIONS: dict[str, set[str]] = {
    "created": {"awaiting_spec_confirmation", "spec_confirmed", "answered", "answered_unverified", "investigating",
                "failed", "discarded"},
    "awaiting_spec_confirmation": {"spec_confirmed", "discarded"},  # discarded: replaced by a newer spec, never built
    "spec_confirmed": {"spec_confirmed", "building"},
    "building": {"awaiting_approval", "escalated", "failed"},
    "investigating": {"awaiting_approval", "escalated", "failed"},
    # discarded from a waiting state: closed without a decision (eval runs, and the one-off cleanup of runs left by
    # evals and tests before sessions existed; scripts/close_stale_runs.py). Never offered in the UI.
    "awaiting_approval": {"promoting", "rejected", "resolved", "discarded"},
    "escalated": {"discarded"},
    "promoting": {"promoted", "promote_failed"},
    "promoted": {"rolled_back"},
    "promote_failed": {"rolled_back"},
}


class StateError(RuntimeError):
    """A status change that the state machine does not allow (e.g. confirming a promoted run)."""

    def __init__(self, run_id: str, current: str, wanted: str):
        super().__init__(f"run {run_id} is '{current}'; cannot move to '{wanted}'")
        self.current = current


_locks: dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def run_lock(run_id: str) -> threading.Lock:
    """One lock per run id (in-process; see module docstring for why that is enough here)."""
    with _locks_guard:
        return _locks.setdefault(run_id, threading.Lock())


def artifact_hash(art: BuildArtifacts, run_id: str) -> str:
    """Fingerprint of exactly what was checked: the approval must carry it and promote re-verifies it."""
    canon = json.dumps({"run_id": run_id, "artifacts": art.model_dump(mode="json")}, sort_keys=True,
                       separators=(",", ":"), default=str)
    return hashlib.sha256(canon.encode()).hexdigest()


@dataclass
class RunContext:
    run_id: str
    mode: str                                   # build | explore | ops
    request: str                                # verbatim, never edited
    spec: RequestSpec | None = None
    status: str = "created"
    round: int = 0
    artifacts: dict[int, BuildArtifacts] = field(default_factory=dict)
    checks: dict[int, list[CheckResult]] = field(default_factory=dict)
    verdicts: dict[int, dict] = field(default_factory=dict)
    usage: Usage = field(default_factory=Usage)
    started: float = field(default_factory=time.monotonic)
    trace_id: str | None = None
    result: dict[str, Any] = field(default_factory=dict)   # final answer / diagnosis / pipeline file, by mode
    emit: Emit = None
    facts: str = ""  # TABLE FACTS for the builder (agent/table_facts.py): measured once per build, never persisted
    # The web session that started the run (agent/session_memory.py). Stored in the runs rows only, never in
    # summary()/events, which are public replay: the id is the session's capability.
    session_id: str | None = None
    # The dataset the run works on (config/datasets/<id>.yaml): its config decides the data paragraph, the facts
    # tables and the governed sources. "" means the default dataset. Public: it is in summary() and the events.
    dataset_id: str = ""
    memory: str = ""  # the session's note for the explorer / spec reader (session_memory.context_for); not persisted
    _seq: int = 0
    _events: list[dict] = field(default_factory=list)
    _rows: dict[str, list[dict]] = field(default_factory=lambda: {"runs": [], "artifacts": [], "checks": []})

    @classmethod
    def new(cls, mode: str, request: str, spec: RequestSpec | None = None, emit: Emit = None,
            session_id: str | None = None, dataset_id: str | None = None) -> "RunContext":
        from agent import datasets
        try:
            dataset = datasets.get(dataset_id).id
        except KeyError as e:
            raise ValueError(str(e)) from None
        ctx = cls(run_id=f"{mode}_{datetime.now(timezone.utc):%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}", mode=mode,
                  request=request, spec=spec, emit=emit, session_id=session_id, dataset_id=dataset)
        ctx._record_status("created")
        return ctx

    # ------------------------------------------------------------------------------------------- recording
    def _next(self) -> int:
        self._seq += 1
        return self._seq

    async def event(self, kind: str, payload: dict) -> None:
        """Record one timeline event and stream it to the UI."""
        ts = _now()
        self._events.append({"run_id": self.run_id, "seq": self._next(), "ts": ts, "kind": kind,
                             "payload": payload})
        if self.emit:
            await self.emit({"type": kind, "round": self.round, "ts": ts, **payload})

    def set_status(self, status: str, **extra) -> None:
        if status not in TRANSITIONS.get(self.status, set()):
            raise StateError(self.run_id, self.status, status)
        self._record_status(status, **extra)

    def _record_status(self, status: str, **extra) -> None:
        self.status = status
        owner = {"session_id": self.session_id} if self.session_id else {}
        self._rows["runs"].append({"run_id": self.run_id, "seq": self._next(), "ts": _now(), "mode": self.mode,
                                   "status": status, "payload": self.summary() | owner | extra})

    def add_artifacts(self, art: BuildArtifacts) -> None:
        self.artifacts[self.round] = art
        self._rows["artifacts"].append({"run_id": self.run_id, "seq": self._next(), "ts": _now(),
                                        "round": self.round, "kind": "build",
                                        "payload": art.model_dump() | {"artifact_hash": artifact_hash(art, self.run_id)}})

    def add_checks(self, results: list[CheckResult]) -> None:
        self.checks.setdefault(self.round, []).extend(results)
        self._rows["checks"] += [{"run_id": self.run_id, "seq": self._next(), "ts": _now(), "round": self.round,
                                  "name": r.name, "tier": r.tier, "passed": r.passed, "payload": r.model_dump()}
                                 for r in results]

    def summary(self) -> dict:
        return {"request": self.request, "dataset": self.dataset_id,
                "spec": self.spec.model_dump(mode="json") if self.spec else None,
                "status": self.status, "rounds": self.round, "usage": self.usage.as_dict(),
                "seconds": round(time.monotonic() - self.started, 1), "trace_id": self.trace_id,
                "result": self.result}

    def elapsed(self) -> float:
        """Active seconds of this run (time spent waiting for a human between requests is not counted)."""
        return time.monotonic() - self.started

    def remaining(self, deadline_s: float) -> float:
        return deadline_s - self.elapsed()

    def over_budget(self, budget_tokens: int, deadline_s: float) -> str | None:
        if self.usage.total_tokens > budget_tokens:
            return f"token budget exceeded ({self.usage.total_tokens:,} > {budget_tokens:,})"
        if self.elapsed() > deadline_s:
            return f"time limit exceeded ({deadline_s:.0f}s)"
        return None

    def flush(self) -> None:
        """Append everything buffered (plus tool events the MCP server logged for this run) to agent_ops."""
        for ev in drain_run_log(self.run_id):
            self._events.append({"run_id": self.run_id, "seq": self._next(),
                                 "ts": datetime.fromtimestamp(ev["ts"], timezone.utc).isoformat(),
                                 "kind": ev["kind"], "payload": ev["payload"]})
        db = client()
        for table, rows in list(self._rows.items()) + [("events", self._events)]:
            while rows:  # keep each INSERT's parameter list modest; drop a chunk only once it is written, so a
                db.ops_insert(table, rows[:40])  # retry after a partial failure never duplicates rows
                del rows[:40]

    # ------------------------------------------------------------------------------------------- loading
    @classmethod
    def load(cls, run_id: str) -> "RunContext":
        db = client()
        from config import AGENT_OPS
        row = db.sql(f"SELECT mode, status, payload FROM {AGENT_OPS}.runs_current WHERE run_id = :r", {"r": run_id},
                     max_rows=1)
        if not row.rows:
            raise KeyError(f"run {run_id} not found")
        mode, status, payload = row.rows[0]
        p = json.loads(payload)
        u = p.get("usage") or {}
        ctx = cls(run_id=run_id, mode=mode, request=p["request"],
                  spec=RequestSpec.model_validate(p["spec"]) if p.get("spec") else None, status=status,
                  round=p.get("rounds", 0), trace_id=p.get("trace_id"), result=p.get("result") or {},
                  session_id=p.get("session_id"), dataset_id=p.get("dataset") or "",
                  usage=Usage(tokens=u.get("tokens") or {}, llm_seconds=float(u.get("llm_seconds") or 0.0)),
                  started=time.monotonic() - float(p.get("seconds") or 0.0))
        art = db.sql(f"SELECT round, payload FROM {AGENT_OPS}.artifacts WHERE run_id = :r AND kind = 'build' "
                     f"ORDER BY seq DESC LIMIT 1", {"r": run_id}, max_rows=1)
        if art.rows:
            ctx.round = int(art.rows[0][0])
            payload = json.loads(art.rows[0][1])
            payload.pop("artifact_hash", None)
            ctx.artifacts[ctx.round] = BuildArtifacts.model_validate(payload)
        top = db.scalar(" UNION ALL ".join(f"SELECT max(seq) AS s FROM {AGENT_OPS}.{t} WHERE run_id = :r"
                                           for t in ("runs", "events", "artifacts", "checks")).join(
            ("SELECT max(s) FROM (", ")")), {"r": run_id})
        ctx._seq = int(top or 0)  # new rows continue the run's sequence
        return ctx

    def final_artifacts(self) -> BuildArtifacts | None:
        return self.artifacts[max(self.artifacts)] if self.artifacts else None


def current_status(run_id: str) -> str:
    from config import AGENT_OPS
    r = client().sql(f"SELECT status FROM {AGENT_OPS}.runs_current WHERE run_id = :r", {"r": run_id}, max_rows=1)
    if not r.rows:
        raise KeyError(f"run {run_id} not found")
    return r.rows[0][0]


def transition(run_id: str, allowed_from: set[str], to: str, update=None, **extra) -> RunContext:
    """Re-read the run under its lock, check it is in `allowed_from`, optionally mutate it (`update(ctx)`), move it
    to `to` and flush before releasing the lock. Raises StateError otherwise. Blocking: call via to_thread."""
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.status not in allowed_from:
            raise StateError(run_id, ctx.status, to)
        if update:
            update(ctx)
        ctx.set_status(to, **extra)
        ctx.flush()
        return ctx
