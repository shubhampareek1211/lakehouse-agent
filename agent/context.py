"""RunContext: live state of one run, persisted append-only to <catalog>.agent_ops (brief §6).

Never UPDATEs: every status change is a new `runs` row; current state is read through the *_current views.
Events (including tool calls the MCP server attributed to this run) are buffered and flushed in one INSERT per
table at round boundaries. RunContext.load() rebuilds a run from agent_ops so approve/reject works on a fresh
Cloud Run instance.
"""
import json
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
    _seq: int = 0
    _events: list[dict] = field(default_factory=list)
    _rows: dict[str, list[dict]] = field(default_factory=lambda: {"runs": [], "artifacts": [], "checks": []})

    @classmethod
    def new(cls, mode: str, request: str, spec: RequestSpec | None = None, emit: Emit = None) -> "RunContext":
        ctx = cls(run_id=f"{mode}_{datetime.now(timezone.utc):%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}", mode=mode,
                  request=request, spec=spec, emit=emit)
        ctx.set_status("created")
        return ctx

    # ------------------------------------------------------------------------------------------- recording
    def _next(self) -> int:
        self._seq += 1
        return self._seq

    async def event(self, kind: str, payload: dict) -> None:
        """Record one timeline event and stream it to the UI."""
        self._events.append({"run_id": self.run_id, "seq": self._next(), "ts": _now(), "kind": kind,
                             "payload": payload})
        if self.emit:
            await self.emit({"type": kind, "round": self.round, **payload})

    def set_status(self, status: str, **extra) -> None:
        self.status = status
        self._rows["runs"].append({"run_id": self.run_id, "seq": self._next(), "ts": _now(), "mode": self.mode,
                                   "status": status, "payload": self.summary() | extra})

    def add_artifacts(self, art: BuildArtifacts) -> None:
        self.artifacts[self.round] = art
        self._rows["artifacts"].append({"run_id": self.run_id, "seq": self._next(), "ts": _now(),
                                        "round": self.round, "kind": "build", "payload": art.model_dump()})

    def add_checks(self, results: list[CheckResult]) -> None:
        self.checks.setdefault(self.round, []).extend(results)
        self._rows["checks"] += [{"run_id": self.run_id, "seq": self._next(), "ts": _now(), "round": self.round,
                                  "name": r.name, "tier": r.tier, "passed": r.passed, "payload": r.model_dump()}
                                 for r in results]

    def summary(self) -> dict:
        return {"request": self.request, "spec": self.spec.model_dump(mode="json") if self.spec else None,
                "status": self.status, "rounds": self.round, "usage": self.usage.as_dict(),
                "seconds": round(time.monotonic() - self.started, 1), "trace_id": self.trace_id,
                "result": self.result}

    def over_budget(self, budget_tokens: int, deadline_s: float) -> str | None:
        if self.usage.total_tokens > budget_tokens:
            return f"token budget exceeded ({self.usage.total_tokens:,} > {budget_tokens:,})"
        if time.monotonic() - self.started > deadline_s:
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
            if rows:
                for i in range(0, len(rows), 40):  # keep each INSERT's parameter list modest
                    db.ops_insert(table, rows[i:i + 40])
        self._rows = {"runs": [], "artifacts": [], "checks": []}
        self._events = []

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
        ctx = cls(run_id=run_id, mode=mode, request=p["request"],
                  spec=RequestSpec.model_validate(p["spec"]) if p.get("spec") else None, status=status,
                  round=p.get("rounds", 0), trace_id=p.get("trace_id"), result=p.get("result") or {})
        art = db.sql(f"SELECT round, payload FROM {AGENT_OPS}.artifacts WHERE run_id = :r ORDER BY seq DESC LIMIT 1",
                     {"r": run_id}, max_rows=1)
        if art.rows:
            ctx.round = int(art.rows[0][0])
            ctx.artifacts[ctx.round] = BuildArtifacts.model_validate_json(art.rows[0][1])
        top = db.scalar(" UNION ALL ".join(f"SELECT max(seq) AS s FROM {AGENT_OPS}.{t} WHERE run_id = :r"
                                           for t in ("runs", "events", "artifacts", "checks")).join(
            ("SELECT max(s) FROM (", ")")), {"r": run_id})
        ctx._seq = int(top or 0)  # new rows continue the run's sequence
        return ctx

    def final_artifacts(self) -> BuildArtifacts | None:
        return self.artifacts[max(self.artifacts)] if self.artifacts else None
