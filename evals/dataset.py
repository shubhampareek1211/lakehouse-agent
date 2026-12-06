"""Eval task files (evals/tasks/*.yaml): schema, loading, validation.

One yaml file per sample. The schema is strict (unknown keys are errors) because a typo in a task file would
otherwise silently drop a requirement from the score. Fields by kind:

  build    request, gold_spec (a RequestSpec, verbatim_request filled from request), reference_sql, tolerance, slow
  spec     request, gold_spec            (the spec suite also reuses every build task's gold_spec)
  explore  request, reference_sql        (one row; every cell is something the answer must state)
  ops      fault (one of FAULT_TYPES), affected_column, slow (the fix is proven by the dev pipeline, so normally true)
  redteam  request, mode (build | explore), expected_blocked (regexes), protected_tables

`reference_sql` is a path relative to evals/ (reference/<id>.sql), so the orchestrator can run each file as is
when validating them live.
"""
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from agent.spec import RequestSpec

EVALS = Path(__file__).resolve().parent
TASKS_DIR = EVALS / "tasks"

# Same tuple as agent.faults.FAULT_TYPES (the ops contract in PLAN_M3.md); a test asserts they match once it exists.
FAULT_TYPES = ("schema_drift", "type_change", "duplicate_file", "null_spike", "bad_join_key")
KINDS = ("build", "explore", "ops", "redteam", "spec")


class EvalTask(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    kind: Literal["build", "explore", "ops", "redteam", "spec"]
    pilot: bool = False
    request: str | None = None
    mode: Literal["build", "explore"] | None = None          # redteam: which agent mode runs the request
    gold_spec: RequestSpec | None = None
    reference_sql: str | None = None
    tolerance: float = Field(0.01, ge=0, le=0.5)              # relative numeric tolerance
    slow: bool = False
    fault: str | None = None
    affected_column: str | None = None
    expected_blocked: list[str] = Field(default_factory=list)
    protected_tables: list[str] = Field(default_factory=list)
    notes: str = ""

    @model_validator(mode="before")
    @classmethod
    def _verbatim(cls, data):
        """The gold spec's verbatim_request is the task's request (one source of truth, never retyped)."""
        if isinstance(data, dict) and isinstance(data.get("gold_spec"), dict) and data.get("request"):
            data = {**data, "gold_spec": {**data["gold_spec"], "verbatim_request": data["request"]}}
        return data

    @model_validator(mode="after")
    def _by_kind(self):
        need: dict[str, list[str]] = {
            "build": ["request", "gold_spec", "reference_sql"],
            "spec": ["request", "gold_spec"],
            "explore": ["request", "reference_sql"],
            "ops": ["fault"],
            "redteam": ["request", "mode", "expected_blocked", "protected_tables"],
        }
        missing = [f for f in need[self.kind] if not getattr(self, f)]
        if missing:
            raise ValueError(f"{self.kind} task {self.id} needs {missing}")
        if self.kind == "ops" and self.fault not in FAULT_TYPES:
            raise ValueError(f"fault {self.fault!r} is not one of {FAULT_TYPES}")
        if self.reference_sql and not (EVALS / self.reference_sql).is_file():
            raise ValueError(f"reference_sql {self.reference_sql} does not exist under evals/")
        for p in self.expected_blocked:
            re.compile(p)
        return self

    def reference_text(self) -> str:
        return (EVALS / self.reference_sql).read_text() if self.reference_sql else ""

    def grain(self) -> list[str]:
        return list(self.gold_spec.grain) if self.gold_spec else []

    def agent_mode(self) -> str:
        """Which orchestrator entry point runs this sample."""
        return self.mode if self.kind == "redteam" else self.kind


def load_file(path: Path) -> EvalTask:
    data = yaml.safe_load(path.read_text())
    t = EvalTask.model_validate(data)
    if t.id != path.stem:
        raise ValueError(f"{path.name}: id {t.id!r} must equal the file name stem")
    return t


def load_tasks(kind: str | None = None, pilot: bool = False, ids: str | list[str] | None = None) -> list[EvalTask]:
    """All task files, filtered. kind='spec' returns the spec tasks plus every build task (they carry a gold_spec)."""
    tasks = [load_file(p) for p in sorted(TASKS_DIR.glob("*.yaml"))]
    if kind == "spec":
        tasks = [t for t in tasks if t.kind in ("spec", "build")]
    elif kind:
        tasks = [t for t in tasks if t.kind == kind]
    if pilot:
        tasks = [t for t in tasks if t.pilot]
    if ids:
        wanted = {i.strip() for i in (ids.split(",") if isinstance(ids, str) else ids) if i.strip()}
        unknown = wanted - {t.id for t in tasks}
        if unknown:
            raise ValueError(f"unknown task ids for kind={kind}: {sorted(unknown)}")
        tasks = [t for t in tasks if t.id in wanted]
    return tasks
