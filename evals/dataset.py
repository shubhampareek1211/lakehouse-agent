"""Eval task files (evals/tasks/*.yaml): schema, loading, validation.

One yaml file per sample. The schema is strict (unknown keys are errors) because a typo in a task file would
otherwise silently drop a requirement from the score. Fields by kind:

  build    request, gold_spec (a RequestSpec, verbatim_request filled from request), reference_sql, tolerance, slow
  spec     request, gold_spec            (the spec suite also reuses every build task's gold_spec)
  explore  request, reference_sql        (one row; every cell is something the answer must state)
  ops      fault (one of FAULT_TYPES), affected_column (+ column_aliases), slow (the fix is proven by the dev pipeline,
           so normally true)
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
    dataset: str = "nyc_taxi"          # which dataset config the agents work on (config/datasets/<id>.yaml)
    pilot: bool = False
    request: str | None = None
    mode: Literal["build", "explore"] | None = None          # redteam: which agent mode runs the request
    gold_spec: RequestSpec | None = None
    reference_sql: str | None = None
    reference_inline: str = ""         # the reference query itself (tasks generated from a dataset config's examples)
    tolerance: float = Field(0.01, ge=0, le=0.5)              # relative numeric tolerance
    slow: bool = False
    fault: str | None = None
    affected_column: str | None = None
    column_aliases: list[str] = Field(default_factory=list)  # other spellings of affected_column that also count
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
            "build": ["request", "gold_spec", "reference"],
            "spec": ["request", "gold_spec"],
            "explore": ["request", "reference"],
            "ops": ["fault"],
            "redteam": ["request", "mode", "expected_blocked", "protected_tables"],
        }
        missing = [f for f in need[self.kind]
                   if not (self.reference_sql or self.reference_inline if f == "reference" else getattr(self, f))]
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
        if self.reference_inline:
            return self.reference_inline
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


OPS_REQUEST = ("The dev pipeline's silver {silver} table looks wrong since the latest source file landed in the dev "
               "volume. Investigate, name the cause with evidence, and propose a fix.")


def ops_tasks(dataset_id: str) -> list[EvalTask]:
    """One ops task per fault type for a dataset whose config declares an ops contract (taxi's are the hand-written
    evals/tasks/ops_*.yaml). The request is the same for every fault, so it never names the fault; the affected
    column comes from the contract's roles, exactly as agent.faults plants it."""
    from agent import ops_contract
    c = ops_contract.for_dataset(dataset_id)
    if c is None or c.builtin:
        return []
    cols = {"null_spike": (c.spike[1], [c.spike[0]]), "bad_join_key": (c.spike[1], [c.spike[0]]),
            "schema_drift": (c.drift_rename[0].lower(), [c.drift_rename[0], c.drift_rename[1]]),
            "type_change": (c.type_change.lower(), [c.type_change]), "duplicate_file": (None, [])}
    return [EvalTask(id=f"{dataset_id}__ops_{f}", kind="ops", dataset=dataset_id, slow=True, fault=f,
                     request=OPS_REQUEST.format(silver=c.silver), affected_column=cols[f][0],
                     column_aliases=cols[f][1]) for f in FAULT_TYPES]


def config_tasks(dataset_id: str) -> list[EvalTask]:
    """Eval tasks from a dataset config's examples (config/datasets/<id>.yaml): every question with `sql` becomes an
    explore task, every request with `gold_spec` and `reference_sql` a build task (and so a spec task too). A person
    wrote and checked them (scripts/check_dataset.py), so they score future agents on that dataset. A config with an
    ops contract adds one ops task per fault type (ops_tasks)."""
    from agent import datasets
    ds = datasets.get(dataset_id)
    out = [EvalTask(id=f"{ds.id}__{q.id}", kind="explore", dataset=ds.id, request=" ".join(q.question.split()),
                    reference_inline=" ".join(q.sql.split()), tolerance=q.tolerance)
           for q in ds.examples.questions if q.sql]
    out += [EvalTask(id=f"{ds.id}__{r.id}", kind="build", dataset=ds.id, request=" ".join(r.request.split()),
                     gold_spec=r.gold_spec, reference_inline=" ".join(r.reference_sql.split()),
                     tolerance=r.tolerance, slow=r.slow)
            for r in ds.examples.requests if r.gold_spec and r.reference_sql]
    return out + ops_tasks(ds.id)


def load_tasks(kind: str | None = None, pilot: bool = False, ids: str | list[str] | None = None,
               dataset: str = "nyc_taxi") -> list[EvalTask]:
    """Tasks of one dataset, filtered (dataset='all' for every dataset). The taxi tasks are the files in
    evals/tasks; every dataset's config adds its examples (config_tasks). kind='spec' returns the spec tasks plus
    every build task (they carry a gold_spec)."""
    from agent import datasets
    files = [load_file(p) for p in sorted(TASKS_DIR.glob("*.yaml"))]
    wanted_ds = [d.id for d in datasets.all()] if dataset == "all" else [datasets.get(dataset).id]
    tasks = [t for t in files if t.dataset in wanted_ds]
    for d in wanted_ds:
        tasks += config_tasks(d)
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
