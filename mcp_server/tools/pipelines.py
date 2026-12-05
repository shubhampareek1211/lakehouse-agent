"""Pipeline tools. Reading works for dev and prod; every write/run is hard-wired to the DEV pipeline.

The agent cannot name a pipeline id, so it cannot touch prod: promotion to prod is agent/promote.py's job,
after a human approves.
"""
from typing import Any, Literal

from pydantic import BaseModel

import config
from agent.guards import check_pipeline_file
from mcp_server.databricks_client import client
from mcp_server.tools.common import log_event, tool

Which = Literal["dev", "prod"]


def _pid(which: Which) -> str:
    pid = config.DEV_PIPELINE_ID if which == "dev" else config.PROD_PIPELINE_ID
    if not pid:
        raise RuntimeError(f"{which} pipeline id is not configured")
    return pid


def _root(which: Which) -> str:
    return config.DEV_ROOT if which == "dev" else config.PROD_ROOT


class UpdateSummary(BaseModel):
    update_id: str
    state: str
    created: str | None = None


class PipelineStatus(BaseModel):
    which: str
    name: str
    state: str
    updates: list[UpdateSummary] = []
    files: list[str] = []
    last_error: str | None = None


class PipelineList(BaseModel):
    pipelines: list[PipelineStatus]


class Expectation(BaseModel):
    dataset: str
    name: str
    passed: int
    failed: int
    failed_pct: float


class EventLogSummary(BaseModel):
    which: str
    update_id: str | None
    update_state: str | None = None
    errors: list[str] = []
    datasets: dict[str, str] = {}             # dataset -> last flow status
    rows_written: dict[str, int] = {}         # dataset -> num_output_rows
    expectations: list[Expectation] = []
    truncated: bool = False


class FileResult(BaseModel):
    ok: bool
    path: str = ""
    error: str | None = None
    blocked: bool = False


class FileText(BaseModel):
    path: str
    text: str
    truncated: bool = False


class RunResult(BaseModel):
    ok: bool
    update_id: str
    state: str
    validate_only: bool
    summary: EventLogSummary | None = None


def _summarize(which: Which, update_id: str | None, max_events: int = 250) -> EventLogSummary:
    events = client().events(_pid(which), max_events=max_events)
    if update_id is None:
        update_id = next((e["origin"].get("update_id") for e in events if e.get("origin", {}).get("update_id")), None)
    out = EventLogSummary(which=which, update_id=update_id)
    exps: dict[tuple[str, str], Expectation] = {}
    for e in reversed(events):  # oldest first, so later statuses win
        origin = e.get("origin") or {}
        if update_id and origin.get("update_id") != update_id:
            continue
        details = e.get("details") or {}
        if "update_progress" in details:
            out.update_state = details["update_progress"].get("state", out.update_state)
        fp = details.get("flow_progress")
        name = origin.get("flow_name") or origin.get("dataset_name")
        if fp and name:
            out.datasets[name] = fp.get("status", "")
            rows = (fp.get("metrics") or {}).get("num_output_rows")
            if rows is not None:
                out.rows_written[name] = int(rows)
            for x in ((fp.get("data_quality") or {}).get("expectations") or []):
                passed, failed = int(x.get("passed_records", 0)), int(x.get("failed_records", 0))
                total = passed + failed
                exps[(x.get("dataset", name), x["name"])] = Expectation(
                    dataset=x.get("dataset", name), name=x["name"], passed=passed, failed=failed,
                    failed_pct=round(100 * failed / total, 4) if total else 0.0)
        if e.get("level") == "ERROR":
            exc = ((e.get("error") or {}).get("exceptions") or [{}])[0]
            msg = exc.get("message") or e.get("message", "")
            if msg and msg[:200] not in [m[:200] for m in out.errors]:
                out.errors.append(f"[{name or 'pipeline'}] {msg[:1200]}")
    out.expectations = list(exps.values())
    return out


def _status(which: Which) -> PipelineStatus:
    pl = client().w.pipelines.get(_pid(which))
    files = []
    for folder in ("bronze", "silver", "gold", "analyst"):
        try:
            files += [p.removeprefix(_root(which) + "/") for p in client().list_files(f"{_root(which)}/{folder}")]
        except Exception:
            pass
    last_error = None
    if pl.latest_updates and pl.latest_updates[0].state and pl.latest_updates[0].state.value == "FAILED":
        errs = _summarize(which, pl.latest_updates[0].update_id, max_events=100).errors
        last_error = errs[0] if errs else None
    return PipelineStatus(which=which, name=pl.name, state=pl.state.value if pl.state else "?",
                          updates=[UpdateSummary(update_id=u.update_id, state=u.state.value if u.state else "?",
                                                 created=u.creation_time) for u in (pl.latest_updates or [])[:5]],
                          files=sorted(files), last_error=last_error)


@tool()
def list_pipelines() -> PipelineList:
    """The two project pipelines (dev and prod): state, recent updates, source files, last error."""
    return PipelineList(pipelines=[_status("dev"), _status("prod")])


@tool()
def get_pipeline_status(which: Which = "dev") -> PipelineStatus:
    """State, recent updates, source files and the last error of the dev or prod pipeline."""
    return _status(which)


@tool()
def read_event_log(which: Which = "dev", update_id: str | None = None) -> EventLogSummary:
    """Summarized event log for one update (default: the latest): update state, errors with exception messages,
    per-dataset status and rows written, and expectation pass/fail counts."""
    return _summarize(which, update_id)


@tool()
def get_expectation_results(which: Which = "dev", update_id: str | None = None) -> EventLogSummary:
    """Expectation pass/fail counts per dataset for one update (default: the latest)."""
    s = _summarize(which, update_id)
    return s.model_copy(update={"rows_written": {}, "datasets": {}})


@tool()
def read_pipeline_file(which: Which, folder: str, file_name: str) -> FileText:
    """Source SQL of one pipeline file, e.g. which='prod', folder='silver', file_name='trips.sql'."""
    import base64
    from databricks.sdk.service.workspace import ExportFormat
    if folder not in ("bronze", "silver", "gold", "analyst") or "/" in file_name or ".." in file_name:
        raise ValueError("folder must be bronze/silver/gold/analyst and file_name a plain name")
    path = f"{_root(which)}/{folder}/{file_name}"
    text = base64.b64decode(client().w.workspace.export(path, format=ExportFormat.SOURCE).content).decode()
    return FileText(path=path, text=text[:6000], truncated=len(text) > 6000)


@tool(read_only=False)
def write_pipeline_file(folder: str, file_name: str, sql: str) -> FileResult:
    """Write one dataset definition into the DEV pipeline (folder 'analyst' for new datasets; 'bronze'/'silver'
    to patch the dev copy of an existing one). The file must define exactly one
    CREATE OR REFRESH MATERIALIZED VIEW | STREAMING TABLE with an unqualified name; it publishes to sandbox."""
    g = check_pipeline_file(file_name, folder, sql)
    path = f"{config.DEV_ROOT}/{folder}/{file_name}"
    if not g.allowed:
        log_event("guard_blocked", {"tool": "write_pipeline_file", "path": path, "reason": g.reason,
                                    "sql": sql[:2000]})
        return FileResult(ok=False, path=path, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    client().write_file(path, sql)
    return FileResult(ok=True, path=path)


@tool(read_only=False)
def remove_pipeline_file(file_name: str) -> FileResult:
    """Delete one file from the DEV pipeline's analyst folder (e.g. an abandoned draft)."""
    if "/" in file_name or ".." in file_name or not file_name.endswith(".sql"):
        return FileResult(ok=False, error="file_name must be a plain *.sql name", blocked=True)
    path = f"{config.DEV_ROOT}/analyst/{file_name}"
    client().delete_file(path)
    return FileResult(ok=True, path=path)


def _run(validate_only: bool, full_refresh: bool = False, timeout_s: float = 1200) -> RunResult:
    pid = _pid("dev")
    update_id = client().start_update(pid, validate_only=validate_only, full_refresh=full_refresh)
    state = client().wait_update(pid, update_id, timeout_s=timeout_s)
    return RunResult(ok=state == "COMPLETED", update_id=update_id, state=state, validate_only=validate_only,
                     summary=_summarize("dev", update_id))


@tool(read_only=False)
def validate_pipeline() -> RunResult:
    """Validate the DEV pipeline without processing data: checks every file parses and resolves (about 1 min)."""
    return _run(validate_only=True, timeout_s=600)


@tool(read_only=False)
def run_pipeline_update(full_refresh: bool = False) -> RunResult:
    """Run an update of the DEV pipeline (publishes to sandbox) and wait for it. Returns errors, rows written and
    expectation results. Takes 1-3 minutes."""
    return _run(validate_only=False, full_refresh=full_refresh)
