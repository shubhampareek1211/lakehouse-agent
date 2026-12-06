"""Slow tier of the checker: once per run, after the fast tier is green and the critic approves.

render -> guard (check_pipeline_file) -> write into the DEV pipeline's analyst folder -> validate-only update ->
update that refreshes only this dataset -> column comments set and read back -> expectation results from
the event log. Uses the same guarded MCP tool
functions the agent has, so the orchestrator cannot do anything the agent couldn't.

There is one dev pipeline, and a validate covers every file in it, so:
  - only one slow tier runs at a time (module lock; one process on Cloud Run, see agent/context.py);
  - at start, leftover analyst/ files from earlier runs are removed (under the lock nobody else is mid-check, and
    promote re-renders from the stored artifacts, so a draft is never needed after its own check);
  - this run's file is removed in `finally`, whatever happens;
  - an update already active on the pipeline is waited out (bounded) instead of crashing start_update.
"""
import threading
import time

from agent.artifacts import BuildArtifacts, CheckResult
from agent.comments import apply_and_verify
from agent.render import file_name, render
from mcp_server.databricks_client import client
from mcp_server.tools import pipelines as pt

import config

_DEV_LOCK = threading.Lock()
LOCK_WAIT_S = 900
IDLE_WAIT_S = 300
_TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}


def run_slow(art: BuildArtifacts, run_id: str, request: str) -> list[CheckResult]:
    if not _DEV_LOCK.acquire(timeout=LOCK_WAIT_S):
        return [CheckResult(name="dev_pipeline_available", tier="slow", passed=False,
                            details=f"another run held the dev pipeline for more than {LOCK_WAIT_S}s")]
    try:
        _remove_stale(keep=file_name(art))
        return _run_locked(art, run_id, request)
    except Exception as e:  # report as a failed check instead of crashing the run
        return [CheckResult(name="pipeline_check_error", tier="slow", passed=False,
                            details=f"{type(e).__name__}: {str(e)[:600]}")]
    finally:
        remove_dev_file(art)
        _DEV_LOCK.release()


def _run_locked(art: BuildArtifacts, run_id: str, request: str) -> list[CheckResult]:
    out: list[CheckResult] = []
    text = render(art, run_id, request)
    w = pt.write_pipeline_file.__wrapped__("analyst", file_name(art), text)
    out.append(CheckResult(name="pipeline_file_guarded", tier="slow", passed=w.ok,
                           details=w.error or f"wrote {w.path}", evidence_sql=text))
    if not w.ok:
        return out

    pid = config.DEV_PIPELINE_ID
    if (busy := wait_idle(pid)):
        out.append(CheckResult(name="dev_pipeline_available", tier="slow", passed=False, details=busy))
        return out
    v = pt._run(validate_only=True, timeout_s=600)
    out.append(CheckResult(name="pipeline_validates", tier="slow", passed=v.ok,
                           details=f"validate-only update {v.update_id}: {v.state}"
                                   + (f"; errors: {' | '.join(v.summary.errors)[:1200]}" if v.summary and v.summary.errors else "")))
    if not v.ok:
        return out

    # Refresh only the new dataset: bronze/silver in dev are already built.
    if (busy := wait_idle(pid)):
        out.append(CheckResult(name="dev_pipeline_available", tier="slow", passed=False, details=busy))
        return out
    update_id = client().w.pipelines.start_update(pipeline_id=pid, refresh_selection=[art.output_name]).update_id
    state = client().wait_update(pid, update_id, timeout_s=1200)
    summary = pt._summarize("dev", update_id)
    out.append(CheckResult(name="pipeline_update_succeeds", tier="slow", passed=state == "COMPLETED",
                           details=f"update {update_id}: {state}; rows written: {summary.rows_written}"
                                   + (f"; errors: {' | '.join(summary.errors)[:1200]}" if summary.errors else "")))
    if state == "COMPLETED" and art.column_comments:
        # Lakeflow ignores comments in the column list: set them and verify on the real table (see agent/comments.py)
        ok, details = apply_and_verify(client(), f"{config.SANDBOX}.{art.output_name}", art)
        out.append(CheckResult(name="column_comments_applied", tier="slow", passed=ok, details=details))
    for e in summary.expectations:
        out.append(CheckResult(name=f"pipeline_expectation_{e.name}", tier="slow", passed=e.failed_pct <= 5.0,
                               details=f"{e.dataset}: {e.failed:,} failed of {e.passed + e.failed:,} "
                                       f"({e.failed_pct}%)"))
    return out


def _latest_state(pid: str) -> str | None:
    p = client().w.pipelines.get(pipeline_id=pid)
    latest = (getattr(p, "latest_updates", None) or [None])[0]
    st = getattr(latest, "state", None)
    return getattr(st, "value", st) if st is not None else None


def wait_idle(pid: str, timeout_s: float = IDLE_WAIT_S, poll_s: float = 10) -> str | None:
    """Wait until the pipeline has no active update. Returns None when idle, else why it is still busy."""
    t0 = time.monotonic()
    while True:
        state = _latest_state(pid)
        if state is None or state in _TERMINAL:
            return None
        if time.monotonic() - t0 > timeout_s:
            return f"dev pipeline still busy (latest update {state}) after {timeout_s:.0f}s"
        time.sleep(poll_s)


def _remove_stale(keep: str) -> None:
    try:
        names = [path.rsplit("/", 1)[-1] for path in client().list_files(f"{config.DEV_ROOT}/analyst")]
    except Exception:
        return
    for name in names:
        if name.endswith(".sql") and name != keep:
            try:
                pt.remove_pipeline_file.__wrapped__(name)
            except Exception:
                pass


def remove_dev_file(art: BuildArtifacts) -> None:
    try:
        pt.remove_pipeline_file.__wrapped__(file_name(art))
    except Exception:
        pass
