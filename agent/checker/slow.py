"""Slow tier of the checker: once per run, after the fast tier is green and the critic approves.

render -> guard (check_pipeline_file) -> write into the DEV pipeline's analyst folder -> validate-only update ->
update that refreshes only this dataset -> expectation results from the event log. Uses the same guarded MCP tool
functions the agent has, so the orchestrator cannot do anything the agent couldn't.
"""
from agent.artifacts import BuildArtifacts, CheckResult
from agent.render import file_name, render
from mcp_server.databricks_client import client
from mcp_server.tools import pipelines as pt

import config


def run_slow(art: BuildArtifacts, run_id: str, request: str) -> list[CheckResult]:
    out: list[CheckResult] = []
    text = render(art, run_id, request)
    w = pt.write_pipeline_file.__wrapped__("analyst", file_name(art), text)
    out.append(CheckResult(name="pipeline_file_guarded", tier="slow", passed=w.ok,
                           details=w.error or f"wrote {w.path}", evidence_sql=text))
    if not w.ok:
        return out

    v = pt._run(validate_only=True, timeout_s=600)
    out.append(CheckResult(name="pipeline_validates", tier="slow", passed=v.ok,
                           details=f"validate-only update {v.update_id}: {v.state}"
                                   + (f"; errors: {' | '.join(v.summary.errors)[:1200]}" if v.summary and v.summary.errors else "")))
    if not v.ok:
        return out

    # Refresh only the new dataset: bronze/silver in dev are already built.
    pid = config.DEV_PIPELINE_ID
    update_id = client().w.pipelines.start_update(pipeline_id=pid, refresh_selection=[art.output_name]).update_id
    state = client().wait_update(pid, update_id, timeout_s=1200)
    summary = pt._summarize("dev", update_id)
    out.append(CheckResult(name="pipeline_update_succeeds", tier="slow", passed=state == "COMPLETED",
                           details=f"update {update_id}: {state}; rows written: {summary.rows_written}"
                                   + (f"; errors: {' | '.join(summary.errors)[:1200]}" if summary.errors else "")))
    for e in summary.expectations:
        out.append(CheckResult(name=f"pipeline_expectation_{e.name}", tier="slow", passed=e.failed_pct <= 5.0,
                               details=f"{e.dataset}: {e.failed:,} failed of {e.passed + e.failed:,} "
                                       f"({e.failed_pct}%)"))
    return out


def remove_dev_file(art: BuildArtifacts) -> None:
    try:
        pt.remove_pipeline_file.__wrapped__(file_name(art))
    except Exception:
        pass
