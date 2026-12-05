"""The ONLY code that writes prod (brief §6). Runs as promoter-sp, and only after a recorded human approval.

promote(run_id):  re-render the approved artifacts as gold.<name> -> write into the prod pipeline's analyst folder
                  -> prod update refreshing just that dataset -> apply UC tags -> append status 'promoted'
reject(run_id):   remove the dev draft, append 'rejected'
rollback(run_id): delete the prod file, update prod (the dataset is dropped), append 'rolled_back'
"""
import config
from agent.context import RunContext
from agent.render import file_name, render
from mcp_server.databricks_client import client

PROD_SCHEMA = "gold"


def record_decision(run_id: str, decision: str, approver: str, note: str = "") -> None:
    client().ops_insert("approvals", [{"run_id": run_id, "decision": decision, "approver": approver[:100],
                                       "payload": {"note": note[:1000]}}])


def _approved(run_id: str) -> bool:
    r = client().sql(f"SELECT decision FROM {config.AGENT_OPS}.approvals_current WHERE run_id = :r", {"r": run_id},
                     max_rows=1)
    return bool(r.rows) and r.rows[0][0] == "approve"


def promote(run_id: str) -> dict:
    ctx = RunContext.load(run_id)
    if ctx.status != "awaiting_approval":
        raise PermissionError(f"run {run_id} is '{ctx.status}', not awaiting approval")
    if not _approved(run_id):
        raise PermissionError(f"run {run_id} has no recorded human approval")
    art = ctx.final_artifacts()
    prod = client("promoter")
    path = f"{config.PROD_ROOT}/analyst/{file_name(art)}"
    prod.write_file(path, render(art, run_id, ctx.request, target_schema=PROD_SCHEMA))
    ctx.set_status("promoting", prod_file=path)
    ctx.flush()

    pid = config.PROD_PIPELINE_ID
    update_id = prod.w.pipelines.start_update(pipeline_id=pid,
                                              refresh_selection=[f"{PROD_SCHEMA}.{art.output_name}"]).update_id
    state = prod.wait_update(pid, update_id, timeout_s=1500)
    target = f"{config.CATALOG}.{PROD_SCHEMA}.{art.output_name}"
    result = {"prod_file": path, "update_id": update_id, "state": state, "table": target}
    if state != "COMPLETED":
        ctx.result = {**ctx.result, "promotion": result}
        ctx.set_status("promotion_failed", **result)
        ctx.flush()
        return result
    if art.tags:
        pairs = ", ".join(f"'{k}' = '{v}'" for k, v in art.tags.items()
                          if k.replace("_", "").isalnum() and str(v).replace("_", "").replace("-", "").isalnum())
        if pairs:
            r = prod.sql(f"ALTER MATERIALIZED VIEW {target} SET TAGS ({pairs})", raise_on_error=False, max_rows=1)
            result["tags"] = "applied" if r.error is None else f"not applied: {r.error[:200]}"
    result["rows"] = int(prod.scalar(f"SELECT count(*) FROM {target}") or 0)
    ctx.result = {**ctx.result, "promotion": result}
    ctx.set_status("promoted", **result)
    ctx.flush()
    return result


def reject(run_id: str) -> None:
    ctx = RunContext.load(run_id)
    art = ctx.final_artifacts()
    if art:
        from agent.checker.slow import remove_dev_file
        remove_dev_file(art)
    ctx.set_status("rejected")
    ctx.flush()


def rollback(run_id: str) -> dict:
    ctx = RunContext.load(run_id)
    if ctx.status != "promoted":
        raise PermissionError(f"run {run_id} is '{ctx.status}', not promoted")
    art = ctx.final_artifacts()
    prod = client("promoter")
    prod.delete_file(f"{config.PROD_ROOT}/analyst/{file_name(art)}")
    update_id = prod.start_update(config.PROD_PIPELINE_ID)
    state = prod.wait_update(config.PROD_PIPELINE_ID, update_id, timeout_s=1500)
    ctx.set_status("rolled_back", update_id=update_id, state=state)
    ctx.flush()
    return {"update_id": update_id, "state": state}
