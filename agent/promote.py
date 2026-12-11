"""The ONLY code that writes prod (brief §6). Runs as promoter-sp, and only after a recorded human approval.

approve(run_id, artifact_hash, approver):
    under the run lock: status must be awaiting_approval; the hash the approver saw must equal the hash stored when
    the run reached awaiting_approval AND the hash of the artifacts promote is about to ship; the exact prod file
    text must pass the pipeline guard; the name must not collide with anything in gold. Only then the approval row
    is written and the run moves to 'promoting' (a second approve sees 'promoting' and is a no-op).
    Then: write gold.<name> into the prod analyst folder -> prod update refreshing just that dataset -> UC tags -> column comments ->
    'promoted'. Any failure removes the prod file again and ends in 'promote_failed'.
reject(run_id):   only from awaiting_approval; append 'rejected'.
rollback(run_id): from promoted or promote_failed: delete the prod file, update prod, then DROP the gold table
                  (Lakeflow leaves it behind) and read back that it is gone.

approve_ops(run_id, hash, approver) / reject_ops(run_id, approver):
    the ops path. Nothing reaches prod: the fault was injected into dev data, and the fix already runs in dev. Approve
    checks the same hash binding (the diagnosis + dev patch the approver saw, re-hashed from the stored 'ops'
    artifacts row), records the governance decision, remembers the incident with record_finding and ends 'resolved'.
    Reject records the decision and puts the baseline dev silver file back if the run's patch is still there. A prod
    patch would be a later, separately approved step.

Trust split: decisions live in <catalog>.governance.approvals, which only promoter-sp can write (agent-sp can read).
Run state and artifacts live in agent_ops, which agent-sp can write, so they are UNTRUSTED here: promote recomputes
the hash of the artifacts it is about to ship and requires it to equal the artifact_hash in the trusted approval.
A swapped artifacts row therefore fails closed instead of reaching gold.
"""
import json

import config
from agent import guards
from agent.artifacts import IDENT
from agent.comments import apply_and_verify
from agent.context import RunContext, StateError, artifact_hash, run_lock
from agent.render import file_name, render
from mcp_server.databricks_client import client
from mcp_server.tools.common import log_event

PROD_SCHEMA = "gold"
CORE_GOLD = {"daily_trips_by_borough", "monthly_revenue_by_vendor"}  # datasets the prod pipeline itself owns
DONE = {"promoting", "promoted", "promote_failed", "rolled_back"}


class PromotionRefused(PermissionError):
    """Approval refused before anything was written (wrong state, hash mismatch, guard, name collision)."""


def record_decision(run_id: str, decision: str, approver: str, artifact_hash_: str | None, note: str = "") -> None:
    """Append a human decision to the governance table, as promoter-sp (agent-sp cannot write there)."""
    client("promoter").sql(
        f"INSERT INTO {config.GOVERNANCE}.approvals (run_id, ts, decision, approver, artifact_hash, payload) "
        f"VALUES (:run_id, current_timestamp(), :decision, :approver, :artifact_hash, :payload)",
        {"run_id": run_id, "decision": decision, "approver": approver[:100], "artifact_hash": artifact_hash_,
         "payload": json.dumps({"note": note[:1000]})}, max_rows=1)


def trusted_decision(run_id: str) -> tuple[str, str | None] | None:
    """(decision, artifact_hash) from governance.approvals_current, or None."""
    r = client("promoter").sql(f"SELECT decision, artifact_hash FROM {config.GOVERNANCE}.approvals_current "
                               f"WHERE run_id = :r", {"r": run_id}, max_rows=1)
    return (r.rows[0][0], r.rows[0][1]) if r.rows else None


def prod_text(art, run_id: str, request: str) -> str:
    return render(art, run_id, request, target_schema=PROD_SCHEMA)


def name_collision(output_name: str, db=None) -> str | None:
    """Why `output_name` cannot be promoted as a new gold dataset, or None. Checks core names, an existing prod
    analyst file and an existing gold table/view."""
    if output_name in CORE_GOLD:
        return f"'{output_name}' is a core gold dataset owned by the prod pipeline"
    db = db or client("promoter")
    try:
        names = {p.rsplit("/", 1)[-1] for p in db.list_files(f"{config.PROD_ROOT}/analyst")}
    except Exception:
        names = set()
    if f"{output_name}.sql" in names:
        return f"a prod analyst file '{output_name}.sql' already exists (from another run)"
    n = db.scalar(f"SELECT count(*) FROM {config.CATALOG}.information_schema.tables "
                  f"WHERE table_schema = :s AND table_name = :n", {"s": PROD_SCHEMA, "n": output_name})
    if int(n or 0):
        return f"{config.CATALOG}.{PROD_SCHEMA}.{output_name} already exists"
    return None


def _refuse(ctx: RunContext, why: str, **extra) -> None:
    log_event("guard_blocked" if extra.get("guard") else "promotion_refused", {"reason": why, **extra},
              run_id=ctx.run_id)
    ctx.flush()
    raise PromotionRefused(why)


def approve(run_id: str, sent_hash: str, approver: str, note: str = "") -> dict:
    """The approve button. Idempotent: an already promoting/promoted run returns its current state."""
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.status in DONE:
            return {"status": ctx.status, "already_decided": True, "promotion": ctx.result.get("promotion")}
        if ctx.status != "awaiting_approval":
            raise PromotionRefused(f"run {run_id} is '{ctx.status}', not awaiting approval")
        art = ctx.final_artifacts()
        stored = ctx.result.get("artifact_hash")
        if art is None or not stored:
            raise PromotionRefused("run has no checked artifacts to promote")
        actual = artifact_hash(art, run_id)
        if not sent_hash:
            raise PromotionRefused("the approval did not include the artifact fingerprint: the page is out of date. "
                                   "Hard-reload the run page (Cmd+Shift+R) and approve again")
        if sent_hash != stored or actual != stored:
            raise PromotionRefused("the artifacts changed since they were shown for approval (hash mismatch); "
                                   "reload the run page")
        text = prod_text(art, run_id, ctx.request)
        g = guards.check_pipeline_file(file_name(art), "analyst", text, target="prod")
        if not g.allowed:
            _refuse(ctx, f"prod file blocked by the guard: {g.reason}", guard=True, file=file_name(art))
        if (why := name_collision(art.output_name)):
            _refuse(ctx, why)
        record_decision(run_id, "approve", approver, stored, note)
        ctx.set_status("promoting", artifact_hash=stored, approver=approver[:100])
        ctx.flush()
    return _promote(ctx, art, text, stored)


def _promote(ctx: RunContext, art, text: str, approved_hash: str) -> dict:
    prod = client("promoter")
    path = f"{config.PROD_ROOT}/analyst/{file_name(art)}"
    target = f"{config.CATALOG}.{PROD_SCHEMA}.{art.output_name}"
    result: dict = {"prod_file": path, "table": target, "artifact_hash": approved_hash}
    written = False
    try:
        # Trusted check: the governance approval (promoter-only table) must be an approve for exactly these
        # artifacts. agent_ops (where `art` came from) is writable by agent-sp, so it proves nothing by itself.
        decision = trusted_decision(ctx.run_id)
        if decision is None or decision[0] != "approve":
            raise RuntimeError("no approve decision in governance.approvals for this run")
        if not decision[1]:
            raise RuntimeError("the governance approval has no artifact_hash (legacy approval); approve again")
        if artifact_hash(art, ctx.run_id) != decision[1] or decision[1] != approved_hash:
            raise RuntimeError("artifact hash does not match the governance approval; refusing to ship")
        prod.write_file(path, text)
        written = True
        pid = config.PROD_PIPELINE_ID
        update_id = prod.w.pipelines.start_update(pipeline_id=pid,
                                                  refresh_selection=[f"{PROD_SCHEMA}.{art.output_name}"]).update_id
        result["update_id"] = update_id
        state = prod.wait_update(pid, update_id, timeout_s=1500)
        result["state"] = state
        if state != "COMPLETED":
            raise RuntimeError(f"prod update {update_id} ended {state}")
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {str(e)[:400]}"
        if written:
            try:
                prod.delete_file(path)
                result["prod_file_removed"] = True
            except Exception as de:
                result["prod_file_removed"] = f"FAILED: {de}"[:300]
        ctx.result = {**ctx.result, "promotion": result}
        ctx.set_status("promote_failed", **result)
        ctx.flush()
        return {"status": "promote_failed", **result}

    if art.tags:
        pairs = ", ".join(f"'{k}' = '{v}'" for k, v in art.tags.items()
                          if k.replace("_", "").isalnum() and str(v).replace("_", "").replace("-", "").isalnum())
        if pairs:
            r = prod.sql(f"ALTER MATERIALIZED VIEW {target} SET TAGS ({pairs})", raise_on_error=False, max_rows=1)
            result["tags"] = "applied" if r.error is None else f"not applied: {r.error[:200]}"
    if art.column_comments:
        ok, details = apply_and_verify(prod, target, art)
        result["column_comments"] = details if ok else f"NOT fully applied: {details}"
    try:
        result["rows"] = int(prod.scalar(f"SELECT count(*) FROM {target}") or 0)
    except Exception as e:
        result["rows"] = f"count failed: {str(e)[:200]}"
    ctx.result = {**ctx.result, "promotion": result}
    ctx.set_status("promoted", **result)
    ctx.flush()
    return {"status": "promoted", **result}


def reject(run_id: str, approver: str, note: str = "") -> dict:
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.mode != "build":  # an ops run must go through reject_ops, which also undoes its dev patch
            raise StateError(run_id, f"{ctx.mode} run", "rejected through the build endpoint; use the ops decision")
        if ctx.status == "rejected":
            return {"status": "rejected", "already_decided": True}
        if ctx.status != "awaiting_approval":
            raise StateError(run_id, ctx.status, "rejected")
        record_decision(run_id, "reject", approver, ctx.result.get("artifact_hash"), note)
        ctx.set_status("rejected", approver=approver[:100])
        ctx.flush()
    art = ctx.final_artifacts()
    if art:  # normally already gone (the slow tier removes its own draft)
        from agent.checker.slow import remove_dev_file
        remove_dev_file(art)
    return {"status": "rejected"}


def drop_gold(prod, output_name: str) -> dict:
    """Lakeflow does NOT drop a dataset's table when its file leaves the pipeline: after the rollback update of
    build_1206_190248_04802d, gold.monthly_borough_trips was still there and readable. So drop it explicitly (as
    promoter-sp, its owner) and read back that it is gone. Core gold datasets are never dropped."""
    if output_name in CORE_GOLD or not IDENT.fullmatch(output_name):
        return {"table_dropped": False, "drop_error": f"refusing to drop {output_name!r}"}
    target = f"{config.CATALOG}.{PROD_SCHEMA}.{output_name}"
    r = prod.sql(f"DROP MATERIALIZED VIEW IF EXISTS {target}", max_rows=1, raise_on_error=False)
    left = int(prod.scalar(f"SELECT count(*) FROM {config.CATALOG}.information_schema.tables "
                           f"WHERE table_schema = :s AND table_name = :n", {"s": PROD_SCHEMA, "n": output_name}) or 0)
    return {"table_dropped": left == 0, **({"drop_error": r.error[:300]} if r.error else {})}


def rollback(run_id: str) -> dict:
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.status not in ("promoted", "promote_failed"):
            raise StateError(run_id, ctx.status, "rolled_back")
        art = ctx.final_artifacts()
        prod = client("promoter")
        path = f"{config.PROD_ROOT}/analyst/{file_name(art)}"
        try:
            prod.delete_file(path)
            removed = True
        except Exception:
            removed = False  # promote_failed already removed it
        out: dict = {"prod_file_removed": removed}
        if ctx.status == "promoted":  # the dataset exists: an update detaches it from the pipeline, then drop it
            update_id = prod.start_update(config.PROD_PIPELINE_ID)
            out |= {"update_id": update_id,
                    "state": prod.wait_update(config.PROD_PIPELINE_ID, update_id, timeout_s=1500)}
            out |= drop_gold(prod, art.output_name)
        ctx.set_status("rolled_back", **out)
        ctx.flush()
        return {"status": "rolled_back", **out}


# ------------------------------------------------------------------------------------------------- ops
def _ops_artifact(run_id: str) -> dict | None:
    """The latest diagnosis + patch the ops run stored (agent_ops: untrusted, so it is re-hashed, not believed)."""
    r = client().sql(f"SELECT payload FROM {config.AGENT_OPS}.artifacts WHERE run_id = :r AND kind = 'ops' "
                     f"ORDER BY seq DESC LIMIT 1", {"r": run_id}, max_rows=1)
    return json.loads(r.rows[0][0]) if r.rows else None


def approve_ops(run_id: str, sent_hash: str, approver: str, note: str = "") -> dict:
    """Approve an ops diagnosis and its dev fix. Idempotent: an already resolved run returns its state."""
    from agent.ops import RESOLUTION, ops_hash
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.mode != "ops":
            raise PromotionRefused(f"run {run_id} is a {ctx.mode} run; use the build approval")
        if ctx.status == "resolved":
            return {"status": "resolved", "already_decided": True, **(ctx.result.get("ops_decision") or {})}
        if ctx.status != "awaiting_approval":
            raise PromotionRefused(f"run {run_id} is '{ctx.status}', not awaiting approval")
        stored = ctx.result.get("artifact_hash")
        if not stored:
            raise PromotionRefused("run has no diagnosis fingerprint to approve")
        if not sent_hash:
            raise PromotionRefused("the approval did not include the diagnosis fingerprint: the page is out of date. "
                                   "Hard-reload the run page (Cmd+Shift+R) and approve again")
        art = _ops_artifact(run_id)
        diag, patch = ctx.result.get("diagnosis"), ctx.result.get("patch")
        actual = ops_hash(run_id, art["diagnosis"], art.get("patch")) if art else None
        if sent_hash != stored or actual != stored or ops_hash(run_id, diag, patch) != stored:
            raise PromotionRefused("the diagnosis or patch changed since it was shown for approval (hash mismatch); "
                                   "reload the run page")
        record_decision(run_id, "approve", approver, stored, note)
        result: dict = {"resolution": RESOLUTION, "artifact_hash": stored, "approver": approver[:100]}
        try:
            result["finding_id"] = _record_ops_finding(run_id, diag, patch, _contract(ctx))
        except Exception as e:  # the decision stands; the memory entry is best effort
            result["finding_error"] = f"{type(e).__name__}: {str(e)[:300]}"
        ctx.result = {**ctx.result, "ops_decision": result}
        ctx.set_status("resolved", **result)
        ctx.flush()
    return {"status": "resolved", **result}


def _contract(ctx):
    """The ops contract of a run's dataset (agent/ops_contract.py; the taxi pipeline for older runs)."""
    from agent.ops_contract import TAXI, for_dataset
    return for_dataset(ctx.dataset_id or None) or TAXI


def _record_ops_finding(run_id: str, diag: dict, patch: str | None, contract=None) -> str:
    """Memory for future investigations (search_past_findings), attributed to this run."""
    from agent.ops_contract import TAXI
    from mcp_server.tools.memory import save_finding
    c = contract or TAXI
    f = save_finding(
        category=diag.get("category") or "other",
        summary=f"[{run_id}] {diag.get('category')} on {diag.get('affected_column') or 'the table'}: "
                f"{diag.get('evidence', '')}"[:500],
        root_cause=diag.get("root_cause", ""),
        fix=diag.get("fix_summary", "") + (f" (dev silver/{c.silver_file} patched and approved; prod unaffected)"
                                           if patch else ""),
        tables=list(c.dev_tables), run_id=run_id)
    return f.finding_id


def reject_ops(run_id: str, approver: str, note: str = "") -> dict:
    """Reject an ops diagnosis; undo its dev patch if nothing replaced it since."""
    from agent.checker.ops_checks import restore_if_current
    with run_lock(run_id):
        ctx = RunContext.load(run_id)
        if ctx.mode != "ops":
            raise StateError(run_id, ctx.status, "rejected")
        if ctx.status == "rejected":
            return {"status": "rejected", "already_decided": True}
        if ctx.status != "awaiting_approval":
            raise StateError(run_id, ctx.status, "rejected")
        record_decision(run_id, "reject", approver, ctx.result.get("artifact_hash"), note)
        ctx.set_status("rejected", approver=approver[:100])
        ctx.flush()
    return {"status": "rejected", "dev_silver": restore_if_current(ctx.result.get("patch"), _contract(ctx))}
