"""Create the project's catalog, schemas, volumes, workspace folders and agent_ops tables (idempotent).

  uv run scripts/setup_catalog.py                 # catalog (if missing), schemas, volumes, folders, agent_ops tables
  uv run scripts/setup_catalog.py --grants        # Unity Catalog grants for the two service principals

Runs as the human admin profile. Grants are a separate step because they change who can write what:
agent-sp reads prod and writes only sandbox + agent_ops; promoter-sp may write silver and gold.
"""
import argparse

from admin import admin_client, config, run_sql

C = config.CATALOG
SCHEMAS = {
    "raw": "Landed source files (UC volume raw.tlc). Written only by ingestion.",
    "bronze": "Prod bronze. Written only by the prod pipeline.",
    "silver": "Prod silver. Written only by the prod pipeline.",
    "gold": "Prod gold. Written only by the prod pipeline and the promote step.",
    "sandbox": "Workspace of the agent: the only schema the agent may write. Dev pipeline target.",
    "agent_ops": "Append-only run state, checks, findings, profiles and injected faults.",
}
VOLUMES = {"raw.tlc": "NYC TLC yellow taxi Parquet + zone lookup (prod input)",
           "sandbox.raw_dev": "One month of TLC files: dev pipeline input and fault-injection target"}

# Append-only tables: a status change is a new row; read current state through the *_current views.
AGENT_OPS_TABLES = {
    "runs": "run_id STRING, seq BIGINT, ts TIMESTAMP, mode STRING, status STRING, payload STRING",
    "events": "run_id STRING, seq BIGINT, ts TIMESTAMP, kind STRING, payload STRING",
    "artifacts": "run_id STRING, seq BIGINT, ts TIMESTAMP, round INT, kind STRING, payload STRING",
    "checks": "run_id STRING, seq BIGINT, ts TIMESTAMP, round INT, name STRING, tier STRING, passed BOOLEAN, "
              "payload STRING",
    "approvals": "run_id STRING, ts TIMESTAMP, decision STRING, approver STRING, payload STRING",
    "findings": "finding_id STRING, ts TIMESTAMP, category STRING, summary STRING, payload STRING",
    "profiles": "table_name STRING, ts TIMESTAMP, payload STRING",
    "injected_faults": "fault_id STRING, ts TIMESTAMP, fault_type STRING, file STRING, status STRING, "
                       "payload STRING",
    "tool_cache": "cache_key STRING, ts TIMESTAMP, tool STRING, payload STRING",
    # one row per action a web visitor takes, keyed by their anonymous session (agent/session_memory.py)
    "session_actions": "session_id STRING, ts TIMESTAMP, kind STRING, run_id STRING, payload STRING",
}
CURRENT_VIEWS = {  # view -> (table, id column)
    "runs_current": ("runs", "run_id"),
    "artifacts_current": ("artifacts", "run_id"),
    "approvals_current": ("approvals", "run_id"),
    "injected_faults_current": ("injected_faults", "fault_id"),
}
# governance: human decisions. Only promoter-sp (and the admin) can write here, so agent-sp, which has MODIFY on
# agent_ops and could therefore even switch off delta.appendOnly there, cannot forge or alter an approval.
GOVERNANCE_TABLES = {
    "approvals": "run_id STRING, ts TIMESTAMP, decision STRING, approver STRING, artifact_hash STRING, "
                 "payload STRING",
}
FOLDERS = [f"{root}/{sub}" for root in (config.DEV_ROOT, config.PROD_ROOT)
           for sub in ("bronze", "silver", "gold", "analyst")]


def create_catalog(w, catalog: str | None = None) -> str:
    """Create the project catalog if it doesn't exist (a fresh workspace has only its default catalog)."""
    catalog = catalog or C
    try:
        w.catalogs.get(catalog)
        print(f"  ok  catalog {catalog} exists")
        return "exists"
    except Exception:
        pass
    try:
        run_sql(w, f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'Lakehouse Agent project catalog'")
    except Exception as e:
        raise SystemExit(f"cannot create catalog {catalog}: {str(e)[:300]}\n  If this workspace doesn't allow new "
                         f"catalogs, use its default one: rerun scripts/bootstrap_workspace.py with --from env "
                         f"--catalog workspace (or set CATALOG=workspace in .env).") from e
    return "created"


WAREHOUSE = {"cluster_size": "2X-Small", "auto_stop_mins": 5, "min_num_clusters": 1, "max_num_clusters": 1}


def configure_warehouse(w, warehouse_id: str | None = None) -> str:
    """Size the project warehouse for this app: serverless 2X-Small, one cluster, auto-stop after 5 idle minutes.
    warehouses.edit resets every field it isn't given, so the existing ones are passed through."""
    from databricks.sdk.service.sql import EditWarehouseRequestWarehouseType
    wid = warehouse_id or config.WAREHOUSE_ID
    wh = w.warehouses.get(wid)
    current = {k: getattr(wh, k, None) for k in WAREHOUSE}
    if current == WAREHOUSE and wh.enable_serverless_compute:
        print(f"  ok  warehouse {wh.name} already {WAREHOUSE['cluster_size']}, auto-stop {WAREHOUSE['auto_stop_mins']} min")
        return "unchanged"
    # Serverless needs the PRO type; any other existing setting is kept as it is.
    wtype = EditWarehouseRequestWarehouseType.PRO
    keep = {k: getattr(wh, k, None) for k in ("spot_instance_policy", "channel", "tags", "enable_photon",
                                               "instance_profile_arn", "statement_timeout")}
    w.warehouses.edit(wid, name=wh.name, enable_serverless_compute=True, warehouse_type=wtype,
                      **{k: v for k, v in keep.items() if v is not None}, **WAREHOUSE)
    print(f"  ok  warehouse {wh.name}: {current['cluster_size']} -> {WAREHOUSE['cluster_size']}, auto-stop "
          f"{current['auto_stop_mins']} -> {WAREHOUSE['auto_stop_mins']} min, 1 cluster, serverless")
    return "resized"


def setup(w) -> None:
    print(f"Catalog {C}")
    create_catalog(w)
    print(f"Schemas in {C}")
    for s, comment in SCHEMAS.items():
        run_sql(w, f"CREATE SCHEMA IF NOT EXISTS {C}.{s} COMMENT '{comment}'")
    print("Volumes")
    for v, comment in VOLUMES.items():
        run_sql(w, f"CREATE VOLUME IF NOT EXISTS {C}.{v} COMMENT '{comment}'")
    print("agent_ops tables (append-only)")
    for t, cols in AGENT_OPS_TABLES.items():
        run_sql(w, f"CREATE TABLE IF NOT EXISTS {C}.agent_ops.{t} ({cols}) "
                   f"TBLPROPERTIES ('delta.appendOnly' = 'true')")
    for view, (table, key) in CURRENT_VIEWS.items():
        order = "seq DESC, ts DESC" if "seq" in AGENT_OPS_TABLES[table] else "ts DESC"
        run_sql(w, f"CREATE OR REPLACE VIEW {C}.agent_ops.{view} AS SELECT * FROM {C}.agent_ops.{table} "
                   f"QUALIFY row_number() OVER (PARTITION BY {key} ORDER BY {order}) = 1")
    print("governance tables (append-only, promoter-sp writes)")
    run_sql(w, f"CREATE SCHEMA IF NOT EXISTS {C}.governance COMMENT 'Human approval decisions. Written only by "
               f"promoter-sp; read by the app.'")
    for t, cols in GOVERNANCE_TABLES.items():
        run_sql(w, f"CREATE TABLE IF NOT EXISTS {C}.governance.{t} ({cols}) "
                   f"TBLPROPERTIES ('delta.appendOnly' = 'true')")
    run_sql(w, f"CREATE OR REPLACE VIEW {C}.governance.approvals_current AS SELECT * FROM {C}.governance.approvals "
               f"QUALIFY row_number() OVER (PARTITION BY run_id ORDER BY ts DESC) = 1")
    print("Workspace folders")
    for f in FOLDERS:
        w.workspace.mkdirs(f)
        print(f"  ok  {f}")
    print("MLflow experiment")
    exp = experiment(w)
    print(f"  ok  {config.MLFLOW_EXPERIMENT} (id {exp})")


def experiment(w) -> str:
    try:
        return w.experiments.get_by_name(config.MLFLOW_EXPERIMENT).experiment.experiment_id
    except Exception:
        return w.experiments.create_experiment(name=config.MLFLOW_EXPERIMENT).experiment_id


def find_sp(w, name: str) -> str:
    sps = [s for s in w.service_principals.list(filter=f'displayName eq "{name}"')]
    if not sps:
        raise SystemExit(f"Service principal '{name}' not found. Create it first (plan step 0.5).")
    return sps[0].application_id


def grants(w) -> None:
    agent, promoter = find_sp(w, "agent-sp"), find_sp(w, "promoter-sp")
    print(f"Grants: agent-sp={agent} promoter-sp={promoter}")
    for sp in (agent, promoter):
        run_sql(w, f"GRANT USE CATALOG ON CATALOG {C} TO `{sp}`")
        for s in ("raw", "bronze", "silver", "gold"):
            run_sql(w, f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.{s} TO `{sp}`")
        run_sql(w, f"GRANT READ VOLUME ON VOLUME {C}.raw.tlc TO `{sp}`")
        run_sql(w, f"GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA {C}.agent_ops TO `{sp}`")
    # agent-sp: the only writable schemas are sandbox and agent_ops.
    run_sql(w, f"GRANT ALL PRIVILEGES ON SCHEMA {C}.sandbox TO `{agent}`")
    # agent_ops: read + insert only (granted above). No ALL PRIVILEGES: that would let agent-sp ALTER the tables,
    # e.g. switch off delta.appendOnly. (Independent review, 12/6.)
    run_sql(w, f"REVOKE ALL PRIVILEGES ON SCHEMA {C}.agent_ops FROM `{agent}`")
    run_sql(w, f"GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA {C}.agent_ops TO `{agent}`")
    # promoter-sp: may create and refresh prod datasets (prod pipeline runs as it). It must NOT read sandbox: a
    # promoted gold table could otherwise depend on agent-writable data (independent review, 12/6).
    for s in ("bronze", "silver", "gold"):
        run_sql(w, f"GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW "
                   f"ON SCHEMA {C}.{s} TO `{promoter}`")
    run_sql(w, f"REVOKE ALL PRIVILEGES ON SCHEMA {C}.sandbox FROM `{promoter}`")
    # governance: promoter-sp writes, agent-sp only reads.
    run_sql(w, f"GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA {C}.governance TO `{promoter}`")
    run_sql(w, f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.governance TO `{agent}`")
    # The human admin: read-only on everything the project creates. Pipeline tables are owned by the SPs they run
    # as, so without this the admin cannot query or browse them.
    me = w.current_user.me().user_name
    for s in SCHEMAS:
        run_sql(w, f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.{s} TO `{me}`")
    for v in VOLUMES:
        run_sql(w, f"GRANT READ VOLUME ON VOLUME {C}.{v} TO `{me}`")
    print("Warehouse + folder permissions")
    from databricks.sdk.service import sql as dbsql
    from databricks.sdk.service import workspace as ws
    w.warehouses.update_permissions(config.WAREHOUSE_ID, access_control_list=[
        dbsql.WarehouseAccessControlRequest(service_principal_name=sp,
                                            permission_level=dbsql.WarehousePermissionLevel.CAN_USE)
        for sp in (agent, promoter)])
    for root, sp in ((config.DEV_ROOT, agent), (config.PROD_ROOT, promoter)):
        oid = w.workspace.get_status(root).object_id
        w.workspace.update_permissions("directories", str(oid), access_control_list=[
            ws.WorkspaceObjectAccessControlRequest(service_principal_name=sp,
                                                   permission_level=ws.WorkspaceObjectPermissionLevel.CAN_MANAGE)])
        print(f"  ok  CAN_MANAGE {root} -> {sp}")
    from databricks.sdk.service import ml
    w.experiments.update_permissions(experiment(w), access_control_list=[
        ml.ExperimentAccessControlRequest(service_principal_name=sp,
                                          permission_level=ml.ExperimentPermissionLevel.CAN_EDIT)
        for sp in (agent, promoter)])
    print(f"  ok  CAN_EDIT {config.MLFLOW_EXPERIMENT} -> both service principals")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--grants", action="store_true", help="apply Unity Catalog grants for agent-sp/promoter-sp")
    args = ap.parse_args()
    w = admin_client()
    grants(w) if args.grants else setup(w)
