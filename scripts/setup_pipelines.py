"""Upload pipeline SQL to the workspace and create the prod + dev Lakeflow pipelines (plan steps 0.8-0.9).

  uv run scripts/setup_pipelines.py              # upload files, create/update both pipelines (no run)
  uv run scripts/setup_pipelines.py --run        # ...then run prod and dev once, report counts, and record
                                                 # the dev ops baseline (healthy profiles for the first drill)

prod: reads raw.tlc, publishes bronze/silver/gold, runs as promoter-sp. Its analyst/ folder receives promotions.
dev:  reads sandbox.raw_dev, publishes ONLY to sandbox, runs as agent-sp. The agent writes into its analyst/ folder.
Both are serverless and triggered (not continuous). Pipeline ids are written to .env.
"""
import argparse
import time
from pathlib import Path

from databricks.sdk.service import pipelines as p
from databricks.sdk.service.workspace import ImportFormat

from admin import admin_client, config, run_sql
from create_service_principals import set_env

SRC = config.ROOT / "pipelines"
C = config.CATALOG
VOL = f"/Volumes/{C}"

PIPELINES = {
    "prod": dict(name="lakehouse-agent-prod", root=config.PROD_ROOT, sp_env="PROMOTER_CLIENT_ID",
                 id_env="PROD_PIPELINE_ID", schema="bronze", development=True,  # production mode (auto-retry) only for the demo
                 folders=("bronze", "silver", "gold"),
                 conf={"bronze": "bronze", "silver": "silver", "gold": "gold",
                       "source_path": f"{VOL}/raw/tlc/yellow/", "zones_table": f"{C}.raw.taxi_zones"}),
    "dev": dict(name="lakehouse-agent-dev", root=config.DEV_ROOT, sp_env="DATABRICKS_CLIENT_ID",
                id_env="DEV_PIPELINE_ID", schema="sandbox", development=True,
                folders=("bronze", "silver"),
                conf={"bronze": "sandbox", "silver": "sandbox", "gold": "sandbox",
                      "source_path": f"{VOL}/sandbox/raw_dev/yellow/", "zones_table": f"{C}.raw.taxi_zones"}),
}


def load_zones(w) -> None:
    """The zone lookup is static reference data: one plain Delta table both pipelines join to."""
    run_sql(w, f"CREATE OR REPLACE TABLE {C}.raw.taxi_zones COMMENT 'NYC TLC taxi zone lookup: one row per "
               f"location_id with borough, zone and service zone. Static reference data loaded by setup.' AS "
               f"SELECT CAST(LocationID AS INT) AS location_id, Borough AS borough, Zone AS zone, "
               f"trim(service_zone) AS service_zone FROM read_files('{VOL}/raw/tlc/zones/', format => 'csv', "
               f"header => true)")


def remove_stale(w, spec: dict) -> None:
    """Delete workspace files that no longer exist in the repo (so the pipeline drops those datasets)."""
    for folder in spec["folders"]:
        keep = {f.name for f in (SRC / folder).glob("*.sql")}
        for obj in w.workspace.list(f"{spec['root']}/{folder}"):
            name = obj.path.rsplit("/", 1)[-1]
            if name.endswith(".sql") and name not in keep:
                w.workspace.delete(obj.path)
                print(f"  removed stale {obj.path}")


def upload(w, spec: dict) -> None:
    for folder in spec["folders"]:
        for f in sorted((SRC / folder).glob("*.sql")):
            dest = f"{spec['root']}/{folder}/{f.name}"
            w.workspace.upload(dest, f.read_bytes(), format=ImportFormat.RAW, overwrite=True)
            print(f"  uploaded {dest}")


def ensure_pipeline(w, kind: str, spec: dict) -> str:
    import os
    sp = os.environ[spec["sp_env"]]
    args = dict(name=spec["name"], catalog=C, schema=spec["schema"], serverless=True, continuous=False,
                development=spec["development"], channel="CURRENT", configuration=spec["conf"],
                root_path=spec["root"],
                libraries=[p.PipelineLibrary(glob=p.PathPattern(include=f"{spec['root']}/**"))],
                run_as=p.RunAs(service_principal_name=sp))
    existing = [x for x in w.pipelines.list_pipelines(filter=f"name LIKE '{spec['name']}'")]
    if existing:
        pid = existing[0].pipeline_id
        w.pipelines.update(pipeline_id=pid, **args)
        print(f"  updated {kind} pipeline {pid}")
    else:
        pid = w.pipelines.create(**args).pipeline_id
        print(f"  created {kind} pipeline {pid}")
    set_env(spec["id_env"], pid)
    return pid


def set_permissions(w, ids: dict[str, str]) -> None:
    """agent-sp: CAN_RUN on dev, CAN_VIEW on prod, read the prod folder. promoter-sp: CAN_MANAGE on prod."""
    import os
    from databricks.sdk.service.workspace import WorkspaceObjectAccessControlRequest, WorkspaceObjectPermissionLevel
    agent, promoter = os.environ["DATABRICKS_CLIENT_ID"], os.environ["PROMOTER_CLIENT_ID"]
    acl = {"dev": [(agent, p.PipelinePermissionLevel.CAN_RUN)],
           "prod": [(agent, p.PipelinePermissionLevel.CAN_VIEW), (promoter, p.PipelinePermissionLevel.CAN_MANAGE)]}
    for kind, pid in ids.items():
        w.pipelines.update_permissions(pid, access_control_list=[
            p.PipelineAccessControlRequest(service_principal_name=sp, permission_level=lvl) for sp, lvl in acl[kind]])
        print(f"  permissions set on {kind} pipeline")
    oid = w.workspace.get_status(config.PROD_ROOT).object_id
    w.workspace.update_permissions("directories", str(oid), access_control_list=[WorkspaceObjectAccessControlRequest(
        service_principal_name=agent, permission_level=WorkspaceObjectPermissionLevel.CAN_READ)])
    print("  agent-sp can read the prod folder")


def run_once(w, kind: str, pid: str) -> bool:
    update_id = w.pipelines.start_update(pipeline_id=pid).update_id
    print(f"  {kind}: update {update_id} started")
    t0 = time.monotonic()
    while True:
        u = w.pipelines.get_update(pipeline_id=pid, update_id=update_id).update
        state = u.state.value if u.state else "?"
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(15)
    print(f"  {kind}: {state} after {time.monotonic() - t0:.0f}s")
    if state != "COMPLETED":
        for e in w.pipelines.list_pipeline_events(pipeline_id=pid, max_results=50):
            if e.level and e.level.value == "ERROR":
                print(f"    ERROR {e.message[:300]}")
    return state == "COMPLETED"


def report(w, kind: str) -> None:
    schemas = {"prod": [("bronze", "yellow_trips"), ("raw", "taxi_zones"), ("silver", "trips"),
                        ("gold", "daily_trips_by_borough"), ("gold", "monthly_revenue_by_vendor")],
               "dev": [("sandbox", "yellow_trips"), ("sandbox", "trips")]}[kind]
    for s, t in schemas:
        n = run_sql(w, f"SELECT count(*) FROM {C}.{s}.{t}", quiet=True)[0][0]
        print(f"    {s}.{t}: {int(n):,} rows")


def record_baseline() -> list[str]:
    """Cache healthy profiles of the dev tables, so the first ops drill compares against clean data."""
    from agent import faults
    return faults.profile_baseline()


def deploy(w, run: bool = False, only: str | None = None, baseline: bool = True) -> tuple[dict[str, str], dict[str, bool]]:
    """Upload the pipeline files and create/update the pipelines; with run, run each once and report counts.
    After a successful dev run, also records the ops baseline (unless baseline=False). Returns (ids, completed)."""
    load_zones(w)
    ids = {}
    for kind, spec in PIPELINES.items():
        if only and kind != only:
            continue
        print(f"{kind}:")
        remove_stale(w, spec)
        upload(w, spec)
        ids[kind] = ensure_pipeline(w, kind, spec)
    set_permissions(w, ids)
    completed: dict[str, bool] = {}
    if run:
        for kind, pid in ids.items():
            completed[kind] = run_once(w, kind, pid)
            if completed[kind]:
                report(w, kind)
        if baseline and completed.get("dev"):
            try:
                for line in record_baseline():
                    print(f"  baseline  {line}")
            except Exception as e:  # the pipelines are fine; only the drill comparison is missing
                print(f"  baseline not recorded ({type(e).__name__}: {str(e)[:200]}); "
                      f"run `uv run scripts/inject_fault.py baseline`")
    return ids, completed


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="store_true", help="run prod and dev once (serverless, billable)")
    ap.add_argument("--only", choices=["prod", "dev"])
    args = ap.parse_args()
    import dotenv
    dotenv.load_dotenv(config.ROOT / ".env", override=True)
    deploy(admin_client(), run=args.run, only=args.only)
