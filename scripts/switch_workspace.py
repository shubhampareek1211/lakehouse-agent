"""Point the project's .env at a Databricks workspace (the first step of scripts/bootstrap_workspace.py).

  uv run scripts/switch_workspace.py --profile <cli-profile> [--catalog NAME] [--warehouse-id ID]          # shows the change
  uv run scripts/switch_workspace.py --profile <cli-profile> [--catalog NAME] [--warehouse-id ID] --yes    # writes it

Reads the workspace host from the CLI profile (~/.databrickscfg) and picks the workspace's SQL warehouse. Then sets
DATABRICKS_HOST, SQL_WAREHOUSE_ID, ADMIN_PROFILE and CATALOG in .env.

When the host changes, the old workspace's service principal ids and secrets and pipeline ids are blanked, so
create_service_principals.py and setup_pipelines.py make fresh ones. Rerunning against the same workspace keeps them.

Before writing, .env is copied to ../lakehouse-env-<UTC timestamp>.bak: outside the repo, so it can never be committed,
and readable only by you. Secret values are never printed.
"""
import argparse
import configparser
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV = ROOT / ".env"
WORKSPACE_KEYS = ("DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET", "PROMOTER_CLIENT_ID", "PROMOTER_CLIENT_SECRET",
                  "DEV_PIPELINE_ID", "PROD_PIPELINE_ID")   # belong to one workspace: blanked when the host changes
PREFERRED_WAREHOUSE = "lakehouse"   # the project's own warehouse is named lakehouse-agent-wh


def normalize_host(host: str) -> str:
    return (host or "").strip().rstrip("/").lower()


def profile_host(profile: str, config_file: str | Path | None = None) -> str:
    """The host of a Databricks CLI profile, read from the config file (no network call)."""
    path = Path(config_file or os.environ.get("DATABRICKS_CONFIG_FILE") or Path.home() / ".databrickscfg")
    cp = configparser.ConfigParser(interpolation=None)
    if not cp.read(path):
        raise SystemExit(f"no Databricks CLI config at {path}: run `databricks auth login --host <url> "
                         f"--profile {profile}` first")
    if profile not in cp and profile != "DEFAULT":
        raise SystemExit(f"profile [{profile}] not found in {path}: run `databricks auth login --host <url> "
                         f"--profile {profile}` first")
    host = cp[profile].get("host", "")
    if not host:
        raise SystemExit(f"profile [{profile}] in {path} has no host")
    return host.strip().rstrip("/")


def pick_warehouse(warehouses: list, warehouse_id: str | None = None):
    """The warehouse to use: the given id, the only one, or the one named like the project's."""
    if warehouse_id:
        for wh in warehouses:
            if wh.id == warehouse_id:
                return wh
        raise SystemExit(f"warehouse {warehouse_id} not found in this workspace")
    if not warehouses:
        raise SystemExit("this workspace has no SQL warehouse: create one (serverless, 2X-Small) and rerun")
    if len(warehouses) == 1:
        return warehouses[0]
    named = [wh for wh in warehouses if PREFERRED_WAREHOUSE in (wh.name or "").lower()]
    if len(named) == 1:
        return named[0]
    listing = ", ".join(f"{wh.name} ({wh.id})" for wh in warehouses)
    raise SystemExit(f"several warehouses ({listing}): pass --warehouse-id")


def read_env(text: str) -> dict[str, str]:
    return {m.group(1): m.group(2).strip() for m in re.finditer(r"^([A-Z][A-Z0-9_]*)=(.*)$", text, re.M)}


def set_keys(text: str, updates: dict[str, str]) -> str:
    """Set KEY=value lines in .env text, replacing existing lines or appending new ones."""
    for key, value in updates.items():
        line = f"{key}={value}"
        if re.search(rf"^{key}=", text, re.M):
            text = re.sub(rf"^{key}=.*$", lambda _: line, text, flags=re.M)
        else:
            text = text.rstrip("\n") + f"\n{line}\n"
    return text


def plan_switch(env_text: str, *, profile: str, host: str, warehouse_id: str, catalog: str | None) -> dict:
    """What a switch changes: {'updates': {key: value}, 'blanked': [keys], 'host_changed': bool}. Pure."""
    current = read_env(env_text)
    host_changed = normalize_host(current.get("DATABRICKS_HOST", "")) != normalize_host(host)
    same_host = current.get("DATABRICKS_HOST", "") if not host_changed else host.rstrip("/")
    updates = {"DATABRICKS_HOST": same_host, "SQL_WAREHOUSE_ID": warehouse_id, "ADMIN_PROFILE": profile}
    if catalog:
        updates["CATALOG"] = catalog
    blanked = [k for k in WORKSPACE_KEYS if host_changed and current.get(k)]
    updates.update({k: "" for k in blanked})
    changed = {k: v for k, v in updates.items() if current.get(k, None) != v}
    return {"updates": changed, "blanked": blanked, "host_changed": host_changed}


def backup_env(env_path: Path, now: datetime | None = None) -> Path:
    """Copy .env next to the repo (never inside it), readable only by the owner."""
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    dest = env_path.resolve().parent.parent / f"lakehouse-env-{stamp}.bak"
    shutil.copy2(env_path, dest)
    dest.chmod(0o600)
    return dest


def switch(*, profile: str, host: str, warehouse, catalog: str | None, env_path: Path | None = None,
           write: bool = True, now: datetime | None = None, out=print) -> dict:
    """Plan and (with write) apply the .env change. Prints key names and non-secret values only."""
    env_path = Path(env_path or ENV)
    if not env_path.exists():
        raise SystemExit(f"{env_path} not found: copy .env.example to .env first")
    text = env_path.read_text()
    plan = plan_switch(text, profile=profile, host=host, warehouse_id=warehouse.id, catalog=catalog)
    out(f"workspace: {host}  (profile {profile})")
    out(f"warehouse: {warehouse.name} ({warehouse.id}, {getattr(warehouse, 'cluster_size', '?')})")
    if plan["host_changed"]:
        out("host changes: the old workspace's ids will be blanked: " + (", ".join(plan["blanked"]) or "none set"))
    shown = {k: ("<blank>" if v == "" else v) for k, v in plan["updates"].items() if k not in WORKSPACE_KEYS}
    out("set: " + (", ".join(f"{k}={v}" for k, v in shown.items()) or "nothing (already pointing here)"))
    if not write or not plan["updates"]:
        return {**plan, "backup": None}
    backup = backup_env(env_path, now)
    env_path.write_text(set_keys(text, plan["updates"]))
    out(f"backed up the previous .env to {backup}")
    return {**plan, "backup": backup}


def workspace_client(profile: str):
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient(profile=profile, auth_type="databricks-cli")


def run(profile: str, catalog: str | None = None, warehouse_id: str | None = None, write: bool = True,
        env_path: Path | None = None, client_factory=None, out=print) -> dict:
    host = profile_host(profile)
    w = (client_factory or workspace_client)(profile)
    wh = pick_warehouse(list(w.warehouses.list()), warehouse_id)
    return {**switch(profile=profile, host=host, warehouse=wh, catalog=catalog, env_path=env_path, write=write,
                     out=out), "host": host, "warehouse": wh}


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--profile", required=True, help="Databricks CLI profile of the target workspace")
    ap.add_argument("--catalog", help="project catalog name (default: keep .env's CATALOG)")
    ap.add_argument("--warehouse-id", help="needed only when the workspace has several warehouses")
    ap.add_argument("--yes", action="store_true", help="write .env (default: only show the change)")
    a = ap.parse_args()
    run(a.profile, a.catalog, a.warehouse_id, write=a.yes)
    if not a.yes:
        print("dry run: nothing written. Rerun with --yes to apply.")
    sys.exit(0)
