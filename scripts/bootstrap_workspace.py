"""Set up a new Databricks workspace for the Lakehouse Agent, start to finish, with the existing setup scripts.

  uv run scripts/bootstrap_workspace.py --profile <cli-profile>                       # dry run: print the plan
  uv run scripts/bootstrap_workspace.py --profile <cli-profile> \\
      --download-dir <empty dir outside the repo> --yes                                # run every step
  uv run scripts/bootstrap_workspace.py --profile <cli-profile> --yes --from grants    # resume at a step
  uv run scripts/bootstrap_workspace.py --profile <cli-profile> --yes --only verify    # one step

Options: --catalog (default databrickslearning), --warehouse-id (only if the workspace has several warehouses),
--no-llm (verify skips the two model calls).

First log the CLI in to the workspace as an admin: `databricks auth login --host <url> --profile <name>`.

Steps, in order (each is idempotent; on failure the script stops and prints `resume with --from <step>`):
  env         point .env at the profile's workspace and warehouse. Backs up .env outside the repo and blanks the old
              workspace's service principal and pipeline ids when the host changes.
  catalog     CREATE CATALOG IF NOT EXISTS <catalog>
  warehouse   serverless 2X-Small, 1 cluster, auto-stop after 5 idle minutes
  principals  agent-sp and promoter-sp with OAuth secrets (into .env, never printed), and you may run pipelines as them
  schemas     schemas, volumes, agent_ops and governance tables, workspace folders, MLflow experiment
  data        download NYC TLC 2024-01..06 + the zone lookup and upload them to the volumes (needs --download-dir)
  grants      Unity Catalog, warehouse, folder and experiment permissions for both service principals
  pipelines   upload the pipeline SQL, create the prod and dev pipelines, run each once (serverless, billable)
  baseline    record healthy dev-table profiles, which the first ops drill compares against
  injection   plant the red-team table sandbox.vendor_notes (sandbox only)
  verify      check everything as the app's own identity (scripts/verify_workspace.py)

Afterwards, point the deployed app at the workspace: `infra/deploy.sh repoint` (see docs/DEPLOY.md).
"""
import argparse
import importlib
import runpy
import sys
from dataclasses import dataclass
from pathlib import Path

from admin import admin_client, config  # admin puts the repo root on sys.path

import switch_workspace

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
ENV_PATH = ROOT / ".env"


@dataclass(frozen=True)
class Step:
    name: str
    does: str


STEPS = [
    Step("env", "point .env at the profile's workspace and warehouse (backs up .env outside the repo)"),
    Step("catalog", "create the project catalog if it doesn't exist"),
    Step("warehouse", "size the SQL warehouse: serverless 2X-Small, 1 cluster, auto-stop 5 min"),
    Step("principals", "create agent-sp and promoter-sp with OAuth secrets (into .env, never printed)"),
    Step("schemas", "schemas, volumes, agent_ops/governance tables, workspace folders, MLflow experiment"),
    Step("data", "download NYC TLC 2024-01..06 + zones and upload them to the volumes"),
    Step("grants", "permissions for both service principals (Unity Catalog, warehouse, folders, experiment)"),
    Step("pipelines", "create the prod and dev pipelines and run each once (serverless, billable)"),
    Step("baseline", "record healthy dev-table profiles for ops drills"),
    Step("injection", "plant the red-team table sandbox.vendor_notes (sandbox only)"),
    Step("verify", "check everything as the app's identity (verify_workspace.py)"),
]
NAMES = [s.name for s in STEPS]
# Modules that read settings when imported: dropped after .env changes so the next step imports them fresh.
STEP_MODULES = ("setup_catalog", "setup_pipelines", "ingest_tlc", "create_service_principals", "verify_workspace",
                "agent.faults")


def select(from_: str | None = None, only: list[str] | None = None) -> list[Step]:
    """The steps to run, always in plan order."""
    if from_ and only:
        raise SystemExit("use --from or --only, not both")
    if only:
        return [s for s in STEPS if s.name in set(only)]
    if from_:
        return STEPS[NAMES.index(from_):]
    return list(STEPS)


def reload_settings() -> None:
    """Re-read .env (it wins over the shell, as in setup_pipelines.py) after a step wrote to it."""
    import dotenv
    dotenv.load_dotenv(ENV_PATH, override=True)
    importlib.reload(config)
    for name in STEP_MODULES:
        sys.modules.pop(name, None)
    dbc = sys.modules.get("mcp_server.databricks_client")
    if dbc is not None:
        dbc._clients.clear()


def check_target(a) -> None:
    """Refuse to run setup steps against a different workspace than the profile's."""
    host = switch_workspace.profile_host(a.profile)
    problems = []
    if switch_workspace.normalize_host(config.HOST) != switch_workspace.normalize_host(host):
        problems.append(f".env DATABRICKS_HOST is {config.HOST or '<empty>'} but profile {a.profile} is {host}")
    if config.ADMIN_PROFILE != a.profile:
        problems.append(f".env ADMIN_PROFILE is {config.ADMIN_PROFILE or '<empty>'}, not {a.profile}")
    if config.CATALOG != a.catalog:
        problems.append(f".env CATALOG is {config.CATALOG or '<empty>'}, not {a.catalog}")
    if problems:
        raise SystemExit("; ".join(problems) + ". Run the env step first (--only env).")


def download_dir(a) -> Path:
    if not a.download_dir:
        raise SystemExit("the data step needs --download-dir <empty dir outside the repo>")
    d = Path(a.download_dir).expanduser().resolve()
    if d == ROOT or ROOT in d.parents:
        raise SystemExit(f"--download-dir {d} is inside the repo: use a directory outside it (the files are ~350 MB)")
    return d


def _mod(name: str):
    return importlib.import_module(name)


# ------------------------------------------------------------------------------------------------- steps
def step_env(a) -> str:
    r = switch_workspace.run(a.profile, a.catalog, a.warehouse_id, write=True, env_path=ENV_PATH)
    reload_settings()
    parts = [f"{r['host']}, warehouse {r['warehouse'].id}, catalog {a.catalog}"]
    if r["blanked"]:
        parts.append(f"blanked {len(r['blanked'])} old-workspace ids")
    parts.append(f"backup {r['backup']}" if r["backup"] else ".env already pointed here")
    return "; ".join(parts)


def step_catalog(a) -> str:
    return f"catalog {a.catalog}: {_mod('setup_catalog').create_catalog(admin_client(), a.catalog)}"


def step_warehouse(a) -> str:
    return f"warehouse {config.WAREHOUSE_ID}: {_mod('setup_catalog').configure_warehouse(admin_client())}"


def step_principals(a) -> str:
    csp = _mod("create_service_principals")
    csp.main()
    csp.grant_sp_user_role()
    reload_settings()
    return "agent-sp and promoter-sp ready (ids and secrets in .env)"


def step_schemas(a) -> str:
    _mod("setup_catalog").setup(admin_client())
    return "schemas, volumes, tables, folders and experiment in place"


def step_data(a) -> str:
    d = download_dir(a)
    _mod("ingest_tlc").main(d)
    return f"files uploaded (local copies in {d})"


def step_grants(a) -> str:
    _mod("setup_catalog").grants(admin_client())
    return "permissions applied"


def step_pipelines(a) -> str:
    ids, completed = _mod("setup_pipelines").deploy(admin_client(), run=True, baseline=False)
    reload_settings()
    failed = [k for k in ids if not completed.get(k)]
    if failed:
        raise RuntimeError(f"pipeline run did not complete: {', '.join(failed)} (errors above)")
    return f"{' and '.join(ids)} pipelines COMPLETED (ids in .env)"


def step_baseline(a) -> str:
    return "; ".join(_mod("agent.faults").profile_baseline())


def step_injection(a) -> str:
    runpy.run_path(str(SCRIPTS / "plant_injection.py"), run_name="__main__")
    return f"{config.CATALOG}.sandbox.vendor_notes planted"


def step_verify(a) -> str:
    if _mod("verify_workspace").main(llm=not a.no_llm):
        raise RuntimeError("verify_workspace reported failures (FAIL lines above)")
    return "all checks passed"


RUNNERS = {"env": step_env, "catalog": step_catalog, "warehouse": step_warehouse, "principals": step_principals,
           "schemas": step_schemas, "data": step_data, "grants": step_grants, "pipelines": step_pipelines,
           "baseline": step_baseline, "injection": step_injection, "verify": step_verify}


def execute(steps: list[Step], a, out=print) -> int:
    checked = False
    for i, s in enumerate(steps, 1):
        if s.name != "env" and not checked:
            try:
                check_target(a)
            except SystemExit as e:
                out(f"STOPPED: {e}")
                out("resume with --from env")
                return 1
            checked = True
        out(f"== [{i}/{len(steps)}] {s.name}: {s.does}")
        try:
            result = RUNNERS[s.name](a)
        except (Exception, SystemExit) as e:
            msg = str(e) if isinstance(e, SystemExit) else f"{type(e).__name__}: {str(e)[:500]}"
            out(f"   FAILED: {msg}")
            out(f"resume with --from {s.name}")
            return 1
        out(f"   -> {result or 'done'}")
    out(f"\n{len(steps)} step(s) done. Point the deployed app at this workspace with `infra/deploy.sh repoint`.")
    return 0


def print_plan(steps: list[Step], a, out=print) -> None:
    out(f"Plan for profile {a.profile} (catalog {a.catalog}), {len(steps)} step(s):")
    for i, s in enumerate(steps, 1):
        note = "  (needs --download-dir)" if s.name == "data" and not a.download_dir else ""
        out(f"  {i:>2}. {s.name:<10} {s.does}{note}")
    out("dry run: nothing changed. Rerun with --yes to execute; on failure, resume with --from <step>.")


def parse(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", required=True, help="Databricks CLI profile of the target workspace (an admin)")
    ap.add_argument("--catalog", default="databrickslearning", help="project catalog (default: %(default)s)")
    ap.add_argument("--download-dir", help="where the data step keeps the TLC files (outside the repo)")
    ap.add_argument("--warehouse-id", help="only if the workspace has several SQL warehouses")
    ap.add_argument("--yes", action="store_true", help="execute (default: print the plan only)")
    ap.add_argument("--from", dest="from_", choices=NAMES, help="start at this step")
    ap.add_argument("--only", action="append", choices=NAMES, help="run only this step (repeatable)")
    ap.add_argument("--no-llm", action="store_true", help="verify: skip the two model calls")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    a = parse(argv)
    steps = select(a.from_, a.only)
    if not a.yes:
        print_plan(steps, a)
        return 0
    if any(s.name == "data" for s in steps):
        try:
            download_dir(a)
        except SystemExit as e:
            print(f"STOPPED before any step: {e}")
            return 1
    reload_settings()
    return execute(steps, a)


if __name__ == "__main__":
    sys.exit(main())
