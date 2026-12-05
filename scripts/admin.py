"""Shared helpers for setup scripts. These run as the HUMAN admin's CLI profile (ADMIN_PROFILE), never as the app."""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from databricks.sdk import WorkspaceClient  # noqa: E402
from databricks.sdk.service.sql import StatementState  # noqa: E402

import config  # noqa: E402


def admin_client() -> WorkspaceClient:
    """The human admin's CLI login. auth_type is pinned so the agent-sp credentials that .env puts in the
    environment (DATABRICKS_CLIENT_ID/SECRET) can never be picked up by a setup script."""
    return WorkspaceClient(profile=config.ADMIN_PROFILE, auth_type="databricks-cli")


def run_sql(w: WorkspaceClient, sql: str, quiet: bool = False) -> list[list]:
    """Run one statement on the project warehouse and wait for it. Raises on failure."""
    r = w.statement_execution.execute_statement(warehouse_id=config.WAREHOUSE_ID, statement=sql,
                                                wait_timeout="30s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        msg = r.status.error.message if r.status.error else r.status.state
        raise RuntimeError(f"SQL failed: {sql[:120]}...\n  {msg}")
    if not quiet:
        print(f"  ok  {' '.join(sql.split())[:110]}")
    return (r.result.data_array if r.result and r.result.data_array else [])
