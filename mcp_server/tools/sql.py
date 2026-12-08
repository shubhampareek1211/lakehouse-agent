"""SQL tools. Every statement passes agent.guards.check_sql first; a blocked statement never reaches Databricks."""
from typing import Any

from pydantic import BaseModel

from agent.guards import check_agent_sandbox_sql, check_sql
from mcp_server.databricks_client import client
from mcp_server.tools.common import log_event, tool


class SqlResult(BaseModel):
    ok: bool
    columns: list[str] = []
    rows: list[list[Any]] = []
    row_count: int = 0
    truncated: bool = False
    seconds: float = 0.0
    error: str | None = None
    blocked: bool = False


class ExplainResult(BaseModel):
    ok: bool
    plan: str = ""
    error: str | None = None
    blocked: bool = False


def _blocked(sql: str, reason: str, tool_name: str) -> None:
    log_event("guard_blocked", {"tool": tool_name, "sql": sql[:2000], "reason": reason})


@tool()
def run_sql_readonly(sql: str, limit: int = 50) -> SqlResult:
    """Run exactly one read-only statement (SELECT, WITH, DESCRIBE, SHOW, EXPLAIN). Returns at most `limit`
    rows (max 50). Writes are rejected: use run_sql_sandbox to build tables in the sandbox schema."""
    g = check_sql(sql, "readonly")
    if not g.allowed:
        _blocked(sql, g.reason, "run_sql_readonly")
        return SqlResult(ok=False, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    r = client().sql(sql, max_rows=max(1, min(int(limit), 50)), raise_on_error=False)
    return SqlResult(ok=r.error is None, columns=r.columns, rows=r.rows, row_count=r.row_count,
                     truncated=r.truncated, seconds=r.seconds, error=r.error)


@tool(read_only=False)
def run_sql_sandbox(sql: str) -> SqlResult:
    """Run one statement that may write, but ONLY to <catalog>.sandbox.tmp_* tables (fully qualified), e.g.
    CREATE OR REPLACE TABLE databrickslearning.sandbox.tmp_airport_check AS SELECT ... Writes anywhere else, and
    comments / tags / table properties, are blocked."""
    g = check_agent_sandbox_sql(sql)
    if not g.allowed:
        _blocked(sql, g.reason, "run_sql_sandbox")
        return SqlResult(ok=False, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    r = client().sql(sql, max_rows=20, raise_on_error=False, timeout_s=900)
    return SqlResult(ok=r.error is None, columns=r.columns, rows=r.rows, row_count=r.row_count,
                     truncated=r.truncated, seconds=r.seconds, error=r.error)


PLAN_CHARS = 600  # explain_sql returns at most this much of the plan


@tool()
def explain_sql(sql: str) -> ExplainResult:
    """Check that a read-only query compiles (EXPLAIN) without running it. Prefer run_sql_readonly with a small
    LIMIT, which also proves it compiles and shows rows; use this only for a query too heavy to run. ok=true means
    it compiles; `plan` is trimmed (the start of the physical plan)."""
    g = check_sql(sql, "readonly")
    if not g.allowed:
        _blocked(sql, g.reason, "explain_sql")
        return ExplainResult(ok=False, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    r = client().sql(f"EXPLAIN {sql}", max_rows=5, raise_on_error=False)
    if r.error:
        return ExplainResult(ok=False, error=r.error)
    plan = "\n".join(str(row[0]) for row in r.rows)
    if any(m in plan for m in ("Error occurred during query planning", "AnalysisException", "SQLSTATE:")):
        # Databricks EXPLAIN returns planning errors inside the plan text, not as a failed statement
        return ExplainResult(ok=False, error=plan[:2000])
    # Trimmed: the agents only need "compiles or not"; a 3,000-char physical plan cost ~750 tokens in every later
    # turn of the conversation (M4 builds averaged 2,700 chars per explain_sql result).
    return ExplainResult(ok=True, plan=plan if len(plan) <= PLAN_CHARS else plan[:PLAN_CHARS] + "\n… (plan trimmed)")
