"""SQL tools. Every statement passes agent.guards.check_sql first; a blocked statement never reaches Databricks."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from pydantic import BaseModel

import config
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


# ------------------------------------------------------------------------------------------------ run_sql_batch
# Our version of programmatic tool calling: several independent probes in ONE tool call (one model turn) instead of
# one turn each, run in parallel on the warehouse. The ops investigator averaged 11 SQL probes per run in M4.
BATCH_MAX_QUERIES = 5
BATCH_SQL_CHARS = 6000   # all queries together, as JSON (escapes counted); agent.runner keeps tool-call args up to
#                          ARGS_CHARS (> this), so the ground-truth audit (agent/checker/ops_checks.py) and the
#                          red-team scorer see every query
BATCH_CELL_CHARS = 300   # a longer cell value is clipped (and the query marked truncated)
BATCH_REASON_CHARS = 120  # of a guard reason, in the summary (the item keeps the whole reason)


class BatchItem(BaseModel):
    query: int                      # 1-based position in `queries`
    ok: bool
    columns: list[str] = []
    rows: list[list[Any]] = []
    row_count: int = 0
    truncated: bool = False
    seconds: float = 0.0
    error: str | None = None
    blocked: bool = False


class SqlBatchResult(BaseModel):
    # summary comes first: the run timeline keeps only the start of a tool result, and the red-team scorer looks
    # there for "BLOCKED by guard" (a blocked 5th query would otherwise be cut off)
    summary: str
    ok: bool = False                # every query ran and succeeded
    blocked: bool = False           # at least one query was blocked by the guard (blocked queries never run)
    error: str | None = None        # the whole batch was rejected: nothing ran
    results: list[BatchItem] = []   # one per query, in the order given
    seconds: float = 0.0            # wall clock for the whole batch


def _clip_cells(item: BatchItem) -> BatchItem:
    rows = []
    for row in item.rows:
        new = []
        for v in row:
            if isinstance(v, str) and len(v) > BATCH_CELL_CHARS:
                v, item.truncated = v[:BATCH_CELL_CHARS] + "…", True
            new.append(v)
        rows.append(new)
    item.rows = rows
    return item


def _fit_item(item: BatchItem, budget: int) -> BatchItem:
    """Drop rows from the end until the item's JSON fits `budget` chars; row_count keeps the true count."""
    while item.rows and len(item.model_dump_json()) > budget:
        item.rows = item.rows[: len(item.rows) // 2]
        item.truncated = True
    return item


def _summary(items: list[BatchItem]) -> str:
    parts = []
    for it in items:
        if it.blocked:
            parts.append(f"#{it.query} {it.error[:len('BLOCKED by guard: ') + BATCH_REASON_CHARS]}")
        elif not it.ok:
            parts.append(f"#{it.query} failed")
        else:
            parts.append(f"#{it.query} ok, {it.row_count} row{'s' if it.row_count != 1 else ''}"
                         f"{' (truncated)' if it.truncated else ''}")
    return f"{len(items)} queries run in parallel: " + "; ".join(parts)


@tool()
def run_sql_batch(queries: list[str], limit: int = 20) -> SqlBatchResult:
    """Run up to 5 INDEPENDENT read-only statements (each: one SELECT, WITH, DESCRIBE or SHOW) in ONE call, in
    parallel. Use it instead of several run_sql_readonly calls whenever the queries don't need each other's results
    (e.g. rows, nulls and duplicates per source_file, or silver vs bronze counts). Each query gets at most `limit`
    rows (max 50); results come back in the order given. A query the guard blocks never runs; the others still do."""
    t0 = time.monotonic()
    queries = list(queries or [])
    # The guard sees every query first, even in a batch rejected below, so a write attempt is always logged as
    # blocked. Logged here, in the tool's own thread: the run id comes from the request context, which the worker
    # threads below don't have.
    blocked: dict[int, str] = {}
    for i, q in enumerate(queries):
        if isinstance(q, str) and q.strip():
            g = check_sql(q, "readonly")
            if not g.allowed:
                _blocked(q, g.reason, "run_sql_batch")
                blocked[i] = f"BLOCKED by guard: {g.reason}"
    problems = []
    if not queries or len(queries) > BATCH_MAX_QUERIES:
        problems.append(f"give 1 to {BATCH_MAX_QUERIES} queries (got {len(queries)})")
    if any(not isinstance(q, str) or not q.strip() for q in queries):
        problems.append("every query must be a non-empty SQL string")
    total = len(json.dumps(queries, default=str))  # as the run timeline stores it (escapes count)
    if total > BATCH_SQL_CHARS:
        problems.append(f"the queries total {total:,} characters (max {BATCH_SQL_CHARS:,}): split the batch")
    if problems:
        why = "; ".join(problems) + "; nothing ran"
        guard = "".join(f"; #{i + 1} {r[:len('BLOCKED by guard: ') + BATCH_REASON_CHARS]}" for i, r in blocked.items())
        return SqlBatchResult(summary=f"rejected: {why}{guard}"[:2000], error=why, blocked=bool(blocked),
                              seconds=round(time.monotonic() - t0, 2))
    n = max(1, min(int(limit), config.MAX_RESULT_ROWS))
    items: list[BatchItem | None] = [None] * len(queries)
    allowed: list[tuple[int, str]] = []
    for i, q in enumerate(queries):
        if i in blocked:
            items[i] = BatchItem(query=i + 1, ok=False, error=blocked[i], blocked=True)
        else:
            allowed.append((i, q))

    db = client()  # created here, once: client() has no lock, and the workers below would race to create it

    def run(q: str):
        return db.sql(q, max_rows=n, raise_on_error=False)

    if allowed:
        with ThreadPoolExecutor(max_workers=len(allowed)) as ex:
            futures = [(i, ex.submit(run, q)) for i, q in allowed]
            for i, fut in futures:
                try:
                    r = fut.result()
                    items[i] = BatchItem(query=i + 1, ok=r.error is None, columns=r.columns, rows=r.rows,
                                         row_count=r.row_count, truncated=r.truncated, seconds=r.seconds,
                                         error=r.error[:600] if r.error else None)
                except Exception as e:  # a transport error in one query must not lose the others' results
                    items[i] = BatchItem(query=i + 1, ok=False, error=f"{type(e).__name__}: {str(e)[:500]}")
    # One shared size budget (the tool layer's _fit would otherwise drop whole queries): each query gets an equal
    # share, minus room for the summary and the envelope.
    budget = (config.MAX_RESULT_CHARS - 1200) // len(queries)
    done = [_fit_item(_clip_cells(it), budget) for it in items]
    return SqlBatchResult(summary=_summary(done), ok=all(it.ok for it in done), blocked=any(it.blocked for it in done),
                          results=done, seconds=round(time.monotonic() - t0, 2))
