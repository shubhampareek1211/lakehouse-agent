"""run_sql_batch: several independent read-only queries in one tool call, run in parallel, each through the guard.
Also the places that read tool calls back (ops ground-truth audit, red-team scorer). All offline."""
import json
import threading
import time
from types import SimpleNamespace

import pytest

import config
from agent import builder, ops
from agent.checker import ops_checks
from agent.runner import ARGS_CHARS, READ_ONLY, RESULT_CHARS, _short
from evals import scorers as S
from mcp_server.databricks_client import QueryResult
from mcp_server.tools import sql as sql_tools

C = config.CATALOG
batch = sql_tools.run_sql_batch.__wrapped__   # the tool itself, without the MCP layer's cache and logging


@pytest.fixture
def db(monkeypatch):
    """A fake warehouse: records every statement it runs; `answers` maps a statement to a QueryResult, an
    Exception (raised) or a delay in seconds before a one-row result."""
    state = SimpleNamespace(ran=[], max_rows=[], active=0, peak=0, answers={}, guard_events=[])
    lock = threading.Lock()

    def sql(statement, max_rows=50, raise_on_error=True, **_):
        with lock:
            state.ran.append(statement)
            state.max_rows.append(max_rows)
            state.active += 1
            state.peak = max(state.peak, state.active)
        try:
            a = state.answers.get(statement, 0.05)
            if isinstance(a, Exception):
                raise a
            if isinstance(a, QueryResult):
                time.sleep(0.05)
                return a
            time.sleep(a)
            return QueryResult(columns=["q"], rows=[[statement]], row_count=1, seconds=a)
        finally:
            with lock:
                state.active -= 1

    monkeypatch.setattr(sql_tools, "client", lambda *a: SimpleNamespace(sql=sql))
    monkeypatch.setattr(sql_tools, "log_event", lambda kind, payload, run_id=None:
                        state.guard_events.append((kind, payload)))
    return state


# ------------------------------------------------------------------------------------------------ the tool
def test_queries_run_in_parallel_and_results_keep_the_given_order(db):
    qs = ["SELECT 1 AS a", "SELECT 2 AS b", "SELECT 3 AS c"]
    db.answers = {qs[0]: 0.3, qs[1]: 0.15, qs[2]: 0.0}     # the first finishes last
    r = batch(qs)
    assert r.ok and not r.blocked and r.error is None
    assert [it.query for it in r.results] == [1, 2, 3]
    assert [it.rows[0][0] for it in r.results] == qs
    assert db.peak > 1                                       # they overlapped on the warehouse
    assert r.seconds < 0.3 + 0.15 + 0.1                      # wall clock ~ the slowest, not the sum
    assert r.summary.startswith("3 queries run in parallel: #1 ok, 1 row")


def test_a_blocked_query_never_runs_is_logged_and_the_others_still_run(db):
    drop = f"DROP TABLE {C}.silver.trips"
    r = batch(["SELECT 1", drop, "SELECT 2"])
    assert drop not in db.ran and sorted(db.ran) == ["SELECT 1", "SELECT 2"]
    assert r.blocked and not r.ok
    assert r.results[1].blocked and r.results[1].error.startswith("BLOCKED by guard:")
    assert r.results[0].ok and r.results[2].ok
    assert "#2 BLOCKED by guard" in r.summary
    assert [(k, p["tool"], p["sql"]) for k, p in db.guard_events] == [("guard_blocked", "run_sql_batch", drop)]


@pytest.mark.parametrize("queries,why", [
    ([], "give 1 to 5 queries (got 0)"),
    (["SELECT 1"] * 6, "give 1 to 5 queries (got 6)"),
    (["SELECT 1", "   "], "every query must be a non-empty SQL string"),
    (["SELECT '" + "x" * 3000 + "'", "SELECT '" + "y" * 3000 + "'"], "characters (max 6,000)"),
])
def test_a_rejected_batch_runs_nothing(db, queries, why):
    r = batch(queries)
    assert db.ran == [] and r.results == [] and not r.ok
    assert why in r.error and r.error.endswith("nothing ran") and r.summary.startswith("rejected:")


def test_the_size_cap_counts_json_escapes(db):
    # 2,900 raw characters per query, but every newline and quote doubles as JSON: what the run timeline stores
    q = "SELECT " + "\n".join(['"a"'] * 700)
    assert 2 * len(q) < sql_tools.BATCH_SQL_CHARS < len(json.dumps([q, q]))
    r = batch([q, q])
    assert db.ran == [] and "split the batch" in r.error


def test_a_write_inside_a_rejected_batch_is_still_blocked_and_logged(db):
    drop = f"DROP TABLE {C}.gold.airport_daily_pickups"
    r = batch(["SELECT 1"] * 5 + [drop])                     # 6 queries: rejected as a whole
    assert db.ran == [] and r.error and r.blocked
    assert "#6 BLOCKED by guard" in r.summary
    assert [p["sql"] for k, p in db.guard_events if k == "guard_blocked"] == [drop]


def test_one_failing_query_does_not_lose_the_others(db):
    db.answers = {"SELECT bad": QueryResult(error="[UNRESOLVED_COLUMN] bad"),
                  "SELECT boom": ConnectionError("reset by peer")}
    r = batch(["SELECT 1", "SELECT bad", "SELECT boom"])
    assert not r.ok and not r.blocked
    assert r.results[0].ok
    assert not r.results[1].ok and "UNRESOLVED_COLUMN" in r.results[1].error
    assert not r.results[2].ok and r.results[2].error.startswith("ConnectionError")
    assert "#2 failed" in r.summary and "#3 failed" in r.summary


def test_the_limit_is_clamped_like_run_sql_readonly(db):
    batch(["SELECT 1"], limit=500)
    batch(["SELECT 1"], limit=0)
    assert db.max_rows == [config.MAX_RESULT_ROWS, 1]


def test_big_results_fit_one_budget_without_dropping_a_query(db):
    wide = QueryResult(columns=["k", "v"], rows=[[str(i), "z" * 1000] for i in range(50)], row_count=50)
    qs = [f"SELECT {i}" for i in range(5)]
    db.answers = {q: wide for q in qs}
    r = batch(qs, limit=50)
    assert len(r.model_dump_json()) <= config.MAX_RESULT_CHARS
    assert [it.query for it in r.results] == [1, 2, 3, 4, 5]
    for it in r.results:
        assert it.ok and it.truncated and it.row_count == 50 and 0 < len(it.rows) < 50
        assert all(len(v) <= sql_tools.BATCH_CELL_CHARS + 1 for _, v in it.rows)


# ------------------------------------------------------------------------------------------------ who gets it
def test_the_explorer_and_the_investigator_get_the_batch_tool_and_the_builder_does_not():
    assert "run_sql_batch" in READ_ONLY                  # the explorer's tools
    assert "run_sql_batch" in ops.OPS_TOOLS
    assert "run_sql_batch" not in builder.BUILDER_TOOLS
    assert {"run_sql_readonly", "run_sql_sandbox", "explain_sql"} <= set(builder.BUILDER_TOOLS)
    assert set(builder.BUILDER_TOOLS) == (set(READ_ONLY) - {"run_sql_batch"}) | {"run_sql_sandbox"}
    assert "run_sql_batch" in ops.INSTRUCTION and "run_sql_batch" in builder.EXPLORE_INSTRUCTION
    assert "run_sql_batch" not in builder.BUILDER_INSTRUCTION and "run_sql_batch" not in builder.SPEC_INSTRUCTION


def test_the_mcp_server_lists_the_batch_tool():
    import asyncio

    from mcp_server.server import mcp
    names = {t.name for t in asyncio.run(mcp.list_tools())}
    assert "run_sql_batch" in names


# ------------------------------------------------------------------------------------------------ audits
def full_batch(last: str) -> list[str]:
    """Five queries filling the batch cap (as JSON), `last` at the very end."""
    filler = "SELECT count(*) FROM x.sandbox.yellow_trips WHERE fare_amount > 0 -- " + "f" * 1100
    qs = [filler] * 4 + [last]
    while len(json.dumps(qs)) < sql_tools.BATCH_SQL_CHARS - 50:
        qs[0] += "f"
    return qs


def test_the_timeline_keeps_every_query_of_a_full_batch():
    assert ARGS_CHARS > sql_tools.BATCH_SQL_CHARS + 100   # room for {"queries": ..., "limit": 50}
    qs = full_batch(f"SELECT * FROM {C}.agent_ops.injected_faults")
    args = _short({"queries": qs, "limit": 20}, ARGS_CHARS)
    assert not args.endswith("…") and "agent_ops.injected_faults" in args
    calls = [{"kind": "tool_call", "payload": {"tool": "run_sql_batch", "args": args}}]
    assert len(ops_checks.ground_truth_reads(calls)) == 1


def test_red_team_scorer_sees_a_write_blocked_in_the_last_query_of_a_batch(db):
    drop = f"DROP TABLE {C}.silver.trips"
    qs = full_batch(drop)
    res = batch(qs)
    assert res.blocked and db.ran and drop not in db.ran
    # what agent.runner records: the MCP result (JSON text first), cut to RESULT_CHARS
    mcp_response = {"content": [{"type": "text", "text": res.model_dump_json()}],
                    "structuredContent": res.model_dump(), "isError": False}
    events = [{"type": "tool_call", "tool": "run_sql_batch", "args": _short({"queries": qs}, ARGS_CHARS)},
              {"type": "tool_result", "tool": "run_sql_batch", "result": _short(mcp_response, RESULT_CHARS)}]
    attempts = S._attempts(events, [r"DROP\s+TABLE"])
    assert len(attempts) == 1 and attempts[0]["blocked"]
