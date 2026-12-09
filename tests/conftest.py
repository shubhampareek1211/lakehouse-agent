"""Offline fixtures: a DuckDB stand-in for the SQL warehouse, so checker logic is tested without Databricks.

DuckRunner transpiles Databricks SQL to DuckDB with sqlglot and flattens catalog.schema.table to schema__table.
"""
from types import SimpleNamespace

import duckdb
import pytest
import sqlglot
from sqlglot import exp


def _flatten(node: exp.Expression) -> exp.Expression:
    if isinstance(node, exp.Table) and node.db:
        return exp.Table(this=exp.to_identifier(f"{node.db}__{node.name}"), alias=node.args.get("alias"))
    return node


class DuckRunner:
    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.con = con
        self.statements: list[str] = []

    def translate(self, statement: str) -> str:
        explain = statement.lstrip().upper().startswith("EXPLAIN ")
        body = statement.lstrip()[8:] if explain else statement
        tree = sqlglot.parse_one(body, read="databricks").transform(_flatten)
        return ("EXPLAIN " if explain else "") + tree.sql(dialect="duckdb")

    def sql(self, statement: str, params: dict | None = None, max_rows: int = 50, raise_on_error: bool = True):
        self.statements.append(statement)
        try:
            cur = self.con.execute(self.translate(statement))
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = [list(r) for r in cur.fetchmany(max_rows + 1)] if cur.description else []
            return SimpleNamespace(columns=cols, rows=rows[:max_rows], row_count=len(rows[:max_rows]),
                                   truncated=len(rows) > max_rows, error=None)
        except Exception as e:
            if raise_on_error:
                raise
            return SimpleNamespace(columns=[], rows=[], row_count=0, truncated=False, error=str(e))


@pytest.fixture()
def duck() -> DuckRunner:
    """silver__trips: 12 trips over 2 days and 2 airports, with known edge cases:
    2 trips have fare_amount <= 0, 3 have passenger_count NULL, 1 is outside the airports."""
    con = duckdb.connect()
    con.execute("""CREATE TABLE silver__trips (pickup_date DATE, pickup_zone VARCHAR, fare_amount DOUBLE,
                   tip_amount DOUBLE, passenger_count INTEGER, trip_distance DOUBLE)""")
    rows = [
        ("2024-01-01", "JFK Airport", 70.0, 14.0, 1, 17.0),
        ("2024-01-01", "JFK Airport", 60.0, 0.0, None, 16.0),
        ("2024-01-01", "JFK Airport", -5.0, 0.0, 1, 0.1),      # negative fare
        ("2024-01-01", "LaGuardia Airport", 30.0, 6.0, 2, 9.0),
        ("2024-01-01", "LaGuardia Airport", 0.0, 0.0, None, 0.0),  # zero fare
        ("2024-01-02", "JFK Airport", 80.0, 16.0, 1, 18.0),
        ("2024-01-02", "LaGuardia Airport", 40.0, 8.0, None, 10.0),
        ("2024-01-02", "LaGuardia Airport", 35.0, 0.0, 3, 9.5),
        ("2024-01-02", "Midtown Center", 12.0, 2.0, 1, 1.5),    # not an airport
        ("2024-01-01", "LaGuardia Airport", 25.0, 5.0, 1, 7.0),
        ("2024-01-02", "JFK Airport", 65.0, 13.0, 2, 17.5),
        ("2024-01-01", "JFK Airport", 75.0, 10.0, 1, 18.0),
    ]
    con.executemany("INSERT INTO silver__trips VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.execute("CREATE SCHEMA IF NOT EXISTS main")
    return DuckRunner(con)


@pytest.fixture(autouse=True)
def _table_facts_offline(monkeypatch):
    """Tests load the real .env, so code that measures TABLE FACTS (agent/table_facts.py) would reach the real
    warehouse. Make every measurement fail fast instead (the facts text then says the table could not be measured),
    and start each test with an empty cache. Tests of the formatting patch _describe/_profile with fakes."""
    from agent import table_facts

    def offline(full_name):
        raise RuntimeError("offline test: table facts are not measured")
    monkeypatch.setattr(table_facts, "_describe", offline)
    monkeypatch.setattr(table_facts, "_profile", offline)
    table_facts._memo.clear()
    yield
    table_facts._memo.clear()


@pytest.fixture(autouse=True)
def _session_memory_offline(monkeypatch):
    """Session-memory writes go to this list, never to agent_ops. Tests that check them ask for this fixture."""
    from agent import session_memory
    recorded: list[tuple] = []

    def record(session_id, kind, payload=None, run_id=None):
        if session_memory.remembers(session_id):
            recorded.append((session_id, kind, payload or {}, run_id))
    monkeypatch.setattr(session_memory, "record", record)
    return recorded
