"""Integration fixes requested by the T2/T3 subagents: eval tool cache hygiene; findings attributed by trusted code."""
from types import SimpleNamespace

from pydantic import BaseModel

from mcp_server.tools import common, memory


class _Res(BaseModel):
    ok: bool = True
    blocked: bool = False
    value: int = 0


class _FakeDB:
    def __init__(self):
        self.inserts, self.queries = [], []

    def sql(self, st, params=None, max_rows=50, raise_on_error=True):
        self.queries.append(st)
        return SimpleNamespace(rows=[], columns=[], error=None)

    def ops_insert(self, table, rows):
        self.inserts.append((table, rows))


def _setup(monkeypatch):
    db = _FakeDB()
    monkeypatch.setattr(common, "client", lambda *a, **k: db)
    monkeypatch.setattr(common, "_headers", lambda: {"x-eval-cache": "1"})
    monkeypatch.setattr(common, "log_event", lambda *a, **k: None)
    return db


def test_eval_cache_stores_successful_results_with_a_ttl_lookup(monkeypatch):
    db = _setup(monkeypatch)

    @common.tool()
    def good(x: int) -> _Res:
        return _Res(value=x)
    good(x=1)
    assert [t for t, _ in db.inserts] == ["tool_cache"]
    assert any("INTERVAL 12 HOURS" in q for q in db.queries)


def test_eval_cache_never_stores_blocked_or_failed_results(monkeypatch):
    db = _setup(monkeypatch)

    @common.tool()
    def blocked(x: int) -> _Res:
        return _Res(ok=False, blocked=True)

    @common.tool()
    def failed(x: int) -> _Res:
        return _Res(ok=False)

    @common.tool()
    def raises(x: int) -> _Res:
        raise RuntimeError("boom")
    blocked(x=1), failed(x=1), raises(x=1)
    assert db.inserts == []


def test_save_finding_uses_the_given_run_id_and_the_tool_keeps_its_signature(monkeypatch):
    db = _FakeDB()
    monkeypatch.setattr(memory, "client", lambda *a, **k: db)
    r = memory.save_finding("null_spike", "s", run_id="ops_1206_000000_abcdef")
    assert r.ok and '"run_id":"ops_1206_000000_abcdef"' in db.inserts[0][1][0]["payload"]
    import inspect
    assert "run_id" not in inspect.signature(memory.record_finding.__wrapped__).parameters
