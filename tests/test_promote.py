"""Approval binding, idempotency and failure cleanup in agent/promote.py, offline."""
from types import SimpleNamespace

import pytest

import config
from agent import promote
from agent.context import StateError
from tests.test_state import ART, db, make_run  # noqa: F401  (fixture re-export)


@pytest.fixture
def prod(db, monkeypatch):  # noqa: F811
    monkeypatch.setattr(promote, "client", lambda identity="agent": db)
    monkeypatch.setattr(promote, "render", lambda art, run_id, request, target_schema=None:
                        f"CREATE OR REFRESH MATERIALIZED VIEW {art.output_name} AS SELECT 1")
    guard = SimpleNamespace(allowed=True, reason="")
    monkeypatch.setattr(promote, "guards", SimpleNamespace(check_pipeline_file=lambda *a, **k: guard))
    db.guard = guard
    return db


PROD_FILE = f"{config.PROD_ROOT}/analyst/{ART.output_name}.sql"


def test_approve_promotes_and_second_approve_is_a_noop(prod):
    ctx = make_run()
    h = ctx.result["artifact_hash"]
    out = promote.approve(ctx.run_id, h, "alice")
    assert out["status"] == "promoted" and prod.status(ctx.run_id) == "promoted"
    assert PROD_FILE in prod.files and len(prod.updates) == 1
    assert prod.governance[-1]["artifact_hash"] == h and prod.governance[-1]["decision"] == "approve"
    again = promote.approve(ctx.run_id, h, "alice")
    assert again["already_decided"] and len(prod.updates) == 1 and len(prod.governance) == 1


def test_wrong_hash_refused_without_writing_a_decision(prod):
    ctx = make_run()
    with pytest.raises(promote.PromotionRefused):
        promote.approve(ctx.run_id, "0" * 64, "alice")
    with pytest.raises(promote.PromotionRefused):
        promote.approve(ctx.run_id, "", "alice")
    assert prod.governance == [] and prod.files == {} and prod.status(ctx.run_id) == "awaiting_approval"


def test_artifacts_swapped_after_review_are_refused(prod):
    """A newer artifacts row (another build, or agent-sp tampering with agent_ops) must not ride on the approval."""
    ctx = make_run()
    shown = ctx.result["artifact_hash"]
    ctx.add_artifacts(ART.model_copy(update={"select_sql": "SELECT 1 AS evil FROM src"}))
    ctx.flush()
    with pytest.raises(promote.PromotionRefused):
        promote.approve(ctx.run_id, shown, "alice")
    assert prod.files == {} and prod.governance == []


def test_governance_approval_without_hash_refuses_to_ship(prod, monkeypatch):
    ctx = make_run()
    monkeypatch.setattr(promote, "trusted_decision", lambda run_id: ("approve", None))
    out = promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    assert out["status"] == "promote_failed" and "legacy" in out["error"]
    assert prod.files == {} and prod.updates == []


def test_guard_block_keeps_run_awaiting_and_logs(prod):
    ctx = make_run()
    prod.guard.allowed, prod.guard.reason = False, "two statements"
    with pytest.raises(promote.PromotionRefused):
        promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    assert prod.status(ctx.run_id) == "awaiting_approval" and prod.governance == []
    assert any(e["kind"] == "guard_blocked" for e in prod.tables["events"])


def test_name_collisions_refused(prod):
    ctx = make_run()
    prod.gold.add(ART.output_name)
    with pytest.raises(promote.PromotionRefused, match="already exists"):
        promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    prod.gold.clear()
    prod.files[PROD_FILE] = "-- another run"
    with pytest.raises(promote.PromotionRefused, match="already exists"):
        promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    assert promote.name_collision("daily_trips_by_borough", prod)


def test_failed_prod_update_removes_file_then_rollback_allowed(prod):
    ctx = make_run()
    prod.update_state = "FAILED"
    out = promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    assert out["status"] == "promote_failed" and out["prod_file_removed"] is True
    assert PROD_FILE not in prod.files and prod.status(ctx.run_id) == "promote_failed"
    rb = promote.rollback(ctx.run_id)
    assert rb["status"] == "rolled_back" and len(prod.updates) == 1   # nothing to drop: no second update


def test_rollback_of_a_promoted_run_drops_the_gold_table(prod):
    """Lakeflow leaves a dataset's table behind when its file is removed: rollback must DROP it and confirm."""
    ctx = make_run()
    promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    prod.gold.add(ART.output_name)  # the promoted table exists
    rb = promote.rollback(ctx.run_id)
    assert rb["status"] == "rolled_back" and rb["table_dropped"] is True and PROD_FILE not in prod.files
    assert prod.dropped == [f"{config.CATALOG}.gold.{ART.output_name}"] and ART.output_name not in prod.gold


def test_drop_gold_never_touches_core_datasets(prod):
    assert promote.drop_gold(prod, "daily_trips_by_borough")["table_dropped"] is False
    assert promote.drop_gold(prod, "x; DROP SCHEMA gold")["table_dropped"] is False
    assert prod.dropped == []


def test_reject_only_from_awaiting_approval(prod):
    ctx = make_run()
    promote.approve(ctx.run_id, ctx.result["artifact_hash"], "alice")
    with pytest.raises(StateError):
        promote.reject(ctx.run_id, "bob")
    other = make_run()
    assert promote.reject(other.run_id, "bob")["status"] == "rejected"
    assert prod.governance[-1]["decision"] == "reject"
    with pytest.raises(StateError):
        promote.rollback(other.run_id)


def test_decisions_need_no_passcode_but_prod_updates_keep_the_budget(monkeypatch, _session_memory_offline):
    from fastapi.testclient import TestClient
    import app as app_mod
    rid = "build_1206_190248_04802d"
    c = TestClient(app_mod.app)
    c.cookies.set("lh_session", "s_" + "b" * 22)
    assert c.post("/api/runs/x/approve", json={}).status_code == 404            # malformed id: no Databricks call
    budget = []

    def gate():
        budget.append(1)
        raise app_mod.HTTPException(429, "limit")
    monkeypatch.setattr(app_mod, "_check_live", gate)
    monkeypatch.setattr(promote, "approve", lambda *a, **k: pytest.fail("must not promote over budget"))
    monkeypatch.setattr(promote, "rollback", lambda *a, **k: pytest.fail("must not roll back over budget"))
    assert c.post(f"/api/runs/{rid}/approve", json={"artifact_hash": "h"}).status_code == 429
    assert c.post(f"/api/runs/{rid}/rollback", json={}).status_code == 429
    seen = []
    monkeypatch.setattr(promote, "reject", lambda run_id, approver, note="": seen.append(approver) or {"status": "rejected"})
    assert c.post(f"/api/runs/{rid}/reject", json={}).status_code == 200   # rejecting changes nothing in prod: no gate
    assert budget == [1, 1] and seen == ["analyst (session bbbbbbbb)"]
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    monkeypatch.setattr(promote, "approve", lambda run_id, h, approver, note="": {"status": "promoted", "by": approver})
    assert c.post(f"/api/runs/{rid}/approve", json={"artifact_hash": "abc", "approver": "Lee"}).json()["by"] \
        == "Lee (session bbbbbbbb)"
    assert [k for _, k, _, _ in _session_memory_offline] == ["rejected", "approved"]
