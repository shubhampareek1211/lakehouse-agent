"""Fault injection (agent/faults.py), offline: pure transforms on a small in-memory TLC-like table, and inject /
reset / active_faults against a fake agent-sp client (Files API, agent_ops, pipelines)."""
import io
import json
import re
import threading
from datetime import datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import config
from agent import faults
from agent.checker import slow
from mcp_server.tools import pipelines as pt

N = 1000


def tlc_table(n: int = N) -> pa.Table:
    t0 = datetime(2024, 1, 1, 8, 0, 0)
    return pa.table({
        "VendorID": pa.array([1 + i % 2 for i in range(n)], type=pa.int32()),
        "tpep_pickup_datetime": pa.array([t0 + timedelta(minutes=i) for i in range(n)], type=pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array([t0 + timedelta(minutes=i + 12) for i in range(n)], type=pa.timestamp("us")),
        "PULocationID": pa.array([1 + i % 263 for i in range(n)], type=pa.int32()),
        "DOLocationID": pa.array([1 + (i * 7) % 263 for i in range(n)], type=pa.int32()),
        "fare_amount": pa.array([10.0 + i % 30 for i in range(n)], type=pa.float64()),
        "tip_amount": pa.array([float(i % 5) for i in range(n)], type=pa.float64()),
        "total_amount": pa.array([15.0 + i % 30 for i in range(n)], type=pa.float64()),
    })


# --------------------------------------------------------------------------------------------- transforms
def test_schema_drift_renames_tip_and_adds_a_column():
    t, truth = faults.make_fault(tlc_table(), "schema_drift")
    assert "tip_amount" not in t.column_names and "tip_amt" in t.column_names
    assert faults.DRIFT_EXTRA in t.column_names and truth["column"] == "tip_amount"


def test_type_change_writes_fare_as_string():
    t, truth = faults.make_fault(tlc_table(), "type_change")
    assert pa.types.is_string(t.schema.field("fare_amount").type) and float(t["fare_amount"][0].as_py()) == 10.0
    assert truth["column"] == "fare_amount"


def test_duplicate_file_is_an_exact_copy():
    base = tlc_table()
    t, truth = faults.make_fault(base, "duplicate_file")
    assert t.equals(base) and truth["column"] is None


def test_null_spike_nulls_about_30_percent_of_pickup_ids():
    t, truth = faults.make_fault(tlc_table(), "null_spike", seed=3)
    share = t["PULocationID"].null_count / N
    assert 0.25 < share < 0.35 and truth["magnitude"] == round(share, 4) and truth["column"] == "PULocationID"


def test_bad_join_key_puts_unknown_zone_ids_on_about_20_percent():
    t, truth = faults.make_fault(tlc_table(), "bad_join_key", seed=3)
    bad = pc.sum(pc.cast(pc.greater_equal(t["PULocationID"], 300), pa.int64())).as_py() / N
    assert 0.15 < bad < 0.25 and t.schema.field("PULocationID").type == pa.int32()
    assert pc.max(t["PULocationID"]).as_py() < 400 and truth["magnitude"] == round(bad, 4)


def test_faults_other_than_duplicates_are_new_trips_not_copies():
    base = tlc_table()
    for ft in ("schema_drift", "type_change", "null_spike", "bad_join_key"):
        t, _ = faults.make_fault(base, ft)
        shifted = t["tpep_pickup_datetime"][0].as_py() - base["tpep_pickup_datetime"][0].as_py()
        assert shifted == timedelta(seconds=faults.JITTER_S), ft


def test_faults_are_deterministic_per_seed_and_unknown_types_refused():
    a, _ = faults.make_fault(tlc_table(), "null_spike", seed=7)
    b, _ = faults.make_fault(tlc_table(), "null_spike", seed=7)
    c, _ = faults.make_fault(tlc_table(), "null_spike", seed=8)
    assert a.equals(b) and not a.equals(c)
    with pytest.raises(faults.FaultError):
        faults.make_fault(tlc_table(), "drop_table")


def test_read_rows_samples_from_parquet_bytes():
    data = faults.to_parquet(tlc_table())
    t = faults.read_rows(data, 100, seed=1)
    assert t.num_rows == 100 and t.column_names == tlc_table().column_names
    assert faults.read_rows(data, 100, seed=1).equals(t)


# --------------------------------------------------------------------------------------------- fake client
class FakeFiles:
    def __init__(self, files: dict[str, bytes]):
        self.files = files

    def list_directory_contents(self, directory_path):
        return [SimpleNamespace(path=p, name=p.rsplit("/", 1)[-1], is_directory=False) for p in sorted(self.files)
                if p.rsplit("/", 1)[0] == directory_path]

    def download(self, file_path):
        return SimpleNamespace(contents=io.BytesIO(self.files[file_path]))

    def upload(self, file_path, contents, overwrite=None):
        assert overwrite is False and file_path not in self.files
        self.files[file_path] = contents.read()

    def delete(self, file_path):
        del self.files[file_path]


class FakeAgent:
    def __init__(self):
        d = faults.source_dir()
        self.files = FakeFiles({f"{d}/yellow_tripdata_2024-01.parquet": faults.to_parquet(tlc_table()),
                                f"{d}/readme.txt": b"x"})
        self.w = SimpleNamespace(files=self.files)
        self.rows: list[dict] = []
        self.updates: list[dict] = []
        self.workspace: dict[str, str] = {}

    def ops_insert(self, table, rows):
        assert table == "injected_faults"
        self.rows += [dict(r) for r in rows]

    def sql(self, st, params=None, max_rows=50, raise_on_error=True):
        assert "injected_faults_current" in st and "status = 'active'" in st
        latest = {}
        for r in self.rows:
            latest[r["fault_id"]] = r
        return SimpleNamespace(rows=[[json.dumps(r["payload"], default=str)] for r in latest.values()
                                     if r["status"] == "active"])

    def start_update(self, pid, validate_only=False, full_refresh=False):
        self.updates.append({"pid": pid, "full_refresh": full_refresh})
        return f"u{len(self.updates)}"

    def wait_update(self, pid, update_id, timeout_s=0):
        return "COMPLETED"

    def write_file(self, path, text):
        self.workspace[path] = text


@pytest.fixture
def agent(monkeypatch):
    fake = FakeAgent()
    monkeypatch.setattr(faults, "client", lambda identity="agent": fake)
    monkeypatch.setattr(pt, "client", lambda identity="agent": fake)
    monkeypatch.setattr(slow, "wait_idle", lambda pid, timeout_s=0, poll_s=0: None)
    monkeypatch.setattr(config, "DEV_PIPELINE_ID", "dev-pid")
    fake.spawned = []  # background re-baselines are recorded, not started: a test runs them inline when it wants
    monkeypatch.setattr(faults, "_spawn", lambda target, name: fake.spawned.append((name, target)))
    monkeypatch.setattr(faults, "_rebaselines", set())
    return fake


def test_inject_uploads_a_fault_file_records_ground_truth_and_starts_a_dev_update(agent):
    assert faults.FAULT_TYPES == ("schema_drift", "type_change", "duplicate_file", "null_spike", "bad_join_key")
    row = faults.inject("null_spike", seed=2, rows=500)
    assert row["fault_type"] == "null_spike"  # eval contract: the returned dict names the fault type
    path = row["file"]
    name = path.rsplit("/", 1)[-1]
    assert path.startswith(faults.source_dir() + "/") and re.fullmatch(r"fault_[0-9a-f]{8}\.parquet", name)
    assert "null" not in name  # the file name must not give the answer away (bronze records source_file)
    landed = pq.read_table(io.BytesIO(agent.files.files[path]))
    assert landed.num_rows == 500 and 0.2 < landed["PULocationID"].null_count / 500 < 0.4
    gt = agent.rows[-1]
    assert gt["fault_type"] == "null_spike" and gt["status"] == "active" and gt["file"] == path
    assert gt["payload"]["column"] == "PULocationID" and gt["payload"]["base_file"].endswith("2024-01.parquet")
    assert row["update_id"] == "u1" and agent.updates == [{"pid": "dev-pid", "full_refresh": False}]


def test_inject_without_update_and_unknown_type(agent):
    row = faults.inject("duplicate_file", rows=100, start_update=False)
    assert "update_id" not in row and not agent.updates
    with pytest.raises(faults.FaultError):
        faults.inject("truncate_gold")


def test_inject_refuses_while_the_dev_pipeline_lock_is_held(agent, monkeypatch):
    monkeypatch.setattr(faults, "LOCK_WAIT_S", 0.05)
    holder = threading.Thread(target=slow._DEV_LOCK.acquire)
    holder.start()
    holder.join()
    try:
        with pytest.raises(faults.FaultError, match="busy"):
            faults.inject("null_spike", rows=100)
    finally:
        slow._DEV_LOCK.release()
    assert not agent.rows


def test_active_faults_and_reset(agent):
    faults.inject("bad_join_key", rows=100, start_update=False)
    faults.inject("schema_drift", rows=100, start_update=False)
    assert {f["fault_type"] for f in faults.active_faults()} == {"bad_join_key", "schema_drift"}
    out = faults.reset()
    left = [p.rsplit("/", 1)[-1] for p in agent.files.files]
    assert sorted(left) == ["readme.txt", "yellow_tripdata_2024-01.parquet"]  # healthy files untouched
    assert len(out["removed_files"]) == 2 and len(out["faults_closed"]) == 2 and faults.active_faults() == []
    assert out["silver_restored"] and agent.workspace[f"{config.DEV_ROOT}/silver/trips.sql"] == \
        faults.BASELINE_SILVER.read_text()
    assert agent.updates[-1] == {"pid": "dev-pid", "full_refresh": True} and out["update_id"]


def test_reset_without_refresh_starts_no_update(agent):
    out = faults.reset(start_refresh=False)
    assert "update_id" not in out and not agent.updates and out["removed_files"] == []


def test_a_reset_with_nothing_planted_still_counts_toward_the_daily_budget(agent):
    out = faults.reset()                              # nothing planted, but a billable full refresh starts
    assert out["update_id"] and out["faults_closed"] == []
    assert [(r["status"], r["fault_type"]) for r in agent.rows] == [("reset", "none")]   # a row the budget counts
    assert faults.active_faults() == []               # and never an active fault


def test_a_reset_that_starts_no_refresh_writes_no_marker(agent):
    faults.reset(start_refresh=False)
    assert agent.rows == []


# ---- reset re-caches the healthy baseline profiles (so the next drill's vs_previous compares against clean data)
def test_a_reset_from_the_app_schedules_one_background_rebaseline_that_profiles_after_the_refresh(agent, monkeypatch):
    profiled = []
    monkeypatch.setattr(faults, "profile_baseline", lambda contract=None: profiled.append(1) or ["dev.trips: 3 rows"])
    faults.inject("null_spike", rows=100, start_update=False)
    out = faults.reset()                                  # the app's call: defaults, wait=False
    assert out["rebaseline"] == "scheduled" and len(agent.spawned) == 1 and not profiled   # not in the request
    name, target = agent.spawned[0]
    assert name.startswith("rebaseline-")
    assert target() == "done" and profiled == [1]         # after the refresh COMPLETED, exactly one profiling pass
    assert faults._rebaselines == set()                   # the guard is released


def test_no_rebaseline_when_the_refresh_does_not_complete(agent, monkeypatch):
    monkeypatch.setattr(faults, "profile_baseline", lambda contract=None: pytest.fail("must not profile a failed refresh"))
    monkeypatch.setattr(agent, "wait_update", lambda pid, update_id, timeout_s=0: "FAILED")
    faults.reset()
    assert agent.spawned[0][1]() == "skipped: refresh FAILED"


def test_no_rebaseline_when_a_fault_was_planted_while_the_refresh_ran(agent, monkeypatch):
    monkeypatch.setattr(faults, "profile_baseline", lambda contract=None: pytest.fail("a planted fault must not become the baseline"))
    faults.reset()
    faults.inject("bad_join_key", rows=100, start_update=False)   # planted before the background pass runs
    assert agent.spawned[0][1]() == "skipped: a fault was planted meanwhile"


def test_a_failing_background_rebaseline_never_raises_and_frees_the_guard(agent, monkeypatch):
    def boom(contract=None):
        raise RuntimeError("warehouse asleep")
    monkeypatch.setattr(faults, "profile_baseline", boom)
    out = faults.reset()
    assert agent.spawned[0][1]() == "failed: RuntimeError"
    assert faults._rebaselines == set() and faults._schedule_rebaseline(agent, out["update_id"]) == "scheduled"


def test_one_rebaseline_per_refresh(agent):
    assert faults._schedule_rebaseline(agent, "u9") == "scheduled"
    assert faults._schedule_rebaseline(agent, "u9") == "skipped: already scheduled"
    assert len(agent.spawned) == 1


def test_wait_true_rebaselines_inline_as_before(agent, monkeypatch):
    monkeypatch.setattr(faults, "profile_baseline", lambda contract=None: ["dev.trips: 3 rows"])
    out = faults.reset(wait=True)
    assert out["state"] == "COMPLETED" and out["profiles"] == ["dev.trips: 3 rows"] and out["rebaseline"] == "done"
    assert agent.spawned == []                            # no background thread when the caller waited


def test_no_rebaseline_without_a_refresh_or_when_not_requested(agent):
    assert faults.reset(start_refresh=False)["rebaseline"] == "skipped: no refresh started"
    assert faults.reset(rebaseline=False)["rebaseline"] == "skipped: not requested"
    assert agent.spawned == []


def test_the_default_spawn_starts_a_daemon_thread(monkeypatch):
    started = []
    monkeypatch.setattr(faults.threading, "Thread", lambda target, name, daemon: SimpleNamespace(
        start=lambda: started.append((name, daemon))))
    faults._spawn(lambda: None, "rebaseline-x")
    assert started == [("rebaseline-x", True)]            # a daemon never keeps the process (or a CLI) alive
