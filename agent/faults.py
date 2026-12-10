"""Fault injection for Ops mode: break the DEV pipeline's source data in a known way and record the ground truth.

Why: an ops run (and the ops evals) must be scored against an incident whose answer is known. So a fault is a real
2024-01 TLC file from the dev source volume, damaged in one documented way, landed next to the healthy file as
`fault_<uuid8>.parquet`. The file name deliberately does NOT name the fault type: bronze records every row's file name
(source_file), so a name like fault_null_spike_... would hand the investigator the answer. The fault type, column,
magnitude and file go to agent_ops.injected_faults, which the investigator must never read (ops_checks enforces it).

  inject(type, seed=0)   sample rows -> make the fault -> upload -> ground-truth row -> start a dev update
  reset()                delete fault_* files, close the faults, restore the baseline dev silver file, full refresh,
                         then re-cache the healthy profiles once the refresh completes (in the background by default)
  active_faults()        injected and not reset (from injected_faults_current)
  profile_baseline()     cache fresh profiles of the dev tables, so profile_table's vs_previous shows the next fault

Identity: always the agent service principal (mcp_server.databricks_client.client()), never a CLI profile; it owns
the sandbox schema (volume raw_dev and the dev pipeline) and may append to agent_ops. Faults touch DEV data only.
Fault rows (except duplicate_file) are shifted by JITTER_S seconds so that they are new trips, not cross-file copies
of the healthy file: otherwise every fault would also look like duplicate_file.
"""
import io
import json
import logging
import random
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import config
from mcp_server.databricks_client import client

FAULT_TYPES = ("schema_drift", "type_change", "duplicate_file", "null_spike", "bad_join_key")
PREFIX = "fault_"
DEFAULT_ROWS = 200_000       # rows in a fault file (the healthy 2024-01 file has ~3M)
JITTER_S = 17
NULL_SPIKE_SHARE = 0.30
BAD_KEY_SHARE = 0.20
DRIFT_RENAME = ("tip_amount", "tip_amt")
DRIFT_EXTRA = "cbd_congestion_fee"   # a column the TLC really added later (2025), so it looks plausible
LOCK_WAIT_S = 30
REFRESH_WAIT_S = 2400        # a dev full refresh takes minutes; give up (and leave the old profiles) after 40
BASELINE_SILVER = Path(config.ROOT) / "pipelines" / "silver" / "trips.sql"
DEV_TABLES = (f"{config.CATALOG}.sandbox.yellow_trips", f"{config.CATALOG}.sandbox.trips")
log = logging.getLogger(__name__)


class FaultError(RuntimeError):
    """The fault could not be injected or reset (bad type, no source file, dev pipeline busy)."""


def source_dir() -> str:
    return f"/Volumes/{config.CATALOG}/sandbox/raw_dev/yellow"


# --------------------------------------------------------------------------------------------- pure transforms
def sample(table: pa.Table, rows: int, seed: int) -> pa.Table:
    """A seeded sample of `rows` rows (all of them if the table is smaller), in file order."""
    if table.num_rows <= rows:
        return table
    idx = sorted(random.Random(seed).sample(range(table.num_rows), rows))
    return table.take(pa.array(idx))


def _jitter(table: pa.Table) -> pa.Table:
    for name in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        if name in table.column_names:
            col = table[name]
            unit = getattr(col.type, "unit", "us")
            shifted = pc.add(col, pa.scalar(timedelta(seconds=JITTER_S), type=pa.duration(unit)))
            table = table.set_column(table.column_names.index(name), name, shifted)
    return table


def _mask(n: int, share: float, rng: random.Random) -> pa.Array:
    return pa.array([rng.random() < share for _ in range(n)])


def make_fault(table: pa.Table, fault_type: str, seed: int = 0) -> tuple[pa.Table, dict]:
    """Return (damaged table, ground truth: column, magnitude, details). Deterministic for a given seed."""
    if fault_type not in FAULT_TYPES:
        raise FaultError(f"unknown fault type {fault_type!r}; choose one of {', '.join(FAULT_TYPES)}")
    rng = random.Random(seed)
    if fault_type == "duplicate_file":
        return table, {"column": None, "magnitude": 1.0,
                       "details": f"{table.num_rows:,} rows copied unchanged from the healthy file"}
    t = _jitter(table)
    names = t.column_names
    if fault_type == "schema_drift":
        old, new = DRIFT_RENAME
        t = t.rename_columns([new if c == old else c for c in names])
        t = t.append_column(DRIFT_EXTRA, pa.array([0.0] * t.num_rows, type=pa.float64()))
        return t, {"column": old, "magnitude": 1.0,
                   "details": f"column {old} renamed to {new}; new column {DRIFT_EXTRA} added"}
    if fault_type == "type_change":
        i = names.index("fare_amount")
        t = t.set_column(i, "fare_amount", pc.cast(t["fare_amount"], pa.string()))
        return t, {"column": "fare_amount", "magnitude": 1.0, "details": "fare_amount written as a string"}
    col = t["PULocationID"]
    if fault_type == "null_spike":
        mask = _mask(t.num_rows, NULL_SPIKE_SHARE, rng)
        new_col = pc.if_else(mask, pa.scalar(None, type=col.type), col)
        what = f"{NULL_SPIKE_SHARE:.0%} of PULocationID set to NULL"
    else:  # bad_join_key
        mask = _mask(t.num_rows, BAD_KEY_SHARE, rng)
        bad = pa.array([300 + rng.randrange(100) for _ in range(t.num_rows)], type=col.type)
        new_col = pc.if_else(mask, bad, col)
        what = f"{BAD_KEY_SHARE:.0%} of PULocationID set to ids 300-399 (not in taxi_zones)"
    hit = pc.sum(pc.cast(mask, pa.int64())).as_py() or 0
    t = t.set_column(names.index("PULocationID"), "PULocationID", new_col)
    return t, {"column": "PULocationID", "magnitude": round(hit / t.num_rows, 4) if t.num_rows else 0.0,
               "details": what}


def read_rows(data: bytes, rows: int, seed: int) -> pa.Table:
    """Stream leading record batches until there are 2x `rows`, then sample. Batches rather than row groups: a TLC
    file can be one ~3M-row group, which decoded whole would not fit comfortably in a 1 GiB Cloud Run instance."""
    pf = pq.ParquetFile(io.BytesIO(data))
    batches, n = [], 0
    for b in pf.iter_batches(batch_size=65_536):
        batches.append(b)
        n += b.num_rows
        if n >= rows * 2:
            break
    table = pa.Table.from_batches(batches, schema=pf.schema_arrow) if batches else pf.schema_arrow.empty_table()
    return sample(table, rows, seed)


def to_parquet(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


# --------------------------------------------------------------------------------------------- volume + agent_ops
def _list(db) -> list[tuple[str, str]]:
    """(path, name) of the files in the dev source folder."""
    out = []
    for e in db.w.files.list_directory_contents(source_dir()):
        if not getattr(e, "is_directory", False):
            path = e.path
            out.append((path, getattr(e, "name", None) or path.rsplit("/", 1)[-1]))
    return out


def base_file(db) -> str:
    """The healthy file a fault is made from: a 2024-01 Parquet file that is not itself a fault."""
    healthy = sorted(p for p, n in _list(db) if n.endswith(".parquet") and not n.startswith(PREFIX))
    if not healthy:
        raise FaultError(f"no healthy Parquet file in {source_dir()}")
    jan = [p for p in healthy if "2024-01" in p.rsplit("/", 1)[-1]]
    return (jan or healthy)[0]


def _dev_lock():
    from agent.checker import slow
    return slow._DEV_LOCK  # one writer of the dev pipeline at a time (see agent/checker/slow.py)


def _start_update(db, full_refresh: bool = False) -> tuple[str | None, str | None]:
    """Start a dev update once the pipeline is idle. Returns (update_id, why_not)."""
    from agent.checker import slow
    pid = config.DEV_PIPELINE_ID
    if not pid:
        return None, "DEV_PIPELINE_ID is not configured"
    if (busy := slow.wait_idle(pid, timeout_s=120)):
        return None, busy
    return db.start_update(pid, full_refresh=full_refresh), None


def inject(fault_type: str, *, seed: int = 0, rows: int = DEFAULT_ROWS, start_update: bool = True) -> dict:
    """Land one damaged file in the dev source volume and record its ground truth (also returned).

    With start_update (default), a normal dev update is started (not awaited) so bronze/silver ingest the file, as a
    scheduled pipeline run would. That update is billable (serverless, ~1-3 min)."""
    if fault_type not in FAULT_TYPES:
        raise FaultError(f"unknown fault type {fault_type!r}; choose one of {', '.join(FAULT_TYPES)}")
    db = client()
    lock = _dev_lock()
    if not lock.acquire(timeout=LOCK_WAIT_S):
        raise FaultError("the dev pipeline is busy with a pipeline check; try again in a few minutes")
    try:
        src = base_file(db)
        data = db.w.files.download(src).contents.read()
        table, truth = make_fault(read_rows(data, rows, seed), fault_type, seed)
        path = f"{source_dir()}/{PREFIX}{uuid.uuid4().hex[:8]}.parquet"
        db.w.files.upload(path, io.BytesIO(to_parquet(table)), overwrite=False)
        row = {"fault_id": str(uuid.uuid4()), "fault_type": fault_type, "file": path,
               "ts": datetime.now(timezone.utc).isoformat(), "rows": table.num_rows, "seed": seed,
               "base_file": src, **truth}
        db.ops_insert("injected_faults", [{"fault_id": row["fault_id"], "ts": row["ts"], "fault_type": fault_type,
                                           "file": path, "status": "active", "payload": row}])
        if start_update:
            row["update_id"], why = _start_update(db)
            if why:
                row["update_note"] = f"dev update not started: {why}"
        return row
    finally:
        lock.release()


def active_faults() -> list[dict]:
    r = client().sql(f"SELECT payload FROM {config.AGENT_OPS}.injected_faults_current WHERE status = 'active' "
                     f"ORDER BY ts DESC", max_rows=200)
    return [json.loads(p) for (p,) in r.rows]


def restore_baseline_silver() -> str | None:
    """Write the repo's silver/trips.sql back into the dev pipeline (guarded). Returns an error or None."""
    from mcp_server.tools import pipelines as pt
    w = pt.write_pipeline_file.__wrapped__("silver", "trips.sql", BASELINE_SILVER.read_text())
    return None if w.ok else w.error


def reset(*, start_refresh: bool = True, wait: bool = False, rebaseline: bool = True) -> dict:
    """Undo every fault: delete fault_* files from the dev source volume, mark the open faults reset, restore the
    baseline dev silver file (an approved ops patch may read columns that only the fault created), then start a
    dev FULL refresh (billable, several minutes) so bronze forgets the fault rows and any drifted schema.

    Once that refresh completes, the healthy profiles are cached again (profile_baseline), so the next drill's
    profile_table compares against clean data, not the fault. With wait=True this happens here; otherwise (the app's
    Reset button) a background thread waits for the refresh and does it. out["rebaseline"] says which."""
    db = client()
    lock = _dev_lock()
    if not lock.acquire(timeout=LOCK_WAIT_S):
        raise FaultError("the dev pipeline is busy with a pipeline check; try again in a few minutes")
    try:
        removed = []
        for path, name in _list(db):
            if name.startswith(PREFIX):
                db.w.files.delete(path)
                removed.append(path)
        closed = active_faults()
        if closed:
            now = datetime.now(timezone.utc).isoformat()
            db.ops_insert("injected_faults", [{"fault_id": f["fault_id"], "ts": now, "fault_type": f["fault_type"],
                                               "file": f["file"], "status": "reset", "payload": {**f, "reset_ts": now}}
                                              for f in closed])
        out: dict = {"removed_files": removed, "faults_closed": [f["fault_id"] for f in closed]}
        err = restore_baseline_silver()
        out["silver_restored"] = err is None
        if err:
            out["silver_restore_error"] = err
        if start_refresh:
            out["update_id"], why = _start_update(db, full_refresh=True)
            if why:
                out["update_note"] = f"full refresh not started: {why}"
            elif not closed:
                # nothing was planted, but a billable full refresh started: leave a row (never 'active') so the
                # app's daily budget counts it like any other reset
                now = datetime.now(timezone.utc).isoformat()
                db.ops_insert("injected_faults", [{"fault_id": f"reset_{uuid.uuid4().hex[:12]}", "ts": now,
                                                   "fault_type": "none", "file": "", "status": "reset",
                                                   "payload": {"reset_ts": now, "note": "reset with no fault planted"}}])
    finally:
        lock.release()
    update_id = out.get("update_id")
    if not update_id:
        out["rebaseline"] = "skipped: no refresh started"
    elif wait:
        out["state"] = db.wait_update(config.DEV_PIPELINE_ID, update_id, timeout_s=REFRESH_WAIT_S)
        if out["state"] == "COMPLETED" and rebaseline:
            out["profiles"] = profile_baseline()
            out["rebaseline"] = "done"
        else:
            out["rebaseline"] = "skipped: " + ("not requested" if not rebaseline else f"refresh {out['state']}")
    elif not rebaseline:
        out["rebaseline"] = "skipped: not requested"
    else:
        out["rebaseline"] = _schedule_rebaseline(db, update_id)
    return out


_rebaselines: set[str] = set()          # update ids with a background re-baseline waiting or running
_rebaselines_guard = threading.Lock()


def _spawn(target, name: str) -> None:
    """Start a daemon thread (a seam: tests replace it to run the target inline or record it)."""
    threading.Thread(target=target, name=name, daemon=True).start()


def _schedule_rebaseline(db, update_id: str) -> str:
    """Re-cache the healthy profiles after reset's refresh, without holding up the request. One per update."""
    with _rebaselines_guard:
        if update_id in _rebaselines:
            return "skipped: already scheduled"
        _rebaselines.add(update_id)
    _spawn(lambda: _rebaseline_after(db, update_id), f"rebaseline-{update_id[:8]}")
    return "scheduled"


def _rebaseline_after(db, update_id: str) -> str:
    """Wait for the refresh, then profile the dev tables. Never raises: a failure only leaves the old profiles.
    No dev lock is held (profiling only reads, and holding the lock would make a plant time out); instead it skips
    when a fault was planted meanwhile, so a fault is never cached as the healthy baseline."""
    try:
        state = db.wait_update(config.DEV_PIPELINE_ID, update_id, timeout_s=REFRESH_WAIT_S)
        if state != "COMPLETED":
            log.warning("re-baseline skipped: dev refresh %s ended %s", update_id, state)
            return f"skipped: refresh {state}"
        if active_faults():
            log.info("re-baseline skipped: a fault was planted after reset %s", update_id)
            return "skipped: a fault was planted meanwhile"
        done = profile_baseline()
        log.info("re-baselined dev profiles after reset %s: %s", update_id, "; ".join(done))
        return "done"
    except Exception as e:  # background work: report, never raise
        log.warning("re-baseline after reset %s failed: %s: %s", update_id, type(e).__name__, str(e)[:300])
        return f"failed: {type(e).__name__}"
    finally:
        with _rebaselines_guard:
            _rebaselines.discard(update_id)


def profile_baseline() -> list[str]:
    """Profile the dev bronze and silver tables now (warehouse queries), so the next profile_table call by the
    investigator compares against a healthy baseline (vs_previous)."""
    from mcp_server.tools.discovery import profile_table
    done = []
    for t in DEV_TABLES:
        p = profile_table.__wrapped__(t)
        done.append(f"{t}: {p.row_count:,} rows")
    return done
