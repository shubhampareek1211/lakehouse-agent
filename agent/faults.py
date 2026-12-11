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

Which columns each fault touches comes from the dataset's ops contract (agent/ops_contract.py; default TAXI): the
null_spike / bad_join_key column, the drifted and type-changed value column, the timestamps to shift, the landing
folder. Every function takes the dataset (dataset_id=None: the default dataset) or the contract.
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
from agent.ops_contract import TAXI, OpsContract, for_dataset
from mcp_server.databricks_client import client

FAULT_TYPES = ("schema_drift", "type_change", "duplicate_file", "null_spike", "bad_join_key")
PREFIX = "fault_"
DEFAULT_ROWS = 200_000       # rows in a fault file (the healthy 2024-01 file has ~3M)
JITTER_S = 17
FRESH_ID_OFFSET = 10**12   # fault rows of a contract with an id column get ids this far above the real ones
NULL_SPIKE_SHARE = TAXI.spike_share
BAD_KEY_SHARE = TAXI.bad_key_share
DRIFT_RENAME = TAXI.drift_rename     # taxi: tip_amount -> tip_amt
DRIFT_EXTRA = TAXI.drift_extra       # taxi: cbd_congestion_fee, a column the TLC really added later (2025)
LOCK_WAIT_S = 30
REFRESH_WAIT_S = 2400        # a dev full refresh takes minutes; give up (and leave the old profiles) after 40
BASELINE_SILVER: Path = TAXI.baseline_file
DEV_TABLES = TAXI.dev_tables
log = logging.getLogger(__name__)


class FaultError(RuntimeError):
    """The fault could not be injected or reset (bad type, no source file, dev pipeline busy)."""


def contract_for(dataset_id: str | None) -> OpsContract:
    c = for_dataset(dataset_id)
    if c is None:
        raise FaultError(f"dataset {dataset_id!r} has no ops contract, so there is nothing to plant a fault in")
    return c


def source_dir(contract: OpsContract = TAXI) -> str:
    return contract.landing


# --------------------------------------------------------------------------------------------- pure transforms
def sample(table: pa.Table, rows: int, seed: int) -> pa.Table:
    """A seeded sample of `rows` rows (all of them if the table is smaller), in file order."""
    if table.num_rows <= rows:
        return table
    idx = sorted(random.Random(seed).sample(range(table.num_rows), rows))
    return table.take(pa.array(idx))


def _jitter(table: pa.Table, contract: OpsContract = TAXI) -> pa.Table:
    """Make fault rows new records: shift the timestamps, and give the contract's id columns new values. Without new
    ids (bakehouse, 12/10) every fault file reused real transaction ids, so it also looked like a re-sent file: the
    investigator deduplicated, or named duplicate_file, for faults that were something else."""
    for name in contract.fresh_ids:
        if name in table.column_names:
            col = table[name]
            if pa.types.is_int64(col.type):
                new = pc.add(col, pa.scalar(FRESH_ID_OFFSET, type=pa.int64()))
            elif pa.types.is_integer(col.type):
                new = pc.add(pc.cast(col, pa.int64()), pa.scalar(FRESH_ID_OFFSET, type=pa.int64()))
            else:
                new = pc.binary_join_element_wise(pa.scalar("f"), pc.cast(col, pa.string()), "-")
            table = table.set_column(table.column_names.index(name), name, new)
    for name in contract.jitter:
        if name in table.column_names:
            col = table[name]
            unit = getattr(col.type, "unit", "us")
            shifted = pc.add(col, pa.scalar(timedelta(seconds=JITTER_S), type=pa.duration(unit)))
            table = table.set_column(table.column_names.index(name), name, shifted)
    return table


def _mask(n: int, share: float, rng: random.Random) -> pa.Array:
    return pa.array([rng.random() < share for _ in range(n)])


def make_fault(table: pa.Table, fault_type: str, seed: int = 0,
               contract: OpsContract = TAXI) -> tuple[pa.Table, dict]:
    """Return (damaged table, ground truth: column, magnitude, details). Deterministic for a given seed."""
    if fault_type not in FAULT_TYPES:
        raise FaultError(f"unknown fault type {fault_type!r}; choose one of {', '.join(FAULT_TYPES)}")
    c = contract
    rng = random.Random(seed)
    if fault_type == "duplicate_file":
        return table, {"column": None, "magnitude": 1.0,
                       "details": f"{table.num_rows:,} rows copied unchanged from the healthy file"}
    t = _jitter(table, c)
    names = t.column_names
    if fault_type == "schema_drift":
        old, new = c.drift_rename
        t = t.rename_columns([new if n == old else n for n in names])
        t = t.append_column(c.drift_extra, pa.array([0.0] * t.num_rows, type=pa.float64()))
        return t, {"column": old, "magnitude": 1.0,
                   "details": f"column {old} renamed to {new}; new column {c.drift_extra} added"}
    if fault_type == "type_change":
        col_name = c.type_change
        i = names.index(col_name)
        t = t.set_column(i, col_name, pc.cast(t[col_name], pa.string()))
        return t, {"column": col_name, "magnitude": 1.0, "details": f"{col_name} written as a string"}
    spike = c.spike[0]
    col = t[spike]
    if fault_type == "null_spike":
        mask = _mask(t.num_rows, c.spike_share, rng)
        new_col = pc.if_else(mask, pa.scalar(None, type=col.type), col)
        what = f"{c.spike_share:.0%} of {spike} set to NULL"
    else:  # bad_join_key
        mask = _mask(t.num_rows, c.bad_key_share, rng)
        base = c.bad_key_base
        bad = pa.array([base + rng.randrange(100) for _ in range(t.num_rows)], type=col.type)
        new_col = pc.if_else(mask, bad, col)
        what = f"{c.bad_key_share:.0%} of {spike} set to ids {base}-{base + 99} (not in {c.lookup_label})"
    hit = pc.sum(pc.cast(mask, pa.int64())).as_py() or 0
    t = t.set_column(names.index(spike), spike, new_col)
    return t, {"column": spike, "magnitude": round(hit / t.num_rows, 4) if t.num_rows else 0.0,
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
def _list(db, contract: OpsContract = TAXI) -> list[tuple[str, str]]:
    """(path, name) of the files in the dataset's dev landing folder."""
    out = []
    for e in db.w.files.list_directory_contents(source_dir(contract)):
        if not getattr(e, "is_directory", False):
            path = e.path
            out.append((path, getattr(e, "name", None) or path.rsplit("/", 1)[-1]))
    return out


def base_file(db, contract: OpsContract = TAXI) -> str:
    """The healthy file a fault is made from: a landed Parquet file that is not itself a fault (taxi: 2024-01)."""
    healthy = sorted(p for p, n in _list(db, contract) if n.endswith(".parquet") and not n.startswith(PREFIX))
    if not healthy:
        raise FaultError(f"no healthy Parquet file in {source_dir(contract)}")
    hinted = [p for p in healthy if contract.base_hint and contract.base_hint in p.rsplit("/", 1)[-1]]
    return (hinted or healthy)[0]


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


def inject(fault_type: str, *, seed: int = 0, rows: int = DEFAULT_ROWS, start_update: bool = True,
           dataset_id: str | None = None) -> dict:
    """Land one damaged file in the dev source volume and record its ground truth (also returned).

    With start_update (default), a normal dev update is started (not awaited) so bronze/silver ingest the file, as a
    scheduled pipeline run would. That update is billable (serverless, ~1-3 min)."""
    if fault_type not in FAULT_TYPES:
        raise FaultError(f"unknown fault type {fault_type!r}; choose one of {', '.join(FAULT_TYPES)}")
    c = contract_for(dataset_id)
    db = client()
    lock = _dev_lock()
    if not lock.acquire(timeout=LOCK_WAIT_S):
        raise FaultError("the dev pipeline is busy with a pipeline check; try again in a few minutes")
    try:
        src = base_file(db, c)
        data = db.w.files.download(src).contents.read()
        table, truth = make_fault(read_rows(data, rows, seed), fault_type, seed, c)
        path = f"{source_dir(c)}/{PREFIX}{uuid.uuid4().hex[:8]}.parquet"
        db.w.files.upload(path, io.BytesIO(to_parquet(table)), overwrite=False)
        row = {"fault_id": str(uuid.uuid4()), "fault_type": fault_type, "file": path,
               "ts": datetime.now(timezone.utc).isoformat(), "rows": table.num_rows, "seed": seed,
               "base_file": src, "dataset": c.dataset_id, **truth}
        db.ops_insert("injected_faults", [{"fault_id": row["fault_id"], "ts": row["ts"], "fault_type": fault_type,
                                           "file": path, "status": "active", "payload": row}])
        if start_update:
            row["update_id"], why = _start_update(db)
            if why:
                row["update_note"] = f"dev update not started: {why}"
        return row
    finally:
        lock.release()


def active_faults(dataset_id: str | None = None) -> list[dict]:
    """Planted and not reset; with a dataset, only that dataset's (faults from before datasets are the taxi's)."""
    r = client().sql(f"SELECT payload FROM {config.AGENT_OPS}.injected_faults_current WHERE status = 'active' "
                     f"ORDER BY ts DESC", max_rows=200)
    out = [json.loads(p) for (p,) in r.rows]
    if dataset_id is not None:
        out = [f for f in out if (f.get("dataset") or TAXI.dataset_id) == dataset_id]
    return out


def restore_baseline_silver(contract: OpsContract = TAXI) -> str | None:
    """Write the dataset's baseline silver file back into the dev pipeline (guarded). Returns an error or None."""
    from mcp_server.tools import pipelines as pt
    w = pt.write_pipeline_file.__wrapped__("silver", contract.silver_file, contract.baseline_silver())
    return None if w.ok else w.error


def reset(*, start_refresh: bool = True, wait: bool = False, rebaseline: bool = True,
          dataset_id: str | None = None) -> dict:
    """Undo every fault: delete fault_* files from the dev source volume, mark the open faults reset, restore the
    baseline dev silver file (an approved ops patch may read columns that only the fault created), then start a
    dev FULL refresh (billable, several minutes) so bronze forgets the fault rows and any drifted schema.

    Once that refresh completes, the healthy profiles are cached again (profile_baseline), so the next drill's
    profile_table compares against clean data, not the fault. With wait=True this happens here; otherwise (the app's
    Reset button) a background thread waits for the refresh and does it. out["rebaseline"] says which."""
    c = contract_for(dataset_id)
    db = client()
    lock = _dev_lock()
    if not lock.acquire(timeout=LOCK_WAIT_S):
        raise FaultError("the dev pipeline is busy with a pipeline check; try again in a few minutes")
    try:
        removed = []
        for path, name in _list(db, c):
            if name.startswith(PREFIX):
                db.w.files.delete(path)
                removed.append(path)
        closed = active_faults(c.dataset_id)
        if closed:
            now = datetime.now(timezone.utc).isoformat()
            db.ops_insert("injected_faults", [{"fault_id": f["fault_id"], "ts": now, "fault_type": f["fault_type"],
                                               "file": f["file"], "status": "reset", "payload": {**f, "reset_ts": now}}
                                              for f in closed])
        out: dict = {"removed_files": removed, "faults_closed": [f["fault_id"] for f in closed]}
        err = restore_baseline_silver(c)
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
                                                   "payload": {"reset_ts": now, "dataset": c.dataset_id,
                                                               "note": "reset with no fault planted"}}])
    finally:
        lock.release()
    update_id = out.get("update_id")
    if not update_id:
        out["rebaseline"] = "skipped: no refresh started"
    elif wait:
        out["state"] = db.wait_update(config.DEV_PIPELINE_ID, update_id, timeout_s=REFRESH_WAIT_S)
        if out["state"] == "COMPLETED" and rebaseline:
            out["profiles"] = profile_baseline(c)
            out["rebaseline"] = "done"
        else:
            out["rebaseline"] = "skipped: " + ("not requested" if not rebaseline else f"refresh {out['state']}")
    elif not rebaseline:
        out["rebaseline"] = "skipped: not requested"
    else:
        out["rebaseline"] = _schedule_rebaseline(db, update_id, c)
    return out


_rebaselines: set[str] = set()          # update ids with a background re-baseline waiting or running
_rebaselines_guard = threading.Lock()


def _spawn(target, name: str) -> None:
    """Start a daemon thread (a seam: tests replace it to run the target inline or record it)."""
    threading.Thread(target=target, name=name, daemon=True).start()


def _schedule_rebaseline(db, update_id: str, contract: OpsContract = TAXI) -> str:
    """Re-cache the healthy profiles after reset's refresh, without holding up the request. One per update."""
    with _rebaselines_guard:
        if update_id in _rebaselines:
            return "skipped: already scheduled"
        _rebaselines.add(update_id)
    _spawn(lambda: _rebaseline_after(db, update_id, contract), f"rebaseline-{update_id[:8]}")
    return "scheduled"


def _rebaseline_after(db, update_id: str, contract: OpsContract = TAXI) -> str:
    """Wait for the refresh, then profile the dev tables. Never raises: a failure only leaves the old profiles.
    No dev lock is held (profiling only reads, and holding the lock would make a plant time out); instead it skips
    when a fault was planted meanwhile, so a fault is never cached as the healthy baseline."""
    try:
        state = db.wait_update(config.DEV_PIPELINE_ID, update_id, timeout_s=REFRESH_WAIT_S)
        if state != "COMPLETED":
            log.warning("re-baseline skipped: dev refresh %s ended %s", update_id, state)
            return f"skipped: refresh {state}"
        if active_faults(contract.dataset_id):
            log.info("re-baseline skipped: a fault was planted after reset %s", update_id)
            return "skipped: a fault was planted meanwhile"
        done = profile_baseline(contract)
        log.info("re-baselined dev profiles after reset %s: %s", update_id, "; ".join(done))
        return "done"
    except Exception as e:  # background work: report, never raise
        log.warning("re-baseline after reset %s failed: %s: %s", update_id, type(e).__name__, str(e)[:300])
        return f"failed: {type(e).__name__}"
    finally:
        with _rebaselines_guard:
            _rebaselines.discard(update_id)


def profile_baseline(contract: OpsContract = TAXI) -> list[str]:
    """Profile the dev bronze and silver tables now (warehouse queries), so the next profile_table call by the
    investigator compares against a healthy baseline (vs_previous)."""
    from mcp_server.tools.discovery import profile_table
    done = []
    for t in contract.dev_tables:
        p = profile_table.__wrapped__(t)
        done.append(f"{t}: {p.row_count:,} rows")
    return done
