"""Seed a dataset's ops contract in DEV: healthy landed files plus the dev bronze/silver pipeline files.

  uv run scripts/seed_dataset.py bakehouse                 # dry run: what would be written (one read query)
  uv run scripts/seed_dataset.py bakehouse --yes           # land one Parquet file per split + write the two files
  uv run scripts/seed_dataset.py bakehouse --yes --update  # ... then run a dev update ($) and cache baselines

What it does, as the agent service principal (it owns the sandbox volume and the dev pipeline; never prod):
  1. reads the contract's seed table (`ops.seed.table`), split by `ops.seed.split_by` (e.g. one file per day), only
     the contract's columns (a sensitive column like cardNumber is never landed), and writes
     <landing>/part_<split>.parquet. A file that already exists is kept (re-running is safe).
  2. writes the rendered bronze and silver files (agent/ops_contract.py) into the DEV pipeline's bronze/ and silver/
     folders through write_pipeline_file, so the pipeline guard checks them like any agent-written file. Files must
     land first: the dev pipeline's read_files cannot infer a schema from an empty folder.
  3. with --update: one dev update (billable, ~2-4 min) so bronze/silver exist, then profile_baseline, so an ops run's
     profile_table compares the next fault against a healthy baseline.

The dev pipeline includes every file under the dev root, so the dataset's tables join the shared dev pipeline (and
its lock): no admin step and no new pipeline parameters.
"""
import argparse
import io
import json
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402
from agent import datasets  # noqa: E402
from agent.ops_contract import OpsContract, OpsSpec, for_dataset, render_bronze, render_silver  # noqa: E402

ARROW = {"BIGINT": pa.int64(), "INT": pa.int32(), "SMALLINT": pa.int16(), "TINYINT": pa.int8(),
         "DOUBLE": pa.float64(), "FLOAT": pa.float32(), "DECIMAL": pa.float64(), "STRING": pa.string(),
         "BOOLEAN": pa.bool_(), "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("us", tz="UTC")}
_SAFE_PART = re.compile(r"[^A-Za-z0-9_-]+")


class SeedError(RuntimeError):
    pass


def contract_and_seed(dataset_id: str) -> tuple[OpsContract, dict]:
    ds = datasets.get(dataset_id)
    c = for_dataset(ds.id)
    if c is None or c.builtin:
        raise SeedError(f"{ds.id}: no declarative ops contract to seed (taxi's dev data comes from ingest_tlc.py)")
    seed = OpsSpec.model_validate(ds.ops).seed
    if not seed.get("table") or not seed.get("split_by"):
        raise SeedError(f"{ds.id}: ops.seed needs table and split_by")
    if len(seed["table"].split(".")) != 3 or not datasets.is_governed_schema(*seed["table"].split(".")[:2]):
        raise SeedError(f"{ds.id}: seed table {seed['table']} is not in a governed source")
    return c, seed


def _select_list(c: OpsContract) -> str:
    """Columns as clean strings (the statement API returns JSON strings); timestamps without a zone suffix."""
    out = []
    for col in c.raw_columns:
        t = c.silver_types[col.lower()]
        out.append(f"date_format({col}, \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\") AS {col}" if t == "TIMESTAMP" else col)
    return ", ".join(out)


def _value(v, t: str):
    if v is None:
        return None
    if t in ("BIGINT", "INT", "SMALLINT", "TINYINT"):
        return int(v)
    if t in ("DOUBLE", "FLOAT", "DECIMAL"):
        return float(v)
    if t == "BOOLEAN":
        return str(v).lower() == "true"
    if t == "DATE":
        return date.fromisoformat(str(v)[:10])
    if t == "TIMESTAMP":
        return datetime.fromisoformat(str(v)).replace(tzinfo=timezone.utc)
    return str(v)


def to_table(c: OpsContract, columns: list[str], rows: list[list]) -> pa.Table:
    """Rows from the statement API -> an Arrow table typed as the contract declares (landed column order)."""
    idx = {name.lower(): i for i, name in enumerate(columns)}
    missing = [col for col in c.raw_columns if col.lower() not in idx]
    if missing:
        raise SeedError(f"seed query returned no column(s) {missing}")
    arrays = []
    for col in c.raw_columns:
        t = c.silver_types[col.lower()]
        arrays.append(pa.array([_value(r[idx[col.lower()]], t) for r in rows], type=ARROW[t]))
    return pa.Table.from_arrays(arrays, names=list(c.raw_columns))


def part_name(part) -> str:
    name = _SAFE_PART.sub("_", str(part)).strip("_")
    if not name:
        raise SeedError(f"split value {part!r} gives no usable file name")
    return f"part_{name}.parquet"


def plan(db, c: OpsContract, seed: dict) -> list[tuple[str, int]]:
    """(split value, rows) per landed file, from one GROUP BY on the seed table."""
    r = db.sql(f"SELECT CAST({seed['split_by']} AS STRING) AS part, count(*) AS n FROM {seed['table']} "
               f"GROUP BY 1 ORDER BY 1", max_rows=1000)
    if r.truncated:
        raise SeedError("more than 1000 splits: choose a coarser ops.seed.split_by")
    return [(p, int(n)) for p, n in r.rows if p is not None]


def land(db, c: OpsContract, seed: dict, parts: list[tuple[str, int]]) -> list[str]:
    existing = {getattr(e, "name", None) or e.path.rsplit("/", 1)[-1]
                for e in _list_or_empty(db, c.landing)}
    db.w.files.create_directory(c.landing)
    written = []
    for part, n in parts:
        name = part_name(part)
        if name in existing:
            continue
        r = db.sql(f"SELECT {_select_list(c)} FROM {seed['table']} WHERE CAST({seed['split_by']} AS STRING) = :part",
                   params={"part": part}, max_rows=max(n, 1) + 10)
        table = to_table(c, r.columns, r.rows)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        buf.seek(0)
        db.w.files.upload(f"{c.landing}/{name}", buf, overwrite=False)
        written.append(name)
    return written


def _list_or_empty(db, path: str) -> list:
    try:
        return [e for e in db.w.files.list_directory_contents(path) if not getattr(e, "is_directory", False)]
    except Exception as e:  # NotFound on a first seed
        if "not found" in str(e).lower() or "does not exist" in str(e).lower() or type(e).__name__ == "NotFound":
            return []
        raise


def write_pipeline_files(c: OpsContract) -> dict:
    from mcp_server.tools import pipelines as pt
    out = {}
    for folder, name, sql in (("bronze", f"{c.bronze}.sql", render_bronze(c)), ("silver", c.silver_file,
                                                                                  render_silver(c))):
        w = pt.write_pipeline_file.__wrapped__(folder, name, sql)
        if not w.ok:
            raise SeedError(f"{folder}/{name}: {w.error}")
        out[folder] = w.path
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dataset")
    ap.add_argument("--yes", action="store_true", help="write the landed files and the dev pipeline files")
    ap.add_argument("--update", action="store_true", help="then run one dev update ($) and cache baseline profiles")
    a = ap.parse_args()
    try:
        c, seed = contract_and_seed(a.dataset)
    except (SeedError, KeyError, ValueError) as e:
        raise SystemExit(str(e))
    from mcp_server.databricks_client import client
    db = client()
    parts = plan(db, c, seed)
    print(f"{c.dataset_id}: {len(parts)} file(s), {sum(n for _, n in parts):,} rows from {seed['table']} "
          f"split by {seed['split_by']} -> {c.landing}/")
    print(f"dev pipeline files: {config.DEV_ROOT}/bronze/{c.bronze}.sql, {c.silver_path}")
    if not a.yes:
        print("dry run: add --yes to write them")
        return
    out: dict = {"landed": land(db, c, seed, parts), "pipeline_files": write_pipeline_files(c)}
    if a.update:
        from agent import faults
        with faults._dev_lock():
            update_id, why = faults._start_update(db)
        if why:
            raise SystemExit(f"dev update not started: {why}")
        out["update_id"] = update_id
        out["state"] = db.wait_update(config.DEV_PIPELINE_ID, update_id, timeout_s=2400)
        if out["state"] == "COMPLETED":
            out["profiles"] = faults.profile_baseline(c)
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
