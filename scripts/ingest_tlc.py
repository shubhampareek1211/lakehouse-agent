"""Download NYC TLC yellow-taxi Parquet (2024-01..06) + the zone lookup and land them in UC volumes (step 0.7).

  uv run scripts/ingest_tlc.py --download-dir <empty dir outside the repo>

- prod input:  /Volumes/<catalog>/raw/tlc/yellow/*.parquet, /Volumes/<catalog>/raw/tlc/zones/taxi_zone_lookup.csv
- dev input:   /Volumes/<catalog>/sandbox/raw_dev/yellow/ (2024-01 only) + zones
Then prints a per-file schema comparison (column names, case, types) from the Parquet footers.
Runs as the admin profile (agent-sp may only read raw.tlc). Already-uploaded files are skipped.
"""
import argparse
from pathlib import Path

import httpx
import pyarrow.parquet as pq

from admin import admin_client, config

BASE = "https://d37ci6vzurychx.cloudfront.net"
MONTHS = [f"2024-{m:02d}" for m in range(1, 7)]
DEV_MONTH = "2024-01"
ZONES = "taxi_zone_lookup.csv"


def download(url: str, dest: Path) -> Path:
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    with httpx.stream("GET", url, timeout=300, follow_redirects=True) as r:
        r.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in r.iter_bytes(1 << 20):
                f.write(chunk)
    print(f"  downloaded {dest.name} ({dest.stat().st_size / 1e6:.1f} MB)")
    return dest


def upload(w, local: Path, volume_path: str) -> None:
    try:
        w.files.get_metadata(volume_path)
        print(f"  exists     {volume_path}")
        return
    except Exception:
        pass
    with open(local, "rb") as f:
        w.files.upload(volume_path, f, overwrite=False)
    print(f"  uploaded   {volume_path}")


def schema_report(files: list[Path]) -> None:
    schemas = {p.name: {f.name: str(f.type) for f in pq.read_schema(p)} for p in files}
    all_cols = sorted({c for s in schemas.values() for c in s}, key=str.lower)
    print("\nSchema comparison (column: type per file; '-' = missing)")
    drift = False
    for col in all_cols:
        types = [schemas[n].get(col, "-") for n in schemas]
        flag = "" if len(set(types)) == 1 else "   <-- differs"
        drift |= bool(flag)
        print(f"  {col:<24} {' | '.join(types)}{flag}")
    rows = {p.name: pq.read_metadata(p).num_rows for p in files}
    print("\nRows per file:", ", ".join(f"{n.split('_')[-1].removesuffix('.parquet')}={r:,}" for n, r in rows.items()))
    print(f"Total rows: {sum(rows.values()):,}. Schema drift across files: {'YES' if drift else 'none'}")


def main(download_dir: Path) -> None:
    download_dir.mkdir(parents=True, exist_ok=True)
    w = admin_client()
    raw = f"/Volumes/{config.CATALOG}/raw/tlc"
    dev = f"/Volumes/{config.CATALOG}/sandbox/raw_dev"
    print("Downloading")
    files = [download(f"{BASE}/trip-data/yellow_tripdata_{m}.parquet",
                      download_dir / f"yellow_tripdata_{m}.parquet") for m in MONTHS]
    zones = download(f"{BASE}/misc/{ZONES}", download_dir / ZONES)
    print("Uploading")
    for p in files:
        upload(w, p, f"{raw}/yellow/{p.name}")
    upload(w, zones, f"{raw}/zones/{ZONES}")
    upload(w, download_dir / f"yellow_tripdata_{DEV_MONTH}.parquet", f"{dev}/yellow/yellow_tripdata_{DEV_MONTH}.parquet")
    upload(w, zones, f"{dev}/zones/{ZONES}")
    schema_report(files)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--download-dir", type=Path, required=True)
    main(ap.parse_args().download_dir)
