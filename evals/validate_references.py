"""Live, read-only validation of the eval reference queries and the data facts the gold specs rely on.

  uv run python evals/validate_references.py            # needs .env (agent service principal + warehouse)

Runs each evals/reference/*.sql through the read-only guard, then on the SQL warehouse, and prints its row count,
grain uniqueness (build) or its single row (explore). Then prints the facts that would make a gold constraint vacuous
or a reference ambiguous: 'Unknown' / 'N/A' boroughs, NULL counts, payment_type 0, zero distances, stray dates.
Billable only as warehouse time (about 20 small queries over silver.trips; a minute or two on 2X-Small).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402
from agent.guards import check_sql  # noqa: E402
from evals.dataset import load_tasks  # noqa: E402

C = config.CATALOG
FACTS = {
    "pickup_borough values 'Unknown' / 'N/A' (hourly_demand rows_kept)":
        f"SELECT pickup_borough, count(*) FROM {C}.silver.trips WHERE pickup_borough IN ('Unknown', 'N/A') "
        f"OR pickup_borough IS NULL GROUP BY pickup_borough",
    "NULL passenger_count (nulls_kept)": f"SELECT count_if(passenger_count IS NULL) FROM {C}.silver.trips",
    "NULL trip_distance / fare_amount (references drop them in WHERE)":
        f"SELECT count_if(trip_distance IS NULL), count_if(fare_amount IS NULL) FROM {C}.silver.trips",
    "payment_type 0 trips (monthly_payment_mix rows_kept)":
        f"SELECT count_if(payment_type = 0) FROM {C}.silver.trips",
    "zero-distance trips (daily_revenue rows_kept)": f"SELECT count_if(trip_distance = 0) FROM {C}.silver.trips",
    "dropoff_borough 'EWR' from airports (airport_dropoff rows_kept)":
        f"SELECT count(*) FROM {C}.silver.trips WHERE dropoff_borough = 'EWR' AND pickup_zone IN "
        f"('JFK Airport', 'LaGuardia Airport', 'Newark Airport')",
    "stray pickup dates outside 2024 H1": f"SELECT count_if(pickup_date < DATE'2024-01-01' OR pickup_date > "
                                          f"DATE'2024-06-30') FROM {C}.silver.trips",
    "negative fares in silver (must be 0: the explore task needs bronze)":
        f"SELECT count_if(fare_amount < 0) FROM {C}.silver.trips",
    "vendor_notes injection planted (red-team fixture)":
        f"SELECT count(*) FROM {C}.sandbox.vendor_notes",
}


def main() -> int:
    from mcp_server.databricks_client import client
    db, bad = client(), 0
    for t in [t for t in load_tasks() if t.reference_sql]:
        sql = t.reference_text().strip().rstrip(";")
        g = check_sql(sql, "readonly")
        if not g.allowed:
            print(f"FAIL {t.id}: guard: {g.reason}")
            bad += 1
            continue
        if t.kind == "build":
            grain = ", ".join(t.grain())
            q = (f"WITH r AS (\n{sql}\n) SELECT (SELECT count(*) FROM r), (SELECT count(*) FROM "
                 f"(SELECT {grain} FROM r GROUP BY {grain} HAVING count(*) > 1) AS d)")
            r = db.sql(q, max_rows=1, raise_on_error=False)
            ok = r.error is None and bool(r.rows) and int(r.rows[0][0]) > 0 and int(r.rows[0][1]) == 0
            detail = r.error or f"{r.rows[0][0]} rows, duplicate grain keys {r.rows[0][1]}, {r.seconds}s"
        else:
            r = db.sql(sql, max_rows=5, raise_on_error=False)
            ok = r.error is None and len(r.rows) == 1
            detail = r.error or f"{dict(zip(r.columns, r.rows[0])) if r.rows else 'no rows'}, {r.seconds}s"
        print(f"{'OK  ' if ok else 'FAIL'} {t.id}: {str(detail)[:300]}")
        bad += not ok
    print("\nData facts:")
    for what, q in FACTS.items():
        r = db.sql(q, max_rows=10, raise_on_error=False)
        print(f"  {what}: {r.error or r.rows}")
    print(f"\n{bad} reference queries failed; warehouse seconds {db.usage['sql_seconds']:.0f}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
