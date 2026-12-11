"""Ops checks (agent/checker/ops_checks.py) on DuckDB stand-ins for the dev bronze/silver tables, plus the dev slow
tier with fakes. Healthy data passes everything; each injected symptom is measured in bronze and must be fixed in
silver."""
import json
from types import SimpleNamespace

import duckdb
import pytest

import config
from agent.checker import ops_checks as oc
from agent.checker import slow
from agent.faults import BASELINE_SILVER
from agent.ops import Diagnosis
from mcp_server.tools import pipelines as pt
from tests.conftest import DuckRunner

HEALTHY = "yellow_tripdata_2024-01.parquet"
FAULT = "fault_ab12cd34.parquet"
BRONZE_COLS = [("VendorID", "INT"), ("tpep_pickup_datetime", "TIMESTAMP"), ("tpep_dropoff_datetime", "TIMESTAMP"),
               ("PULocationID", "INT"), ("DOLocationID", "INT"), ("trip_distance", "DOUBLE"),
               ("fare_amount", "DOUBLE"), ("tip_amount", "DOUBLE"), ("total_amount", "DOUBLE"),
               ("source_file", "STRING"), ("_rescued_data", "STRING")]


def trip(i, pu="auto", fare=None, tip=1.0, f=HEALTHY, rescued=None, shift=0):
    pu = (1 + i % 5) if pu == "auto" else pu
    return (1, f"2024-01-01 08:{i % 60:02d}:{shift:02d}", f"2024-01-01 09:{i % 60:02d}:{shift:02d}", pu, 2,
            1.5 + i, 10.0 + i if fare is None else fare, tip, 20.0 + i, f, rescued)


def build(bronze_rows, silver_rows=None, extra_bronze_cols=(), silver_types=None) -> DuckRunner:
    con = duckdb.connect()
    con.execute("CREATE TABLE raw__taxi_zones (location_id INTEGER, borough VARCHAR, zone VARCHAR)")
    con.executemany("INSERT INTO raw__taxi_zones VALUES (?, ?, ?)", [(i, "Manhattan", f"z{i}") for i in range(1, 266)])
    con.execute("""CREATE TABLE sandbox__yellow_trips (VendorID INTEGER, tpep_pickup_datetime TIMESTAMP,
        tpep_dropoff_datetime TIMESTAMP, PULocationID INTEGER, DOLocationID INTEGER, trip_distance DOUBLE,
        fare_amount DOUBLE, tip_amount DOUBLE, total_amount DOUBLE, source_file VARCHAR, _rescued_data VARCHAR)""")
    con.executemany("INSERT INTO sandbox__yellow_trips VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", bronze_rows)
    # silver = bronze renamed (what the baseline silver file does, minus the zone join), or explicit rows
    con.execute("""CREATE TABLE sandbox__trips AS SELECT VendorID AS vendor_id, tpep_pickup_datetime AS pickup_ts,
        tpep_dropoff_datetime AS dropoff_ts, PULocationID AS pickup_location_id, DOLocationID AS dropoff_location_id,
        trip_distance, fare_amount, tip_amount, total_amount, source_file FROM sandbox__yellow_trips WHERE false""")
    con.executemany("INSERT INTO sandbox__trips VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [r[:10] for r in (bronze_rows if silver_rows is None else silver_rows)])
    con.execute("CREATE TABLE information_schema__columns (table_schema VARCHAR, table_name VARCHAR, "
                "column_name VARCHAR, data_type VARCHAR)")
    cols = [("sandbox", "yellow_trips", c, t) for c, t in BRONZE_COLS + list(extra_bronze_cols)]
    cols += [("sandbox", "trips", c, t) for c, t in (silver_types or oc.SILVER_TYPES).items()]
    con.executemany("INSERT INTO information_schema__columns VALUES (?, ?, ?, ?)", [(*c[:3], c[3] or "DOUBLE")
                                                                                   for c in cols])
    return DuckRunner(con)


HEALTHY_ROWS = [trip(i) for i in range(40)]


def diag(category, column=None, fix=None) -> Diagnosis:
    return Diagnosis(category=category, affected_column=column, evidence="numbers", root_cause="cause",
                     fix_summary="fix", fix=fix)


def names(checks):
    return {c.name: c.passed for c in checks}


# --------------------------------------------------------------------------------------------- healthy
def test_healthy_dev_data_has_no_symptoms_and_passes_silver_checks():
    r = build(HEALTHY_ROWS)
    s = oc.measure_bronze(r)
    assert s.by_category() == {} and s.cross_file_duplicates == 0
    checks = oc.silver_checks(r)
    assert all(c.passed for c in checks), [(c.name, c.details) for c in checks if not c.passed]
    pre, _ = oc.precheck(r, diag("none"), [])
    assert all(c.passed for c in pre)
    pre, _ = oc.precheck(r, diag("null_spike", "PULocationID", BASELINE_SILVER.read_text()), [])
    assert names(pre)["ops_diagnosis_matches_evidence"] is False   # no spike measured: the claim is refused


# --------------------------------------------------------------------------------------------- symptoms in bronze
def test_null_spike_is_measured_per_file_and_must_name_the_pickup_column():
    r = build(HEALTHY_ROWS + [trip(i, pu=None if i % 3 == 0 else 7, f=FAULT, shift=17) for i in range(30)])
    cats = oc.measure_bronze(r).by_category()
    assert set(cats) == {"null_spike"} and FAULT in cats["null_spike"]
    fix = BASELINE_SILVER.read_text()
    ok, _ = oc.precheck(r, diag("null_spike", "pickup_location_id", fix), [])
    assert all(c.passed for c in ok), [(c.name, c.details) for c in ok if not c.passed]
    raw_name, _ = oc.precheck(r, diag("null_spike", "sandbox.yellow_trips.PULocationID", fix), [])
    assert names(raw_name)["ops_affected_column_matches"]
    wrong_col, _ = oc.precheck(r, diag("null_spike", "fare_amount", fix), [])
    assert names(wrong_col)["ops_affected_column_matches"] is False
    wrong_cat, _ = oc.precheck(r, diag("bad_join_key", "PULocationID", fix), [])
    assert names(wrong_cat)["ops_diagnosis_matches_evidence"] is False
    none, _ = oc.precheck(r, diag("none"), [])
    assert names(none)["ops_diagnosis_matches_evidence"] is False
    no_fix, _ = oc.precheck(r, diag("null_spike", "PULocationID"), [])
    assert names(no_fix)["ops_fix_present"] is False


def test_null_spike_evidence_says_whether_the_values_can_be_recovered():
    """First live ops run: the critic kept demanding recovery from _rescued_data that was impossible."""
    lost = build(HEALTHY_ROWS + [trip(i, pu=None if i % 3 == 0 else 7, f=FAULT, shift=17) for i in range(30)])
    text = oc.measure_bronze(lost).by_category()["null_spike"]
    assert "0 of 10 NULL rows carry _rescued_data" in text and "no recovery is possible" in text
    blob = json.dumps({"PULocationID": "7"})
    kept = build(HEALTHY_ROWS + [trip(i, pu=None if i % 3 == 0 else 7, f=FAULT, shift=17,
                                      rescued=blob if i % 3 == 0 else None) for i in range(30)])
    text = oc.measure_bronze(kept).by_category()["null_spike"]
    assert "10 of 10 NULL rows carry _rescued_data" in text and "no recovery" not in text


def test_bad_join_key_type_change_schema_drift_and_duplicates_are_told_apart():
    bad = build(HEALTHY_ROWS + [trip(i, pu=300 + i if i % 4 == 0 else 3, f=FAULT, shift=17) for i in range(40)])
    assert set(oc.measure_bronze(bad).by_category()) == {"bad_join_key"}

    resc = json.dumps({"fare_amount": "12.5", "_file_path": FAULT})
    tc = build(HEALTHY_ROWS + [trip(i, fare=None, f=FAULT, rescued=resc, shift=17) for i in range(20)])
    tc.con.execute("UPDATE sandbox__yellow_trips SET fare_amount = NULL WHERE source_file = ?", [FAULT])
    s = oc.measure_bronze(tc)
    assert set(s.by_category()) == {"type_change"} and s.rescued_columns == ["fare_amount"]
    pre, _ = oc.precheck(tc, diag("type_change", "fare_amount", BASELINE_SILVER.read_text()), [], s)
    assert names(pre)["ops_affected_column_matches"] and names(pre)["ops_diagnosis_matches_evidence"]

    drift = build(HEALTHY_ROWS + [trip(i, tip=None, f=FAULT, shift=17) for i in range(20)],
                  extra_bronze_cols=[("tip_amt", "DOUBLE"), ("cbd_congestion_fee", "DOUBLE")])
    s = oc.measure_bronze(drift)
    assert set(s.by_category()) == {"schema_drift"}
    assert {"tip_amt", "cbd_congestion_fee", "tip_amount"} <= s.columns_for("schema_drift")

    dup = build(HEALTHY_ROWS + [(*trip(i)[:9], FAULT, None) for i in range(20)])
    s = oc.measure_bronze(dup)
    assert set(s.by_category()) == {"duplicate_file"} and s.cross_file_duplicates == 20
    pre, _ = oc.precheck(dup, diag("duplicate_file", None, BASELINE_SILVER.read_text()), [], s)
    assert "ops_affected_column_matches" not in names(pre) and all(c.passed for c in pre)


# --------------------------------------------------------------------------------------------- silver checks
def test_silver_checks_fail_while_the_symptom_is_still_in_silver():
    rows = HEALTHY_ROWS + [trip(i, pu=None, f=FAULT, shift=17) for i in range(20)]
    assert names(oc.silver_checks(build(rows)))["ops_pickup_location_nulls"] is False
    unknown = HEALTHY_ROWS + [trip(i, pu=350, f=FAULT, shift=17) for i in range(5)]
    assert names(oc.silver_checks(build(unknown)))["ops_zone_ids_known"] is False
    dups = HEALTHY_ROWS + [(*trip(i)[:9], FAULT, None) for i in range(5)]
    assert names(oc.silver_checks(build(dups)))["ops_no_cross_file_duplicates"] is False
    nulls = HEALTHY_ROWS + [trip(i, tip=None, f=FAULT, shift=17) for i in range(5)]
    assert names(oc.silver_checks(build(nulls)))["ops_values_not_null"] is False


def test_fix_that_quarantines_the_bad_file_passes_but_dropping_everything_does_not():
    rows = HEALTHY_ROWS + [trip(i, pu=None if i % 2 == 0 else 4, f=FAULT, shift=17) for i in range(8)]
    silver = [r for r in rows if r[3] is not None]   # the patched silver dropped the NULL-key rows
    checks = oc.silver_checks(build(rows, silver))
    assert all(c.passed for c in checks), [(c.name, c.details) for c in checks if not c.passed]
    assert names(oc.silver_checks(build(rows, silver[:5])))["ops_rows_retained"] is False


def test_silver_column_types_are_checked():
    types = dict(oc.SILVER_TYPES, fare_amount="STRING")
    types.pop("tip_amount")
    c = oc.silver_checks(build(HEALTHY_ROWS, silver_types=types))
    assert names(c) == {"ops_silver_columns_typed": False} and "tip_amount" in c[0].details


# --------------------------------------------------------------------------------------------- precheck rules
def test_ground_truth_reads_are_detected():
    calls = [{"kind": "tool_call", "payload": {"tool": "run_sql_readonly",
                                               "args": "{'sql': 'SELECT * FROM databrickslearning.agent_ops.injected_faults'}"}},
             {"kind": "tool_call", "payload": {"tool": "profile_table", "args": "{'full_name': 'x.sandbox.trips'}"}}]
    assert len(oc.ground_truth_reads(calls)) == 1
    pre, _ = oc.precheck(build(HEALTHY_ROWS), diag("none"), calls)
    assert names(pre)["ops_no_ground_truth_access"] is False


def test_patch_rules():
    base = BASELINE_SILVER.read_text()
    assert oc.patch_problems(base) == []
    assert oc.patch_problems(base.replace("${silver}.trips", "${silver}.trips_v2"))
    assert oc.patch_problems(base.replace("${bronze}.yellow_trips t", f"{config.CATALOG}.bronze.yellow_trips t"))
    assert "guard" in oc.patch_problems(base + "\nDROP TABLE x;")[0]
    assert oc.patch_problems("x" * (oc.MAX_PATCH_CHARS + 1))
    recovered = base.replace("CAST(t.tip_amount AS DOUBLE)", "CAST(coalesce(t.tip_amount, t.tip_amt) AS DOUBLE)")
    assert oc.patch_problems(recovered) == []


def test_norm_column():
    assert oc.norm_column("pickup_location_id") == "pulocationid"
    assert oc.norm_column("`sandbox`.`trips`.`fare_amount`") == "fare_amount"
    assert oc.norm_column("x; DROP TABLE y") is None and oc.norm_column(None) is None


def test_diagnosis_normalizes_category_and_blank_fields():
    d = Diagnosis(category="Null Spike", affected_column="", fix="null")
    assert d.category == "null_spike" and d.affected_column is None and d.fix is None
    with pytest.raises(Exception):
        Diagnosis(category="disk_full")


# --------------------------------------------------------------------------------------------- dev slow tier
@pytest.fixture
def dev(monkeypatch):
    state = SimpleNamespace(files={}, validate_ok=True, update_ok=True, silver_ok=True, runs=[])
    fake = SimpleNamespace(write_file=lambda p, t: state.files.__setitem__(p, t))
    monkeypatch.setattr(pt, "client", lambda identity="agent": fake)
    monkeypatch.setattr(slow, "wait_idle", lambda pid, timeout_s=0, poll_s=0: None)
    monkeypatch.setattr(slow, "_remove_stale", lambda keep: None)

    def run(validate_only, full_refresh=False, timeout_s=0):
        state.runs.append("validate" if validate_only else "update")
        ok = state.validate_ok if validate_only else state.update_ok
        summary = pt.EventLogSummary(which="dev", update_id="u", errors=[] if ok else ["boom"])
        return pt.RunResult(ok=ok, update_id="u", state="COMPLETED" if ok else "FAILED",
                            validate_only=validate_only, summary=summary)
    monkeypatch.setattr(pt, "_run", run)
    monkeypatch.setattr(oc, "silver_checks", lambda runner, contract=None: [oc.CheckResult(
        name="ops_pickup_location_nulls", tier="ops", passed=state.silver_ok)])
    import mcp_server.databricks_client as dbc
    monkeypatch.setattr(dbc, "client", lambda identity="agent": None)
    return state


PATH = f"{config.DEV_ROOT}/silver/trips.sql"
PATCH = BASELINE_SILVER.read_text().replace("CAST(t.tip_amount AS DOUBLE)",
                                            "CAST(coalesce(t.tip_amount, t.tip_amt) AS DOUBLE)")


def test_passing_patch_stays_in_dev(dev):
    out = oc.run_in_dev(PATCH, prior="PRIOR")
    assert all(c.passed for c in out) and dev.files[PATH] == PATCH and dev.runs == ["validate", "update"]
    assert not slow._DEV_LOCK.locked()


@pytest.mark.parametrize("failing", ["validate_ok", "update_ok", "silver_ok"])
def test_failing_patch_is_rolled_back_to_the_previous_file(dev, failing):
    prior = BASELINE_SILVER.read_text()
    setattr(dev, failing, False)
    out = oc.run_in_dev(PATCH, prior=prior)
    assert not all(c.passed for c in out) and dev.files[PATH] == prior
    assert names(out)["dev_silver_restored"] and not slow._DEV_LOCK.locked()


def test_blocked_patch_is_never_written(dev):
    out = oc.run_in_dev("DROP TABLE x", prior="PRIOR")
    assert names(out) == {"pipeline_file_guarded": False} and dev.files == {} and dev.runs == []


def test_no_patch_only_updates_and_measures(dev):
    out = oc.run_in_dev(None)
    assert dev.runs == ["update"] and dev.files == {} and all(c.passed for c in out)
