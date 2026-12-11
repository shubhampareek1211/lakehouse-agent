"""Contract-driven ops on a second dataset (samples.bakehouse, config/datasets/bakehouse.yaml): every fault
generator, the bronze measurements, precheck and the silver checks run on a small sales table in DuckDB, with no
taxi constant involved. Plus the seed script (scripts/seed_dataset.py) offline."""
import io
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from agent import faults
from agent.checker import ops_checks as oc
from agent.ops import Diagnosis
from agent.ops_contract import for_dataset, render_bronze, render_silver
from mcp_server.tools import pipelines as pt
from tests.conftest import DuckRunner

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import seed_dataset as sd  # noqa: E402

C = for_dataset("bakehouse")
HEALTHY = "part_2024-05-01.parquet"
FAULT = "fault_0badc0de.parquet"
COLS = list(C.raw_columns)          # transactionID, customerID, franchiseID, dateTime, product, ...
T0 = datetime(2024, 5, 1, 9, 0, tzinfo=timezone.utc)


def sales(n: int = 60) -> pa.Table:
    """A healthy landed file: n sales over 5 shops (ids 3000001..3000005), as seed_dataset.py writes it."""
    rows = [{"transactionID": 1_000_000 + i, "customerID": 2_000_000 + i % 7, "franchiseID": 3_000_001 + i % 5,
             "dateTime": T0 + timedelta(minutes=i), "product": ["Golden Gate Ginger", "Tokyo Tidbits"][i % 2],
             "quantity": 1 + i % 4, "unitPrice": 3, "totalPrice": 3 * (1 + i % 4),
             "paymentMethod": ["visa", "amex"][i % 2]} for i in range(n)]
    return sd.to_table(C, COLS, [[r[c] if not isinstance(r[c], datetime) else r[c].strftime("%Y-%m-%dT%H:%M:%S")
                                  for c in COLS] for r in rows])


def land(con, table: pa.Table, file: str, known: dict) -> None:
    """What Auto Loader does with a landed file (read_files, addNewColumns, rescuedDataColumn): columns that don't
    exist yet are added; a value that doesn't fit the column's type becomes NULL and goes to _rescued_data."""
    for name in table.column_names:
        if name.lower() not in known:
            con.execute(f'ALTER TABLE sandbox__bakehouse_sales_bronze ADD COLUMN "{name}" DOUBLE')
            known[name.lower()] = "DOUBLE"
    for r in table.to_pylist():
        row, rescued = {}, {}
        for k, v in r.items():
            want = known[k.lower()]
            if want == "BIGINT" and isinstance(v, str):
                rescued[k] = v
                v = None
            row[k] = v
        row.update(source_file=file, _rescued_data=json.dumps({**rescued, "_file_path": file}) if rescued else None)
        names = ", ".join(f'"{k}"' for k in row)
        con.execute(f"INSERT INTO sandbox__bakehouse_sales_bronze ({names}) VALUES ({', '.join('?' * len(row))})",
                    list(row.values()))


def lake(*files: tuple[pa.Table, str], silver_where: str = "true") -> DuckRunner:
    con = duckdb.connect()
    con.execute("CREATE TABLE bakehouse__sales_franchises (franchiseID BIGINT, name VARCHAR)")
    con.executemany("INSERT INTO bakehouse__sales_franchises VALUES (?, ?)",
                    [(3_000_001 + i, f"shop {i}") for i in range(5)])
    known = {c.lower(): C.silver_types[c.lower()] for c in COLS}
    ddl = ", ".join(f'"{c}" {"VARCHAR" if t == "STRING" else t}' for c, t in ((c, known[c.lower()]) for c in COLS))
    con.execute(f"CREATE TABLE sandbox__bakehouse_sales_bronze ({ddl}, source_file VARCHAR, _rescued_data VARCHAR)")
    for table, file in files:
        land(con, table, file, known)
    # silver = the baseline silver file (typed copy of the contract's columns), optionally with a fix's filter
    con.execute(f"CREATE TABLE sandbox__bakehouse_sales AS SELECT {', '.join(COLS)}, source_file "
                f"FROM sandbox__bakehouse_sales_bronze WHERE {silver_where}")
    con.execute("CREATE TABLE information_schema__columns (table_schema VARCHAR, table_name VARCHAR, "
                "column_name VARCHAR, data_type VARCHAR)")
    for table in ("bakehouse_sales_bronze", "bakehouse_sales"):
        for name, typ in con.execute(f"SELECT column_name, data_type FROM information_schema.columns "
                                     f"WHERE table_name = 'sandbox__{table}'").fetchall():
            con.execute("INSERT INTO information_schema__columns VALUES ('sandbox', ?, ?, ?)",
                        [table, name, {"VARCHAR": "STRING"}.get(typ, typ)])
    return DuckRunner(con)


def diag(category, column=None, fix=None) -> Diagnosis:
    return Diagnosis(category=category, affected_column=column, evidence="numbers", root_cause="cause",
                     fix_summary="fix", fix=fix)


def names(checks):
    return {c.name: c.passed for c in checks}


def planted(fault: str, seed: int = 3) -> DuckRunner:
    damaged, _ = faults.make_fault(sales(), fault, seed, C)
    return lake((sales(), HEALTHY), (damaged, FAULT))


# --------------------------------------------------------------------------------------------- the contract
def test_the_bakehouse_contract_comes_from_its_config():
    assert (C.bronze, C.silver, C.spike, C.lookup_table, C.lookup_key) == (
        "bakehouse_sales_bronze", "bakehouse_sales", ("franchiseID", "franchiseid"),
        "samples.bakehouse.sales_franchises", "franchiseID")
    assert C.drift_rename == ("totalPrice", "totalPrice_v2") and C.type_change == "totalPrice"
    assert (C.null_check, C.ref_check) == ("ops_required_nulls", "ops_refs_known")
    assert "cardnumber" not in C.silver_types and C.landing.endswith("/sandbox/raw_dev/bakehouse/sales")
    assert C.patch_needs() == ["${bronze}.bakehouse_sales_bronze"]
    assert oc.patch_problems(render_silver(C), C) == []                  # the baseline passes its own rules
    assert "read_files(\n  '" + C.landing + "/'" in render_bronze(C)


# --------------------------------------------------------------------------------------------- faults
def test_fault_generators_take_their_columns_from_the_contract():
    t = sales()
    ns, truth = faults.make_fault(t, "null_spike", 1, C)
    assert truth["column"] == "franchiseID" and 0.1 < ns["franchiseID"].null_count / t.num_rows < 0.5
    bad, truth = faults.make_fault(t, "bad_join_key", 1, C)
    assert any(v >= C.bad_key_base for v in bad["franchiseID"].to_pylist()) and "sales_franchises" in truth["details"]
    drift, _ = faults.make_fault(t, "schema_drift", 1, C)
    assert "totalPrice" not in drift.column_names and {"totalPrice_v2", "promo_discount"} <= set(drift.column_names)
    tc, _ = faults.make_fault(t, "type_change", 1, C)
    assert tc.schema.field("totalPrice").type == pa.string()
    assert tc["dateTime"][0].as_py() == T0 + timedelta(seconds=faults.JITTER_S)   # new sales, not copies
    assert C.fresh_ids == ("transactionID",)                                      # ...with new ids too (12/10)
    assert set(tc["transactionID"].to_pylist()).isdisjoint(t["transactionID"].to_pylist())
    assert tc["transactionID"][0].as_py() == t["transactionID"][0].as_py() + faults.FRESH_ID_OFFSET
    dup, _ = faults.make_fault(t, "duplicate_file", 1, C)
    assert dup.equals(t)                                                          # the one fault that copies


# --------------------------------------------------------------------------------------------- bronze symptoms
def test_healthy_sales_have_no_symptoms_and_pass_the_silver_checks():
    r = lake((sales(), HEALTHY))
    s = oc.measure_bronze(r, C)
    assert s.by_category() == {} and s.cross_file_duplicates == 0
    checks = oc.silver_checks(r, C)
    assert all(c.passed for c in checks), [(c.name, c.details) for c in checks if not c.passed]
    assert {"ops_required_nulls", "ops_refs_known", "ops_no_cross_file_duplicates", "ops_values_not_null",
            "ops_rows_retained", "ops_silver_columns_typed"} == set(names(checks))
    pre, _ = oc.precheck(r, diag("none"), [], contract=C)
    assert all(c.passed for c in pre)


@pytest.mark.parametrize("fault,column", [("null_spike", "franchiseID"), ("bad_join_key", "franchiseID"),
                                          ("schema_drift", "totalPrice"), ("type_change", "totalPrice"),
                                          ("duplicate_file", None)])
def test_each_planted_fault_is_measured_as_itself(fault, column):
    r = planted(fault)
    s = oc.measure_bronze(r, C)
    assert set(s.by_category()) == {fault}, s.by_category()
    pre, _ = oc.precheck(r, diag(fault, column, render_silver(C)), [], s, contract=C)
    assert all(c.passed for c in pre), [(c.name, c.details) for c in pre if not c.passed]
    if column:
        wrong, _ = oc.precheck(r, diag(fault, "quantity", render_silver(C)), [], s, contract=C)
        assert names(wrong)["ops_affected_column_matches"] is False
    other = "null_spike" if fault != "null_spike" else "bad_join_key"
    claim, _ = oc.precheck(r, diag(other, "franchiseID", render_silver(C)), [], s, contract=C)
    assert names(claim)["ops_diagnosis_matches_evidence"] is False


def test_evidence_names_the_contracts_columns_and_lookup():
    text = oc.measure_bronze(planted("bad_join_key"), C).by_category()["bad_join_key"]
    assert text.startswith("franchiseID without a sales_franchises match per file") and FAULT in text
    text = oc.measure_bronze(planted("duplicate_file"), C).by_category()["duplicate_file"]
    assert text == "60 sales appear under more than one source_file"


# --------------------------------------------------------------------------------------------- silver checks
def test_silver_checks_fail_until_the_fix_quarantines_the_bad_rows():
    damaged, _ = faults.make_fault(sales(), "null_spike", 3, C)
    broken = names(oc.silver_checks(lake((sales(), HEALTHY), (damaged, FAULT)), C))
    assert broken["ops_required_nulls"] is False and broken["ops_rows_retained"] is True
    fixed = names(oc.silver_checks(lake((sales(), HEALTHY), (damaged, FAULT), silver_where="franchiseID IS NOT NULL"),
                                   C))
    assert all(fixed.values()), fixed
    bad, _ = faults.make_fault(sales(), "bad_join_key", 3, C)
    assert names(oc.silver_checks(lake((sales(), HEALTHY), (bad, FAULT)), C))["ops_refs_known"] is False


def test_warehouse_type_names_match_the_contract():
    """information_schema says LONG for BIGINT: the healthy live bakehouse silver failed ops_silver_columns_typed."""
    assert [oc._norm_type(t) for t in ("LONG", "long", "SHORT", "BYTE", "DECIMAL(10,2)", "TIMESTAMP_NTZ", "INT")] == [
        "BIGINT", "BIGINT", "SMALLINT", "TINYINT", "DECIMAL", "TIMESTAMP", "INT"]
    r = lake((sales(), HEALTHY))
    r.con.execute("UPDATE information_schema__columns SET data_type = 'LONG' WHERE data_type = 'BIGINT'")
    assert names(oc.silver_checks(r, C))["ops_silver_columns_typed"]


def test_a_patch_must_keep_the_contracts_silver_name_and_bronze_read():
    ok = render_silver(C).replace("FROM ${bronze}.bakehouse_sales_bronze t;",
                                  "FROM ${bronze}.bakehouse_sales_bronze t WHERE t.franchiseID IS NOT NULL;")
    assert oc.patch_problems(ok, C) == []
    renamed = ok.replace("${silver}.bakehouse_sales (", "${silver}.bakehouse_sales_fixed (")
    assert any("must define MATERIALIZED VIEW ${silver}.bakehouse_sales" in p for p in oc.patch_problems(renamed, C))
    elsewhere = ok.replace("${bronze}.bakehouse_sales_bronze", "${bronze}.yellow_trips")
    assert any("must still read ${bronze}.bakehouse_sales_bronze" in p for p in oc.patch_problems(elsewhere, C))


# --------------------------------------------------------------------------------------------- seed script
def test_seed_rows_are_typed_as_the_contract_declares_and_never_include_unlisted_columns():
    t = sd.to_table(C, ["transactionID", "customerID", "franchiseID", "dateTime", "product", "quantity", "unitPrice",
                        "totalPrice", "paymentMethod", "cardNumber"],
                    [["1", "2", "3000001", "2024-05-01T10:23:45.000000", "Tokyo Tidbits", "2", "3", "6", "amex",
                      "4111"]])
    assert t.column_names == COLS and "cardNumber" not in t.column_names
    assert t.schema.field("franchiseID").type == pa.int64()
    assert t["dateTime"][0].as_py() == datetime(2024, 5, 1, 10, 23, 45, tzinfo=timezone.utc)
    assert "date_format(dateTime" in sd._select_list(C) and "cardNumber" not in sd._select_list(C)
    with pytest.raises(sd.SeedError, match="no column"):
        sd.to_table(C, ["transactionID"], [["1"]])
    assert sd.part_name("2024-05-01") == "part_2024-05-01.parquet"
    assert sd.part_name("a/../b") == "part_a_b.parquet"


def test_seed_needs_a_declarative_contract_with_a_governed_seed_table():
    c, seed = sd.contract_and_seed("bakehouse")
    assert c.dataset_id == "bakehouse" and seed == {"table": "samples.bakehouse.sales_transactions",
                                                   "split_by": "date(dateTime)"}
    with pytest.raises(sd.SeedError, match="ingest_tlc"):
        sd.contract_and_seed("nyc_taxi")


class FakeVolume:
    def __init__(self, existing=()):
        self.files = {f"{C.landing}/{n}": b"" for n in existing}
        self.dirs = []

    def list_directory_contents(self, path):
        return [SimpleNamespace(path=p, name=p.rsplit("/", 1)[-1], is_directory=False) for p in self.files]

    def create_directory(self, path):
        self.dirs.append(path)

    def upload(self, path, data, overwrite=False):
        assert not overwrite and path not in self.files
        self.files[path] = data.read()


def test_land_writes_one_parquet_file_per_split_and_keeps_existing_ones():
    queries = []

    def sql(statement, params=None, max_rows=50):
        queries.append((statement, params))
        return SimpleNamespace(columns=COLS, rows=[[str(v) if v is not None else None for v in r.values()]
                                                   for r in sales(3).to_pylist()])
    vol = FakeVolume(existing=["part_2024-05-01.parquet"])
    db = SimpleNamespace(sql=sql, w=SimpleNamespace(files=vol))
    c, seed = sd.contract_and_seed("bakehouse")
    written = sd.land(db, c, seed, [("2024-05-01", 3), ("2024-05-02", 3)])
    assert written == ["part_2024-05-02.parquet"] and vol.dirs == [C.landing]
    assert len(queries) == 1 and queries[0][1] == {"part": "2024-05-02"}
    assert "FROM samples.bakehouse.sales_transactions WHERE CAST(date(dateTime) AS STRING) = :part" in queries[0][0]
    t = pq.read_table(io.BytesIO(vol.files[f"{C.landing}/part_2024-05-02.parquet"]))
    assert t.column_names == COLS and t.num_rows == 3


def test_pipeline_files_go_through_the_pipeline_guard(monkeypatch):
    written = []
    monkeypatch.setattr(pt, "client", lambda *a: SimpleNamespace(write_file=lambda p, s: written.append(p)))
    out = sd.write_pipeline_files(C)
    assert set(out) == {"bronze", "silver"} and len(written) == 2
    assert written[0].endswith("/dev/bronze/bakehouse_sales_bronze.sql") and written[1] == C.silver_path
