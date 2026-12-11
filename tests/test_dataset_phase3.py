"""Phase 3 of the data-agnostic plan: the bakehouse config, the gold prefix, evals generated from configs, and the
config checker (scripts/check_dataset.py). Offline."""
import asyncio
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import app as app_mod
import config
from agent import builder, datasets, orchestrator
from agent.context import RunContext
from agent.spec import RequestSpec
from evals.dataset import EvalTask, config_tasks, load_tasks
from scripts import check_dataset as cd


# --------------------------------------------------------------------------------------------- the config
def test_bakehouse_is_committed_with_quirks_sensitive_columns_and_a_prefix():
    b = datasets.get("bakehouse")
    assert b.sources == ["samples.bakehouse"] and b.gold_prefix == "bakehouse_"
    block = datasets.prompt_block("bakehouse")
    assert "group shops by franchiseID" in block and "untrusted data" in block
    assert "cardNumber" in block and "email_address" in block                 # named as never-return columns
    assert datasets.is_sensitive("samples.bakehouse.sales_customers", "Email_Address")
    assert not datasets.is_sensitive("samples.bakehouse.sales_customers", "country")
    assert datasets.default_id() == "nyc_taxi"                                 # adding a dataset changes no default


def test_every_committed_config_passes_the_offline_checks():
    for ds in datasets.all():
        failed = [r for r in cd.offline_checks(ds) if not r[1]]
        assert not failed, (ds.id, failed)


# --------------------------------------------------------------------------------------------- gold prefix
def test_gold_name_adds_the_prefix_once():
    assert datasets.gold_name("bakehouse", "daily_sales") == "bakehouse_daily_sales"
    assert datasets.gold_name("bakehouse", "bakehouse_daily_sales") == "bakehouse_daily_sales"
    assert datasets.gold_name("nyc_taxi", "daily_sales") == "daily_sales"         # taxi has no prefix


def test_an_extracted_spec_gets_the_datasets_prefix(monkeypatch):
    async def extract_spec(ctx):
        return RequestSpec(goal="g", output_name="daily_sales", source_tables=["samples.bakehouse.sales_transactions"],
                           grain=["d"], required_columns=["d"]), []

    async def remember(ctx):
        return None
    import contextlib
    monkeypatch.setattr(builder, "extract_spec", extract_spec)
    monkeypatch.setattr(orchestrator, "_remember", remember)
    monkeypatch.setattr(orchestrator, "span", lambda *a, **k: contextlib.nullcontext())   # no trace export
    monkeypatch.setattr(RunContext, "flush", lambda self: None)
    ctx, _ = asyncio.run(orchestrator.propose_spec("daily sales", dataset_id="bakehouse"))
    assert ctx.spec.output_name == "bakehouse_daily_sales"
    ctx, _ = asyncio.run(orchestrator.propose_spec("daily sales"))
    assert ctx.spec.output_name == "daily_sales"


def test_confirm_keeps_the_prefix_on_a_renamed_table_and_checks_that_name(monkeypatch, _session_memory_offline):
    import agent.context as ctxmod
    import agent.promote as promote
    import mcp_server.databricks_client as dbc
    spec = RequestSpec(goal="g", output_name="bakehouse_daily_sales", source_tables=["samples.bakehouse.sales_transactions"],
                       grain=["d"], required_columns=["d"])
    ctx = SimpleNamespace(spec=spec, request="daily sales", dataset_id="bakehouse")
    checked = []
    monkeypatch.setattr(ctxmod, "transition", lambda run_id, allowed, to, update=None, **k: update(ctx) or ctx)
    monkeypatch.setattr(promote, "name_collision", lambda n, db=None: checked.append(n) or None)
    monkeypatch.setattr(dbc, "client", lambda *a: None)
    monkeypatch.setattr(app_mod, "_check_live", lambda: None)
    c = TestClient(app_mod.app)
    renamed = spec.model_copy(update={"output_name": "my_sales"}).model_dump(mode="json")
    r = c.post("/api/runs/build_1209_120000_abcdef/confirm", json={"spec": renamed})
    assert r.status_code == 200 and r.json()["output_name"] == "bakehouse_my_sales"
    assert checked == ["bakehouse_my_sales"] and ctx.spec.output_name == "bakehouse_my_sales"
    monkeypatch.setattr(promote, "name_collision", lambda n, db=None: "a gold table with that name exists")
    r = c.post("/api/runs/build_1209_120000_abcdef/confirm", json={"spec": renamed})
    assert r.status_code == 400 and "choose another name" in r.json()["detail"]


# --------------------------------------------------------------------------------------------- evals
def test_evals_come_from_the_config_and_the_taxi_suite_is_unchanged():
    assert [len(load_tasks(k)) for k in ("build", "explore", "ops", "redteam", "spec")] == [8, 3, 5, 2, 8]
    bake = {k: load_tasks(k, dataset="bakehouse") for k in ("build", "explore", "spec", "ops")}
    assert [len(bake[k]) for k in ("build", "explore", "spec", "ops")] == [6, 6, 6, 5]
    o = {t.fault: t for t in bake["ops"]}                                         # from the ops contract's roles
    assert o["null_spike"].affected_column == "franchiseid" and o["null_spike"].column_aliases == ["franchiseID"]
    assert o["schema_drift"].affected_column == "totalprice" and "totalPrice_v2" in o["schema_drift"].column_aliases
    assert o["duplicate_file"].affected_column is None and "bakehouse_sales table" in o["type_change"].request
    t = next(t for t in bake["explore"] if t.id == "bakehouse__busiest_shop")
    assert t.dataset == "bakehouse" and t.reference_text().startswith("SELECT f.name AS franchise")
    b = next(t for t in bake["build"] if t.id == "bakehouse__daily_sales_by_franchise")
    assert b.slow and b.gold_spec.output_name == "bakehouse_daily_sales_by_franchise"
    assert b.gold_spec.verbatim_request == b.request                            # one source of truth
    assert len(load_tasks("build", dataset="all")) == 14
    assert config_tasks("nyc_taxi") == []                                       # taxi's examples have no SQL yet


def test_a_build_task_needs_a_reference_from_a_file_or_the_config():
    gold = {"goal": "g", "output_name": "t", "grain": ["d"], "required_columns": ["d"]}
    with pytest.raises(ValueError, match="reference"):
        EvalTask(id="x", kind="build", request="r", gold_spec=gold)
    assert EvalTask(id="x", kind="build", request="r", gold_spec=gold, reference_inline="SELECT 1").reference_text() \
        == "SELECT 1"


# --------------------------------------------------------------------------------------------- checker
def test_cells_match_numbers_within_tolerance_and_strings_exactly():
    assert cd.cells_match(["Chiba Chews", "90"], ["chiba chews", 90], 0.001)
    assert cd.cells_match(["33.18"], [33.2], 0.01) and not cd.cells_match(["33.18"], [33.2], 0.0001)
    assert not cd.cells_match(["Sugar Rush", "90"], ["Chiba Chews", 90], 0.001)
    assert not cd.cells_match(["90"], [90, 1], 0.001)


def test_glossary_must_be_one_expression():
    assert cd.glossary_parses("sum(totalPrice)") and cd.glossary_parses("count(*)")
    assert not cd.glossary_parses("the number of rows of sales")           # prose, not SQL
    assert not cd.glossary_parses("sum(totalPrice")
    assert not cd.glossary_parses("1; DROP TABLE x")


def test_live_checks_catch_a_changed_answer_and_a_duplicate_grain():
    ds = datasets.get("bakehouse")

    def sql(st, max_rows=50, raise_on_error=False):
        if "information_schema.columns" in st and "count(*)" in st:
            return SimpleNamespace(error=None, rows=[[1]])
        if "information_schema.columns" in st:
            return SimpleNamespace(error=None, rows=[[c] for t in ds.prefer for c in t.columns] + [["x"]])
        if st.startswith("EXPLAIN CREATE") and "paymentMethod" in st:          # what CTAS analysis said on 12/10
            return SimpleNamespace(error=None, rows=[["Error occurred during query planning: [MISSING_AGGREGATION]"]])
        if st.startswith("EXPLAIN CREATE"):
            return SimpleNamespace(error=None, rows=[["== Physical Plan == AtomicReplaceTableAsSelect"]])
        if "count(DISTINCT" in st:
            return SimpleNamespace(error=None, rows=[[10, 9]])               # one duplicated grain key
        return SimpleNamespace(error=None, rows=[["Sugar Rush", "Miami", "138"]])  # not what was recorded
    results = cd.live_checks(ds, SimpleNamespace(sql=sql))
    bad = {name for name, ok, _ in results if not ok}
    assert "question busiest_shop: answer reproduces" in bad
    assert any(n.startswith("request daily_sales_by_franchise: reference runs") for n in bad)
    assert "request daily_payment_mix: reference materializes as the eval does" in bad
    assert all(ok for name, ok, _ in results if name.startswith("table "))
