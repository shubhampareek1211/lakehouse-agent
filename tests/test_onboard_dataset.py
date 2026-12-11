"""Phase 4: the agent-drafted dataset config (scripts/onboard_dataset.py), offline with a fake warehouse and model."""
from types import SimpleNamespace

import pytest
import yaml

from agent.datasets import DatasetConfig
from mcp_server.tools.discovery import ColumnProfile, TableProfile
from scripts import onboard_dataset as ob

SHOPS, SALES = "demo.shop.shops", "demo.shop.sales"
PROFILES = {
    SHOPS: TableProfile(full_name=SHOPS, row_count=3, columns=[
        ColumnProfile(name="shop_id", type="bigint", nulls=0, null_pct=0, approx_distinct=3, min="1", max="3"),
        ColumnProfile(name="city", type="string", nulls=0, null_pct=0, approx_distinct=2, top_values=[["Paris", 2]]),
        ColumnProfile(name="owner_email", type="string", nulls=0, null_pct=0, approx_distinct=3,
                      top_values=[["a@x.com", 1]])]),
    SALES: TableProfile(full_name=SALES, row_count=100, columns=[
        ColumnProfile(name="sale_id", type="bigint", nulls=0, null_pct=0, approx_distinct=100),
        ColumnProfile(name="shop_id", type="bigint", nulls=0, null_pct=0, approx_distinct=3),
        ColumnProfile(name="sold_at", type="timestamp", nulls=0, null_pct=0, approx_distinct=99),
        ColumnProfile(name="amount", type="double", nulls=0, null_pct=0, approx_distinct=40, median=5.0)]),
}


def fake_runner():
    def sql(st, max_rows=50, raise_on_error=True):
        if "information_schema.tables" in st:
            return SimpleNamespace(error=None, rows=[["sales"], ["shops"]])
        if "count(DISTINCT `shop_id`) FROM demo.shop.shops" in st:
            return SimpleNamespace(error=None, rows=[[3]])
        if "count(DISTINCT `sale_id`)" in st:
            return SimpleNamespace(error=None, rows=[[100]])
        if "count(DISTINCT" in st:
            return SimpleNamespace(error=None, rows=[[1]])
        if "LEFT ANTI JOIN" in st:
            return SimpleNamespace(error=None, rows=[[0]])                  # every sale's shop exists
        if "GROUP BY" in st:
            return SimpleNamespace(error=None, rows=[["Paris", "70"]])       # a drafted question's one row
        return SimpleNamespace(error="unexpected", rows=[])
    return SimpleNamespace(sql=sql)


def fake_llm(captured):
    def llm(prompt):
        captured.append(prompt)
        return {"title": "Demo shop", "description": "Sales of three shops.",
                "tables": {SALES: {"about": "one row per sale", "columns": {"amount": "sale amount", "nope": "x"}}},
                "prefer": [SALES, SHOPS],
                "glossary": [{"term": "revenue", "sql": "sum(amount)"}], "quirks": ["Only 100 sales."],
                "questions": [
                    {"id": "top city", "label": "Top city", "question": "Which city sold most?",
                     "sql": f"SELECT s.city, count(*) FROM {SALES} x JOIN {SHOPS} s ON s.shop_id = x.shop_id GROUP BY 1 ORDER BY 2 DESC LIMIT 1"},
                    {"id": "bad", "label": "Bad", "question": "drop it", "sql": f"DROP TABLE {SALES}"}]}
    return llm


def test_onboarding_infers_roles_checks_references_and_records_answers(tmp_path):
    captured = []
    path, draft = ob.onboard("demo.shop", "demo", fake_runner(), PROFILES.__getitem__, llm=fake_llm(captured),
                             out=tmp_path / "demo.yaml")
    text = path.read_text()
    assert text.startswith("# DRAFT by scripts/onboard_dataset.py") and "review every line" in text
    assert f"#   {SALES}: sale_id=key, shop_id=reference, sold_at=time, amount=measure" in text
    assert f"reference checked: {SALES}.shop_id -> {SHOPS}.shop_id" in text
    cfg = DatasetConfig.model_validate(yaml.safe_load(text))               # a valid config shape
    assert cfg.sensitive == [f"{SHOPS}.owner_email"] and cfg.gold_prefix == "demo_"
    assert [t.table for t in cfg.prefer] == [SALES, SHOPS]
    assert cfg.prefer[0].columns == {"amount": "sale amount"}               # invented columns are dropped
    qs = cfg.examples.questions
    assert [q.id for q in qs] == ["top_city"] and qs[0].answer == {"cells": ["Paris", "70"]}   # DROP was dropped
    assert "a@x.com" not in captured[0] and "owner_email bigint" not in captured[0]  # no sensitive values to the model
    assert "owner_email string; sensitive" in captured[0]


def test_without_the_model_only_code_inferred_roles_are_written(tmp_path):
    path, draft = ob.onboard("demo.shop", "demo", fake_runner(), PROFILES.__getitem__, use_llm=False,
                             out=tmp_path / "demo.yaml")
    assert draft["title"] == "demo.shop" and draft["examples"]["questions"] == []
    assert draft["sensitive"] == [f"{SHOPS}.owner_email"]


def test_drafts_are_never_loaded_by_the_app():
    from agent import datasets
    assert ob.DRAFTS.parent == datasets.DATASETS_DIR                     # a subfolder: load_dir globs *.yaml only
    assert all(not str(d.id).startswith("draft") for d in datasets.all())


def test_identifiers_are_checked_before_they_go_into_sql():
    with pytest.raises(ValueError):
        ob.list_tables(fake_runner(), "demo; DROP", "shop")


# --------------------------------------------------------------------------------------------- what samples.tpch showed
ORDERS, CUSTOMER, NATION = "demo.tpch.orders", "demo.tpch.customer", "demo.tpch.nation"
TPCH = {
    # approx_distinct is 4% off the row count for the real key; a unique text column must not become the key
    CUSTOMER: TableProfile(full_name=CUSTOMER, row_count=1000, columns=[
        ColumnProfile(name="c_custkey", type="bigint", nulls=0, null_pct=0, approx_distinct=960),
        ColumnProfile(name="c_name", type="string", nulls=0, null_pct=0, approx_distinct=1000),
        ColumnProfile(name="c_nationkey", type="bigint", nulls=0, null_pct=0, approx_distinct=25)]),
    ORDERS: TableProfile(full_name=ORDERS, row_count=5000, columns=[
        ColumnProfile(name="o_orderkey", type="bigint", nulls=0, null_pct=0, approx_distinct=5300),
        ColumnProfile(name="o_custkey", type="bigint", nulls=0, null_pct=0, approx_distinct=700),
        ColumnProfile(name="o_orderdate", type="date", nulls=0, null_pct=0, approx_distinct=2400)]),
    NATION: TableProfile(full_name=NATION, row_count=25, columns=[
        ColumnProfile(name="n_nationkey", type="bigint", nulls=0, null_pct=0, approx_distinct=25),
        ColumnProfile(name="n_name", type="string", nulls=0, null_pct=0, approx_distinct=25),
        ColumnProfile(name="n_comment", type="string", nulls=0, null_pct=0, approx_distinct=25)]),
}


def tpch_runner(log):
    exact = {"c_custkey": 1000, "o_orderkey": 5000, "n_nationkey": 25}

    def sql(st, max_rows=50, raise_on_error=True):
        log.append(st)
        if "information_schema.tables" in st:
            return SimpleNamespace(error=None, rows=[["customer"], ["nation"], ["orders"]])
        if "count(DISTINCT" in st:
            col = st.split("`")[1]
            return SimpleNamespace(error=None, rows=[[exact.get(col, 1)]])
        if "LEFT ANTI JOIN" in st:
            return SimpleNamespace(error=None, rows=[[0]])
        return SimpleNamespace(error="unexpected", rows=[])
    return SimpleNamespace(sql=sql)


def test_keys_survive_approximate_counts_and_references_match_across_table_prefixes(tmp_path):
    log = []
    _, draft = ob.onboard("demo.tpch", "tpch", tpch_runner(log), TPCH.__getitem__, use_llm=False,
                          out=tmp_path / "tpch.yaml")
    text = (tmp_path / "tpch.yaml").read_text()
    assert f"#   {CUSTOMER}: c_custkey=key, c_name=attribute, c_nationkey=reference" in text
    assert f"#   {ORDERS}: o_orderkey=key, o_custkey=reference, o_orderdate=time" in text
    assert f"#   {NATION}: n_nationkey=key, n_name=dimension, n_comment=dimension" in text   # one key per table
    assert f"reference checked: {ORDERS}.o_custkey -> {CUSTOMER}.c_custkey" in text
    assert not any("`c_name`" in s or "`n_comment`" in s for s in log)                   # text: never a key check
    assert ob.stem("o_custkey") == ob.stem("c_custkey") == "custkey" and ob.stem("shop_id") == "shop_id"


def test_a_profile_without_columns_is_retried_then_refused(tmp_path):
    calls = []

    def empty(full):
        calls.append(full)
        return TableProfile(full_name=full, row_count=5, columns=[])
    with pytest.raises(ValueError, match="no columns"):
        ob.onboard("demo.shop", "demo", fake_runner(), empty, use_llm=False, out=tmp_path / "x.yaml")
    assert calls == [SALES, SALES]
