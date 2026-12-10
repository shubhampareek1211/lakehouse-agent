"""Dataset configs (agent/datasets.py, config/datasets/*.yaml), phase 1 of the data-agnostic plan. Offline.

- the NYC taxi config reproduces every prompt byte for byte (tests/snapshots/prompts_nyc_taxi.json was rendered from main
  before the change)
- configs are validated: system tables, information_schema and this project's internal schemas can never be sources
- a second registered dataset (bakehouse) widens the governed sources for the guard, the checker and the verifier;
  an unregistered catalog stays refused
- prompts, facts tables, column meanings, search scopes and sensitive-column masking follow the run's dataset
- runs carry their dataset and keep it across a reload
"""
import asyncio
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import sqlglot
from sqlglot import exp

import config
from agent import builder, critic, datasets, ops, table_facts
from agent.artifacts import BuildArtifacts
from agent.checker import fast
from agent.context import RunContext
from agent.datasets import DatasetConfig
from agent.guards import check_pipeline_file, is_governed_table
from agent.spec import RequestSpec
from agent.verify import evidence_problem
from mcp_server import server
from mcp_server.databricks_client import QueryResult
from mcp_server.tools import discovery
from mcp_server.tools.discovery import Column, ColumnProfile, TableDescription, TableProfile

C = config.CATALOG
SNAPSHOT = json.loads((Path(__file__).parent / "snapshots" / "prompts_nyc_taxi.json").read_text())
BAKE = {
    "id": "bakehouse", "title": "Bakehouse retail sales", "sources": ["samples.bakehouse"],
    "prefer": [{"table": "samples.bakehouse.sales_transactions", "about": "one row per sale",
                "columns": {"franchiseID": "shop that made the sale; joins sales_franchises.franchiseID"}},
               {"table": "samples.bakehouse.sales_franchises", "about": "one row per shop"}],
    "glossary": [{"term": "revenue", "sql": "sum(totalPrice)"}],
    "quirks": ["Sales cover only 1 to 17 May 2024."],
    "sensitive": ["samples.bakehouse.sales_transactions.cardNumber"],
}
SALES = "samples.bakehouse.sales_transactions"


@pytest.fixture
def taxi_only(monkeypatch):
    """The registry as it was before any other dataset was committed."""
    monkeypatch.setattr(datasets, "_registry", {"nyc_taxi": datasets._registry["nyc_taxi"]})


@pytest.fixture
def bakehouse(monkeypatch):
    """The registry with a second dataset, as if config/datasets/bakehouse.yaml were committed."""
    reg = dict(datasets._registry)
    reg["bakehouse"] = DatasetConfig.model_validate(BAKE)
    monkeypatch.setattr(datasets, "_registry", reg)
    return reg["bakehouse"]


def table(sql_name: str) -> exp.Table:
    return next(sqlglot.parse_one(f"SELECT 1 FROM {sql_name}", read="databricks").find_all(exp.Table))


# --------------------------------------------------------------------------------------------- taxi: unchanged
def test_the_taxi_config_reproduces_every_prompt_byte_for_byte(taxi_only):
    assert [d.id for d in datasets.all()] == ["nyc_taxi"] and datasets.default_id() == "nyc_taxi"
    assert builder.spec_instruction("nyc_taxi") == SNAPSHOT["SPEC_INSTRUCTION"] == builder.SPEC_INSTRUCTION
    assert builder.builder_instruction("nyc_taxi") == SNAPSHOT["BUILDER_INSTRUCTION"] == builder.BUILDER_INSTRUCTION
    assert builder.explore_instruction("nyc_taxi") == SNAPSHOT["EXPLORE_INSTRUCTION"] == builder.EXPLORE_INSTRUCTION
    assert datasets.prompt_block("nyc_taxi") == SNAPSHOT["DATA_FACTS"] == builder.DATA_FACTS
    assert ops.INSTRUCTION == SNAPSHOT["OPS_INSTRUCTION"]
    assert server.instructions() == SNAPSHOT["MCP_INSTRUCTIONS"]           # with taxi alone, as before
    assert critic.PROMPT == SNAPSHOT["critic.PROMPT"]
    assert table_facts.FACTS_TABLES == (f"{C}.silver.trips", f"{C}.raw.taxi_zones")
    assert datasets.governed_sources() == {f"{C}.raw", f"{C}.bronze", f"{C}.silver", f"{C}.gold"}


def test_an_empty_dataset_id_means_the_default():
    assert builder.spec_instruction("") == builder.SPEC_INSTRUCTION
    assert datasets.facts_tables("") == datasets.facts_tables("nyc_taxi")
    with pytest.raises(KeyError):
        datasets.get("nope")


# --------------------------------------------------------------------------------------------- validation
@pytest.mark.parametrize("sources,why", [
    (["system.access"], "never be governed"),
    (["samples.information_schema"], "never be governed"),
    ([f"{C}.sandbox"], "internal schema"),
    ([f"{C}.agent_ops"], "internal schema"),
    ([f"{C}.governance"], "internal schema"),
    (["samples"], "catalog.schema"),
    (["samples.bake house"], "catalog.schema"),
    ([], "at least one source"),
])
def test_configs_can_never_make_internal_or_system_data_a_source(sources, why):
    with pytest.raises(ValueError, match=why):
        DatasetConfig.model_validate({**BAKE, "sources": sources, "prefer": [], "sensitive": []})


def test_preferred_and_sensitive_names_must_sit_inside_the_sources():
    with pytest.raises(ValueError, match="not inside"):
        DatasetConfig.model_validate({**BAKE, "prefer": [{"table": "samples.tpch.orders"}]})
    with pytest.raises(ValueError, match="not inside"):
        DatasetConfig.model_validate({**BAKE, "sensitive": ["samples.tpch.customer.c_phone"]})
    with pytest.raises(ValueError):
        DatasetConfig.model_validate({**BAKE, "surprise": 1})            # unknown keys are refused
    with pytest.raises(ValueError, match="id"):
        bad = Path(__file__).parent / "snapshots" / "_tmp_ds"
        bad.mkdir(exist_ok=True)
        try:
            (bad / "other.yaml").write_text(json.dumps(BAKE))             # id must match the file name
            datasets.load_dir(bad)
        finally:
            for f in bad.glob("*"):
                f.unlink()
            bad.rmdir()


def test_the_committed_configs_load_and_catalog_placeholders_resolve():
    loaded = datasets.load_dir()
    assert loaded["nyc_taxi"].sources == [f"{C}.raw", f"{C}.bronze", f"{C}.silver", f"{C}.gold"]
    assert loaded["nyc_taxi"].prefer[0].table == f"{C}.silver.trips"
    assert [r.label for r in loaded["nyc_taxi"].examples.requests][0] == "Airport pickups by day"


# --------------------------------------------------------------------------------------------- governed sources
def test_a_registered_dataset_widens_the_governed_sources_and_nothing_else(bakehouse):
    assert is_governed_table(table(f"{SALES}")) and is_governed_table(table(f"{C}.silver.trips"))
    assert not is_governed_table(table("samples.tpch.orders"))           # not registered
    assert not is_governed_table(table("system.access.audit"))
    assert not is_governed_table(table(f"{C}.sandbox.trips"))
    assert not is_governed_table(table(f"{C}.agent_ops.runs"))


def test_without_the_config_bakehouse_is_refused_everywhere(taxi_only):
    assert not is_governed_table(table(SALES))
    assert "governed" in evidence_problem(f"SELECT count(*) AS n FROM {SALES}")
    art = BuildArtifacts(output_name="t", source_cte=f"SELECT franchiseID FROM {SALES}",
                         select_sql="SELECT franchiseID FROM src")
    assert not fast.sources_are_prod(art).passed


def test_checker_verifier_and_pipeline_guard_accept_a_registered_source(bakehouse):
    assert evidence_problem(f"SELECT count(*) AS n FROM {SALES}") is None
    art = BuildArtifacts(output_name="t", source_cte=f"SELECT franchiseID, totalPrice FROM {SALES}",
                         select_sql="SELECT franchiseID, sum(totalPrice) AS revenue FROM src GROUP BY franchiseID")
    assert fast.sources_are_prod(art).passed
    ok = check_pipeline_file("t.sql", "analyst",
                             f"CREATE OR REFRESH MATERIALIZED VIEW t AS SELECT franchiseID FROM {SALES}")
    assert ok.allowed, ok.reason
    refused = check_pipeline_file("t.sql", "analyst",
                                  "CREATE OR REFRESH MATERIALIZED VIEW t AS SELECT o_orderkey FROM samples.tpch.orders")
    assert not refused.allowed and "samples.bakehouse" in refused.reason


# --------------------------------------------------------------------------------------------- prompts per dataset
def test_a_second_dataset_gets_its_own_data_paragraph_and_source_wording(bakehouse):
    block = datasets.prompt_block("bakehouse")
    assert block.startswith(f"Catalog {C}. Prefer {SALES} (one row per sale) and samples.bakehouse.sales_franchises")
    assert "Glossary (use these definitions): revenue = sum(totalPrice)." in block
    assert "Known data quirks: Sales cover only 1 to 17 May 2024." in block
    assert "sensitive columns: sales_transactions.cardNumber" in block
    assert datasets.sources_text("bakehouse") == "samples.bakehouse"
    b, e, s = (builder.builder_instruction("bakehouse"), builder.explore_instruction("bakehouse"),
               builder.spec_instruction("bakehouse"))
    assert "(samples.bakehouse.<table>; never sandbox" in b and "<catalog>.raw|bronze" not in b
    assert "the prod tables (samples.bakehouse)" in e
    assert f'e.g. ["{SALES}"]' in s and "silver.trips" not in block
    assert builder.SPEC_INSTRUCTION == SNAPSHOT["SPEC_INSTRUCTION"]       # the default dataset is untouched


def test_the_mcp_server_intro_lists_every_dataset(bakehouse):
    intro = server._intro()
    assert "with these datasets:" in intro and "NYC TLC yellow-taxi (" in intro
    assert "Bakehouse retail sales (samples.bakehouse)" in intro


@pytest.fixture
def captured(monkeypatch):
    seen = []

    async def run(name, instruction, prompt, ctx, tools, output_schema, model, max_llm_calls=40):
        seen.append({"name": name, "instruction": instruction, "prompt": prompt})
        return builder.Answer(answer="a")

    async def for_run(ctx, tables):
        seen.append({"facts_for": tuple(tables)})
        return ""
    monkeypatch.setattr(builder, "_run", run)
    monkeypatch.setattr(builder.table_facts, "for_run", for_run)
    return seen


def test_a_run_uses_its_datasets_instruction_and_facts_tables(bakehouse, captured):
    asyncio.run(builder.explore(RunContext(run_id="e", mode="explore", request="q", dataset_id="bakehouse")))
    assert captured[0] == {"facts_for": (SALES, "samples.bakehouse.sales_franchises")}
    assert "samples.bakehouse" in captured[1]["instruction"] and "silver.trips" not in captured[1]["instruction"]
    spec = RequestSpec(goal="g", output_name="t", source_tables=[SALES], grain=["d"], required_columns=["d"])
    assert table_facts.build_tables(spec, "bakehouse") == [SALES, "samples.bakehouse.sales_franchises"]


# --------------------------------------------------------------------------------------------- facts and masking
def test_table_facts_show_a_persons_column_meaning(bakehouse, monkeypatch):
    monkeypatch.setattr(table_facts, "_describe", lambda n: TableDescription(
        full_name=SALES, table_type="MANAGED", row_count=3333,
        columns=[Column(name="franchiseID", type="bigint"), Column(name="totalPrice", type="bigint")]))
    monkeypatch.setattr(table_facts, "_profile", lambda n: TableProfile(full_name=SALES, row_count=3333, columns=[
        ColumnProfile(name="franchiseID", type="bigint", nulls=0, null_pct=0.0)]))
    text = table_facts._table_block(SALES)
    assert "- franchiseID bigint; nulls 0 (0%); meaning: shop that made the sale" in text
    assert "- totalPrice bigint" in text and "totalPrice bigint; meaning" not in text


def _fake_db(rows_by_prefix):
    def sql(st, params=None, **k):
        for prefix, result in rows_by_prefix:
            if prefix in st:
                return result
        return QueryResult(columns=[], rows=[], row_count=0)
    return SimpleNamespace(sql=sql, scalar=lambda *a, **k: 3333, ops_insert=lambda *a, **k: None)


def test_sensitive_values_never_leave_sample_rows_or_profiles(bakehouse, monkeypatch):
    sample = QueryResult(columns=["transactionID", "cardNumber"], rows=[[1, 4111111111111111]], row_count=1)
    monkeypatch.setattr(discovery, "client", lambda *a: _fake_db([("LIMIT", sample)]))
    out = discovery.sample_rows.__wrapped__(SALES, 5)
    assert out.rows == [[1, discovery.SENSITIVE]]
    monkeypatch.setattr(discovery.describe_table, "__wrapped__", lambda name: TableDescription(
        full_name=SALES, table_type="MANAGED", row_count=1,
        columns=[Column(name="cardNumber", type="bigint"), Column(name="product", type="string")]))
    stats = QueryResult(columns=[], rows=[[1, 0, 1, "4111111111111111", "4111111111111111", 4.1e15,
                                           0, 1, "Golden Gate Ginger", "Golden Gate Ginger", None]], row_count=1)
    tops = QueryResult(columns=["product", "n"], rows=[["Golden Gate Ginger", 1]], row_count=1)
    monkeypatch.setattr(discovery, "client", lambda *a: _fake_db([("GROUP BY 1", tops), ("count(*)", stats)]))
    prof = {c.name: c for c in discovery.profile_table.__wrapped__(SALES).columns}
    card = prof["cardNumber"]
    assert card.min is None and card.max is None and card.median is None and card.top_values == []
    assert card.nulls == 0 and card.approx_distinct == 1                  # counts stay
    assert prof["product"].min == "Golden Gate Ginger"                    # other columns unchanged


def test_search_covers_every_governed_source_one_query_per_catalog(bakehouse, monkeypatch):
    assert discovery.search_scopes() == [(C, ("raw", "bronze", "silver", "gold", "sandbox")),
                                         ("samples", ("bakehouse",))]
    queries = []

    def sql(st, params=None, max_rows=25, **k):
        queries.append((st, max_rows))
        row = (["silver", "trips", "MANAGED", None, "[]"] if f"{C}.information_schema" in st
               else ["bakehouse", "sales_transactions", "MANAGED", None, "[]"])
        return QueryResult(columns=[], rows=[row], row_count=1)
    monkeypatch.setattr(discovery, "client", lambda *a: SimpleNamespace(sql=sql))
    out = discovery.search_tables.__wrapped__("sale")
    assert [t.full_name for t in out.tables] == [f"{C}.silver.trips", SALES]
    assert "samples.information_schema.tables" in queries[1][0] and "'bakehouse'" in queries[1][0]
    assert queries[1][1] == discovery.SEARCH_LIMIT - 1


def test_taxi_search_is_one_query_as_before(taxi_only):
    assert discovery.search_scopes() == [(C, ("raw", "bronze", "silver", "gold", "sandbox"))]


# --------------------------------------------------------------------------------------------- runs
def test_runs_carry_their_dataset_and_keep_it_across_a_reload(bakehouse, monkeypatch):
    from tests.test_state import FakeDB
    db = FakeDB()
    monkeypatch.setattr("agent.context.client", lambda identity="agent": db)
    ctx = RunContext.new("explore", "Busiest shop in May?", dataset_id="bakehouse")
    ctx.flush()
    assert ctx.summary()["dataset"] == "bakehouse"
    assert RunContext.load(ctx.run_id).dataset_id == "bakehouse"
    assert RunContext.new("explore", "q").dataset_id == "nyc_taxi"     # no dataset: the default, stored by name
    with pytest.raises(ValueError, match="unknown dataset"):
        RunContext.new("explore", "q", dataset_id="nope")


# --------------------------------------------------------------------------------------------- examples per dataset
TAXI_WORDS = re.compile(r"(?i)\b(taxi|airports?|trips?|zones?|fare\w*|pickup\w*|tip_\w+|borough\w*|newark|tlc|"
                        r"mobility|passenger\w*)\b")


def _taxi_words(text: str) -> list[str]:
    return [m.group(0) for m in TAXI_WORDS.finditer(text) if text[max(0, m.start() - 6):m.start()] != "round "]


def test_every_taxi_example_still_occurs_once_in_the_taxi_instructions(bakehouse):
    """An edit to an instruction must not leave a taxi example behind for other datasets."""
    from agent import prompt_examples as pe
    for text, pairs in [(builder.spec_instruction("nyc_taxi"), pe.spec_pairs(bakehouse)),
                        (builder.builder_instruction("nyc_taxi"), pe.builder_pairs(bakehouse)),
                        (critic.PROMPT, pe.critic_pairs(bakehouse))]:
        assert all(text.count(old) == 1 for old, _ in pairs), [old for old, _ in pairs if text.count(old) != 1]


def test_another_dataset_reads_no_taxi_examples_and_its_own_glossary(bakehouse, monkeypatch):
    from agent import prompt_examples as pe
    spec = builder.spec_instruction("bakehouse")
    assert not _taxi_words(spec) and not _taxi_words(builder.builder_instruction("bakehouse"))
    assert not _taxi_words(builder.explore_instruction("bakehouse"))
    assert not _taxi_words(pe.localize(critic.PROMPT, pe.critic_pairs, "bakehouse"))
    assert '"revenue": "sum(totalPrice)"' in spec                               # the config's glossary
    assert '"domain": "bakehouse"' in builder.builder_instruction("bakehouse")
    plain = DatasetConfig.model_validate({**BAKE, "glossary": [{"term": "weekend", "sql": "dayofweek(dateTime) IN (1, 7)"}]})
    assert pe._definition(plain) == '"avg_discount_pct": "mean over orders of discount / amount * 100"'


def test_the_critic_reviews_with_the_runs_dataset(bakehouse, monkeypatch):
    import asyncio
    from agent.artifacts import BuildArtifacts
    from agent.context import RunContext
    from agent.spec import RequestSpec
    seen = []

    async def fake(prompt, usage, model=None, temperature=0.2):
        seen.append(prompt)
        return {"verdict": "approve", "summary": "fine", "issues": []}
    monkeypatch.setattr(critic, "critic_json", fake)
    spec = RequestSpec(goal="g", output_name="bakehouse_t", grain=["a"], required_columns=["a"], verbatim_request="r")
    art = BuildArtifacts(output_name="bakehouse_t", source_cte=f"SELECT a FROM {SALES}", select_sql="SELECT a FROM src")
    for ds, word in (("bakehouse", "quantity <= 1000"), ("nyc_taxi", "trip_distance <= 100")):
        ctx = RunContext(run_id="build_test", mode="build", request="r", spec=spec, dataset_id=ds)
        asyncio.run(critic.review(ctx, spec, art, []))
        assert word in seen[-1]
