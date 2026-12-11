"""Dataset configs: what each dataset is, written by a person (config/datasets/<id>.yaml).

A config is the single source of domain knowledge for one dataset: which tables to start from and what their columns
mean, domain terms, known quirks, sensitive columns, sample questions and requests (which also become evals), where
promoted tables go, and (later) the ops data contract. People write and commit configs; an agent may draft one
(scripts/onboard_dataset.py, later), but only committed configs are loaded, so the agent can never widen what it may
read.

  all() / get(id) / default_id()         the registry, loaded once from config/datasets/*.yaml (a bad config fails
                                         at import, and in the tests)
  is_governed_schema(catalog, schema)    the sources builds and answers may read: this catalog's raw/bronze/silver/gold
                                         plus every config's `sources` (catalog.schema). guards.is_governed_table uses it.
  prompt_block(id)                       the data paragraph each agent gets (was builder.DATA_FACTS)
  sources_text(id), example_table(id)    how the instructions name the dataset's governed sources
  facts_tables(id)                       the tables TABLE FACTS measures (the config's `prefer` tables)
  column_notes(table)                    a person's meaning for each column, shown next to the measured profile
  is_sensitive(table, column)            columns whose values are never shown (profile top values, sample rows)
"""
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

import config

DATASETS_DIR = Path(config.ROOT) / "config" / "datasets"
_IDENT = r"[A-Za-z_][A-Za-z0-9_]{0,63}"
_SCHEMA_RE = re.compile(rf"{_IDENT}\.{_IDENT}")
_TABLE_RE = re.compile(rf"{_IDENT}\.{_IDENT}\.{_IDENT}")
_COLUMN_RE = re.compile(rf"{_IDENT}\.{_IDENT}\.{_IDENT}\.{_IDENT}")
# never a governed source: Databricks system tables, catalog metadata, and this project's own writable or internal
# schemas (sandbox is the agent's scratch space; agent_ops and governance hold run state and approvals)
_FORBIDDEN_CATALOGS = {"system"}
_FORBIDDEN_SCHEMAS = {"information_schema"}
_INTERNAL_SCHEMAS = {"sandbox", "agent_ops", "governance"}


def _sub(text: str) -> str:
    """'{catalog}' in a config stands for this deployment's catalog (config.CATALOG)."""
    return text.replace("{catalog}", config.CATALOG)


class TableNote(BaseModel):
    model_config = ConfigDict(extra="forbid")
    table: str                                   # fully qualified
    about: str = ""                              # what one row is
    columns: dict[str, str] = Field(default_factory=dict)   # column -> meaning, units, joins

    @field_validator("table")
    @classmethod
    def _qualified(cls, v: str) -> str:
        v = _sub(v.strip())
        if not _TABLE_RE.fullmatch(v):
            raise ValueError(f"'{v}' must be a fully qualified catalog.schema.table")
        return v


class GlossaryTerm(BaseModel):
    model_config = ConfigDict(extra="forbid")
    term: str
    sql: str


class Question(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    label: str
    question: str
    sql: str = ""                                # one row; every cell is something the answer must state
    answer: dict = Field(default_factory=dict)   # {"cells": [...]}: what `sql` returned when a person confirmed it
    tolerance: float = Field(0.001, ge=0, le=0.5)


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    label: str
    request: str
    gold_spec: dict | None = None                # optional: becomes a spec eval task
    reference_sql: str = ""                      # optional: with gold_spec, becomes a build eval task (reference_diff)
    tolerance: float = Field(0.01, ge=0, le=0.5)
    slow: bool = False                           # the eval also runs the dev pipeline (slow tier) for this one


class Examples(BaseModel):
    model_config = ConfigDict(extra="forbid")
    questions: list[Question] = Field(default_factory=list)
    requests: list[Request] = Field(default_factory=list)


class DatasetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[a-z][a-z0-9_]{1,40}$")
    title: str
    description: str = ""                        # for people (the datasets page); agents get prompt_block()
    sources: list[str]                           # governed, read-only sources: catalog.schema
    prefer: list[TableNote] = Field(default_factory=list)
    notes: str = ""                              # extra sentences for the agents' data paragraph
    glossary: list[GlossaryTerm] = Field(default_factory=list)
    quirks: list[str] = Field(default_factory=list)
    sensitive: list[str] = Field(default_factory=list)       # catalog.schema.table.column
    examples: Examples = Field(default_factory=Examples)
    # Promoted tables go to <catalog>.gold.<gold_prefix><name>. Only `gold` is allowed: the prod pipeline and its guard
    # publish there. The prefix keeps datasets' table names apart (e.g. bakehouse_daily_revenue).
    gold_schema: Literal["gold"] = "gold"
    gold_prefix: str = Field("", pattern=r"^([a-z][a-z0-9_]{0,20}_)?$")
    ops: dict | None = None                      # the ops data contract (phase 5)

    @field_validator("sources")
    @classmethod
    def _sources(cls, v: list[str]) -> list[str]:
        out = []
        for s in v:
            s = _sub(s.strip()).lower()
            if not _SCHEMA_RE.fullmatch(s):
                raise ValueError(f"source '{s}' must be catalog.schema")
            catalog, schema = s.split(".")
            if catalog in _FORBIDDEN_CATALOGS or schema in _FORBIDDEN_SCHEMAS:
                raise ValueError(f"source '{s}' can never be governed data")
            if catalog == config.CATALOG.lower() and schema in _INTERNAL_SCHEMAS:
                raise ValueError(f"source '{s}' is this project's own writable or internal schema")
            out.append(s)
        if not out:
            raise ValueError("a dataset needs at least one source")
        return out

    @field_validator("sensitive")
    @classmethod
    def _sensitive(cls, v: list[str]) -> list[str]:
        out = [_sub(c.strip()) for c in v]
        for c in out:
            if not _COLUMN_RE.fullmatch(c):
                raise ValueError(f"sensitive '{c}' must be catalog.schema.table.column")
        return out

    @field_validator("ops")
    @classmethod
    def _ops(cls, v: dict | None) -> dict | None:
        if v is not None:
            from agent.ops_contract import OpsSpec
            OpsSpec.model_validate(v)  # an invalid contract fails at load, not in the middle of a drill
        return v

    @model_validator(mode="after")
    def _inside_sources(self):
        allowed = set(self.sources)
        for name in [t.table for t in self.prefer] + [".".join(c.split(".")[:3]) for c in self.sensitive]:
            if ".".join(name.lower().split(".")[:2]) not in allowed:
                raise ValueError(f"'{name}' is not inside this dataset's sources {sorted(allowed)}")
        return self


# --------------------------------------------------------------------------------------------- registry
def load_dir(path: Path = DATASETS_DIR) -> dict[str, DatasetConfig]:
    """Every config in `path` (files starting with '_' are templates and skipped). Raises on any invalid one."""
    out: dict[str, DatasetConfig] = {}
    for f in sorted(path.glob("*.yaml")):
        if f.name.startswith("_"):
            continue
        ds = DatasetConfig.model_validate(yaml.safe_load(f.read_text()) or {})
        if ds.id != f.stem:
            raise ValueError(f"{f.name}: id '{ds.id}' must match the file name")
        out[ds.id] = ds
    return out


_registry: dict[str, DatasetConfig] = load_dir()


def all() -> list[DatasetConfig]:  # noqa: A001 - the registry's natural name
    return list(_registry.values())


def default_id() -> str:
    return config.DEFAULT_DATASET if config.DEFAULT_DATASET in _registry else next(iter(_registry))


def get(dataset_id: str | None = None) -> DatasetConfig:
    """A dataset's config (None: the default). KeyError for an unknown id."""
    key = dataset_id or default_id()
    if key not in _registry:
        raise KeyError(f"unknown dataset '{key}'; known: {', '.join(sorted(_registry))}")
    return _registry[key]


# --------------------------------------------------------------------------------------------- governed sources
def project_sources() -> set[str]:
    """This catalog's prod schemas: always governed (the original lakehouse)."""
    return {f"{config.CATALOG.lower()}.{s}" for s in config.PROD_SCHEMAS}


def governed_sources() -> set[str]:
    out = project_sources()
    for ds in _registry.values():
        out.update(ds.sources)
    return out


def is_governed_schema(catalog: str | None, schema: str | None) -> bool:
    return bool(catalog and schema) and f"{catalog.lower()}.{schema.lower()}" in governed_sources()


def sources_text(dataset_id: str | None = None) -> str:
    """How instructions name the dataset's governed sources, e.g. '<catalog>.raw|bronze|silver|gold' (this
    catalog's prod schemas, the original wording) or 'samples.bakehouse'."""
    ds = get(dataset_id)
    if set(ds.sources) == project_sources():
        return "<catalog>.raw|bronze|silver|gold"
    by_catalog: dict[str, list[str]] = {}
    for s in ds.sources:
        catalog, schema = s.split(".")
        by_catalog.setdefault(catalog, []).append(schema)
    return " or ".join(f"{c}.{'|'.join(schemas)}" for c, schemas in by_catalog.items())


# --------------------------------------------------------------------------------------------- prompts and facts
def _and(items: list[str]) -> str:
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def prompt_block(dataset_id: str | None = None) -> str:
    """The data paragraph every agent's instruction carries for this dataset."""
    ds = get(dataset_id)
    parts = [f"Catalog {config.CATALOG}."]
    if ds.prefer:
        parts.append("Prefer " + _and([f"{t.table} ({t.about})" if t.about else t.table for t in ds.prefer]) + ".")
    if ds.notes:
        parts.append(ds.notes.strip())
    if ds.glossary:
        parts.append("Glossary (use these definitions): " + "; ".join(f"{g.term} = {g.sql}" for g in ds.glossary)
                     + ".")
    if ds.quirks:
        parts.append("Known data quirks: " + " ".join(q.strip() for q in ds.quirks))
    if ds.sensitive:
        parts.append("Never return the values of these sensitive columns: "
                     + ", ".join(c.split(".", 2)[-1] for c in ds.sensitive) + ".")
    return " ".join(parts)


def example_table(dataset_id: str | None = None) -> str:
    """A fully qualified table to show in examples: the first preferred table."""
    ds = get(dataset_id)
    return ds.prefer[0].table if ds.prefer else f"{config.CATALOG}.silver.trips"


def facts_tables(dataset_id: str | None = None) -> tuple[str, ...]:
    return tuple(t.table for t in get(dataset_id).prefer)


def column_notes(table: str) -> dict[str, str]:
    """A person's meaning for each column of `table` (lower-cased column -> note), from any config."""
    key = table.lower()
    for ds in _registry.values():
        for t in ds.prefer:
            if t.table.lower() == key:
                return {c.lower(): note for c, note in t.columns.items()}
    return {}


def is_sensitive(table: str, column: str) -> bool:
    full = f"{table}.{column}".lower()
    return any(full == c.lower() for ds in _registry.values() for c in ds.sensitive)


# --------------------------------------------------------------------------------------------- app and API

def gold_name(dataset_id: str | None, name: str) -> str:
    """A table name with the dataset's gold prefix (e.g. bakehouse_daily_sales), so datasets never share a name."""
    prefix, name = get(dataset_id).gold_prefix, (name or "").strip()
    return name if not prefix or name.startswith(prefix) else prefix + name


def supports_ops(dataset_id: str | None = None) -> bool:
    ds = get(dataset_id)
    return ds.ops is not None


def samples(dataset_id: str | None = None) -> tuple[dict[str, str], dict[str, list[tuple[str, str]]]]:
    """(default texts, "Try" buttons) for the Build and Explore pages, from the config's examples."""
    ds = get(dataset_id)
    reqs = [(r.label, " ".join(r.request.split())) for r in ds.examples.requests]
    qs = [(q.label, " ".join(q.question.split())) for q in ds.examples.questions]
    return ({"build": reqs[0][1] if reqs else "", "explore": qs[0][1] if qs else ""},
            {"build": reqs[:3], "explore": qs[:3]})


def public(ds: DatasetConfig) -> dict:
    """What the datasets page and /api/datasets show (sensitive columns by name only)."""
    return {"id": ds.id, "title": ds.title, "description": ds.description, "sources": ds.sources,
            "tables": [{"table": t.table, "about": t.about, "columns": t.columns} for t in ds.prefer],
            "glossary": [g.model_dump() for g in ds.glossary], "quirks": ds.quirks, "sensitive": ds.sensitive,
            "ops": supports_ops(ds.id), "gold": f"{config.CATALOG}.{ds.gold_schema}.{ds.gold_prefix}<name>",
            "examples": {"requests": [r.label for r in ds.examples.requests],
                         "questions": [q.label for q in ds.examples.questions]}}
