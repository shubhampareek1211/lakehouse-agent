"""RequestSpec: the analyst's request as typed, checkable constraints (brief §6).

The LLM only fills in these fields; code in agent/checker/constraints.py turns each constraint into check SQL.
Predicates are SQL boolean expressions, validated here with sqlglot (they must parse, be boolean-shaped, contain
no subquery, and reference only known columns when a column list is given).
"""
import re
from datetime import date
from typing import Annotated, Literal

import sqlglot
from pydantic import BaseModel, Field, field_validator, model_validator
from sqlglot import exp


class RowsExcluded(BaseModel):
    """Source rows matching `predicate` must not contribute to the output (e.g. 'fare_amount <= 0')."""
    kind: Literal["rows_excluded"] = "rows_excluded"
    predicate: str


class RowsKept(BaseModel):
    """Source rows matching `predicate` must still contribute to the output."""
    kind: Literal["rows_kept"] = "rows_kept"
    predicate: str


class NotNullKept(BaseModel):
    """Source rows where `column` IS NULL must not be filtered out."""
    kind: Literal["nulls_kept"] = "nulls_kept"
    column: str


class ColumnsPresent(BaseModel):
    kind: Literal["columns_present"] = "columns_present"
    columns: list[str]


class GrainUnique(BaseModel):
    kind: Literal["grain_unique"] = "grain_unique"
    columns: list[str]


class TimeRange(BaseModel):
    """Output (or source, via the row-level CTE) values of `column` fall in [start, end] (inclusive dates)."""
    kind: Literal["time_range"] = "time_range"
    column: str
    start: date
    end: date


class ValueRange(BaseModel):
    kind: Literal["value_range"] = "value_range"
    column: str
    min: float | None = None
    max: float | None = None


class Naming(BaseModel):
    kind: Literal["naming"] = "naming"
    convention: Literal["snake_case"] = "snake_case"


Constraint = Annotated[RowsExcluded | RowsKept | NotNullKept | ColumnsPresent | GrainUnique | TimeRange
                       | ValueRange | Naming, Field(discriminator="kind")]

# The one field a bare value stands for, per kind: {"rows_excluded": "fare_amount < 0"} means predicate=...
_BARE_FIELD = {"rows_excluded": "predicate", "rows_kept": "predicate", "nulls_kept": "column",
               "columns_present": "columns", "grain_unique": "columns", "naming": "convention"}
_KINDS = set(_BARE_FIELD) | {"time_range", "value_range"}


_COLUMN_LISTS = {"grain_unique", "columns_present"}  # their bare value is ONE constraint's list of columns


def _constraints_from_mapping(m: dict) -> list:
    """{"time_range": {...}, "rows_excluded": ["a", "b"]} -> one constraint per entry (13 repair turns, Dec 5-7).
    A list holds several constraints of that kind, except for grain_unique / columns_present, where a list of
    names is one constraint's columns. Each item is then unwrapped by _unwrap_constraint."""
    out = []
    for kind, body in m.items():
        if isinstance(body, list) and not (kind in _COLUMN_LISTS and all(isinstance(x, str) for x in body)):
            out += [{kind: item} for item in body]
        else:
            out.append({kind: body})
    return out


def _unwrap_constraint(c):
    """Gemini sometimes keys a constraint by its kind ({"time_range": {...}}) or names it under another key
    ({"type": "time_range", ...}) instead of {"kind": "time_range", ...}. The meaning is unambiguous, so normalize it rather than spend a repair turn (it repeated the same shape
    in M4 and failed the run)."""
    if not isinstance(c, dict) or "kind" in c:
        return c
    for alias in ("type", "name", "constraint"):  # {"type": "time_range", ...} -- seen in the M4 re-run
        if c.get(alias) in _KINDS:
            return {"kind": c[alias], **{k: v for k, v in c.items() if k != alias}}
    if len(c) != 1:
        return c
    (kind, body), = c.items()
    if kind not in _KINDS:
        return c
    if isinstance(body, dict):
        return {"kind": kind, **body}
    if kind in _BARE_FIELD:
        field = _BARE_FIELD[kind]
        return {"kind": kind, field: [body] if field == "columns" and isinstance(body, str) else body}
    return c


class RequestSpec(BaseModel):
    # goal and verbatim_request default to "" so a reply without them doesn't cost a repair turn: in 166 of 166 spec
    # extractions (Dec 5-7) the model omitted goal, every one needed a repair turn. builder._extract fills both.
    goal: str = Field("", description="One line: what the analyst wants")
    output_name: str = Field(description="snake_case name for the new table/view")
    source_tables: list[str] = Field(default_factory=list, description="Proposed fully qualified sources")
    grain: list[str] = Field(description="Columns that identify one output row, e.g. ['pickup_date', 'airport']")
    required_columns: list[str]
    constraints: list[Constraint] = Field(default_factory=list)
    definitions: dict[str, str] = Field(default_factory=dict,
                                        description="How each derived output column is computed, e.g. "
                                                    "{'avg_tip_pct': 'mean over trips of tip_amount / fare_amount * 100'}"
                                                    ". Confirmed by the human, so builder and critic must follow it.")
    unverifiable: list[str] = Field(default_factory=list,
                                    description="Parts of the request the constraint types cannot express")
    verbatim_request: str = Field("", description="The analyst's request, exactly as typed. Never edited (set by code).")

    @model_validator(mode="before")
    @classmethod
    def _normalize_constraints(cls, data):
        if isinstance(data, dict) and isinstance(data.get("constraints"), dict):
            data = {**data, "constraints": _constraints_from_mapping(data["constraints"])}
        if isinstance(data, dict) and isinstance(data.get("constraints"), list):
            data = {**data, "constraints": [_unwrap_constraint(c) for c in data["constraints"]]}
        return data

    @field_validator("output_name")
    @classmethod
    def _snake(cls, v: str) -> str:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", v):
            raise ValueError("output_name must be snake_case: [a-z][a-z0-9_]*")
        return v


class SpecProblem(BaseModel):
    where: str
    problem: str


def predicate_columns(predicate: str) -> set[str]:
    """Column names a predicate references. Raises ValueError if it isn't a single boolean expression. The text goes
    through guards.check_expression first (no comments, ';', subqueries, forbidden functions, paren escapes), the same
    gate every LLM-written fragment passes before the checker places it into SQL."""
    from agent.guards import check_expression
    res = check_expression(predicate)
    if not res.allowed:
        raise ValueError(res.reason)
    try:
        tree = sqlglot.parse_one(f"SELECT 1 WHERE {predicate}", read="databricks")
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"does not parse: {str(e).splitlines()[0][:120]}") from e
    where = tree.args.get("where")
    if where is None:
        raise ValueError("not a boolean expression")
    cond = where.this
    if any(cond.find_all(exp.Subquery, exp.Select)):
        raise ValueError("subqueries are not allowed in predicates")
    boolean_nodes = (exp.Predicate, exp.Connector, exp.Not, exp.Boolean, exp.Paren, exp.Is, exp.In, exp.Between)
    if not isinstance(cond, boolean_nodes):
        raise ValueError(f"not a boolean expression: {cond.sql()[:80]}")
    return {c.name.lower() for c in cond.find_all(exp.Column)}


def validate_spec(spec: RequestSpec, known_columns: set[str] | None = None) -> list[SpecProblem]:
    """Problems that make a spec uncheckable. `known_columns` = source + output columns, lower case."""
    problems: list[SpecProblem] = []
    known = {c.lower() for c in known_columns} if known_columns else None

    def unknown(where: str, cols: set[str] | list[str]) -> None:
        if known is None:
            return
        missing = sorted({c.lower() for c in cols} - known)
        if missing:
            problems.append(SpecProblem(where=where, problem=f"unknown column(s): {', '.join(missing)}"))

    for i, c in enumerate(spec.constraints):
        where = f"constraints[{i}] {c.kind}"
        if isinstance(c, (RowsExcluded, RowsKept)):
            try:
                unknown(where, predicate_columns(c.predicate))
            except ValueError as e:
                problems.append(SpecProblem(where=where, problem=f"predicate {c.predicate!r}: {e}"))
        elif isinstance(c, (NotNullKept, TimeRange, ValueRange)):
            unknown(where, [c.column])
            if isinstance(c, TimeRange) and c.start > c.end:
                problems.append(SpecProblem(where=where, problem="start is after end"))
            if isinstance(c, ValueRange) and c.min is None and c.max is None:
                problems.append(SpecProblem(where=where, problem="needs min or max"))
        elif isinstance(c, (ColumnsPresent, GrainUnique)):
            if not c.columns:
                problems.append(SpecProblem(where=where, problem="empty column list"))
    if not spec.grain:
        problems.append(SpecProblem(where="grain", problem="grain must list at least one column"))
    if not spec.source_tables:
        problems.append(SpecProblem(where="source_tables", problem="name at least one fully qualified source table"))
    return problems
