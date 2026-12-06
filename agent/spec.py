"""RequestSpec: the analyst's request as typed, checkable constraints (brief §6).

The LLM only fills in these fields; code in agent/checker/constraints.py turns each constraint into check SQL.
Predicates are SQL boolean expressions, validated here with sqlglot (they must parse, be boolean-shaped, contain
no subquery, and reference only known columns when a column list is given).
"""
import re
from datetime import date
from typing import Annotated, Literal

import sqlglot
from pydantic import BaseModel, Field, field_validator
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


class RequestSpec(BaseModel):
    goal: str = Field(description="One line: what the analyst wants")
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
    verbatim_request: str = Field(description="The analyst's request, exactly as typed. Never edited.")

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
