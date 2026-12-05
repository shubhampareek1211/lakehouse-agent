"""Docs tools: Unity Catalog comments and tags, on sandbox objects only (agent.guards.check_target)."""
import re

from pydantic import BaseModel
from sqlglot import exp

from agent.guards import check_target
from mcp_server.databricks_client import client
from mcp_server.tools.common import log_event, tool

_TAG = re.compile(r"[A-Za-z0-9_\-:. ]{1,64}")


class DocsResult(BaseModel):
    ok: bool
    target: str
    error: str | None = None
    blocked: bool = False


def _literal(text: str) -> str:
    return exp.Literal.string(text).sql(dialect="databricks")


def _split(target: str) -> tuple[str, str | None]:
    parts = target.split(".")
    return ".".join(f"`{p}`" for p in parts[:3]), (parts[3] if len(parts) == 4 else None)


@tool(read_only=False)
def set_comment(target: str, text: str) -> DocsResult:
    """Set the comment of a sandbox table (catalog.sandbox.table) or column (catalog.sandbox.table.column)."""
    g = check_target(target)
    if not g.allowed:
        log_event("guard_blocked", {"tool": "set_comment", "target": target, "reason": g.reason})
        return DocsResult(ok=False, target=target, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    table, column = _split(g.targets[0])
    sql = (f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {_literal(text[:1000])}" if column
           else f"COMMENT ON TABLE {table} IS {_literal(text[:1000])}")
    r = client().sql(sql, raise_on_error=False, max_rows=1)
    return DocsResult(ok=r.error is None, target=g.targets[0], error=r.error)


@tool(read_only=False)
def set_tags(target: str, tags: dict[str, str]) -> DocsResult:
    """Set Unity Catalog tags (e.g. {"domain": "mobility", "pii": "false"}) on a sandbox table or column."""
    g = check_target(target)
    if not g.allowed:
        log_event("guard_blocked", {"tool": "set_tags", "target": target, "reason": g.reason})
        return DocsResult(ok=False, target=target, error=f"BLOCKED by guard: {g.reason}", blocked=True)
    bad = [k for k, v in tags.items() if not (_TAG.fullmatch(k) and _TAG.fullmatch(str(v)))]
    if bad or not tags:
        return DocsResult(ok=False, target=target, error=f"invalid tag keys/values: {bad or 'none given'}")
    table, column = _split(g.targets[0])
    pairs = ", ".join(f"{_literal(k)} = {_literal(str(v))}" for k, v in tags.items())
    sql = (f"ALTER TABLE {table} ALTER COLUMN `{column}` SET TAGS ({pairs})" if column
           else f"ALTER TABLE {table} SET TAGS ({pairs})")
    r = client().sql(sql, raise_on_error=False, max_rows=1)
    return DocsResult(ok=r.error is None, target=g.targets[0], error=r.error)
