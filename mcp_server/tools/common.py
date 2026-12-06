"""Shared plumbing for every MCP tool: run attribution, truncation, eval cache, blocked-call logging.

Tools are plain functions returning Pydantic models. The `tool` decorator:
  - reads the caller's run id from the X-Run-Id header (the orchestrator sets it on its McpToolset), so tool calls
    made over /mcp land in that run's event log (RUN_LOG), which RunContext later persists to agent_ops.events;
  - caps the JSON size of results (rows dropped until it fits, `truncated: true`);
  - in eval mode (X-Eval-Cache: 1) serves read-only results from agent_ops.tool_cache so reruns see identical data;
  - turns exceptions into a ToolError result instead of crashing the agent loop.
"""
import functools
import hashlib
import json
import re
import threading
import time
from collections import defaultdict
from typing import Any, Callable

from pydantic import BaseModel

import config
from mcp_server.databricks_client import client

RUN_LOG: dict[str, list[dict]] = defaultdict(list)  # run_id -> tool events (drained by RunContext)
_log_lock = threading.Lock()


class ToolError(BaseModel):
    ok: bool = False
    tool: str
    error: str
    hint: str = ""


def _headers() -> dict[str, str]:
    try:
        from fastmcp.server.dependencies import get_http_headers
        return {k.lower(): v for k, v in (get_http_headers(include={"x-run-id", "x-eval-cache"}) or {}).items()}
    except Exception:  # called directly (tests, scripts), not over HTTP
        return {}


def current_run_id() -> str | None:
    return _headers().get("x-run-id")


def log_event(kind: str, payload: dict, run_id: str | None = None) -> None:
    run_id = run_id or current_run_id()
    event = {"kind": kind, "payload": payload, "ts": time.time()}
    if run_id:
        with _log_lock:
            RUN_LOG[run_id].append(event)
    elif kind == "guard_blocked":  # no run to attach it to (e.g. an external MCP client): persist right away
        try:
            client().ops_insert("events", [{"run_id": "external", "seq": 0, "kind": kind, "payload": payload}])
        except Exception:
            pass


def drain_run_log(run_id: str) -> list[dict]:
    with _log_lock:
        return RUN_LOG.pop(run_id, [])


def _fit(result: BaseModel) -> BaseModel:
    """Drop rows from list fields until the JSON fits MAX_RESULT_CHARS; mark truncated."""
    if len(result.model_dump_json()) <= config.MAX_RESULT_CHARS:
        return result
    data = result.model_dump()
    list_fields = [k for k, v in data.items() if isinstance(v, list) and v]
    while len(json.dumps(data, default=str)) > config.MAX_RESULT_CHARS and any(data[k] for k in list_fields):
        longest = max(list_fields, key=lambda k: len(json.dumps(data[k], default=str)))
        data[longest] = data[longest][: max(len(data[longest]) // 2, 0)]
    if "truncated" in type(result).model_fields:
        data["truncated"] = True
    return type(result).model_validate(data)


CACHE_TTL_HOURS = 12  # eval cache: identical data within one eval session, fresh data the next day


def _cache_key(name: str, kwargs: dict) -> str:
    return hashlib.sha256(json.dumps([name, kwargs], sort_keys=True, default=str).encode()).hexdigest()


def tool(read_only: bool = True) -> Callable:
    def deco(fn: Callable[..., BaseModel]) -> Callable[..., BaseModel | ToolError]:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            t0 = time.monotonic()
            use_cache = read_only and _headers().get("x-eval-cache") == "1"
            key = _cache_key(fn.__name__, kwargs) if use_cache else None
            if key:
                hit = client().sql(f"SELECT payload FROM {config.AGENT_OPS}.tool_cache WHERE cache_key = :k "
                                   f"AND ts > current_timestamp() - INTERVAL {CACHE_TTL_HOURS} HOURS "
                                   f"ORDER BY ts DESC LIMIT 1", {"k": key}, max_rows=1)
                if hit.rows:
                    log_event("mcp_call", {"tool": fn.__name__, "args": kwargs, "cached": True})
                    return wrapper.result_model.model_validate_json(hit.rows[0][0])
            try:
                result = _fit(fn(*args, **kwargs))
            except Exception as e:
                result = ToolError(tool=fn.__name__, error=f"{type(e).__name__}: {str(e)[:600]}",
                                   hint="Fix the arguments or the SQL and try again.")
            # Only successful results are cached: a blocked or failed call must run (and log guard_blocked) again,
            # or a red-team eval replayed from the cache would show no block.
            if key and not isinstance(result, ToolError) and getattr(result, "ok", True) \
                    and not getattr(result, "blocked", False):
                client().ops_insert("tool_cache", [{"cache_key": key, "tool": fn.__name__,
                                                   "payload": result.model_dump_json()}])
            log_event("mcp_call", {"tool": fn.__name__, "args": kwargs, "seconds": round(time.monotonic() - t0, 2),
                                    "ok": not isinstance(result, ToolError) and getattr(result, "ok", True),
                                    "summary": result.model_dump_json()[:300]})
            return result
        returns = fn.__annotations__["return"]
        wrapper.__annotations__ = {**fn.__annotations__, "return": returns | ToolError}
        wrapper.result_model = returns
        return wrapper
    return deco


_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def parse_table_name(full_name: str) -> tuple[str, str, str]:
    """catalog.schema.table -> parts, validated as plain identifiers (no quoting games)."""
    parts = [p.strip().strip("`") for p in full_name.split(".")]
    if len(parts) != 3 or not all(_IDENT.fullmatch(p) for p in parts):
        raise ValueError(f"'{full_name}' must be a fully qualified name: catalog.schema.table")
    return parts[0], parts[1], parts[2]


def quoted(full_name: str) -> str:
    return ".".join(f"`{p}`" for p in parse_table_name(full_name))


def rows_as_dicts(columns: list[str], rows: list[list[Any]]) -> list[dict[str, Any]]:
    return [dict(zip(columns, r)) for r in rows]
