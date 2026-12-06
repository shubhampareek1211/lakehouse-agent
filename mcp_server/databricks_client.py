"""The one place that talks to Databricks for the agent (brief §5). Always as agent-sp (or promoter-sp for promote).

  sql(statement, params)      Statement Execution API, named parameters, row cap + truncated flag, timing
  ops_insert(table, rows)     batched append to <catalog>.agent_ops.<table> (parameterized)
  files / pipelines helpers   dev-pipeline folder writes, updates, event log

Every call adds its wall-clock seconds to `usage`, so a run can report warehouse time.
"""
import json
import threading
import time
from datetime import datetime, timezone
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import UpdateInfoState
from databricks.sdk.service.sql import Disposition, Format, StatementParameterListItem, StatementState
from databricks.sdk.service.workspace import ImportFormat
from pydantic import BaseModel

import config


class QueryResult(BaseModel):
    columns: list[str] = []
    rows: list[list[Any]] = []
    row_count: int = 0
    truncated: bool = False
    seconds: float = 0.0
    error: str | None = None


class SqlError(RuntimeError):
    pass


# Bumped on every statement that may write (anything but SELECT/WITH/DESCRIBE/SHOW/EXPLAIN). The app's history cache
# is valid while this is unchanged, so viewers polling History never wake the warehouse between runs.
_READ_WORDS = ("SELECT", "WITH", "DESCRIBE", "SHOW", "EXPLAIN")
_write_generation = 0


def write_generation() -> int:
    return _write_generation


class DatabricksClient:
    def __init__(self, identity: str = "agent"):
        # Strict: an unknown value must never fall through to the more privileged promoter identity.
        if identity == "agent":
            creds = config.agent_identity()
        elif identity == "promoter":
            creds = config.promoter_identity()
        else:
            raise ValueError(f"identity must be 'agent' or 'promoter', got {identity!r}")
        self.w = WorkspaceClient(**creds, auth_type="oauth-m2m")
        self.identity = identity
        self.usage = {"sql_statements": 0, "sql_seconds": 0.0, "pipeline_seconds": 0.0}
        self._lock = threading.Lock()

    # ------------------------------------------------------------------------------------------------ SQL
    def sql(self, statement: str, params: dict[str, Any] | None = None, max_rows: int = config.MAX_RESULT_ROWS,
            timeout_s: float = 300, raise_on_error: bool = True) -> QueryResult:
        global _write_generation
        if not statement.lstrip().upper().startswith(_READ_WORDS):
            _write_generation += 1
        t0 = time.monotonic()
        plist = [StatementParameterListItem(name=k, value=None if v is None else str(v)) for k, v in
                 (params or {}).items()]
        r = self.w.statement_execution.execute_statement(
            warehouse_id=config.WAREHOUSE_ID, statement=statement, parameters=plist or None,
            row_limit=max_rows + 1, disposition=Disposition.INLINE, format=Format.JSON_ARRAY, wait_timeout="30s")
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
            if time.monotonic() - t0 > timeout_s:
                self.w.statement_execution.cancel_execution(r.statement_id)
                raise SqlError(f"statement timed out after {timeout_s:.0f}s")
            time.sleep(1.5)
            r = self.w.statement_execution.get_statement(r.statement_id)
        seconds = time.monotonic() - t0
        with self._lock:
            self.usage["sql_statements"] += 1
            self.usage["sql_seconds"] += seconds
        if r.status.state != StatementState.SUCCEEDED:
            msg = r.status.error.message if r.status.error else str(r.status.state)
            if raise_on_error:
                raise SqlError(msg)
            return QueryResult(error=msg, seconds=round(seconds, 2))
        cols = [c.name for c in (r.manifest.schema.columns or [])] if r.manifest and r.manifest.schema else []
        rows = (r.result.data_array if r.result and r.result.data_array else [])
        return QueryResult(columns=cols, rows=rows[:max_rows], row_count=min(len(rows), max_rows),
                           truncated=len(rows) > max_rows, seconds=round(seconds, 2))

    def scalar(self, statement: str, params: dict | None = None) -> Any:
        res = self.sql(statement, params, max_rows=1)
        return res.rows[0][0] if res.rows else None

    # ------------------------------------------------------------------------------------------------ agent_ops
    def ops_insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        """Append rows to agent_ops.<table> in one parameterized INSERT. dict/list values are stored as JSON.
        A 'ts' key left out gets the current UTC time."""
        if not rows:
            return
        cols = list(rows[0].keys()) if "ts" in rows[0] else list(rows[0].keys()) + ["ts"]
        values, params = [], {}
        now = datetime.now(timezone.utc).isoformat()
        for i, row in enumerate(rows):
            marks = []
            for c in cols:
                v = row.get(c, now if c == "ts" else None)
                if isinstance(v, (dict, list)):
                    v = json.dumps(v, default=str)
                key = f"p{i}_{c}"
                params[key] = v
                marks.append(f"CAST(:{key} AS TIMESTAMP)" if c == "ts" else f":{key}")
            values.append(f"({', '.join(marks)})")
        self.sql(f"INSERT INTO {config.AGENT_OPS}.{table} ({', '.join(cols)}) VALUES {', '.join(values)}",
                 params, max_rows=1)

    # ------------------------------------------------------------------------------------------------ files
    def write_file(self, path: str, text: str) -> None:
        self.w.workspace.upload(path, text.encode(), format=ImportFormat.RAW, overwrite=True)

    def delete_file(self, path: str) -> None:
        self.w.workspace.delete(path)

    def list_files(self, folder: str) -> list[str]:
        return [o.path for o in self.w.workspace.list(folder)]

    # ------------------------------------------------------------------------------------------------ pipelines
    def start_update(self, pipeline_id: str, validate_only: bool = False, full_refresh: bool = False) -> str:
        return self.w.pipelines.start_update(pipeline_id=pipeline_id, validate_only=validate_only,
                                             full_refresh=full_refresh).update_id

    def wait_update(self, pipeline_id: str, update_id: str, timeout_s: float = 1200) -> str:
        t0 = time.monotonic()
        done = {UpdateInfoState.COMPLETED, UpdateInfoState.FAILED, UpdateInfoState.CANCELED}
        while True:
            u = self.w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update
            if u.state in done:
                break
            if time.monotonic() - t0 > timeout_s:
                self.w.pipelines.stop(pipeline_id)
                return "TIMED_OUT"
            time.sleep(10)
        with self._lock:
            self.usage["pipeline_seconds"] += time.monotonic() - t0
        return u.state.value

    def events(self, pipeline_id: str, max_events: int = 200) -> list[dict]:
        """Newest first. Uses the REST endpoint directly: the SDK's PipelineEvent model drops the free-form
        `details` field, which is where flow metrics and expectation results live."""
        out: list[dict] = []
        query: dict[str, Any] = {"max_results": min(max_events, 250)}
        while len(out) < max_events:
            page = self.w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events", query=query)
            out += page.get("events", [])
            if not page.get("next_page_token"):
                break
            query = {"page_token": page["next_page_token"], "max_results": min(max_events - len(out), 250)}
        return out[:max_events]


_clients: dict[str, DatabricksClient] = {}


def client(identity: str = "agent") -> DatabricksClient:
    """Process-wide client per identity (created lazily, so imports never need credentials)."""
    if identity not in _clients:
        _clients[identity] = DatabricksClient(identity)
    return _clients[identity]
