"""Memory across sessions: diagnosed issues and their fixes, in agent_ops.findings (append-only)."""
import uuid

from pydantic import BaseModel

import config
from mcp_server.databricks_client import client
from mcp_server.tools.common import current_run_id, tool


class Finding(BaseModel):
    finding_id: str
    ts: str | None = None
    category: str
    summary: str
    root_cause: str = ""
    fix: str = ""
    tables: list[str] = []
    run_id: str | None = None


class FindingRecorded(BaseModel):
    ok: bool
    finding_id: str


class FindingSearch(BaseModel):
    query: str
    findings: list[Finding] = []
    truncated: bool = False


@tool(read_only=False)
def record_finding(category: str, summary: str, root_cause: str = "", fix: str = "",
                   tables: list[str] | None = None) -> FindingRecorded:
    """Remember a diagnosed issue and how it was fixed, for future investigations. category: e.g.
    schema_drift, type_change, duplicate_file, null_spike, bad_join_key, missing_partition, late_data, other."""
    return save_finding(category, summary, root_cause, fix, tables, run_id=current_run_id())


def save_finding(category: str, summary: str, root_cause: str = "", fix: str = "", tables: list[str] | None = None,
                 *, run_id: str | None) -> FindingRecorded:
    """For trusted callers (agent/promote.py after a human approval), which know the run id; the MCP tool above
    takes it from the request headers only, so the model can't attribute a finding to another run."""
    f = Finding(finding_id=str(uuid.uuid4()), category=category, summary=summary[:500], root_cause=root_cause[:1500],
                fix=fix[:1500], tables=tables or [], run_id=run_id)
    client().ops_insert("findings", [{"finding_id": f.finding_id, "category": category, "summary": f.summary,
                                      "payload": f.model_dump_json()}])
    return FindingRecorded(ok=True, finding_id=f.finding_id)


@tool()
def search_past_findings(query: str) -> FindingSearch:
    """Past findings whose category, summary or details mention any word of `query` (most recent first, max 5)."""
    words = [w for w in query.lower().split() if len(w) > 2][:6] or [query.lower()]
    cond = " OR ".join(f"lower(concat_ws(' ', category, summary, payload)) LIKE :w{i}" for i in range(len(words)))
    res = client().sql(f"SELECT payload, CAST(ts AS STRING) FROM {config.AGENT_OPS}.findings WHERE {cond} "
                       f"ORDER BY ts DESC LIMIT 5", {f"w{i}": f"%{w}%" for i, w in enumerate(words)}, max_rows=5)
    return FindingSearch(query=query, findings=[Finding.model_validate_json(p).model_copy(update={"ts": ts})
                                                for p, ts in res.rows])
