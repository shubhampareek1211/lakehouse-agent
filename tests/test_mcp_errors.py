"""A tool that fails must reach the agent as an MCP error with the real message (12/10). Before, the ToolError model
didn't fit the tool's output schema and the client replaced the message with a schema-validation error. Offline: the
failing call is refused by argument checks before any Databricks call."""
import asyncio

from fastmcp import Client

from mcp_server import server
from mcp_server.tools import pipelines
from mcp_server.tools.common import ToolError


def test_a_failing_tool_is_an_mcp_error_with_its_message():
    async def call():
        async with Client(server.mcp) as c:
            return await c.call_tool("read_pipeline_file", {"which": "dev", "folder": "etc", "file_name": "x.sql"},
                                     raise_on_error=False)
    r = asyncio.run(call())
    assert r.is_error
    text = r.content[0].text
    assert "folder must be bronze/silver/gold/analyst" in text and "Fix the arguments" in text
    assert "required property" not in text


def test_in_process_callers_still_get_the_tool_error_model():
    out = pipelines.read_pipeline_file("dev", "etc", "x.sql")
    assert isinstance(out, ToolError) and "folder must be" in out.error
