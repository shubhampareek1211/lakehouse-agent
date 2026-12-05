"""Run one ADK agent in a fresh session (pattern from Pulse's run_agent), against our own MCP server.

The agent's tools come from McpToolset pointed at this app's /mcp over loopback, with the run id in a header so
the MCP server attributes every tool call to the run. Token usage from each model response goes into ctx.usage.
"""
import asyncio
import json
import os
import time

from google.adk.agents import LlmAgent
from google.adk.agents.run_config import RunConfig
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.adk.tools.mcp_tool.mcp_session_manager import StreamableHTTPConnectionParams
from google.adk.tools.mcp_tool.mcp_toolset import McpToolset
from google.genai import types
from pydantic import BaseModel

import config
from agent.context import RunContext
from mcp_server.server import READ_TOOLS, WRITE_TOOLS

READ_ONLY = [f.__name__ for f in READ_TOOLS]
ALL_TOOLS = READ_ONLY + [f.__name__ for f in WRITE_TOOLS]


def mcp_url() -> str:
    return os.environ.get("MCP_URL") or f"http://127.0.0.1:{os.environ.get('PORT', '8080')}/mcp/"


def toolset(ctx: RunContext, tools: list[str], eval_cache: bool = False) -> McpToolset:
    headers = {"Authorization": f"Bearer {config.MCP_TOKEN}", "X-Run-Id": ctx.run_id}
    if eval_cache:
        headers["X-Eval-Cache"] = "1"
    return McpToolset(connection_params=StreamableHTTPConnectionParams(url=mcp_url(), headers=headers, timeout=60,
                                                                       sse_read_timeout=1800),
                      tool_filter=tools)


def _short(x, limit: int = 300) -> str:
    s = x if isinstance(x, str) else json.dumps(x, default=str)
    return s if len(s) <= limit else s[:limit] + "…"


async def run_agent(agent: LlmAgent, prompt: str, ctx: RunContext, max_llm_calls: int = 40,
                    timeout_s: float = 600) -> str:
    """Run `agent` once on `prompt`; stream tool calls into the run timeline; return the final text."""
    svc = InMemorySessionService()
    runner = Runner(agent=agent, app_name="lakehouse", session_service=svc)
    session = await svc.create_session(app_name="lakehouse", user_id="agent")
    msg = types.Content(role="user", parts=[types.Part(text=prompt)])
    final = ""
    t_call = time.monotonic()

    async def loop():
        nonlocal final, t_call
        async for ev in runner.run_async(user_id="agent", session_id=session.id, new_message=msg,
                                         run_config=RunConfig(max_llm_calls=max_llm_calls)):
            um = getattr(ev, "usage_metadata", None)
            if um and (um.prompt_token_count or um.candidates_token_count):
                ctx.usage.add(str(agent.model.model if hasattr(agent.model, "model") else agent.model),
                              um.prompt_token_count or 0,
                              (um.candidates_token_count or 0) + (getattr(um, "thoughts_token_count", 0) or 0),
                              time.monotonic() - t_call)
                t_call = time.monotonic()
            for fc in ev.get_function_calls() or []:
                await ctx.event("tool_call", {"agent": ev.author, "tool": fc.name,
                                              "args": _short(dict(fc.args or {}), 600)})
            for fr in ev.get_function_responses() or []:
                await ctx.event("tool_result", {"agent": ev.author, "tool": fr.name,
                                                "result": _short(fr.response, 600)})
            if ev.is_final_response() and ev.content and ev.content.parts:
                final = "".join(p.text or "" for p in ev.content.parts if not getattr(p, "thought", False))

    await asyncio.wait_for(loop(), timeout=timeout_s)
    return final


def parse(model: type[BaseModel], text: str) -> BaseModel:
    text = text.strip()
    if text.startswith("```"):
        text = text.strip("`").removeprefix("json").strip()
    start, end = text.find("{"), text.rfind("}")
    return model.model_validate_json(text[start:end + 1] if start >= 0 else text)
