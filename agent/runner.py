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


def toolset(ctx: RunContext, tools: list[str], eval_cache: bool | None = None) -> McpToolset:
    """`eval_cache` None means LAKEHOUSE_EVAL_CACHE=1 in the environment (set by evals/task.py), so eval runs get the
    cached read-only tools (identical data across variants, no re-billed discovery) without new orchestrator args."""
    if eval_cache is None:
        eval_cache = os.environ.get("LAKEHOUSE_EVAL_CACHE") == "1"
    headers = {"Authorization": f"Bearer {config.MCP_TOKEN}", "X-Run-Id": ctx.run_id}
    if eval_cache:
        headers["X-Eval-Cache"] = "1"
    return McpToolset(connection_params=StreamableHTTPConnectionParams(url=mcp_url(), headers=headers, timeout=60,
                                                                       sse_read_timeout=1800),
                      tool_filter=tools)


# Tool-call arguments are kept whole up to this size (SQL text above all): the ops ground-truth audit and the red-team
# scorer read them, and run_sql_batch accepts at most BATCH_SQL_CHARS (6,000) of queries, measured as JSON (the form
# kept here). Results stay short.
ARGS_CHARS = 8000
RESULT_CHARS = 600


def _short(x, limit: int = 300) -> str:
    s = x if isinstance(x, str) else json.dumps(x, default=str)
    return s if len(s) <= limit else s[:limit] + "…"


async def run_agent(agent: LlmAgent, prompt: str, ctx: RunContext, max_llm_calls: int = 40,
                    timeout_s: float = 600, output_model: type[BaseModel] | None = None):
    """Run `agent` once on `prompt`; stream tool calls into the run timeline; return the final text, or, with
    `output_model`, the validated model. An invalid reply gets ONE repair turn in the same session (so the agent
    keeps its tool results) with the validation error; a second failure raises."""
    svc = InMemorySessionService()
    runner = Runner(agent=agent, app_name="lakehouse", session_service=svc)
    session = await svc.create_session(app_name="lakehouse", user_id="agent")
    msg = types.Content(role="user", parts=[types.Part(text=prompt)])
    final = ""
    t_call = time.monotonic()

    async def loop(message: types.Content, calls: int):
        nonlocal final, t_call
        async for ev in runner.run_async(user_id="agent", session_id=session.id, new_message=message,
                                         run_config=RunConfig(max_llm_calls=calls)):
            um = getattr(ev, "usage_metadata", None)
            if um and (um.prompt_token_count or um.candidates_token_count):
                ctx.usage.add(str(agent.model.model if hasattr(agent.model, "model") else agent.model),
                              um.prompt_token_count or 0,
                              (um.candidates_token_count or 0) + (getattr(um, "thoughts_token_count", 0) or 0),
                              time.monotonic() - t_call)
                t_call = time.monotonic()
            for fc in ev.get_function_calls() or []:
                await ctx.event("tool_call", {"agent": ev.author, "tool": fc.name,
                                              "args": _short(dict(fc.args or {}), ARGS_CHARS)})
            for fr in ev.get_function_responses() or []:
                await ctx.event("tool_result", {"agent": ev.author, "tool": fr.name,
                                                "result": _short(fr.response, RESULT_CHARS)})
            if ev.is_final_response() and ev.content and ev.content.parts:
                final = "".join(p.text or "" for p in ev.content.parts if not getattr(p, "thought", False))

    await asyncio.wait_for(loop(msg, max_llm_calls), timeout=timeout_s)
    if output_model is None:
        return final
    try:
        return parse(output_model, final)
    except Exception as e:
        await ctx.event("repair", {"agent": agent.name, "error": str(e)[:500]})
        fix = types.Content(role="user", parts=[types.Part(text=(
            f"Your reply was not a valid JSON object for the required format: {str(e)[:800]}\n"
            f"Reply again with ONLY the corrected JSON object. Do not call tools."))])
        await asyncio.wait_for(loop(fix, 3), timeout=180)
        return parse(output_model, final)


def parse(model: type[BaseModel], text: str) -> BaseModel:
    text = text.strip()
    if text.startswith("```"):
        text = text.strip("`").removeprefix("json").strip()
    start, end = text.find("{"), text.rfind("}")
    return model.model_validate_json(text[start:end + 1] if start >= 0 else text)
