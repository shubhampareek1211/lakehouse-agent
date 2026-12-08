"""Instruction text shared by several agents. No imports: agent/ops.py builds its instruction at import time and
must not pull in ADK, so shared rules live here rather than in agent/runner.py."""

# Gemini can return several function calls in one reply; ADK runs them concurrently (asyncio.gather) and FastMCP runs
# our sync tools in worker threads, so independent calls cost one model turn instead of one each. In M4 the agents
# made one call per turn, and every turn re-sends the whole conversation.
PARALLEL_CALLS = ("Tool calls that don't depend on each other's results belong in ONE turn: put several function "
                  "calls in the same reply and they run in parallel, saving a full round trip (every turn re-sends "
                  "the whole conversation). Chain calls only when one needs another's result.")
