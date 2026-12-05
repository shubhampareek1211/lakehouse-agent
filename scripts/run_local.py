"""Drive the agent from the terminal (no UI): starts this app's server in a thread for /mcp, then runs.

  uv run scripts/run_local.py build "Create a daily table of airport pickups ..."      # spec -> build
  uv run scripts/run_local.py explore "How many trips in March 2024 had a negative fare?"
  uv run scripts/run_local.py build "..." --no-slow --no-critic
"""
import argparse
import asyncio
import json
import os
import socket
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def start_server() -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    os.environ["PORT"] = str(port)
    import uvicorn
    from app import app
    threading.Thread(target=uvicorn.run, args=(app,), kwargs={"host": "127.0.0.1", "port": port, "log_level": "warning"},
                     daemon=True).start()
    import httpx
    for _ in range(50):
        try:
            if httpx.get(f"http://127.0.0.1:{port}/health").status_code == 200:
                return
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server did not start")


async def printer(event: dict) -> None:
    kind = event.get("type")
    if kind == "tool_call":
        print(f"  [r{event['round']}] {event['tool']}({event['args'][:140]})")
    elif kind == "checks":
        for c in event["checks"]:
            print(f"  [r{event['round']}] {'PASS' if c['passed'] else 'FAIL'} {c['name']}: {c['details'][:150]}")
    elif kind == "critic":
        print(f"  [r{event['round']}] CRITIC {event['verdict']}: {event.get('summary', '')}")
        for i in event.get("issues", []):
            print(f"      {i['severity']}: {i['location']}: {i['issue'][:160]}")
    elif kind == "stage":
        print(f"-- {event['text']}")
    elif kind in ("spec", "artifacts", "done"):
        print(f"== {kind}: {json.dumps({k: v for k, v in event.items() if k not in ('type', 'round')}, default=str)[:1500]}")


async def main(args) -> None:
    from agent import orchestrator
    if args.mode == "explore":
        ctx = await orchestrator.run_explore(args.text, emit=printer)
    else:
        ctx, problems = await orchestrator.propose_spec(args.text, emit=printer)
        if problems:
            print("SPEC PROBLEMS:", problems)
        ctx = await orchestrator.run_build(ctx.run_id, ctx.spec, emit=printer, use_critic=not args.no_critic,
                                           run_slow_tier=not args.no_slow)
    print(f"\nRUN {ctx.run_id}: {ctx.status}; usage {json.dumps(ctx.usage.as_dict())}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "explore"])
    ap.add_argument("text")
    ap.add_argument("--no-critic", action="store_true")
    ap.add_argument("--no-slow", action="store_true")
    a = ap.parse_args()
    start_server()
    asyncio.run(main(a))
