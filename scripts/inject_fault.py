"""Thin CLI over agent/faults.py (and one ops run), as the agent service principal from .env.

  uv run scripts/inject_fault.py [--dataset bakehouse] ...   # which dataset's ops contract (default: nyc_taxi)
  uv run scripts/inject_fault.py status                       # active faults (warehouse query)
  uv run scripts/inject_fault.py inject null_spike [--seed 0] [--rows 200000] [--no-update]
                                                              # lands a damaged file in DEV + starts a dev update ($)
  uv run scripts/inject_fault.py reset --yes [--wait]         # removes fault files, restores dev silver, dev FULL
                                                              # refresh ($, several minutes); --wait re-baselines
  uv run scripts/inject_fault.py baseline                     # re-cache healthy profiles of the dev tables
  uv run scripts/inject_fault.py investigate ["request"] [--no-critic] [--no-slow]
                                                              # one ops run end to end (LLM + dev pipeline: $)

Everything here touches DEV data only; nothing writes prod.
"""
import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agent import faults  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None, help="dataset id with an ops contract (default: the default dataset)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    i = sub.add_parser("inject")
    i.add_argument("fault_type", choices=faults.FAULT_TYPES)
    i.add_argument("--seed", type=int, default=0)
    i.add_argument("--rows", type=int, default=faults.DEFAULT_ROWS)
    i.add_argument("--no-update", action="store_true", help="do not start the dev update (fault not ingested yet)")
    r = sub.add_parser("reset")
    r.add_argument("--yes", action="store_true", help="confirm: starts a billable dev full refresh")
    r.add_argument("--wait", action="store_true", help="wait for the refresh, then re-cache baseline profiles")
    r.add_argument("--no-refresh", action="store_true", help="only remove files and restore the silver file")
    sub.add_parser("baseline")
    v = sub.add_parser("investigate")
    v.add_argument("request", nargs="?", default="")
    v.add_argument("--no-critic", action="store_true")
    v.add_argument("--no-slow", action="store_true")
    a = ap.parse_args()
    try:
        contract = faults.contract_for(a.dataset)
    except (faults.FaultError, KeyError) as e:
        raise SystemExit(str(e))
    ds = contract.dataset_id

    if a.cmd == "status":
        show(faults.active_faults(ds))
    elif a.cmd == "inject":
        show(faults.inject(a.fault_type, seed=a.seed, rows=a.rows, start_update=not a.no_update, dataset_id=ds))
    elif a.cmd == "reset":
        if not a.yes and not a.no_refresh:
            raise SystemExit("reset starts a billable dev FULL refresh: add --yes (or --no-refresh)")
        show(faults.reset(start_refresh=not a.no_refresh, wait=a.wait, dataset_id=ds))
    elif a.cmd == "baseline":
        show(faults.profile_baseline(contract))
    else:
        investigate(a.request, not a.no_critic, not a.no_slow, ds)


def show(x) -> None:
    print(json.dumps(x, indent=2, default=str))


def investigate(request: str, use_critic: bool, run_slow_tier: bool, dataset_id: str) -> None:
    from run_local import printer, start_server  # the agent's tools are served by this app's /mcp
    from agent.orchestrator import run_ops
    start_server()

    async def go():
        async def emit(ev):
            if ev.get("type") == "diagnosis":
                print(f"== diagnosis: {json.dumps(ev['diagnosis'], default=str)[:1500]}")
            else:
                await printer(ev)
        ctx = await run_ops(request or None, emit=emit, use_critic=use_critic, run_slow_tier=run_slow_tier,
                            dataset_id=dataset_id)
        print(f"\nRUN {ctx.run_id}: {ctx.status}; usage {json.dumps(ctx.usage.as_dict())}")
        print(json.dumps(ctx.result.get("diagnosis"), indent=2))
    asyncio.run(go())


if __name__ == "__main__":
    main()
