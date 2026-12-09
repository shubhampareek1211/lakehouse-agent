"""Close runs left "waiting on a person" by evals and tests from before sessions existed (one-off cleanup).

  uv run python scripts/close_stale_runs.py              # dry run: counts and the first few run ids, writes nothing
  uv run python scripts/close_stale_runs.py --apply      # move them to 'discarded' (appends status rows)

A run qualifies if it belongs to no web session (created before 12/8, when sessions began, or by an eval) and is
still in created / awaiting_spec_confirmation / awaiting_approval / escalated. Promoted, rolled back, rejected,
resolved, answered and failed runs are never touched. 'discarded' is hidden from History by default and never counts
as waiting; the runs and their full records stay in agent_ops (append-only), so nothing is lost. Runs as agent-sp.
"""
import argparse
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402
from agent.context import StateError, transition  # noqa: E402
from agent.session_memory import remembers  # noqa: E402
from mcp_server.databricks_client import client  # noqa: E402

STALE = ("created", "awaiting_spec_confirmation", "awaiting_approval", "escalated")
REASON = "pre-session eval/test run: closed by scripts/close_stale_runs.py (never for approval)"


def stale_runs() -> list[tuple[str, str, str, str | None]]:
    """(run_id, mode, status, session_id) of every run that qualifies."""
    marks = ", ".join(f"'{s}'" for s in STALE)
    rows = client().sql(f"SELECT run_id, mode, status, get_json_object(payload, '$.session_id') "
                        f"FROM {config.AGENT_OPS}.runs_current WHERE status IN ({marks}) ORDER BY ts",
                        max_rows=5000).rows
    return [(r, m, s, sid) for r, m, s, sid in rows if not remembers(sid)]  # a real web session's runs stay


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--apply", action="store_true", help="write the status changes (default: dry run)")
    a = ap.parse_args()
    runs = stale_runs()
    print(f"{len(runs)} run(s) to close:", dict(Counter((m, s) for _, m, s, _ in runs)))
    for r in runs[:5]:
        print("  e.g.", r[0], r[2])
    if not a.apply:
        print("Dry run: nothing written. Add --apply to close them.")
        return
    done, failed = 0, []
    for run_id, _, status, _ in runs:
        try:
            transition(run_id, {status}, "discarded", reason=REASON)
            done += 1
        except (StateError, KeyError) as e:  # changed since the listing: leave it
            failed.append(f"{run_id}: {e}")
    print(f"Closed {done} run(s).", f"Skipped {len(failed)}: {failed[:5]}" if failed else "")


if __name__ == "__main__":
    main()
