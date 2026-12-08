"""Compare two sets of eval logs on effort and outcome, per kind: tool calls, model turns, tokens, cost, latency.

  uv run python evals/compare_runs.py --before logs/base_tools logs/m4b --after logs/after_tools [--out FILE]

For each kind, the newest log per (task, task args) in each set is used (same rule as report.py), critic-on arm
only. "Gemini turns" are the builder-family model's calls (spec reader, builder, explorer, investigator); critic
calls are counted separately. Passing uses report.py's primary scorer for the kind (spec: mean field accuracy).
"""
import argparse
import sys
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from evals.report import ORDER, PRIMARY, _critic, _kind, _prices, run_dollars  # noqa: E402

AGENT_MODEL = "gemini-3.5-flash"


def _logs(paths: list[str]):
    from inspect_ai.log import list_eval_logs, read_eval_log
    files = []
    for p in paths:
        files += list_eval_logs(p) if Path(p).is_dir() else [p]
    newest: dict = {}
    for f in files:
        log = read_eval_log(f)
        kind = _kind(log)
        if kind is None or not _critic(log):
            continue
        if kind not in newest or str(log.eval.created) > str(newest[kind].eval.created):
            newest[kind] = log
    return newest


def _sample(log, s, kind: str, prices: dict) -> dict:
    rec = (s.store or {}).get("run") or {}
    usage = rec.get("usage") or {}
    tok = usage.get("tokens") or {}
    agent = {k: v for k, v in tok.items() if AGENT_MODEL in k and "pro" not in k}
    critic = {k: v for k, v in tok.items() if k not in agent}
    sc = s.scores or {}
    primary = sc.get(PRIMARY[kind])
    if kind == "spec":
        passed = float(primary.value) if primary is not None and isinstance(primary.value, (int, float)) else 0.0
    else:
        passed = 1.0 if primary is not None and primary.answer == "pass" else 0.0
    stats = (sc.get("run_stats").metadata or {}) if sc.get("run_stats") else {}
    return {"passed": passed, "tool_calls": rec.get("tool_calls") or 0,
            "turns": sum(v.get("calls", 0) for v in agent.values()),
            "agent_in": sum(v.get("in", 0) for v in agent.values()),
            "critic_calls": sum(v.get("calls", 0) for v in critic.values()),
            "tokens": usage.get("total_tokens") or 0,
            "dollars": run_dollars(stats, prices) if stats else None,
            "latency": rec.get("latency_s") or 0, "warehouse": rec.get("warehouse_seconds") or 0,
            "error": bool(rec.get("error"))}


def summarize(paths: list[str]) -> dict:
    prices = _prices()
    out = {}
    for kind, log in _logs(paths).items():
        rows = [_sample(log, s, kind, prices) for s in log.samples or []]
        dollars = [r["dollars"] for r in rows if r["dollars"] is not None]
        out[kind] = {"runs": len(rows), "passed": mean(r["passed"] for r in rows),
                     "tool_calls": mean(r["tool_calls"] for r in rows), "turns": mean(r["turns"] for r in rows),
                     "agent_in": mean(r["agent_in"] for r in rows), "tokens": mean(r["tokens"] for r in rows),
                     "dollars": mean(dollars) if dollars else None, "latency": mean(r["latency"] for r in rows),
                     "warehouse": mean(r["warehouse"] for r in rows), "errors": sum(r["error"] for r in rows),
                     "log": Path(log.location).name}
    return out


def table(before: dict, after: dict) -> str:
    def f(v, fmt):
        return "n/a" if v is None else fmt.format(v)

    def delta(b, a):
        return "" if not b or a is None else f" ({100 * (a - b) / b:+.0f}%)"
    metrics = [("runs", "{:.0f}"), ("passed", "{:.0%}"), ("tool_calls", "{:.1f}"), ("turns", "{:.1f}"),
               ("agent_in", "{:,.0f}"), ("tokens", "{:,.0f}"), ("dollars", "${:.3f}"), ("latency", "{:.0f}s"),
               ("warehouse", "{:.0f}s"), ("errors", "{:.0f}")]
    names = {"passed": "pass rate (spec: field accuracy)", "tool_calls": "tool calls / run",
             "turns": "agent model turns / run", "agent_in": "agent input tokens / run", "tokens": "all tokens / run",
             "dollars": "cost / run", "latency": "latency / run", "warehouse": "warehouse s / run"}
    lines = []
    for kind in ORDER:
        if kind not in before and kind not in after:
            continue
        b, a = before.get(kind, {}), after.get(kind, {})
        lines += [f"\n### {kind}  (before: {b.get('log', '-')}; after: {a.get('log', '-')})", "",
                  "| metric | before | after |", "|---|---|---|"]
        for m, fmt in metrics:
            bv, av = b.get(m), a.get(m)
            d = delta(bv, av) if m not in ("runs", "passed", "errors") else ""
            lines.append(f"| {names.get(m, m)} | {f(bv, fmt)} | {f(av, fmt)}{d} |")
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--before", nargs="+", required=True)
    ap.add_argument("--after", nargs="+", required=True)
    ap.add_argument("--out")
    a = ap.parse_args()
    text = table(summarize(a.before), summarize(a.after))
    print(text)
    if a.out:
        Path(a.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
