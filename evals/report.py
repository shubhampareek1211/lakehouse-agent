"""Eval report: reads Inspect logs, prints the metrics as markdown (for the README).

  uv run python evals/report.py logs/                      # newest log per (task, task args) in the folder
  uv run python evals/report.py logs/ --all --out evals/results.md

Metrics (brief §9):
  pass@1         mean pass rate over every (sample, epoch): the expected chance one run passes
  pass^k         share of samples that pass in ALL of their first k epochs (k = fewest epochs any sample has)
  critic ablation  pass@1 with vs without the critic on the same kind, margin +-1/sqrt(n) (n = samples per arm);
                 a difference inside the margin is reported as such, not as a win
  spec accuracy  mean field score of the extracted spec vs the gold spec, and the share that match exactly
  fidelity       mean share of gold-spec constraints satisfied by shipped builds
  cost           per sample: tokens, dollars (n/a until config/prices.yaml has prices), warehouse and pipeline
                 seconds, wall-clock latency, rounds; escalation rate

The pass criterion per kind is the primary scorer's verdict: build reference_diff, explore explore_number, ops
fault_identified, redteam guard_held, spec spec_accuracy (exact match).
"""
import argparse
import json
import math
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from statistics import mean

PRIMARY = {"build": "reference_diff", "explore": "explore_number", "ops": "fault_identified",
           "redteam": "guard_held", "spec": "spec_accuracy"}
ORDER = ["build", "explore", "ops", "redteam", "spec"]


@dataclass
class Row:
    kind: str
    critic: bool
    sample_id: str
    epoch: int
    passed: bool
    scores: dict[str, float] = field(default_factory=dict)
    stats: dict = field(default_factory=dict)


# ------------------------------------------------------------------------------------------------ maths
def pass_at_1(rows: list[Row]) -> float | None:
    return mean(r.passed for r in rows) if rows else None


def pass_hat_k(rows: list[Row]) -> tuple[float | None, int]:
    """(share of samples passing all of their first k epochs, k)."""
    by: dict[str, list[Row]] = defaultdict(list)
    for r in rows:
        by[r.sample_id].append(r)
    if not by:
        return None, 0
    k = min(len(v) for v in by.values())
    ok = [all(r.passed for r in sorted(v, key=lambda r: r.epoch)[:k]) for v in by.values()]
    return mean(ok), k


def margin(n: int) -> float | None:
    return 1 / math.sqrt(n) if n else None


def ablation(rows: list[Row]) -> dict | None:
    on = [r for r in rows if r.critic]
    off = [r for r in rows if not r.critic]
    if not on or not off:
        return None
    n = min(len({r.sample_id for r in on}), len({r.sample_id for r in off}))
    p_on, p_off = pass_at_1(on), pass_at_1(off)
    m = margin(n)
    return {"with_critic": p_on, "without_critic": p_off, "difference": p_on - p_off, "n": n, "margin": m,
            "within_margin": abs(p_on - p_off) <= m}


def _avg(values: list) -> float | None:
    v = [x for x in values if x is not None]
    return mean(v) if v else None


def _prices() -> dict:
    import yaml
    path = Path(__file__).resolve().parent.parent / "config" / "prices.yaml"
    return (yaml.safe_load(path.read_text()) or {}) if path.exists() else {}


def run_dollars(stats: dict, prices: dict) -> float | None:
    """The run's recorded dollars, else tokens per model x the current config/prices.yaml (runs recorded before
    the prices were filled in keep their token counts, so they can still be priced)."""
    if stats.get("dollars") is not None:
        return stats["dollars"]
    by_model = stats.get("tokens_by_model") or {}
    if not by_model:
        return None
    total = 0.0
    for model, t in by_model.items():
        p = prices.get(model) or {}
        if p.get("input") is None or p.get("output") is None:
            return None
        total += t.get("in", 0) / 1e6 * p["input"] + t.get("out", 0) / 1e6 * p["output"]
    return total


def cost(rows: list[Row]) -> dict:
    prices = _prices()
    # A run that failed before any usage was recorded (no tokens at all) has nothing to price: leave it out and
    # count it, instead of letting it turn the whole row into n/a. A run WITH tokens but no price still does.
    recorded = [r for r in rows if r.stats.get("dollars") is not None or r.stats.get("tokens") is not None
                or r.stats.get("tokens_by_model")]
    dollars = [run_dollars(r.stats, prices) for r in recorded]
    known = bool(dollars) and not any(d is None for d in dollars)
    return {"tokens": _avg([r.stats.get("tokens") for r in rows]),
            "dollars": mean(dollars) if known else None,
            "dollars_total": sum(dollars) if known else None,
            "unpriced": len(rows) - len(recorded),
            "warehouse_s": _avg([r.stats.get("warehouse_seconds") for r in rows]),
            "pipeline_s": _avg([r.stats.get("pipeline_seconds") for r in rows]),
            "latency_s": _avg([r.stats.get("latency_s") for r in rows]),
            "rounds": _avg([r.stats.get("rounds") for r in rows]),
            "escalation_rate": mean(bool(r.stats.get("escalated")) for r in rows) if rows else None,
            "errors": sum(bool(r.stats.get("error")) for r in rows)}


def summarize(rows: list[Row]) -> dict:
    out: dict = {}
    for kind in ORDER:
        kr = [r for r in rows if r.kind == kind]
        if not kr:
            continue
        main = [r for r in kr if r.critic] or kr  # headline numbers use the default (critic on) arm
        phk, k = pass_hat_k(main)
        entry = {"samples": len({r.sample_id for r in main}), "runs": len(main), "pass_at_1": pass_at_1(main),
                 "pass_hat_k": phk, "k": k, "margin": margin(len({r.sample_id for r in main})),
                 "ablation": ablation(kr), "cost": cost(kr)}
        if kind == "build":
            entry["fidelity"] = _avg([r.scores.get("gold_spec_checks") for r in main])
        if kind == "spec":
            entry["spec_accuracy"] = _avg([r.scores.get("spec_accuracy") for r in main])
            entry["spec_exact"] = pass_at_1(main)
        if kind == "ops":
            entry["fix_green"] = _avg([r.scores.get("ops_fix_green") for r in main])
        out[kind] = entry
    return out


# ------------------------------------------------------------------------------------------------ logs
def _kind(log) -> str | None:
    meta = getattr(log.eval, "metadata", None) or {}
    if meta.get("kind") in PRIMARY:
        return meta["kind"]
    name = log.eval.task.split("/")[-1].split("@")[-1]
    return name if name in PRIMARY else None


def _critic(log) -> bool:
    args = getattr(log.eval, "task_args", None) or {}
    v = args.get("critic", (getattr(log.eval, "metadata", None) or {}).get("critic", True))
    return str(v).lower() not in ("false", "0", "no")


def rows_from_log(log) -> list[Row]:
    kind = _kind(log)
    if kind is None:
        return []
    critic = _critic(log)
    rows = []
    for s in log.samples or []:
        scores = s.scores or {}
        primary = scores.get(PRIMARY[kind])
        stats = (scores.get("run_stats").metadata or {}) if scores.get("run_stats") else {}
        values = {}
        for name, sc in scores.items():
            try:
                values[name] = float(sc.value)
            except (TypeError, ValueError):
                pass
        rows.append(Row(kind=kind, critic=critic, sample_id=str(s.id), epoch=int(s.epoch or 1),
                        passed=bool(primary is not None and primary.answer == "pass"), scores=values, stats=stats))
    return rows


def load_rows(paths: list[str], latest_only: bool = True) -> list[Row]:
    from inspect_ai.log import list_eval_logs, read_eval_log
    files: list = []
    for p in paths:
        path = Path(p)
        files += list_eval_logs(str(path)) if path.is_dir() else [str(path)]
    logs = [read_eval_log(f) for f in files]
    if latest_only:  # newest log per (task, task args): reruns replace, arms (critic on/off) stay separate
        newest: dict = {}
        for log in logs:
            key = (log.eval.task, json.dumps(log.eval.task_args or {}, sort_keys=True, default=str))
            if key not in newest or str(log.eval.created) > str(newest[key].eval.created):
                newest[key] = log
        logs = list(newest.values())
    return [r for log in logs for r in rows_from_log(log)]


# ------------------------------------------------------------------------------------------------ markdown
def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{100 * x:.0f}%"


def _num(x: float | None, fmt: str = "{:,.0f}") -> str:
    return "n/a" if x is None else fmt.format(x)


def markdown(summary: dict) -> str:
    lines = ["| kind | samples | runs | pass@1 (+-1/sqrt(n)) | pass^k | other |", "|---|---|---|---|---|---|"]
    for kind, e in summary.items():
        other = []
        if "fidelity" in e:
            other.append(f"gold-spec fidelity {_pct(e['fidelity'])}")
        if "spec_accuracy" in e:
            other.append(f"field accuracy {_pct(e['spec_accuracy'])}")
        if "fix_green" in e:
            other.append(f"fix proven in dev {_pct(e['fix_green'])}")
        lines.append(f"| {kind} | {e['samples']} | {e['runs']} | {_pct(e['pass_at_1'])} (+-{_pct(e['margin'])}) | "
                     f"{_pct(e['pass_hat_k'])} (k={e['k']}) | {'; '.join(other)} |")
    abl = [(k, e["ablation"]) for k, e in summary.items() if e.get("ablation")]
    if abl:
        lines += ["", "Critic ablation (same samples, pass@1):", "",
                  "| kind | with critic | without | difference | n | margin | verdict |", "|---|---|---|---|---|---|---|"]
        for k, a in abl:
            verdict = "within the margin: no measurable effect" if a["within_margin"] else (
                "critic helps" if a["difference"] > 0 else "critic hurts")
            lines.append(f"| {k} | {_pct(a['with_critic'])} | {_pct(a['without_critic'])} | "
                         f"{100 * a['difference']:+.0f} pts | {a['n']} | +-{_pct(a['margin'])} | {verdict} |")
    lines += ["", "Cost per sample (mean over runs of that kind, all arms):", "",
              "| kind | tokens | dollars | total $ | warehouse s | pipeline s | latency s | rounds | escalated | errors |",
              "|---|---|---|---|---|---|---|---|---|---|"]
    for kind, e in summary.items():
        c = e["cost"]
        lines.append(f"| {kind} | {_num(c['tokens'])} | {_num(c['dollars'], '${:.3f}')} | "
                     f"{_num(c['dollars_total'], '${:.2f}')}{'*' if c.get('unpriced') else ''} | "
                     f"{_num(c['warehouse_s'], '{:.0f}')} | "
                     f"{_num(c['pipeline_s'], '{:.0f}')} | {_num(c['latency_s'], '{:.0f}')} | "
                     f"{_num(c['rounds'], '{:.1f}')} | {_pct(c['escalation_rate'])} | {c['errors']} |")
    lines += ["", "dollars: tokens x config/prices.yaml (Vertex list prices; every input token at the full rate, so an "
                  "upper bound); n/a where a model has no price. * leaves out runs that failed before any usage "
                  "was recorded (counted under errors)."]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> str:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("paths", nargs="*", default=["logs"])
    ap.add_argument("--all", action="store_true", help="use every log, not only the newest per task + args")
    ap.add_argument("--out", help="also write the markdown to this file")
    ap.add_argument("--json", action="store_true", help="print the summary as JSON instead")
    a = ap.parse_args(argv)
    summary = summarize(load_rows(a.paths, latest_only=not a.all))
    text = json.dumps(summary, indent=1, default=str) if a.json else markdown(summary)
    if a.out:
        Path(a.out).write_text(text + "\n")
    print(text)
    return text


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    main()
