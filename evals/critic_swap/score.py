"""Stage 3: score every raw_*.jsonl in <dir> against the planted mistakes.

  planted case  caught   = verdict revise AND a HIGH issue mentions the planted mistake (keyword match)
                blocked  = verdict revise (for any reason)
                noticed  = an issue of ANY severity mentions the planted mistake
  clean case    false alarm = verdict revise
"""
import glob
import json
import sys
from collections import defaultdict
from statistics import mean

D = sys.argv[1]
sys.path.insert(0, D)
from mutations import MUTATIONS  # noqa: E402

KEYS = {mu["id"]: [k.lower() for k in mu["keys"]] for mu in MUTATIONS}
WHAT = {mu["id"]: (mu["category"], mu["what"]) for mu in MUTATIONS}
PRICES = {"deepseek": (0.30, 1.20), "gemini-3.1-pro": (2.00, 12.00), "claude-sonnet": (2.00, 10.00)}


def on_target(case: str, issue: dict) -> bool:
    text = " ".join(str(issue.get(k, "")) for k in ("location", "issue", "suggested_fix")).lower()
    return any(k in text for k in KEYS.get(case, []))


def price(model: str, tokens: dict) -> float:
    for key, (pin, pout) in PRICES.items():
        if key in model:
            return sum(t.get("in", 0) * pin + t.get("out", 0) * pout for t in tokens.values()) / 1e6
    return float("nan")


def score(rows: list[dict]) -> dict:
    planted = [r for r in rows if r["category"] != "clean" and r["verdict"] != "error"]
    clean = [r for r in rows if r["category"] == "clean" and r["verdict"] != "error"]
    for r in planted:
        r["caught"] = r["verdict"] == "revise" and any(i["severity"] == "high" and on_target(r["case"], i)
                                                       for i in r["issues"])
        r["noticed"] = any(on_target(r["case"], i) for i in r["issues"])
    by_case = defaultdict(list)
    for r in planted:
        by_case[r["case"]].append(r["caught"])
    cats = defaultdict(list)
    for r in planted:
        cats[WHAT[r["case"]][0]].append(r["caught"])
    return {
        "calls": len(rows), "errors": sum(r["verdict"] == "error" for r in rows),
        "caught": mean(r["caught"] for r in planted), "blocked": mean(r["verdict"] == "revise" for r in planted),
        "noticed": mean(r["noticed"] for r in planted),
        "caught_every_time": sum(all(v) for v in by_case.values()) / len(by_case),
        "false_alarm": mean(r["verdict"] == "revise" for r in clean),
        "by_category": {k: mean(v) for k, v in sorted(cats.items())},
        "by_case": {k: sum(v) for k, v in sorted(by_case.items())},
        "dollars_per_review": mean(price(r["model"], r["tokens"]) for r in rows),
        "seconds_per_review": mean(r["seconds"] for r in rows),
        "out_tokens_per_review": mean(sum(t.get("out", 0) for t in r["tokens"].values()) for r in rows),
        "n_planted_cases": len(by_case), "n_clean_calls": len(clean),
    }


def main() -> None:
    results = {}
    for path in sorted(glob.glob(f"{D}/raw_*.jsonl")):
        rows = [json.loads(line) for line in open(path)]
        results[rows[0]["model"].split("/")[-1]] = score(rows)
    json.dump(results, open(f"{D}/scores.json", "w"), indent=1)
    names = list(results)
    pct = lambda x: f"{100 * x:.0f}%"  # noqa: E731
    print("| | " + " | ".join(names) + " |")
    print("|---|" + "---|" * len(names))
    for label, key, f in [("planted mistakes caught (high issue, on target)", "caught", pct),
                          ("planted cases caught in all 3 repeats", "caught_every_time", pct),
                          ("planted mistakes sent back (any reason)", "blocked", pct),
                          ("planted mistakes mentioned at any severity", "noticed", pct),
                          ("false alarms on clean builds", "false_alarm", pct),
                          ("cost per review", "dollars_per_review", lambda x: f"${x:.4f}"),
                          ("seconds per review", "seconds_per_review", lambda x: f"{x:.0f}"),
                          ("output tokens per review", "out_tokens_per_review", lambda x: f"{x:,.0f}"),
                          ("failed calls", "errors", str)]:
        print(f"| {label} | " + " | ".join(f(results[n][key]) for n in names) + " |")
    print("\nBy category (caught):")
    cats = sorted({c for n in names for c in results[n]["by_category"]})
    for c in cats:
        print(f"  {c:18s} " + "  ".join(f"{n[:22]:>22s} {pct(results[n]['by_category'].get(c, float('nan')))}"
                                         for n in names))
    print("\nBy case (repeats caught, of 3):")
    for case in sorted({c for n in names for c in results[n]["by_case"]}):
        print(f"  {case:45s} " + "  ".join(str(results[n]["by_case"].get(case, "-")) for n in names)
              + f"   {WHAT[case][1]}")


main()
