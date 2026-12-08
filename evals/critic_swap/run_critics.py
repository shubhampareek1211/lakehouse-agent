"""Stage 2: run each critic model on every case (production agent.critic.review, only the model swapped).

  uv run python run_critics.py <dir> <model> [repeats]

Appends one JSON line per call to <dir>/raw_<slug>.jsonl (resumable: finished (case, repeat) pairs are skipped).
Cases whose code checks failed are skipped (the code already caught them; the critic never runs there)."""
import asyncio
import json
import os
import re
import sys
import time

sys.path.insert(0, ".")
from dotenv import load_dotenv  # noqa: E402

load_dotenv(".env")
import litellm  # noqa: E402

import config  # noqa: E402
from agent import critic  # noqa: E402
from agent.artifacts import BuildArtifacts, CheckResult  # noqa: E402
from agent.context import RunContext  # noqa: E402
from agent.llm import Usage  # noqa: E402
from agent.spec import RequestSpec  # noqa: E402

litellm.drop_params = True  # Claude accepts only temperature=1: drop the 0.2 instead of failing

D, MODEL = sys.argv[1], sys.argv[2]
REPEATS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
config.CRITIC_MODEL = MODEL
config.CRITIC_FALLBACK_MODEL = ""  # measure this model alone: no fallback
SLUG = re.sub(r"[^a-z0-9]+", "_", MODEL.lower()).strip("_")
OUT = f"{D}/raw_{SLUG}.jsonl"


async def one(case: dict, rep: int, sem: asyncio.Semaphore) -> dict:
    async with sem:
        ctx = RunContext(run_id=f"critic_eval_{case['id']}_{rep}", mode="build", request=case["request"],
                         spec=RequestSpec.model_validate(case["spec"]))
        ctx.round = 1
        t0 = time.monotonic()
        verdict = await critic.review(ctx, ctx.spec, BuildArtifacts.model_validate(case["artifacts"]),
                                      [CheckResult.model_validate(c) for c in case["checks"]])
        failed = verdict.verdict == "revise" and not verdict.issues  # critic.review's own failure path
        return {"case": case["id"], "category": case["category"], "rep": rep, "model": MODEL,
                "verdict": "error" if failed else verdict.verdict, "summary": verdict.summary,
                "issues": [i.model_dump() for i in verdict.issues], "seconds": round(time.monotonic() - t0, 1),
                "tokens": ctx.usage.tokens}


async def main() -> None:
    cases = [c for c in json.load(open(f"{D}/cases.json")) if not c["code_failed"]]
    done = set()
    try:
        for line in open(OUT):
            r = json.loads(line)
            if r["verdict"] != "error":
                done.add((r["case"], r["rep"]))
    except FileNotFoundError:
        pass
    todo = [(c, k) for c in cases for k in range(1, REPEATS + 1) if (c["id"], k) not in done]
    print(f"{MODEL}: {len(todo)} calls to make ({len(done)} already done)", flush=True)
    sem = asyncio.Semaphore(int(os.environ.get("CRITIC_PARALLEL", "6")))
    with open(OUT, "a") as f:
        for fut in asyncio.as_completed([one(c, k, sem) for c, k in todo]):
            r = await fut
            f.write(json.dumps(r) + "\n")
            f.flush()
            print(f"  {r['case']:45s} #{r['rep']} {r['verdict']:7s} {r['seconds']:5.1f}s", flush=True)


asyncio.run(main())
