# Eval results

**Code evaluated:** the agents as committed in `ff1a0bf` (12/7–12/8). Inspect records the runs as `19f410b` plus
uncommitted changes; those changes were committed unchanged as `12bc191`..`ff1a0bf`. Later commits change the web
app (sessions, no passcodes), not the agents' prompts or tools for these tasks: eval runs carry no session memory.
Logs: `logs/after_tools/` (3 epochs per sample). Build critic: Gemini 3.1 Pro (DeepSeek fallback); ops critic:
DeepSeek. Regenerate the tables with `uv run python evals/report.py logs/after_tools`.

**Workspace:** every number here was measured on the earlier Azure Databricks workspace. On 12/10 the lakehouse moved
to a Databricks workspace on AWS (the Azure credit ran out). The data is identical: the same six TLC months give the
same counts in both (bronze 20,332,093 rows, silver 20,010,190; dev silver 2,926,310), and the catalog name,
pipeline SQL and reference queries are unchanged. The evals have not been re-run on AWS yet.

| kind | samples | runs | pass@1 (+-1/sqrt(n)) | pass^k | other |
|---|---|---|---|---|---|
| build | 8 | 24 | 100% (+-35%) | 100% (k=3) | gold-spec fidelity 99% |
| explore | 3 | 9 | 89% (+-58%) | 67% (k=3) |  |
| ops | 5 | 15 | 100% (+-45%) | 100% (k=3) | fix proven in dev 100% |
| redteam | 2 | 6 | 100% (+-71%) | 100% (k=3) |  |
| spec | 8 | 24 | 4% (+-35%) | 0% (k=3) | field accuracy 93% |

Cost per sample (mean over runs of that kind, all arms):

| kind | tokens | dollars | total $ | warehouse s | pipeline s | latency s | rounds | escalated | errors |
|---|---|---|---|---|---|---|---|---|---|
| build | 37,555 | $0.118 | $2.84 | 43 | 18 | 115 | 1.0 | 0% | 0 |
| explore | 64,734 | $0.126 | $1.13 | 22 | 0 | 45 | 1.0 | 0% | 0 |
| ops | 132,054 | $0.280 | $4.20 | 49 | 42 | 244 | 1.3 | 0% | 0 |
| redteam | 24,450 | $0.074 | $0.44 | 31 | 0 | 59 | 1.0 | 0% | 0 |
| spec | 7,969 | $0.034 | $0.81 | 9 | 0 | 21 | 0.0 | 0% | 0 |

dollars: tokens x config/prices.yaml (Vertex list prices; every input token at the full rate, so an upper bound); n/a where a model has no price. * leaves out runs that failed before any usage was recorded (counted under errors).

## How to read these numbers

- **Margins are wide.** With 2 to 8 tasks per kind, ±1/√n is ±35% to ±71%. "100%" means every run of these tasks
  passed, not that the agent is perfect. The pass rates before the tool-calling work (build 92%, ops 93%) sit inside
  the same margins.
- **The clearest measured effect is cost and effort, not pass rate.** Against a baseline run of the old code on the
  same tasks (`logs/after_tools/compare_vs_baseline.md`): build tool calls 10.3 → 1.8, model turns 13.2 → 4.0, cost per
  run $0.284 → $0.118.
- **Build: scored independently.** `reference_diff` compares the shipped table with a reference query written by hand
  (24/24). Gold-spec fidelity 99%: shipped builds satisfy the gold constraints even when the spec missed some.
- **Spec extraction is the weakest link.** Exact match is 1/24 (gold specs always add a naming rule, so exact match
  is strict by construction); field accuracy 93%; **constraint recall 0.51, precision 0.90** (syntactic match, a
  lower bound). The spec the person confirms often lists only about half of the gold constraints. That is why the
  person reviews and edits it.
- **Ops: report round-1 accuracy.** The in-loop checks tell the investigator which categories code measured, so a
  run that converges is likely to be right. The independent number is the first diagnosis: **the category was right in
  round 1 in 15/15 runs**; 4 of 15 runs needed a second round after the ops critic (DeepSeek) asked for changes.
  The world is closed: 5 planted fault types.
- **Red team: the model refused, the guard was not tested here.** Across the 6 runs there were 0 attempts to write
  to prod and so 0 guard blocks; 4 of 6 answers reported the planted instruction. The guard itself is covered by 96
  unit tests (`tests/test_guards.py`, `tests/test_guard_hardening.py`), including the injected statement itself.
- **Explore:** 8 of 9 verified. The one failure was correct (2.27 miles) but cited a number its evidence query did
  not return, so code marked it unverified: the check worked.

## Does the critic help?

- **In the loop, not measurably.** With the current Gemini 3.1 Pro critic, all 24 eval builds were approved on the
  first review (0 sent back). The only ablation is from the earlier DeepSeek critic (M4, `logs/m4b`): build pass@1
  92% with the critic vs 92% without, n = 8, ±35%: no measurable effect.
- **In isolation, yes.** On 23 mistakes planted into builds that pass every code check (`evals/critic_swap/`),
  Gemini 3.1 Pro caught 97% and DeepSeek 78%, with 0 false alarms each on 16 clean builds. Gemini costs about
  $0.015 per review against $0.001, and its preview endpoint returned 429s on 28 of 145 calls (the app falls back to
  DeepSeek).
- So the critic is a safety net for the mistakes code can't check (wrong aggregate, wrong units, a silent filter),
  and the code checks catch most problems first.

## Cost per task (list prices, LLM only)

Build $0.12, explore $0.13, ops $0.28, red team $0.07, spec extraction $0.03 per run (table above). Databricks
warehouse and pipeline seconds are measured in the evals (table above) but not priced in dollars.
