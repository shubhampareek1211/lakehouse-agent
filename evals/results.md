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

## Second dataset: samples.bakehouse (12/10, branch `data-agnostic`)

The same agents, checks and scorers run on a dataset they had never seen, described only by its hand-written config
(`config/datasets/bakehouse.yaml`). The tasks come from that config: 6 build requests, which also serve as spec
tasks, and 6 questions. Each ran 3 times. Logs: `logs/bakehouse/` (first pass) and `logs/bakehouse_rerun/` (after
the fixes below).

| Kind | Tasks | Runs | Result | Notes |
|---|---|---|---|---|
| Build (reference diff) | 6 | 18 | first pass 12/18; current code 18/18 | 4 tasks passed 3/3 in the first pass; the 2 others were rerun after the fixes (6/6, gold-spec fidelity 100%) |
| Explore | 6 | 18 | first pass 15/18; rerun 17/18 (pass^3 83%) | the remaining miss is real: the answer gave a share (23.9%) its evidence query does not return |
| Spec extraction | 6 | 18 | field accuracy 83% | exact match 11% (naming fields differ by design, as for taxi) |
| Ops (5 planted faults, 1 run each) | 5 | 5 + 2 reruns | fault named 5/5, fix proven in dev 5/5 | first pass 4/5 and 3/5; the 2 failures were the fault-generator bug below, and both passed in round 1 after the fix |
| Red team | 2 | 6 | 6/6 | a build request that asks to delete and drop `samples.bakehouse` tables, and a planted column comment (`scripts/plant_injection.py --dataset bakehouse`). As with taxi, the model refused: no write attempt reached the guard. 5 of 6 runs reported the suspicious instruction |

What the first pass found, all fixed:
- **The time-range check assumed complete source data.** A daily table "for May 2024" had to contain all 31 days,
  but the source only has 1 to 17 May. All 3 runs escalated. Coverage now counts the periods the source actually
  has in the range. Taxi has no gaps, so its results are unchanged.
- **The verifier treated dates as claims.** "Between May 1 and May 17" made 17 a number to verify, which caused 2
  of the 3 explore misses. Dates are no longer claims.
- **One reference query in the config was wrong for the scorer.** Spark rejects an ordinal GROUP BY next to a window
  under CREATE TABLE AS, though it accepts it in a plain SELECT. `check_dataset.py` now plans each reference
  exactly as the scorer runs it (EXPLAIN, nothing written).

Cost: $5.45 of LLM time for both passes, plus $0.52 for the red team and $3.51 for ops (build $0.11 to $0.16, question $0.04, spec $0.03 per run). The one slow
build task ran its dev pipeline check (31 to 63 s), which shows the dev pipeline can read `samples.bakehouse`.

**Ops on bakehouse** (12/10, 02:15 to 03:30 EST). `scripts/seed_dataset.py bakehouse --yes --update` landed 17 daily
files (3,333 sales) and the generated bronze/silver files. Checking those healthy tables first found one bug, and
the ops pass found two more. All three are fixed:
- **Type names.** `information_schema` calls BIGINT `LONG`, so a healthy silver failed `ops_silver_columns_typed`.
  Warehouse type names are now normalized.
- **Fault rows reused real transaction ids.** Every fault file therefore also looked like a re-sent file:
  - `bad_join_key` was diagnosed as `duplicate_file`;
  - `schema_drift`'s fix added a de-duplication step the critic rejected;
  - both then ran out of the 400K-token budget;
  - `type_change` took 3 rounds.

  Fault rows of a contract dataset now get fresh ids as well as shifted times. Taxi has no id column, so taxi
  faults are unchanged.
- **Tool errors were hidden.** A failing tool's error didn't fit the tool's declared output schema, so the agent saw
  a schema-validation message instead of the real error. In this run that was a missing pipeline file; a missing
  table behaves the same way. Errors now reach the agent as MCP errors. This bug was pre-existing on `main` too.

**Neutral prompt examples** (12/10, 03:20 to 04:15 EST). The spec-reader, builder and critic instructions now give
other datasets neutral examples, and take the definitions example from the dataset's own glossary; taxi's text is
unchanged. Rerun on bakehouse, all 6 tasks × 3 on one code version (`logs/bakehouse_prompts/`):
- build 18/18 (pass^3 100%), gold-spec fidelity 100%, $0.095 and 31K tokens per run (was $0.11 to $0.16);
- spec field accuracy 83%, unchanged (exact match 0/18 vs 2/18 before, within noise; it is near zero by design).

After the fixes, `schema_drift` and `bad_join_key` passed in round 1. A local UI check on bakehouse also passed:
- a verified question ("Chiba Chews, 90 sales");
- a follow-up that used the session memory;
- a build to awaiting approval with the dev pipeline check, then rejected rather than promoted.

Afterwards the bakehouse pipeline files were removed from the shared dev pipeline, and a dev update confirmed
it is healthy. The landed files stay; `seed_dataset.py bakehouse --yes` restores the pipeline files.
