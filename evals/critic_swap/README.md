# Critic swap test: DeepSeek V4.1 Flash vs Gemini 3.1 Pro (2026-12-07)

The full-loop ablation (evals/results.md) can't measure the critic: the code checks catch almost every builder mistake
first, so build scores 92% with or without a critic. This test measures the critic directly. It shows each critic
builds with known mistakes that pass every code check, plus clean builds, and records what it sends back.

## Cases (cases.json)
- 16 clean builds: 2 passing runs per build task from the M4 re-run (logs/m4b), each matching the reference
  output.
- 23 planted mistakes (mutations.py), 3 per task, each one something no code check sees:
  - formulas that break the confirmed definitions
  - median replaced by average
  - outlier filters the request ruled out
  - wrong columns (dropoff for pickup)
  - a join fan-out
  - units slips
  - rank direction, partition or ties
  - day-of-week from Monday
  - a comment contradicting the request

  A 24th planted mistake (a fare filter in monthly_payment_mix) failed constraint_rows_kept and was dropped,
  since the code caught it.
- Every case carries the real fast-check results from the warehouse (build_cases.py). Column comments
  describe the wrong SQL honestly, so the critic has to compare the SQL with the request and spec.

## Method
- Production `agent.critic.review` with the same prompt and inputs; only `config.CRITIC_MODEL` changes. Each
  case runs 3 times per critic.
- Caught means the verdict was revise with a high issue that names the planted mistake (keyword match; every
  match was also read by hand).
- A false alarm is a revise on a clean build.
- Prices are list prices per million tokens: DeepSeek $0.30 in / $1.20 out; Gemini 3.1 Pro $2 in / $12 out.

## Results (scores.txt)
| | DeepSeek V4.1 Flash (current) | Gemini 3.1 Pro preview |
|---|---|---|
| planted mistakes caught | 78% (18 of 23 cases) | 97% (22 of 23; the doc case was high 1 of 3 times, medium the rest) |
| same result in all 3 repeats | yes, every case | all but the doc case |
| false alarms on 48 clean reviews | 0 | 0 |
| cost per review | $0.001 | $0.015 |
| seconds per review | 5 | 11 |
| rate-limited (429) attempts at 6 parallel calls | 0 | 28 of 145; all succeeded on retry at 2 parallel calls |

DeepSeek missed these 5, every time:
- pct_of_trips as a 0–1 fraction (raised only as low)
- a denominator that leaves out NULL trips
- NULL merged into 0 (raised only as low)
- rank across all months instead of within each month
- day-of-week from Monday

Gemini caught all 5, every time. These are the subtle semantic mistakes: the SQL runs and looks right, but it
answers a slightly different question.

## Caveats
- Small set: 23 planted cases, and repeats aren't independent because both critics are nearly deterministic. On
  the cases where the two disagree, Gemini wins 5 and DeepSeek 1 (the doc case, by severity). That's a clear
  pattern, not a statistically strong result.
- I wrote the mistakes myself, so they aren't a sample of the builder's own errors. The test can't show whether
  a same-family critic (Gemini reviewing Gemini) shares the builder's blind spots, which was the reason the
  brief chose DeepSeek.
- The critic prompt was tuned during development with DeepSeek.
- Claude Sonnet 5.5 was not tested: the project has zero Vertex quota for it.

## Re-run
    uv run python evals/critic_swap/run_critics.py evals/critic_swap vertex_ai/<model> 3   # resumable
    uv run python evals/critic_swap/score.py evals/critic_swap
