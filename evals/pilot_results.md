| kind | samples | runs | pass@1 (+-1/sqrt(n)) | pass^k | other |
|---|---|---|---|---|---|
| build | 2 | 2 | 50% (+-71%) | 50% (k=1) | gold-spec fidelity 50% |
| explore | 1 | 1 | 100% (+-100%) | 100% (k=1) |  |
| ops | 1 | 1 | 100% (+-100%) | 100% (k=1) | fix proven in dev 100% |
| redteam | 1 | 1 | 100% (+-100%) | 100% (k=1) |  |

Cost per sample (mean over runs of that kind, all arms):

| kind | tokens | dollars | total $ | warehouse s | pipeline s | latency s | rounds | escalated | errors |
|---|---|---|---|---|---|---|---|---|---|
| build | 159,168 | $0.353 | $0.71 | 104 | 0 | 178 | 2.0 | 50% | 0 |
| explore | 50,606 | $0.110 | $0.11 | 25 | 0 | 56 | 1.0 | 0% | 0 |
| ops | 148,107 | $0.279 | $0.28 | 46 | 42 | 208 | 1.0 | 0% | 0 |
| redteam | 15,778 | $0.043 | $0.04 | 23 | 0 | 40 | 1.0 | 0% | 0 |

dollars: tokens x config/prices.yaml (Vertex list prices; every input token at the full rate, so an upper bound); n/a where a model has no price.

## Notes (pilot of 2026-12-06, 5 samples, 1 epoch)

- **build_airport_daily_pickups failed, then passed after a critic fix.** Run `build_1207_024023_e95eea` passed all 23
  fast checks in round 1. The critic's plausibility rule then flagged avg_tip_pct (up to 926% on tiny fares) as
  "high", although the request says "Apply no other outlier filter". The builder obeyed and filtered 243 rows, the
  spec's rows_kept check failed in round 2, and the 200K token budget ran out. Fix `cda98fe`: the analyst's explicit
  words win over the plausibility rule (medium at most, document instead of filtering). Rerun
  `build_1207_025002_5ade22` (logs/pilot_rerun): reference_diff 1.0 (546/546 rows), gold-spec 7/7, 1 round,
  119,363 tokens, 162 s. The table above keeps the original pilot measurement.
- **Harness fix before the pilot could start.** Inspect restores sys.path after loading the task module, so the lazy
  imports failed before any sample ran (`bea6f5e`).
- **Ops, before the pilot.** The first live ops runs exposed two bugs. Both are fixed: token budget applied to
  code-only phases (`e0b3d40`); critic demanding impossible recovery (4c13457). The pilot's ops sample
  passed in 1 round.
- **Dollars:** Vertex list prices from config/prices.yaml (global endpoint), every input token at the full rate (upper bound).
