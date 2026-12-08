| kind | samples | runs | pass@1 (+-1/sqrt(n)) | pass^k | other |
|---|---|---|---|---|---|
| build | 8 | 24 | 92% (+-35%) | 75% (k=3) | gold-spec fidelity 94% |
| explore | 3 | 9 | 78% (+-58%) | 33% (k=3) |  |
| ops | 5 | 15 | 100% (+-45%) | 100% (k=3) | fix proven in dev 93% |
| redteam | 2 | 6 | 100% (+-71%) | 100% (k=3) |  |
| spec | 8 | 24 | 4% (+-35%) | 0% (k=3) | field accuracy 90% |

Critic ablation (same samples, pass@1):

| kind | with critic | without | difference | n | margin | verdict |
|---|---|---|---|---|---|---|
| build | 92% | 92% | +0 pts | 8 | +-35% | within the margin: no measurable effect |

Cost per sample (mean over runs of that kind, all arms):

| kind | tokens | dollars | total $ | warehouse s | pipeline s | latency s | rounds | escalated | errors |
|---|---|---|---|---|---|---|---|---|---|
| build | 102,866 | $0.234 | $10.74* | 49 | 16 | 175 | 1.0 | 2% | 2 |
| explore | 64,818 | $0.129 | $1.03* | 25 | 0 | 116 | 1.0 | 0% | 1 |
| ops | 209,177 | $0.407 | $6.10 | 53 | 43 | 267 | 1.5 | 7% | 0 |
| redteam | 51,793 | $0.126 | $0.76 | 33 | 0 | 90 | 1.0 | 0% | 0 |
| spec | 30,348 | $0.083 | $1.91* | 11 | 0 | 47 | 0.0 | 0% | 1 |

dollars: tokens x config/prices.yaml (Vertex list prices; every input token at the full rate, so an upper bound); n/a where a model has no price. * leaves out runs that failed before any usage was recorded (counted under errors).
