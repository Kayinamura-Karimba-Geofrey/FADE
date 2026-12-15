# Detection quality

Generated 2026-12-15T20:45:40.978924+00:00 from `/tmp/fade-verify.pU24U3/replay/decisions.parquet`.

Window: 1.00 days, 56,311 events, 266 fraud events.

| config | events | recall | 95% CI | FPR | precision | recall @ ≤1.0% FPR |
| --- | --- | --- | --- | --- | --- | --- |
| baseline | 56,311 | 76.7% | 71.3%–81.4% | 1.46% | 20.0% | 4.9% |
| combined | 56,311 | 80.1% | 74.9%–84.4% | 1.46% | 20.7% | 31.2% |
| ml-only | 56,311 | 51.1% | 45.1%–57.1% | 1.36% | 15.1% | 47.7% |

## Per-scenario recall

| scenario | fraud events | baseline | combined | ml-only |
| --- | --- | --- | --- | --- |
| AGENT_FRAUD | 12 | 25.0% (3/12, CI 8.9%–53.2%) | 75.0% (9/12, CI 46.8%–91.1%) | 83.3% (10/12, CI 55.2%–95.3%) |
| ATO_SIMSWAP | 6 | 83.3% (5/6, CI 43.6%–97.0%) | 83.3% (5/6, CI 43.6%–97.0%) | 83.3% (5/6, CI 43.6%–97.0%) |
| CIRCULAR | 15 | 33.3% (5/15, CI 15.2%–58.3%) | 33.3% (5/15, CI 15.2%–58.3%) | 20.0% (3/15, CI 7.0%–45.2%) |
| SOCIAL_ENG | 30 | 53.3% (16/30, CI 36.1%–69.8%) | 63.3% (19/30, CI 45.5%–78.1%) | 80.0% (24/30, CI 62.7%–90.5%) |
| STRUCTURING | 91 | 100.0% (91/91, CI 95.9%–100.0%) | 100.0% (91/91, CI 95.9%–100.0%) | 100.0% (91/91, CI 95.9%–100.0%) |
| VELOCITY | 112 | 75.0% (84/112, CI 66.2%–82.1%) | 75.0% (84/112, CI 66.2%–82.1%) | 2.7% (3/112, CI 0.9%–7.6%) |

Recall lift over rules-only: **+3.4 points**.
McNemar baseline vs combined: 9 newly caught, 0 lost, p=0.00391.

Worst-segment FPR ratio: **3.14×**.

_Metrics cover the events scored in the supplied replay artifact._
