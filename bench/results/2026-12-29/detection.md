# Detection quality

Generated 2026-12-28T23:58:42.184186+00:00 from `small-seeds-4103-4104/decisions.parquet`.

Window: 14.00 days, 76,162 events, 323 fraud events.

| config | events | recall | 95% CI | FPR | precision | recall @ ≤1.0% FPR |
| --- | --- | --- | --- | --- | --- | --- |
| baseline | 76,162 | 88.9% | 85.0%–91.8% | 0.32% | 54.6% | 88.9% |
| combined | 76,162 | 91.6% | 88.1%–94.2% | 0.33% | 54.0% | 95.4% |
| ml-only | 76,162 | 90.7% | 87.1%–93.4% | 0.21% | 65.3% | 94.1% |
| previous | 76,162 | 90.4% | 86.7%–93.2% | 0.32% | 54.3% | 94.7% |

## Per-scenario recall

| scenario | fraud events | baseline | combined | ml-only | previous |
| --- | --- | --- | --- | --- | --- |
| AGENT_FRAUD | 18 | 100.0% (18/18, CI 82.4%–100.0%) | 100.0% (18/18, CI 82.4%–100.0%) | 88.9% (16/18, CI 67.2%–96.9%) | 100.0% (18/18, CI 82.4%–100.0%) |
| ATO_SIMSWAP | 8 | 50.0% (4/8, CI 21.5%–78.5%) | 75.0% (6/8, CI 40.9%–92.9%) | 75.0% (6/8, CI 40.9%–92.9%) | 62.5% (5/8, CI 30.6%–86.3%) |
| CIRCULAR | 16 | 62.5% (10/16, CI 38.6%–81.5%) | 62.5% (10/16, CI 38.6%–81.5%) | 62.5% (10/16, CI 38.6%–81.5%) | 62.5% (10/16, CI 38.6%–81.5%) |
| MULE | 17 | 94.1% (16/17, CI 73.0%–99.0%) | 94.1% (16/17, CI 73.0%–99.0%) | 64.7% (11/17, CI 41.3%–82.7%) | 94.1% (16/17, CI 73.0%–99.0%) |
| SOCIAL_ENG | 18 | 77.8% (14/18, CI 54.8%–91.0%) | 94.4% (17/18, CI 74.2%–99.0%) | 94.4% (17/18, CI 74.2%–99.0%) | 94.4% (17/18, CI 74.2%–99.0%) |
| STRUCTURING | 96 | 97.9% (94/96, CI 92.7%–99.4%) | 100.0% (96/96, CI 96.2%–100.0%) | 100.0% (96/96, CI 96.2%–100.0%) | 99.0% (95/96, CI 94.3%–99.8%) |
| VELOCITY | 150 | 87.3% (131/150, CI 81.1%–91.7%) | 88.7% (133/150, CI 82.6%–92.8%) | 91.3% (137/150, CI 85.7%–94.9%) | 87.3% (131/150, CI 81.1%–91.7%) |

Recall lift over rules-only: **+2.8 points**.
McNemar baseline vs combined: 9 newly caught, 0 lost, p=0.00391.

Worst-segment FPR ratio: **2.61×**.

_Metrics cover the events scored in the supplied replay artifact._
