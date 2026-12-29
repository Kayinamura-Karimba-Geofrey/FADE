# Detection quality

Generated 2026-12-29T00:56:56.684465+00:00 from `small-seeds-4103-4108/decisions.parquet`.

Window: 14.00 days, 226,671 events, 958 fraud events.

| config | events | recall | 95% CI | FPR | precision | recall @ ≤1.0% FPR |
| --- | --- | --- | --- | --- | --- | --- |
| baseline | 226,671 | 85.5% | 83.1%–87.6% | 0.34% | 52.0% | 85.5% |
| combined | 226,671 | 89.6% | 87.5%–91.3% | 0.35% | 52.0% | 96.1% |

## Per-scenario recall

| scenario | fraud events | baseline | combined |
| --- | --- | --- | --- |
| AGENT_FRAUD | 54 | 75.9% (41/54, CI 63.1%–85.4%) | 90.7% (49/54, CI 80.1%–96.0%) |
| ATO_SIMSWAP | 24 | 83.3% (20/24, CI 64.1%–93.3%) | 91.7% (22/24, CI 74.2%–97.7%) |
| CIRCULAR | 46 | 82.6% (38/46, CI 69.3%–90.9%) | 84.8% (39/46, CI 71.8%–92.4%) |
| MULE | 49 | 87.8% (43/49, CI 75.8%–94.3%) | 87.8% (43/49, CI 75.8%–94.3%) |
| SOCIAL_ENG | 54 | 88.9% (48/54, CI 77.8%–94.8%) | 98.1% (53/54, CI 90.2%–99.7%) |
| STRUCTURING | 286 | 95.8% (274/286, CI 92.8%–97.6%) | 100.0% (286/286, CI 98.7%–100.0%) |
| VELOCITY | 445 | 79.8% (355/445, CI 75.8%–83.2%) | 82.2% (366/445, CI 78.4%–85.5%) |

Recall lift over rules-only: **+4.1 points**.
McNemar baseline vs combined: 39 newly caught, 0 lost, p=3.64e-12.

Worst-segment FPR ratio: **2.16×**.

_Metrics cover the events scored in the supplied replay artifact._
