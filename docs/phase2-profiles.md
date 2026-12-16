# Phase 2 sender profiles

Run `python -m scripts.phase2 --out /tmp/fade-profile-study` from the project
root with an unused output directory. The command uses the same datasets,
arrival order, duplicate handling, training sample, model settings and
calibration budget as the [Phase 1 study](phase1-detection.md). Each run
creates a new profile store for each population. The offline model requires
the extra fields and cannot replace the live scorer directly.

## Feature definitions

A sender's profile updates after scoring each unique arrival. History spans
transaction types. An account needs five previous observations before amount
and gap ratios replace the neutral value of one. The baseline amount is
the mean of prior amounts. The baseline gap is the mean of prior gaps.
Both denominators have a minimum of one in RWF or seconds respectively.
Late arrivals get a zero gap and cannot rewind the latest timestamp.

Hour familiarity uses the current Kigali hour and both neighbouring hours
with midnight wraparound. Adding one to the matching count and eight to the
total gives an initial value of 1/8 for a three-hour window.

The last 16 arrivals determine the shares matching this recipient, device
and channel, and the minimum squared difference in latitude and longitude.
This last feature is an angular proximity measure suitable for local
comparisons. Zero means either no history or a matching location. The
existing prior count distinguishes these cases.

The cache contains numerical profile features. Device and recipient IDs and
raw coordinates stay in process memory. Memory scales with unique senders,
so a long-running service would need expiry and recovery before rollout.
Do not publish caches or use these scores to enforce live decisions.

## Synthetic results

Across 5,627,374 unique evaluation transactions, including 22,082 frauds,
the initial profile classifier caught more fraud at a higher alert cost.

| Classifier | Fraud flagged | Legitimate flagged | Recall | False positive rate |
|---|---:|---:|---:|---:|
| Phase 1 | 21,558 | 53,191 | 97.63% | 0.949% |
| [Initial profiles](../bench/results/phase2/initial.json) | 21,686 | 56,169 | 98.21% | 1.002% |
| [Stricter cutoff](../bench/results/phase2/conservative.json) | 21,556 | 37,100 | 97.62% | 0.662% |

After inspecting the initial results, we lowered the calibration budget
from 0.8% to 0.5% using the same training population and model. Reproduce
the exploratory follow-up after the first command with

```sh
python -c 'from pathlib import Path; from scripts.phase2 import conservative_report; conservative_report(Path("/tmp/fade-profile-study"))'
```

The stricter cutoff still yielded 1.017% false positives in days 1–30,
caught 60 of 110 mule events and gave 1.978% false positives when combined
with tier checks. The comparison with Phase 1 changes both features and
cutoff. Validate on a fresh population before promotion.
