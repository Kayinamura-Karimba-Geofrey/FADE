# Phase 1 offline detection study

Run from the repository root with the project Python dependencies installed.
Choose a new output directory for each run.

```sh
python -m scripts.phase1 --train data/run42 --eval data/eval --out /tmp/fade-phase1-run
```

The output directory contains Parquet caches, a standalone LightGBM model
and a JSON report with the frozen cutoff. Keep these caches local. The model
uses a different input contract from the running scorer and cannot be loaded
directly into its registry.

## Study design

Both synthetic populations cover January through March 2026 in Kigali.
The training population uses seed 42. Its first 60 days supply all fraud and
a deterministic 20% sample of legitimate events for training. The last 30
days supply legitimate scores for cutoff selection. The cutoff excludes
unaffordable ties and targets at most 0.8% false positives on that sample.
Scores are ranks for review and do not estimate a customer's fraud probability.

The second population uses seed 2027. Earlier studies examined some of these
transactions, so a fresh seed is needed for independent confirmation.
The program checks unique label coverage, counts and consecutive calendar days.
Each event ID contributes once. Features use current transaction fields and
the sender's prior arrivals, including elapsed time, previous amount and
changes in device, SIM and recipient. State starts empty for each population.
The model receives no raw account identifiers, scenario labels or dates.

## Reading the report

- `model` counts scores at or above the frozen cutoff.
- `tier_alone` and `by_tier` count amounts above the configured sender tier
  ceiling, assuming empty exception lists.
- `model_or_tier` counts the union without double-counting overlapping alerts.
- `periods` shows model results in consecutive 30-day windows.
- `scenarios` contains only fraud rows, so the false-positive rate is undefined.

This study omits the live Redis feature store, production rule engine,
allow and block lists, and final action selection. It cannot certify the
deployed pipeline or justify changing any mandatory tier limit.

## Results

The [90-day report](../bench/results/phase1/report.json) covers 5,627,374
unique evaluation events including 22,082 labelled frauds.

| Check | Fraud flagged | Legitimate flagged | Recall | False positive rate |
|---|---:|---:|---:|---:|
| Standalone candidate | 21,558 | 53,191 | 97.63% | 0.949% |
| Tier check alone | 5,376 | 75,347 | 24.35% | 1.344% |
| Either check | 21,561 | 126,251 | 97.64% | 2.252% |

The candidate exceeded 1% false positives in days 1–30 (1.344%), then
recorded 0.797% and 0.747%. Mule recall was 58.18%. The aggregate result
does not guarantee either stable monthly performance or coverage of every scenario.

Tier 1 accounts contributed 73,940 of 75,347 legitimate tier flags.
The generator's manifest uses daily limits of 200,000 and 1,000,000 RWF
for tiers 1 and 2. The pipeline compares a single amount with 50,000 and
500,000 RWF respectively. Reconcile these assumptions before interpreting
policy holds as model mistakes. With empty lists the tier check alone exceeds
the combined 1% budget, regardless of the model threshold.

The live tier check has since moved to the sender's 24-hour outbound total with
the generator's limits. The tables above keep the original single-amount check.
