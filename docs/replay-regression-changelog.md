# Replay regression changelog

Every update to `tests/golden-replay/expected_*` must add an entry here in the
same commit. CI fails if expectations change without a changelog entry.

- 2026-11-16T00:00:00Z: Initial Phase 6 golden replay baseline (data/golden,
  prod rules, neutral candidate).

- 2026-12-15: Refresh the report engine version to 1.0.0. The regenerated dataset produces the same decision digest and metric values.
- 2026-12-28T23:49:23Z: Rule set v2 excludes unknown SIM change times from R-ATO-001 (d134fd5). Expectations were not refreshed with that change.
- 2026-12-28T23:49:47Z: Tier holds compare the sender 24h outbound total with 200k/1M/5M RWF instead of a single amount with 50k/500k/5M.
- 2026-12-28T23:57:30Z: Production rules v3 weight the model 75 percent and rules 25 percent. Decisions are unchanged because the golden replay runs without a model.
- 2026-12-29T00:50:03Z: pyarrow 23 changes parquet bytes and so the dataset hash; decisions digest unchanged
- 2026-12-29T00:56:59Z: cycle search expires its cache by event time and follows the newest transfers; four R-CIR-001 decisions change (3 fraud, 1 legitimate)
