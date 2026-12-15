# Replay regression changelog

Every update to `tests/golden-replay/expected_*` must add an entry here in the
same commit. CI fails if expectations change without a changelog entry.

- 2026-11-16T00:00:00Z: Initial Phase 6 golden replay baseline (data/golden,
  prod rules, neutral candidate).

- 2026-12-15: Refresh the report engine version to 1.0.0. The regenerated dataset produces the same decision digest and metric values.
