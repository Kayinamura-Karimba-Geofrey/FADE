# Phase 4 scaling smoke test

Run `python scripts/scale_smoke.py` from the repository root on Linux with Go
and Docker available. Use an idle API host. The default runs k6 locally. To
move load generation to a separate Linux host with Docker and SSH access, set
`K6_SSH_TARGET=user@load-host` and `SCALE_PUBLIC_HOST=<API-host-IP-or-DNS>`.
The API host starts three API processes bound to `0.0.0.0`; allow inbound access
to their selected ports from the load host. Do not expose these test ports to
untrusted networks. The remote Docker daemon must have the `grafana/k6:0.50.0`
image or be able to pull it.

The harness starts three local API processes with GOMAXPROCS=4 each, disposable
shared Redis and PostgreSQL, and separate spool and audit paths. Each API gets
an independent request stream through round-robin URL selection. It writes
trial summaries to `scale-smoke.json` and before/after `/metrics` snapshots,
generator and target metadata to `scale-smoke-evidence.json`. The snapshots
include decision, Redis and persistence metrics exported by the API. Compare
the deltas with the k6 latency and drop results to locate pressure. The script
collects failed threshold results as evidence; inspect the metrics even when
it exits successfully.

## Observed limits

[Ten-second trials](../bench/results/phase4/rules-only.json) used direct
round-robin dispatch, up to 650 virtual users, no ML or Kafka, and shared
database state across successive trials. One API received all traffic in
the first trial. The load generator ran on the same machine.

| APIs receiving traffic | Target/s | HTTP requests/s | P99 ms | Dropped iterations | Degraded |
|---|---:|---:|---:|---:|---:|
| 1 | 1,000 | 998 | 39.53 | 13 | 0.15% |
| 3 | 1,000 | 988 | 89.22 | 115 | 0.73% |
| 3 | 3,000 | 2,881 | 142.07 | 927 | 55.63% |
| 3 | 10,000 | 3,814 | 272.66 | 61,375 | 75.39% |

All trials failed the zero-drop and zero-degradation requirements. HTTP
errors were zero. k6 exhausted its virtual user limit at the highest rate.
These results cannot establish sustained capacity or isolate the bottleneck.
Measure with a separate generator and inspect Redis, persistence and request
latencies before increasing concurrency.

## Scoring client

ML_BATCH_WORKERS controls simultaneous scorer calls per API (default 1,
range 1–16). Increase only with spare scorer capacity. Expired queued work
is filtered before dispatch. The rolling breaker tracks failure and slow
sample counts as entries arrive and expire, preserving its percentile test.

Run `go test ./internal/scoring -run '^$' -bench BenchmarkRollingWindow -count=3`.
On an i7-1355U, updating a window of 100,000 samples took 262–320 ns per
operation. This measures local bookkeeping only. The concurrent batch test
uses a test server. Real ML throughput still needs a separate benchmark.
