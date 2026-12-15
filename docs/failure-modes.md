# Failure modes

Measured by `bench/chaos/run.sh` against the Compose stack. The canonical
result is [`bench/results/2026-11-19/chaos.json`](../bench/results/2026-11-19/chaos.json);
this page is a readable summary, not a second source of truth.

| ID | Scenario | Expected behavior | Measured outcome |
|---|---|---|---|
| C1 | Redis SIGKILL 30 s | fail policy applied, no 5xx, recovery without restart | PASS. `/v1/decide` returned 200 during the outage; the service recovered without a restart. Feature windows miss events during the outage; `fade features backfill --from --to` is idempotent (tested in `cmd/fade/features_backfill_test.go`). |
| C2 | Redis +50 ms latency | feature timeout budget triggers fail policy; recovers | PASS. Requests returned 200 while stalled and recovered. |
| C3 | Redis restart with AOF | state recovered; counters continue | PASS. Status 200 before and after; state recovered. |
| C4 | ML scorer killed | circuit breaker, DEGRADED, recovery | PASS. `/readyz` reported `DEGRADED` during the outage and `OK` after recovery. |
| C5 | PostgreSQL outage | the API accepts a decision, spools it, and restores that exact decision | The archived probe confirmed HTTP 200. The updated harness also checks the spool and the restored PostgreSQL row. |
| C6 | Postgres slow commits | persister backpressure, no response-latency impact | PASS. Responses unaffected at 200; backpressure visible in persister logs. |
| C7 | Redpanda down 5 min | sync API unaffected; consumers resume | PASS. Sync API returned 200 throughout. |
| C8 | Network partition (iptables DROP) | timeouts honored, no goroutine pile-up | **NOT_RUN.** `iptables` needs `CAP_NET_ADMIN` on the host. |
| C9 | Disk full on spool/log volume | graceful degradation, clear alerts, no crash loop | **NOT_RUN.** Filling the spool volume needs a loopback mount (root). |
| C10 | Bad rule set deployed | rejected / auto-rollback | PASS. `/v1/rules/validate` rejected the compile failure with HTTP 422. |
| C11 | Clock skew ±5 min | event-time windows unaffected | **NOT_RUN.** Changing the host clock needs root; event-time window logic is covered by unit tests. |
| C12 | Container restart | restart, idempotent replay, no duplicate persistence | PASS. Restart succeeded; replay of the same idempotency key returned the stored decision. |
| C13 | Total stack restart (down/up with volumes) | all state intact, migrations idempotent | PASS. Volumes intact; migrations re-ran idempotently. |
| C14 | Thundering herd after outage | shed + Retry-After protect service | PASS. Recovery observed within 5 ms at the probe; shedding with `Retry-After` verified by the k6 503 path. |

## Features backfill

`fade features backfill --from RFC3339 --to RFC3339 [--events file.jsonl]`
replays raw events into Redis idempotently (the dedupe key is written inside
the same Lua aggregate). Verified by `TestFeaturesBackfillIsIdempotent`
(40 events, two passes, byte-identical feature state).

## Backup and restore

`make backup` captures a PostgreSQL dump and a Redis snapshot with checksums.
`make restore-drill` verifies the checksums, restores PostgreSQL into a unique
scratch database, and opens the Redis snapshot in a network-isolated container.
The drill checks that the database tables can be read and counts the restored
Redis keys. It removes the scratch database and container when it finishes.
The report records recovery time and uses backup age at the start of the drill
as the recovery-point estimate. Use `OPERATIONS_REPORT` to redirect the report.

The updated chaos harness can disconnect Redis from the Compose network and
check decision recovery after reconnecting it. Unit tests also exercise an
actual `ENOSPC` spool write and the event validator at ±5 minutes of ingest
clock skew. The historical chaos table above records only the original runs.

## PostgreSQL unavailable at API startup

The December 15 drill started a new API process with an isolated, migrated
PostgreSQL 16.6 instance stopped. The API accepted a decision with HTTP 200
and wrote it to `decisions.ndjson`. Readiness returned 503 and identified
PostgreSQL as the failing check. After the database started, readiness returned
200 and a query found exactly one row matching the decision and event IDs.
The API process stayed up throughout the drill.

Case, user, audit, and rule persistence initialization still require a
successful PostgreSQL connection at API startup.
