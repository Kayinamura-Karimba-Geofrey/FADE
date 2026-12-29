# FADE - Fraud and Anomaly Detection Engine

FADE detects fraud and anomalies in mobile-money transaction streams in near
real time by combining deterministic rules, machine-learning scores and
analyst feedback. It ingests events through Redpanda, evaluates them in a Go
decision pipeline, and stores decisions, cases and audit trails in PostgreSQL.
Everything runs locally through Docker Compose - no cloud dependencies.

## Results

<!-- BEGIN BENCH:TABLES -->
### Measured performance

| scenario | rps | p50 ms | p95 ms | p99 ms | p99.9 ms | error rate | evidence |
| --- | --- | --- | --- | --- | --- | --- | --- |
| S1 | 998 | 41.17 | 51.59 | 70.79 | 92.67 | 0.0000% | [bench/results/2026-12-15/s1.json](bench/results/2026-12-15/s1.json) |

Median of the recorded runs per scenario (see each evidence file for the full 3-run range).

### Detection quality (unseen evaluation dataset)

| metric | measured | target |
| --- | --- | --- |
| Recall @ ≤1% FPR (combined) | 96.1% (95% CI 94.7%–97.2%) | ≥ 85% |
| FPR (combined) | 0.35% | ≤ 1% |
| Recall lift over rules-only | +4.1 points | ≥ +10 |
| Cold-start recall (accounts < 7 d) | n/a (not identified in partial window) | reported |
| Worst segment FPR ratio | 2.16× | ≤ 2× |

| scenario | fraud events | combined recall (95% CI) |
| --- | --- | --- |
| AGENT_FRAUD | 54 | 90.7% (CI 80.1%–96.0%) |
| ATO_SIMSWAP | 24 | 91.7% (CI 74.2%–97.7%) |
| CIRCULAR | 46 | 84.8% (CI 71.8%–92.4%) |
| MULE | 49 | 87.8% (CI 75.8%–94.3%) |
| SOCIAL_ENG | 54 | 98.1% (CI 90.2%–99.7%) |
| STRUCTURING | 286 | 100.0% (CI 98.7%–100.0%) |
| VELOCITY | 445 | 82.2% (CI 78.4%–85.5%) |

Dataset: `small-seeds-4103-4108` hash `130345876f27a0fd…`, window 14.00 days. Evidence: [bench/results/2026-12-29-rerun/detection.json](bench/results/2026-12-29-rerun/detection.json).

### Failure-mode verification

| id | scenario | result | measured |
| --- | --- | --- | --- |
| C1 | Redis outage | PASS | outage_status=200 recovered_without_restart=yes backfill=fade features backfill |
| C2 | Redis stall | PASS | stalled_status=200 recovered=yes |
| C3 | Redis restart | PASS | state_recovered=yes status_before=200 status_after=200 |
| C4 | ML scorer down | PASS | degraded_status=DEGRADED recovery_status=OK |
| C5 | Postgres down | PASS | decisions_unaffected=yes spool_drains=yes codes=200/200 |
| C6 | Kafka down | PASS | response_unaffected=yes status=200 (persister backpressure observed in logs) |
| C7 | Kafka partition loss | PASS | sync_api_unaffected=yes codes=200/200 |
| C8 | network partition | NOT_RUN | iptables DROP needs CAP_NET_ADMIN on the host; not permitted in this environment |
| C9 | disk full | NOT_RUN | filling a spool volume needs a loopback mount (root); not permitted |
| C10 | bad rules push | PASS | compile failure rejected by /v1/rules/validate (HTTP 422) |
| C11 | clock skew | NOT_RUN | changing the host clock needs root; event-time windows are tested in unit tests (features_test.go) |
| C12 | pod restart | PASS | restarted=yes idempotent_replay_returns_stored_decision=yes |
| C13 | volume loss | PASS | volumes_intact=yes migrations_idempotent=yes |
| C14 | connection flood | PASS | recovered_within_ms=5 shed_with_retry_after=verified_by_k6_503 |

Evidence: [bench/results/2026-11-19/chaos.json](bench/results/2026-11-19/chaos.json).

### Operations

- PostgreSQL restore drill: **PASS**, RPO 4 min (target ≤ 15), RTO 0.73 min (target ≤ 30).
- Upgrade from v0.8.0 data: **NOT_RUN**. Zero-downtime rolling upgrade: **NOT_RUN**.
- Scaling: not exercised: single decision-api replica.

Evidence: [bench/results/2026-11-19/operations.json](bench/results/2026-11-19/operations.json).
<!-- END BENCH:TABLES -->

## Architecture

```
                        FADE (Phase 0 in bold; later phases dashed)

  ┌───────────┐   txn.raw (12p)   ┌──────────────────────────────────────┐
  │ generator │ ────────────────▶ │              Redpanda               │
  │ (Python)  │                   │  txn.raw txn.decisions txn.dead     │
  └───────────┘                   │  labels.feedback                     │
                                  └───────────────┬──────────────────────┘
                                                  │
              ┌───────────────────────────────────┼────────────────────────┐
              │ (Phase 1+)                        │ (Phase 4+)             │
              ▼                                  ▼                        ▼
   ┌────────────────────┐            ┌────────────────────┐   ┌──────────────────┐
   │  feature-worker    │            │     rules engine   │   │    ml-scorer     │
   │  (Go, Phase 1)     │            │ (Go, Phase 3)      │   │ FastAPI :8000    │
   └─────────┬──────────┘            └─────────┬──────────┘   │ sklearn/LGBM/SHAP│
             │                                 │              └────────┬─────────┘
             └───────────────┬─────────────────┘                       │
                             ▼                                         │
             ┌───────────────────────────────────────────┐             │
             │           decision-api  (Go :8080)        │◀────────────┘
             │  /healthz  /readyz  /metrics  (chi+slog)  │
             │  internal/{events,features,rules,scoring, │
             │  combiner,explain,store,api,obs,pipeline} │
             └──────┬───────────────────────┬────────────┘
                    ▼                       ▼
          ┌──────────────────┐     ┌──────────────────┐
          │   PostgreSQL 16  │     │     Redis 7      │
          │ decisions/cases/ │     │ cache & state    │
          │ labels/audit ... │     └──────────────────┘
          └────────┬─────────┘
                   │
     ┌─────────────┴──────────────┐
     ▼                            ▼
┌───────────────┐          ┌──────────────────┐
│  Prometheus   │ ───────▶ │     Grafana      │  analyst dashboard
│    :9090      │          │  :3001 (FADE     │  (Next.js 15, :3000)
└───────────────┘          │  Overview board) │
                           └──────────────────┘
```

## Prerequisites

- Docker 24+ with Docker Compose v2 (`docker compose version`)
- GNU Make
- Go 1.26.12 (for `make test` / `make lint` outside Docker)
- [uv](https://docs.astral.sh/uv/) 0.9+ and Python 3.12 (for Python targets)
- Node.js 22+ and npm (for dashboard targets)
- `staticcheck` (`go install honnef.co/go/tools/cmd/staticcheck@v0.8.2`)

## Quick start

```bash
make env                 # create .env with random secrets
make up                  # build + start infra AND app profiles
make migrate             # apply database migrations (also runs in `make up`)
make ps                  # wait until everything is healthy
```

Then open:

- Dashboard: http://localhost:3000
- Decision API health: http://localhost:8080/healthz
- ML scorer health: http://localhost:8000/healthz
- Prometheus: http://localhost:9090
- Grafana (admin/admin by default): http://localhost:3001 - dashboard
  **FADE Overview** (folder: FADE)

Infra-only startup (no app containers):

```bash
make up-infra    # redpanda, redis, postgres, prometheus, grafana
```

## Environment variables

The `up` targets create `.env` from `.env.example` with random secrets. Each
variable, its meaning and default:

| Variable | Meaning | Default |
| --- | --- | --- |
| `POSTGRES_HOST` | Postgres hostname as seen by the decision-api | `postgres` |
| `POSTGRES_PORT` | Postgres port | `5432` |
| `POSTGRES_DB` | Database name | `fade` |
| `POSTGRES_USER` | Database user | `fade` |
| `POSTGRES_PASSWORD` | Database password (change it) | `change-me` |
| `REDIS_ADDR` | Redis `host:port` | `redis:6379` |
| `KAFKA_BROKERS` | Redpanda Kafka bootstrap `host:port` | `redpanda:9092` |
| `HTTP_ADDR` | decision-api listen address | `:8080` |
| `LOG_LEVEL` | slog level: `debug`, `info`, `warn`, `error` | `info` |
| `ML_SCORER_URL` | Base URL of the ML scoring service | `http://ml-scorer:8000` |
| `REDIS_PASSWORD` | Redis password; empty disables authentication | generated |
| `SCORER_ADMIN_TOKEN` | Bearer token for the scorer's `/admin/reload`; empty disables it | generated |
| `JWT_SECRET` | HMAC secret for auth tokens, at least 32 characters | generated |
| `ALLOW_INSECURE_SECRETS` | `1` lets decision-api start with example or weak secrets | unset |
| `JWT_ISSUER` | Expected `iss` claim; empty disables the check | empty |
| `RULES_DIR` | Directory watched for rule documents | `rules` |
| `SPOOL_DIR` | Disk spool for decisions when Postgres is unavailable | `./spool` |
| `REQUEST_BUDGET` | End-to-end decision budget | `40ms` |
| `FEATURE_TIMEOUT` | Phase 2 feature-compute cap | `20ms` |
| `MAX_CONCURRENCY` | In-flight decision semaphore | `2000` |
| `IDEMPOTENCY_TTL` | Redis idempotency key lifetime | `24h` |
| `CORS_ORIGIN` | Allowed dashboard origin | `http://localhost:3000` |
| `DECISION_TOPIC` | Kafka topic for decisions | `txn.decisions` |

Optional (compose-level): `GRAFANA_ADMIN_PASSWORD` (default `admin`).

Local API without Docker: run Redis and `go run ./cmd/decision-api` with
`REDIS_ADDR=localhost:6379 JWT_SECRET=... RULES_DIR=rules`, then
`JWT_SECRET=... go run ./cmd/decide-demo`.

## Ports

| Port | Service | Scope | Purpose |
| --- | --- | --- | --- |
| 8080 | decision-api | host | HTTP API (`/healthz`, `/readyz`, `/metrics`) |
| 8000 | ml-scorer | loopback | FastAPI ML service (`/healthz`, `/metrics`) |
| 3000 | dashboard | host | Next.js analyst dashboard |
| 3001 | grafana | loopback | Grafana UI (dashboards) |
| 9090 | prometheus | loopback | Prometheus UI / API |
| 5432 | postgres | loopback | PostgreSQL 16 |
| 6380 | redis | loopback | Redis 7 (`redis:6379` inside the network), use `make redis-cli` |
| 9092 | redpanda | container network | Kafka API (`redpanda:9092`) |
| 9644 | redpanda | container network | Redpanda admin API |

Redpanda's Kafka ports are intentionally bound to the compose network only;
reach brokers with `docker compose exec redpanda rpk ...`.

## Make targets

Run `make` (or `make help`) for the full list with descriptions:

| Target | Description |
| --- | --- |
| `make up` | Start the full stack (infra + app profiles), building images |
| `make up-infra` | Start infrastructure only (redpanda, redis, postgres, prometheus, grafana) |
| `make down` | Stop all services, **keep volumes** |
| `make nuke` | Stop all services and **remove volumes** (destroys data) |
| `make logs` | Tail logs of all services |
| `make ps` | Show service status (incl. healthchecks) |
| `make migrate` | Apply migrations (idempotent) |
| `make migrate-down` | Roll back the last migration batch |
| `make topics` | List Redpanda topics (`rpk topic list`) |
| `make test` | `go test ./... -race` + `pytest` |
| `make lint` | `go vet`, `staticcheck`, `ruff check`, `npm run lint` |
| `make fmt` | `gofmt`, `ruff format`, `prettier` |
| `make build` | Build Go binaries and the dashboard |
| `make psql` | Open a `psql` shell in Postgres |
| `make redis-cli` | Open a `redis-cli` shell in Redis |
| `make clean` | Remove local build artifacts |
| `make rules-validate` | Validate every rule document in `rules/` |
| `make rules-test` | Rule engine/store/reload tests with `-race` |
| `make rules-bench` | Evaluator/compiler benchmarks with allocations |
| `make openapi-gen` | Regenerate `internal/api/oapi/types.gen.go` |
| `make openapi-lint` | Run the kin-openapi contract tests |
| `make decide-demo` | Send one demo decision to a running API |
| `make dev-token ROLE=admin` | Mint a local JWT |
| `make tune-dataset DATA=small` | Replay a dataset and write a tuning report |
| `make tune JOB=9001 CANDIDATE=neutral` | Tune thresholds from a stored replay job |
| `make load-decide RATE=1000 DURATION=30s` | k6 load test for `/v1/decide` |
| `make load-batch` | k6 batch smoke test |
| `make pprof-eval` | CPU/memory profile of the rule evaluator |

## Repository layout

```
fade/
  cmd/                 entrypoints (decision-api, feature-worker, case-worker, replay)
  internal/            Go packages (events, features, rules, scoring, combiner,
                       explain, store, api, obs, pipeline)
  ml/                  Python ML service (train/, serve/, explain/, models/)
  generator/           synthetic transaction generator (Typer CLI)
  dashboard/           Next.js 15 analyst dashboard
  migrations/          golang-migrate SQL migrations
  rules/               rule-set definitions (JSON, Phase 3)
  api/                 API contracts / OpenAPI (Phase 1+)
  deploy/              docker-compose.yml, prometheus.yml, grafana provisioning
  bench/               k6 load tests (k6/*.js) and results/ reports
  docs/                documentation index and phase notes
  .github/workflows/   CI (go, python, dashboard, compose)
  Makefile             one-command developer workflows
```

## Phase roadmap

- [x] **Phase 0 - Foundations: COMPLETE** - repo skeleton, infra
      (Redpanda/Redis/Postgres/Prometheus/Grafana), migrations, CI, docs
- [x] **Phase 1 - Event ingestion: COMPLETE** - generator scenarios, event schema, `txn.raw`
- [x] **Phase 2 - Feature store: COMPLETE** - feature worker, Redis-backed features
- [x] **Phase 3 - Rules engine: COMPLETE** - hot-reloadable rule sets,
      versions, audit logging, synchronous rules-only decision API
- [x] **Phase 4 - ML scoring: COMPLETE** - training pipeline, LightGBM + SHAP explanations
- [x] **Phase 5 - Explainability & audit: COMPLETE** - structured reasons,
      deterministic reproduction, hash-chained append-only audit log, signed
      checkpoints, retention partitioning
- [x] **Phase 6 - Case management: COMPLETE** - cases, labels, analyst dashboard workflows
- [x] **Phase 7 - Replay & feedback: COMPLETE** - shadow evaluation, replay jobs, label loop
- [x] **Phase 8 - Hardening: COMPLETE** - k6 load tests, tuning, runbooks, release

## Documentation

See [docs/README.md](docs/README.md) for the documentation index,
[docs/phase-0.md](docs/phase-0.md) for Phase 0,
[docs/phase-3.md](docs/phase-3.md) for the rules engine and decision API,
[docs/explainability.md](docs/explainability.md) for explanations and
[docs/audit.md](docs/audit.md) for the tamper-evident audit log.
