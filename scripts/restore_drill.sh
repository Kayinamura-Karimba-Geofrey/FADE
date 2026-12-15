#!/usr/bin/env bash
# Restore a PostgreSQL dump and Redis snapshot into disposable instances.
# Usage: bash scripts/restore_drill.sh [backup-dir]
set -euo pipefail

cd "$(dirname "$0")/.."
COMPOSE=(docker compose --profile infra)
if [[ -z "${COMPOSE_FILE:-}" ]]; then
  COMPOSE+=(-f deploy/docker-compose.yml)
fi
if [[ $# -ge 1 ]]; then
  OUT="$1"
else
  OUT="$(ls -dt backups/*/ 2>/dev/null | head -1 || true)"
fi
if [[ -z "$OUT" || ! -f "$OUT/SHA256SUMS" || ! -f "$OUT/fade.dump" || ! -f "$OUT/redis.rdb" ]]; then
  echo "restore-drill: no complete backup bundle" >&2
  exit 1
fi
(cd "$OUT" && sha256sum --check --strict SHA256SUMS)

START=$(date +%s)
SCRATCH_DB="fade_restore_${BASHPID}_${RANDOM}"
pg_created=no
redis_container=
cleanup() {
  if [[ "$pg_created" == yes ]]; then
    "${COMPOSE[@]}" exec -T postgres sh -c 'dropdb -U "$POSTGRES_USER" --if-exists "$1"' sh "$SCRATCH_DB" >&2 || true
  fi
  if [[ -n "$redis_container" ]]; then
    docker rm -fv "$redis_container" >/dev/null || true
  fi
}
trap cleanup EXIT

"${COMPOSE[@]}" exec -T postgres sh -c 'createdb -U "$POSTGRES_USER" "$1"' sh "$SCRATCH_DB"
pg_created=yes
"${COMPOSE[@]}" exec -T postgres sh -c \
  'exec pg_restore --exit-on-error -U "$POSTGRES_USER" -d "$1" --no-owner --no-privileges' sh "$SCRATCH_DB" < "$OUT/fade.dump"

rows=$("${COMPOSE[@]}" exec -T postgres sh -c \
  'psql -U "$POSTGRES_USER" -d "$1" -At --set=ON_ERROR_STOP=1 -c "select (select count(*) from decisions), (select count(*) from cases), (select count(*) from audit_log)"' sh "$SCRATCH_DB")
IFS='|' read -r decisions cases audit <<< "$rows"

redis_image=$("${COMPOSE[@]}" config --format json | python3 -c 'import json, sys; print(json.load(sys.stdin)["services"]["redis"]["image"])')
redis_container=$(docker create --network none --entrypoint redis-server "$redis_image" \
  --dir /data --dbfilename dump.rdb --appendonly no --save "")
docker cp "$OUT/redis.rdb" "$redis_container:/data/dump.rdb"
docker start "$redis_container" >/dev/null
for _ in $(seq 1 20); do
  if [[ $(docker exec "$redis_container" redis-cli PING 2>/dev/null || true) == PONG ]]; then
    break
  fi
  sleep 1
done
redis_persistence=$(docker exec "$redis_container" redis-cli --raw INFO persistence)
if ! printf '%s\n' "$redis_persistence" | tr -d '\r' | grep -Fx 'loading:0' >/dev/null; then
  echo "restore-drill: Redis did not finish loading the snapshot" >&2
  exit 1
fi
redis_keys=$(docker exec "$redis_container" redis-cli --raw INFO keyspace |
  awk -F'[=,]' '/^db[0-9]+:keys=/ {total += $2} END {print total+0}')
END=$(date +%s)
if [[ -f "$OUT/backup_epoch" ]]; then
  read -r BACKUP_EPOCH < "$OUT/backup_epoch"
else
  BACKUP_EPOCH=$(stat -c %Y "$OUT/fade.dump")
fi
REPORT="${OPERATIONS_REPORT:-bench/results/$(date -u +%F)/operations.json}"

python3 - "$OUT" "$START" "$END" "$BACKUP_EPOCH" "$decisions" "$cases" "$audit" "$redis_keys" "$REPORT" <<'PY'
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

backup_dir, start, end, epoch, decisions, cases, audit, redis_keys, report = sys.argv[1:]
rto = int(end) - int(start)
rpo = max(0, int(start) - int(epoch))
payload = {
    "generated_at": datetime.now(UTC).isoformat(),
    "backup_dir": backup_dir,
    "backup_restore": {
        "passed": True,
        "rto_seconds": rto,
        "rto_minutes": round(rto / 60, 2),
        "rpo_minutes": round(rpo / 60, 2),
        "targets_met": rto <= 30 * 60 and rpo <= 15 * 60,
        "restored_rows": {"decisions": int(decisions), "cases": int(cases), "audit_log": int(audit)},
        "restored_redis_keys": int(redis_keys),
    },
    "upgrade": {"status": "NOT_RUN", "note": "Historical release data was outside this drill"},
    "rolling_upgrade": {"status": "NOT_RUN", "note": "This drill restores a snapshot"},
    "scaling": {"summary": "not exercised in this drill"},
}
report_path = Path(report)
report_path.parent.mkdir(parents=True, exist_ok=True)
result = json.dumps(payload, indent=2) + "\n"
report_path.write_text(result)
print(result, end="")
PY
