#!/usr/bin/env bash
# Create .env from .env.example with random secrets. Never overwrites .env.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -e .env ]] && exit 0
umask 077
tmp=$(mktemp .env.XXXXXX)
trap 'rm -f -- "$tmp"' EXIT
while IFS= read -r line || [[ -n "$line" ]]; do
  case "$line" in
    JWT_SECRET=* | FADE_PSEUDONYM_KEY=* | BOOTSTRAP_ADMIN_PASSWORD=* | REDIS_PASSWORD=* | SCORER_ADMIN_TOKEN=*)
      line="${line%%=*}=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')"
      ;;
  esac
  printf '%s\n' "$line"
done < .env.example > "$tmp"
mv -n -- "$tmp" .env
echo "created .env with random secrets; the first dashboard sign-in uses BOOTSTRAP_ADMIN_PASSWORD"
