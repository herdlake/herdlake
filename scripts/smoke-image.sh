#!/usr/bin/env bash
# Runs the quick start with an already built image and waits until one query
# sees all 20 demo tenants. Removes its containers and volumes afterwards.
#
#   scripts/smoke-image.sh herdlake:local
#
# It uses its own compose project and ports, so it can run next to a quick
# start. SMOKE_HTTP_PORT, SMOKE_PG_PORT and SMOKE_TIMEOUT_S override them.
set -euo pipefail

image=${1:?usage: smoke-image.sh IMAGE}
cd "$(dirname "$0")/.."

export HERDLAKE_IMAGE=$image
export HERDLAKE_WRITER_IMAGE=herdlake-smoke-writer:local
export HERDLAKE_HTTP_PORT=${SMOKE_HTTP_PORT:-18080}
export HERDLAKE_PG_PORT=${SMOKE_PG_PORT:-15433}
export HERDLAKE_QUERY_TOKEN=smoke-query-token
export HERDLAKE_ADMIN_TOKEN=smoke-admin-token
export HERDLAKE_PG_PASSWORD=smoke-password
timeout_s=${SMOKE_TIMEOUT_S:-300}

compose() {
  docker compose -p herdlake-smoke -f deploy/compose.yml --profile demo "$@"
}

cleanup() {
  status=$?
  trap - EXIT
  if [ "$status" -ne 0 ]; then
    compose logs --tail 100 || true
  fi
  compose down -v || true
  docker image rm "$HERDLAKE_WRITER_IMAGE" >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

docker image inspect "$image" >/dev/null
compose build demo-writer
compose up -d --no-build

deadline=$((SECONDS + timeout_s))
body='{"sql": "SELECT count(DISTINCT _hl_tenant) = 20 AS smoke_ok FROM demo.orders"}'
answer=
while [ "$SECONDS" -lt "$deadline" ]; do
  answer=$(curl -s --max-time 10 "http://127.0.0.1:$HERDLAKE_HTTP_PORT/v1/query" \
    -H "Authorization: Bearer $HERDLAKE_QUERY_TOKEN" \
    -H "Content-Type: application/json" -d "$body" || true)
  if grep -q smoke_ok <<<"$answer" && grep -q true <<<"$answer"; then
    echo "smoke test passed: 20 tenants visible"
    exit 0
  fi
  sleep 3
done
echo "smoke test failed after ${timeout_s}s, last answer: $answer" >&2
exit 1
