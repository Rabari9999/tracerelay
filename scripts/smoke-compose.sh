#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export MARIADB_ROOT_PASSWORD MARIADB_PASSWORD TRACERELAY_ADMIN_TOKEN TRACERELAY_INGEST_SECRET
MARIADB_ROOT_PASSWORD=$(openssl rand -hex 24)
MARIADB_PASSWORD=$(openssl rand -hex 24)
TRACERELAY_ADMIN_TOKEN=$(openssl rand -hex 24)
TRACERELAY_INGEST_SECRET=$(openssl rand -hex 24)
export TRACERELAY_DEMO_HOST=http://localhost
export TRACERELAY_PROXY_BIND=127.0.0.1
export TRACERELAY_PROXY_HTTP=18080
export TRACERELAY_PROXY_HTTPS=18443

compose=(docker compose -p "tracerelay-smoke-$$" -f compose.yaml -f deploy/demo.compose.yaml)
origin="http://localhost:${TRACERELAY_PROXY_HTTP}"
cleanup() {
  local result=$?
  if [ "$result" -ne 0 ]; then "${compose[@]}" logs --tail=30; fi
  "${compose[@]}" down --volumes --rmi local
}
trap cleanup EXIT

get() { curl --max-time 5 -fsS "$origin$1"; }
delivered='select(.event.status == "delivered" and [.attempts[].http_code] == [204,503,503])'
"${compose[@]}" up --build --wait --wait-timeout 90
for _ in {1..15}; do
  if get /health >/dev/null 2>&1; then break; fi
  sleep 1
done
get /health | jq -e '.status == "ok"'
test "$(curl --max-time 5 -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TRACERELAY_ADMIN_TOKEN" "$origin/api/events")" = 404
test "$(curl --max-time 5 -s -o /dev/null -w '%{http_code}' -X POST "$origin/api/sample")" = 404
test "$(curl --max-time 5 -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/api/events)" = 401

for _ in {1..30}; do
  if get /api/sample | jq -e "$delivered" >/dev/null; then break; fi
  sleep 1
done
before=$(get /api/sample | jq -ce "$delivered")

"${compose[@]}" restart app
for _ in {1..15}; do
  if get /health >/dev/null 2>&1; then break; fi
  sleep 1
done
after=$(get /api/sample | jq -ce "$delivered")
test "$before" = "$after"
printf '%s\n' 'TraceRelay persisted the real 503, 503, 204 attempt history across an app restart.'
