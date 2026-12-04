#!/usr/bin/env bash
set -euo pipefail

# LM-040: isolate whichever Coordinator currently owns the leadership lease.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT_DIR/infra/compose.yaml")
PROJECT_NETWORK=""
LEADER_CONTAINER=""
FOLLOWER_CONTAINER=""
ACTIVE_CONTAINER=""
idempotency_header="Idempotency-Key"
isolated_request_key="isolated"
authoritative_request_key="authoritative"

cleanup() {
  if [[ -n "$PROJECT_NETWORK" && -n "$ACTIVE_CONTAINER" ]]; then
    docker network connect "$PROJECT_NETWORK" "$ACTIVE_CONTAINER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

"${COMPOSE[@]}" up -d --build --wait coordinator coordinator-follower
LEADER_CONTAINER="$(${COMPOSE[@]} ps -q coordinator)"
FOLLOWER_CONTAINER="$(${COMPOSE[@]} ps -q coordinator-follower)"
PROJECT_NETWORK="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}' "$LEADER_CONTAINER" | head -n1)"

leader_port="${COORDINATOR_PORT:-8000}"
follower_port="${COORDINATOR_FOLLOWER_PORT:-8004}"
metric() {
  curl --fail --silent "http://localhost:$1/metrics" \
    | awk '$1 == "ledgermesh_coordinator_leader" { print $2; exit }'
}

for _attempt in {1..30}; do
  [[ "$(metric "$leader_port")" == "1.0" || "$(metric "$follower_port")" == "1.0" ]] && break
  sleep 1
done
if [[ "$(metric "$leader_port")" == "1.0" ]]; then
  active_port="$leader_port"
  standby_port="$follower_port"
  ACTIVE_CONTAINER="$LEADER_CONTAINER"
else
  active_port="$follower_port"
  standby_port="$leader_port"
  ACTIVE_CONTAINER="$FOLLOWER_CONTAINER"
fi

echo "active Coordinator port: $active_port"
echo "isolating container $ACTIVE_CONTAINER from $PROJECT_NETWORK"
docker network disconnect "$PROJECT_NETWORK" "$ACTIVE_CONTAINER"
sleep 12

# Reconnect after lease expiry so the stale process can be inspected. A process
# that exits on lease loss is also a valid minority-side stop.
if docker network connect "$PROJECT_NETWORK" "$ACTIVE_CONTAINER" >/dev/null 2>&1; then
  sleep 1
  stale_metric="$(metric "$active_port" || true)"
  test "$stale_metric" = "0.0"
  stale_http_expected=503
else
  running="$(docker inspect -f '{{.State.Running}}' "$ACTIVE_CONTAINER" 2>/dev/null || echo false)"
  test "$running" = "false"
  stale_http_expected=000
fi
test "$(metric "$standby_port")" = "1.0"

payload='{"user_id":"lm040-user","reward_id":"lm040-reward","quantity":1,"coordination_mode":"saga"}'
old_status="$(curl --silent --output /dev/null --write-out '%{http_code}' \
  -X POST "http://localhost:$active_port/v1/redemptions" \
  -H 'Content-Type: application/json' \
  -H "$idempotency_header: $isolated_request_key" \
  --data "$payload")"
new_response="$(curl --fail --silent \
  -X POST "http://localhost:$standby_port/v1/redemptions" \
  -H 'Content-Type: application/json' \
  -H "$idempotency_header: $authoritative_request_key" \
  --data "$payload")"
test "$old_status" = "$stale_http_expected"

transaction_id="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$new_response")"
for _attempt in {1..30}; do
  status="$(curl --fail --silent "http://localhost:$standby_port/v1/redemptions/$transaction_id" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' || true)"
  case "$status" in
    COMPLETED|COMMITTED|ABORTED|COMPENSATED|FAILED|REJECTED) break ;;
  esac
  sleep 1
done
transitions="$(curl --fail --silent \
  "http://localhost:$standby_port/internal/v1/redemptions/$transaction_id/transitions")"
terminal_count="$(python3 -c \
  'import json,sys; rows=json.load(sys.stdin); terminal={"COMPLETED","COMMITTED","ABORTED","COMPENSATED","FAILED","REJECTED"}; print(sum(row.get("to_status") in terminal for row in rows))' \
  <<<"$transitions")"
test "$terminal_count" -le 1

# Advance Wallet's high-water mark with the current etcd leadership revision.
# The demo redemption may fail before reaching Wallet, so it cannot do this.
fencing_token="$(
  ETCDCTL_API=3 "${COMPOSE[@]}" exec -T etcd-1 \
    etcdctl --endpoints=http://127.0.0.1:2379 \
    get /ledgermesh/coordinator/leader -w json \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["kvs"][0]["create_revision"])'
)"
fresh_transaction_id="$(python3 -c 'import uuid; print(uuid.uuid4())')"
fresh_correlation_id="$(python3 -c 'import uuid; print(uuid.uuid4())')"
fresh_status="$(curl --silent --output /dev/null --write-out '%{http_code}' \
  -X POST "http://localhost:${WALLET_PORT:-8001}/v1/transactions/$fresh_transaction_id/prepare" \
  -H 'Content-Type: application/json' \
  --data "{\"correlation_id\":\"$fresh_correlation_id\",\"user_id\":\"lm040-user\",\"points\":1,\"fencing_token\":$fencing_token}")"
test "$fresh_status" = "200"

for _attempt in {1..30}; do
  stale_status="$(curl --silent --output /dev/null --write-out '%{http_code}' \
    -X POST "http://localhost:${WALLET_PORT:-8001}/v1/transactions/$(python3 -c 'import uuid; print(uuid.uuid4())')/prepare" \
    -H 'Content-Type: application/json' \
    --data "{\"correlation_id\":\"$(python3 -c 'import uuid; print(uuid.uuid4())')\",\"user_id\":\"lm040-user\",\"points\":1,\"fencing_token\":0}")"
  [[ "$stale_status" == "409" ]] && break
  sleep 1
done
test "$stale_status" = "409"

echo "LM-040 minority-partition smoke test passed"
