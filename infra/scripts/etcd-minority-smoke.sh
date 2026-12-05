#!/usr/bin/env bash
set -euo pipefail

# LM-040: isolate whichever Coordinator holds the leadership lease from the
# backend network (and so from the etcd majority) and check that:
#   - the isolated Coordinator itself reports leader=0 and rejects new work
#     with HTTP 503, probed from inside its container while still isolated;
#   - the follower takes over with a strictly larger fencing token;
#   - a 2PC redemption left in a durable, non-terminal state by the old leader
#     is finished by the new leader with exactly one terminal transition;
#   - the new leader commits fresh work;
#   - Wallet rejects the old leader's real token once it has seen the new one.
#
# The in-flight redemption is held without any test hook in the services: the
# Wallet is detached from the network, so the old leader's prepare fails fast,
# it durably decides ABORT, and the abort cannot be delivered. The script checks
# that ABORT_DECIDED state before it isolates the leader.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"
COMPOSE=(docker compose -f infra/compose.yaml)
LEADER_KEY=/ledgermesh/coordinator/leader
lease_ttl="${COORDINATOR_LEADER_TTL_SECONDS:-9}"
lease_timeout=$((lease_ttl * 3 + 10))
leader_port="${COORDINATOR_PORT:-8000}"
follower_port="${COORDINATOR_FOLLOWER_PORT:-8004}"
wallet_port="${WALLET_PORT:-8001}"
TERMINAL="COMPLETED COMMITTED ABORTED COMPENSATED FAILED REJECTED"

NETWORK=""
ISOLATED=""
WALLET_DETACHED=""

# Reconnect with the Compose service name as an alias, as Compose does: the
# Coordinator reaches the Wallet as http://wallet:8001.
reconnect() {
  local service
  service="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$1")"
  docker network connect --alias "$service" "$NETWORK" "$1"
}

cleanup() {
  if [[ -n "$NETWORK" && -n "$WALLET_DETACHED" ]]; then
    reconnect "$WALLET_DETACHED" >/dev/null 2>&1 || true
  fi
  if [[ -n "$NETWORK" && -n "$ISOLATED" ]]; then
    reconnect "$ISOLATED" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

uuid() { python3 -c 'import uuid; print(uuid.uuid4())'; }
field() { python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
is_terminal() { [[ " $TERMINAL " == *" $1 "* ]]; }

metric() {
  curl --fail --silent --max-time 2 "http://localhost:$1/metrics" \
    | awk '$1 == "ledgermesh_coordinator_leader" { print $2; exit }'
}

status_of() {
  curl --fail --silent --max-time 2 "http://localhost:$1/v1/redemptions/$2" | field status
}

redeem() {
  curl --fail --silent -X POST "http://localhost:$1/v1/redemptions" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: lm040-$(uuid)" \
    --data '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}' \
    | field transaction_id
}

leader_token() {
  "${COMPOSE[@]}" exec -T etcd-1 etcdctl --endpoints=http://127.0.0.1:2379 \
    get "$LEADER_KEY" -w json \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["kvs"][0]["create_revision"])'
}

wait_terminal() {
  local port="$1" transaction_id="$2" status=""
  for _ in $(seq 1 60); do
    status="$(status_of "$port" "$transaction_id" || true)"
    if is_terminal "$status"; then
      echo "$status"
      return
    fi
    sleep 1
  done
  fail "redemption $transaction_id did not finish; last status '$status'"
}

terminal_transitions() {
  curl --fail --silent "http://localhost:$1/internal/v1/redemptions/$2/transitions" \
    | python3 -c "import json, sys; print(sum(row['to_status'] in '$TERMINAL'.split() for row in json.load(sys.stdin)))"
}

# Probe the isolated Coordinator from inside its own container: its published
# port goes through the network it was removed from. Prints "<leader> <POST status>".
probe_isolated() {
  docker exec "$ISOLATED" python - <<'PY'
import json, urllib.error, urllib.request, uuid

leader = "missing"
with urllib.request.urlopen("http://localhost:8000/metrics", timeout=2) as response:
    for line in response.read().decode().splitlines():
        if line.startswith("ledgermesh_coordinator_leader "):
            leader = line.split()[1]
body = json.dumps({
    "user_id": "user-alice",
    "reward_id": "reward-coffee",
    "quantity": 1,
    "coordination_mode": "two_phase_commit",
}).encode()
request = urllib.request.Request(
    "http://localhost:8000/v1/redemptions",
    data=body,
    method="POST",
    headers={"Content-Type": "application/json", "Idempotency-Key": f"lm040-{uuid.uuid4()}"},
)
try:
    with urllib.request.urlopen(request, timeout=5) as response:
        status = response.status
except urllib.error.HTTPError as error:
    status = error.code
print(leader, status)
PY
}

echo "== starting the Coordinators, Wallet and Catalog"
"${COMPOSE[@]}" up -d --build --wait coordinator coordinator-follower wallet catalog
LEDGERMESH_ENV=local uv run --quiet python -m infra.scripts.seed seed wallet catalog

LEADER_CONTAINER="$("${COMPOSE[@]}" ps -q coordinator)"
FOLLOWER_CONTAINER="$("${COMPOSE[@]}" ps -q coordinator-follower)"
WALLET_CONTAINER="$("${COMPOSE[@]}" ps -q wallet)"
NETWORK="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}' "$LEADER_CONTAINER" | head -n1)"

active_port=""
for _ in $(seq 1 30); do
  if [[ "$(metric "$leader_port" || true)" == "1.0" ]]; then
    active_port="$leader_port" standby_port="$follower_port" active="$LEADER_CONTAINER"
    break
  fi
  if [[ "$(metric "$follower_port" || true)" == "1.0" ]]; then
    active_port="$follower_port" standby_port="$leader_port" active="$FOLLOWER_CONTAINER"
    break
  fi
  sleep 1
done
[[ -n "$active_port" ]] || fail "no Coordinator acquired leadership"
old_token="$(leader_token)"
echo "active Coordinator on port $active_port, fencing token $old_token"

echo "== leaving a 2PC redemption decided but undelivered on the old leader"
docker network disconnect "$NETWORK" "$WALLET_CONTAINER"
WALLET_DETACHED="$WALLET_CONTAINER"
inflight="$(redeem "$active_port")"
held=""
for _ in $(seq 1 30); do
  held="$(status_of "$active_port" "$inflight" || true)"
  [[ "$held" == "ABORT_DECIDED" ]] && break
  is_terminal "$held" && fail "in-flight redemption finished before isolation: $held"
  sleep 1
done
[[ "$held" == "ABORT_DECIDED" ]] || fail "in-flight redemption reached '$held', expected ABORT_DECIDED"
echo "in-flight redemption $inflight is ABORT_DECIDED"

echo "== isolating the leader from the etcd majority"
docker network disconnect "$NETWORK" "$active"
ISOLATED="$active"

isolated_leader="" isolated_post=""
deadline=$((SECONDS + lease_timeout))
while (( SECONDS < deadline )); do
  if [[ "$(docker inspect -f '{{.State.Running}}' "$ISOLATED")" != "true" ]]; then
    isolated_leader="exited"
    break
  fi
  read -r isolated_leader isolated_post < <(probe_isolated || echo "error 0")
  [[ "$isolated_leader" == "0.0" ]] && break
  sleep 1
done
if [[ "$isolated_leader" == "exited" ]]; then
  echo "the isolated Coordinator stopped after losing its lease"
else
  [[ "$isolated_leader" == "0.0" ]] || fail "isolated Coordinator still reports leader=$isolated_leader"
  [[ "$isolated_post" == "503" ]] || fail "isolated Coordinator answered a redemption with $isolated_post, expected 503"
  echo "isolated Coordinator (still disconnected): leader=0, new redemption -> 503"
fi

for _ in $(seq 1 "$lease_timeout"); do
  [[ "$(metric "$standby_port" || true)" == "1.0" ]] && break
  sleep 1
done
[[ "$(metric "$standby_port" || true)" == "1.0" ]] || fail "the follower did not take over"
new_token="$(leader_token)"
(( new_token > old_token )) || fail "new fencing token $new_token is not above the old $old_token"
echo "follower on port $standby_port is leader with fencing token $new_token"

echo "== the new leader finishes the in-flight redemption"
reconnect "$WALLET_CONTAINER"
WALLET_DETACHED=""
finished="$(wait_terminal "$standby_port" "$inflight")"
[[ "$finished" == "ABORTED" ]] || fail "in-flight redemption finished as $finished, expected ABORTED"
[[ "$(terminal_transitions "$standby_port" "$inflight")" == "1" ]] \
  || fail "in-flight redemption has more than one terminal transition"
wallet_state="$(curl --fail --silent "http://localhost:$wallet_port/v1/transactions/$inflight" | field state)"
[[ "$wallet_state" == "ABORTED" ]] || fail "Wallet recorded $wallet_state for the in-flight redemption"
echo "in-flight redemption ABORTED once; Wallet agrees"

echo "== the new leader commits fresh work"
fresh="$(redeem "$standby_port")"
fresh_status="$(wait_terminal "$standby_port" "$fresh")"
[[ "$fresh_status" == "COMMITTED" ]] || fail "fresh redemption finished as $fresh_status, expected COMMITTED"
[[ "$(terminal_transitions "$standby_port" "$fresh")" == "1" ]] \
  || fail "fresh redemption has more than one terminal transition"
echo "fresh redemption $fresh COMMITTED under token $new_token"

echo "== Wallet rejects the old leader's token"
stale_body="$(mktemp)"
stale_code="$(curl --silent --output "$stale_body" --write-out '%{http_code}' \
  -X POST "http://localhost:$wallet_port/v1/transactions/$(uuid)/prepare" \
  -H 'Content-Type: application/json' \
  --data "{\"correlation_id\":\"$(uuid)\",\"user_id\":\"user-alice\",\"points\":1,\"fencing_token\":$old_token}")"
stale_type="$(field type <"$stale_body" || true)"
rm -f "$stale_body"
[[ "$stale_code" == "409" && "$stale_type" == "urn:ledgermesh:wallet:stale-fencing-token" ]] \
  || fail "old token $old_token got $stale_code $stale_type, expected a stale-fencing-token 409"
echo "old token $old_token -> 409 stale-fencing-token"

echo "== reconnecting the old leader; it must stay a follower"
reconnect "$ISOLATED"
ISOLATED=""
if [[ "$isolated_leader" != "exited" ]]; then
  sleep 3
  [[ "$(metric "$active_port" || true)" == "0.0" ]] || fail "the old leader took leadership back"
  [[ "$(metric "$standby_port" || true)" == "1.0" ]] || fail "the new leader lost leadership"
fi

echo "LM-040 minority-partition smoke test passed"
