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
#
# Every HTTP call runs inside the Compose network (from the Catalog container,
# which is never disconnected), so the test does not depend on host ports.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"
COMPOSE=(docker compose -f infra/compose.yaml)
LEADER_KEY=/ledgermesh/coordinator/leader
lease_ttl="${COORDINATOR_LEADER_TTL_SECONDS:-9}"
lease_timeout=$((lease_ttl * 3 + 10))
WALLET=http://wallet:8001
TERMINAL="COMPLETED COMMITTED ABORTED COMPENSATED FAILED REJECTED"
REDEMPTION='{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}'

NETWORK=""
CLIENT=""
ISOLATED=""
WALLET_DETACHED=""

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

service_of() { docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$1"; }

# Reconnect with the Compose service name as an alias, as Compose does: the
# Coordinator reaches the Wallet as http://wallet:8001.
reconnect() {
  docker network connect --alias "$(service_of "$1")" "$NETWORK" "$1"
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

uuid() { python3 -c 'import uuid; print(uuid.uuid4())'; }
field() { python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
is_terminal() { [[ " $TERMINAL " == *" $1 "* ]]; }

# http CONTAINER METHOD URL [BODY]: run one request inside CONTAINER and print
# the status code on the first line and the response body after it.
http() {
  docker exec -i "$1" python - "${@:2}" <<'PY'
import sys, urllib.error, urllib.request, uuid

method, url = sys.argv[1], sys.argv[2]
body = sys.argv[3].encode() if len(sys.argv) > 3 else None
headers = {"Content-Type": "application/json", "Idempotency-Key": f"lm040-{uuid.uuid4()}"}
request = urllib.request.Request(url, data=body, method=method, headers=headers)
try:
    with urllib.request.urlopen(request, timeout=5) as response:
        code, text = response.status, response.read().decode()
except urllib.error.HTTPError as error:
    code, text = error.code, error.read().decode()
except Exception:
    code, text = 0, ""
print(code)
print(text)
PY
}

code_of() { head -n1; }
body_of() { tail -n +2; }

# GET URL from the client container, failing unless it answers 200.
get() {
  local response
  response="$(http "$CLIENT" GET "$1")"
  [[ "$(code_of <<<"$response")" == "200" ]] || return 1
  body_of <<<"$response"
}

leader_metric() {
  get "$1/metrics" | awk '$1 == "ledgermesh_coordinator_leader" { print $2; exit }'
}

status_of() { get "$1/v1/redemptions/$2" | field status; }

redeem() {
  local response
  response="$(http "$CLIENT" POST "$1/v1/redemptions" "$REDEMPTION")"
  [[ "$(code_of <<<"$response")" == "202" ]] || fail "redemption on $1 answered $(code_of <<<"$response")"
  body_of <<<"$response" | field transaction_id
}

leader_token() {
  "${COMPOSE[@]}" exec -T etcd-1 etcdctl --endpoints=http://127.0.0.1:2379 \
    get "$LEADER_KEY" -w json \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["kvs"][0]["create_revision"])'
}

wait_terminal() {
  local url="$1" transaction_id="$2" status=""
  for _ in $(seq 1 60); do
    status="$(status_of "$url" "$transaction_id" || true)"
    if is_terminal "$status"; then
      echo "$status"
      return
    fi
    sleep 1
  done
  fail "redemption $transaction_id did not finish; last status '$status'"
}

terminal_transitions() {
  get "$1/internal/v1/redemptions/$2/transitions" \
    | python3 -c "import json, sys; print(sum(row['to_status'] in '$TERMINAL'.split() for row in json.load(sys.stdin)))"
}

# The test seeds data, which changes it,, so keep the seed script's guard and check it before starting anything: default to local, but
# never override a deployment value set by the caller.
seed_env="${LEDGERMESH_ENV:-local}"
[[ "$seed_env" == "local" || "$seed_env" == "test" ]] \
  || fail "refusing to seed with LEDGERMESH_ENV=$seed_env; this test runs only against a local stack"

echo "== starting the Coordinators, Wallet and Catalog"
# Fresh containers every run: a container reconnected by an earlier run has a
# new IP, and its pooled database connections are dead (see docs/leadership.md).
"${COMPOSE[@]}" up -d --build --wait --force-recreate coordinator coordinator-follower wallet catalog
LEDGERMESH_ENV="$seed_env" uv run --quiet python -m infra.scripts.seed seed wallet catalog

PRIMARY="$("${COMPOSE[@]}" ps -q coordinator)"
FOLLOWER="$("${COMPOSE[@]}" ps -q coordinator-follower)"
WALLET_CONTAINER="$("${COMPOSE[@]}" ps -q wallet)"
CLIENT="$("${COMPOSE[@]}" ps -q catalog)"
NETWORK="$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}' "$PRIMARY" | head -n1)"

active=""
for _ in $(seq 1 "$lease_timeout"); do
  if [[ "$(leader_metric http://coordinator:8000 || true)" == "1.0" ]]; then
    active="$PRIMARY" standby="$FOLLOWER"
    break
  fi
  if [[ "$(leader_metric http://coordinator-follower:8000 || true)" == "1.0" ]]; then
    active="$FOLLOWER" standby="$PRIMARY"
    break
  fi
  sleep 1
done
[[ -n "$active" ]] || fail "no Coordinator acquired leadership"
active_url="http://$(service_of "$active"):8000"
standby_url="http://$(service_of "$standby"):8000"
old_token="$(leader_token)"
echo "leader is $(service_of "$active") with fencing token $old_token"

echo "== leaving a 2PC redemption decided but undelivered on the old leader"
docker network disconnect "$NETWORK" "$WALLET_CONTAINER"
WALLET_DETACHED="$WALLET_CONTAINER"
inflight="$(redeem "$active_url")"
held=""
for _ in $(seq 1 30); do
  held="$(status_of "$active_url" "$inflight" || true)"
  [[ "$held" == "ABORT_DECIDED" ]] && break
  is_terminal "$held" && fail "in-flight redemption finished before isolation: $held"
  sleep 1
done
[[ "$held" == "ABORT_DECIDED" ]] || fail "in-flight redemption reached '$held', expected ABORT_DECIDED"
echo "in-flight redemption $inflight is ABORT_DECIDED"

echo "== isolating the leader from the etcd majority"
docker network disconnect "$NETWORK" "$active"
ISOLATED="$active"

# Probed from inside the isolated container, on its loopback interface.
isolated_leader="" isolated_post=""
deadline=$((SECONDS + lease_timeout))
while (( SECONDS < deadline )); do
  if [[ "$(docker inspect -f '{{.State.Running}}' "$ISOLATED")" != "true" ]]; then
    isolated_leader="exited"
    break
  fi
  metrics="$(http "$ISOLATED" GET http://localhost:8000/metrics 2>/dev/null || true)"
  isolated_leader="$(body_of <<<"$metrics" | awk '$1 == "ledgermesh_coordinator_leader" { print $2; exit }')"
  [[ "$isolated_leader" == "0.0" ]] && break
  sleep 1
done
if [[ "$isolated_leader" == "exited" ]]; then
  echo "the isolated Coordinator stopped after losing its lease"
else
  [[ "$isolated_leader" == "0.0" ]] || fail "isolated Coordinator still reports leader=$isolated_leader"
  isolated_post="$(http "$ISOLATED" POST http://localhost:8000/v1/redemptions "$REDEMPTION" | code_of)"
  [[ "$isolated_post" == "503" ]] || fail "isolated Coordinator answered a redemption with $isolated_post, expected 503"
  echo "isolated Coordinator (still disconnected): leader=0, new redemption -> 503"
fi

for _ in $(seq 1 "$lease_timeout"); do
  [[ "$(leader_metric "$standby_url" || true)" == "1.0" ]] && break
  sleep 1
done
[[ "$(leader_metric "$standby_url" || true)" == "1.0" ]] || fail "the follower did not take over"
new_token="$(leader_token)"
(( new_token > old_token )) || fail "new fencing token $new_token is not above the old $old_token"
echo "$(service_of "$standby") is leader with fencing token $new_token"

echo "== the new leader finishes the in-flight redemption"
reconnect "$WALLET_CONTAINER"
WALLET_DETACHED=""
finished="$(wait_terminal "$standby_url" "$inflight")"
[[ "$finished" == "ABORTED" ]] || fail "in-flight redemption finished as $finished, expected ABORTED"
[[ "$(terminal_transitions "$standby_url" "$inflight")" == "1" ]] \
  || fail "in-flight redemption has more than one terminal transition"
wallet_state="$(get "$WALLET/v1/transactions/$inflight" | field state)"
[[ "$wallet_state" == "ABORTED" ]] || fail "Wallet recorded $wallet_state for the in-flight redemption"
echo "in-flight redemption ABORTED once; Wallet agrees"

echo "== the new leader commits fresh work"
fresh="$(redeem "$standby_url")"
fresh_status="$(wait_terminal "$standby_url" "$fresh")"
[[ "$fresh_status" == "COMMITTED" ]] || fail "fresh redemption finished as $fresh_status, expected COMMITTED"
[[ "$(terminal_transitions "$standby_url" "$fresh")" == "1" ]] \
  || fail "fresh redemption has more than one terminal transition"
echo "fresh redemption $fresh COMMITTED under token $new_token"

echo "== Wallet rejects the old leader's token"
stale="$(http "$CLIENT" POST "$WALLET/v1/transactions/$(uuid)/prepare" \
  "{\"correlation_id\":\"$(uuid)\",\"user_id\":\"user-alice\",\"points\":1,\"fencing_token\":$old_token}")"
stale_code="$(code_of <<<"$stale")"
stale_type="$(body_of <<<"$stale" | field type || true)"
[[ "$stale_code" == "409" && "$stale_type" == "urn:ledgermesh:wallet:stale-fencing-token" ]] \
  || fail "old token $old_token got $stale_code $stale_type, expected a stale-fencing-token 409"
echo "old token $old_token -> 409 stale-fencing-token"

echo "== reconnecting the old leader; it must stay a follower"
reconnect "$ISOLATED"
ISOLATED=""
if [[ "$isolated_leader" != "exited" ]]; then
  sleep 3
  [[ "$(leader_metric "$active_url" || true)" == "0.0" ]] || fail "the old leader took leadership back"
  [[ "$(leader_metric "$standby_url" || true)" == "1.0" ]] || fail "the new leader lost leadership"
fi

echo "LM-040 minority-partition smoke test passed"
