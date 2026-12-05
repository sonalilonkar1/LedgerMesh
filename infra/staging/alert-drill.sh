#!/usr/bin/env bash
# Controlled failure drill for the alerting system (LM-053).
#
#   DRILL_COMPOSE="docker compose -p ledgermesh-staging -f /opt/ledgermesh/staging/compose.yaml \
#       --env-file /etc/ledgermesh/staging.env" bash /opt/ledgermesh/staging/alert-drill.sh
#
# Causes three real failures, waits for the matching alerts to fire, undoes
# the failures, then waits for the alerts to resolve:
#
#   ServiceDown            stop $DRILL_SERVICE   (default wallet-saga)
#   Stuck2PCTransaction    leave a PREPARED transaction in wallet-db
#   DependencyDown         stop audit-ledger-db
#
# Stuck2PCTransaction is the distributed-workflow alert the issue requires.
# The failures are reversed on exit, including on Ctrl-C. Run it on staging
# only when a notification to the team is expected: the alerts are real, and
# critical ones email the configured address.
#
# Environment
#   DRILL_COMPOSE   the `docker compose ...` command for the stack (required)
#   DRILL_SERVICE   container to stop for ServiceDown        [wallet-saga]
#   DRILL_TIMEOUT   seconds to wait for each phase           [600]
set -euo pipefail

: "${DRILL_COMPOSE:?set DRILL_COMPOSE to the docker compose command for the stack}"
SERVICE="${DRILL_SERVICE:-wallet-saga}"
TIMEOUT="${DRILL_TIMEOUT:-600}"
GID="lm-alert-drill"
ALERTS=(ServiceDown Stuck2PCTransaction DependencyDown)

# shellcheck disable=SC2206 # DRILL_COMPOSE is a command line, split on purpose
COMPOSE=($DRILL_COMPOSE)
dc() { "${COMPOSE[@]}" "$@"; }
log() { printf '%s drill: %s\n' "$(date +%T)" "$*"; }
die() { echo "drill: $*" >&2; exit 1; }

active_alerts() {
  # Names of alerts Prometheus reports as firing, one per line.
  dc exec -T prometheus wget -qO- http://127.0.0.1:9090/api/v1/alerts \
    | python3 -c '
import json, sys
for a in json.load(sys.stdin)["data"]["alerts"]:
    if a["state"] == "firing":
        print(a["labels"]["alertname"])'
}

in_alertmanager() {
  dc exec -T alertmanager wget -qO- http://127.0.0.1:9093/api/v2/alerts \
    | python3 -c '
import json, sys
for a in json.load(sys.stdin):
    print(a["labels"]["alertname"])'
}

# Succeeds when the list printed by <fn> contains <alert>.
listed() { # <fn> <alert>
  local names
  names="$("$1")"
  grep -qx "$2" <<<"$names"
}

wait_for() { # <label> <fn> <alert> <want: present|absent>
  local label="$1" fn="$2" alert="$3" want="$4" start="$SECONDS" found=0
  while true; do
    if listed "$fn" "$alert"; then found=1; else found=0; fi
    if [[ "$want" == present && "$found" -eq 1 ]] || [[ "$want" == absent && "$found" -eq 0 ]]; then
      log "$alert $label after $((SECONDS - start))s"
      return 0
    fi
    [[ $((SECONDS - start)) -lt "$TIMEOUT" ]] || { log "FAIL $alert not $label within ${TIMEOUT}s"; return 1; }
    sleep 10
  done
}

undo() {
  log "restoring: starting $SERVICE and audit-ledger-db, rolling back $GID"
  if ! dc start "$SERVICE" audit-ledger-db >/dev/null 2>&1; then
    log "WARNING: could not start $SERVICE and audit-ledger-db; start them by hand"
  fi
  # The transaction is already gone when the drill failed before preparing it.
  if ! dc exec -T wallet-db psql -U wallet -d wallet -q -c "ROLLBACK PREPARED '$GID'" >/dev/null 2>&1; then
    log "note: no prepared transaction $GID to roll back"
  fi
}
trap undo EXIT

dc exec -T prometheus wget -qO- http://127.0.0.1:9090/-/ready >/dev/null || die "prometheus is not ready"
for alert in "${ALERTS[@]}"; do
  if listed active_alerts "$alert"; then die "$alert is already firing; resolve it first"; fi
done

log "1/3 stopping $SERVICE (ServiceDown)"
dc stop "$SERVICE" >/dev/null
log "2/3 preparing a transaction in wallet-db and leaving it (Stuck2PCTransaction)"
dc exec -T wallet-db psql -U wallet -d wallet -q -v ON_ERROR_STOP=1 <<SQL
BEGIN;
PREPARE TRANSACTION '$GID';
SQL
log "3/3 stopping audit-ledger-db (DependencyDown)"
dc stop audit-ledger-db >/dev/null

failed=0
for alert in "${ALERTS[@]}"; do
  wait_for firing active_alerts "$alert" present || failed=1
  wait_for "visible in Alertmanager" in_alertmanager "$alert" present || failed=1
done

undo
trap - EXIT
for alert in "${ALERTS[@]}"; do
  wait_for resolved active_alerts "$alert" absent || failed=1
done

# Delivery counters are informational: with an SMTP relay configured they show
# the notifications that were sent; failures here mean the team was not told.
counters="$(dc exec -T alertmanager wget -qO- http://127.0.0.1:9093/metrics)"
while IFS= read -r line; do
  case "$line" in
    alertmanager_notifications_total\{integration=\"email\"* | alertmanager_notifications_failed_total\{integration=\"email\"*) echo "$line" ;;
  esac
done <<<"$counters"

if [[ "$failed" -eq 0 ]]; then
  log "PASS: ${ALERTS[*]} fired and resolved"
else
  die "FAIL: at least one alert did not fire or resolve"
fi
