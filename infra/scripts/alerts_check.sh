#!/usr/bin/env bash
# Validate Prometheus alert rules, their unit tests and the Alertmanager config
# (LM-053). Uses the pinned Prometheus and Alertmanager images, so it needs
# Docker but no local promtool install.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROM_IMAGE="prom/prometheus:v3.5.0"
AM_IMAGE="prom/alertmanager:v0.28.1"

echo "promtool check rules + prometheus.yml..."
docker run --rm --entrypoint promtool -v "$ROOT/infra/prometheus:/p:ro" "$PROM_IMAGE" \
  check rules /p/alerts/ledgermesh.yml
echo "promtool test rules..."
docker run --rm --entrypoint promtool -v "$ROOT/infra/prometheus:/p:ro" "$PROM_IMAGE" \
  test rules /p/tests/alerts_test.yml
echo "amtool check-config..."
docker run --rm --entrypoint amtool -v "$ROOT/infra/alertmanager:/a:ro" "$AM_IMAGE" \
  check-config /a/alertmanager.yml
echo "amtool check-config (staging template, delivery configured and not)..."
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
for mode in configured blackhole; do
  if [[ "$mode" == configured ]]; then
    c=team-critical w=team-warning d=watchdog
  else
    c=blackhole w=blackhole d=blackhole
  fi
  mkdir -p "$TMP/$mode"
  sed -e 's|@ALERT_SMTP_SMARTHOST@|smtp.example.com:587|' -e 's|@ALERT_SMTP_USERNAME@|user|' \
    -e 's|@ALERT_EMAIL_FROM@|alerts@example.com|' -e 's|@ALERT_EMAIL_CRITICAL@|oncall@example.com|' \
    -e 's|@ALERT_EMAIL_WARNING@|team@example.com|' -e "s|@CRITICAL_RECEIVER@|$c|" \
    -e "s|@WARNING_RECEIVER@|$w|" -e "s|@WATCHDOG_RECEIVER@|$d|" \
    "$ROOT/infra/staging/alertmanager.yml.tmpl" >"$TMP/$mode/alertmanager.yml"
  printf 'placeholder' >"$TMP/$mode/smtp_password"
  # The config names /etc/alertmanager/smtp_password, so mount the directory there.
  docker run --rm --entrypoint amtool -v "$TMP/$mode:/etc/alertmanager:ro" "$AM_IMAGE" \
    check-config /etc/alertmanager/alertmanager.yml >/dev/null
  echo "  $mode: ok"
done
echo "alerts-check passed"
