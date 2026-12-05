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
echo "alerts-check passed"
