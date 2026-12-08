#!/usr/bin/env bash
# Refresh infra/staging/monitoring/ from the canonical sources (LM-053).
#
# The staging deploy downloads only infra/staging to the VM, so the alert rules,
# the two exporters and the Grafana dashboards (LM-034) it runs are mirrored
# under infra/staging/monitoring/.
# Edit the originals, run `make staging-monitoring-sync`, and commit both;
# tests/infra/test_staging_monitoring_mirror.py fails if they drift.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEST="$ROOT/infra/staging/monitoring"

copy() { # <source relative to repo root> <destination relative to monitoring/>
  mkdir -p "$(dirname "$DEST/$2")"
  cp "$ROOT/$1" "$DEST/$2"
}

copy infra/prometheus/alerts/ledgermesh.yml alerts/ledgermesh.yml
copy infra/__init__.py mirror/infra/__init__.py
copy infra/scripts/__init__.py mirror/infra/scripts/__init__.py
copy infra/scripts/db.py mirror/infra/scripts/db.py
copy infra/scripts/ops_exporter.py mirror/infra/scripts/ops_exporter.py
copy infra/scripts/invariant_exporter.py mirror/infra/scripts/invariant_exporter.py
copy tests/integration/invariants.py mirror/tests/integration/invariants.py
copy infra/grafana/provisioning/dashboards/ledgermesh.yml grafana/provisioning/dashboards/ledgermesh.yml
copy infra/grafana/provisioning/datasources/prometheus.yml grafana/provisioning/datasources/prometheus.yml
copy infra/grafana/dashboards/ledgermesh-comparison.json grafana/dashboards/ledgermesh-comparison.json
echo "synced infra/staging/monitoring"
