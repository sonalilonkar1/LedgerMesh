"""The staging monitoring mirror matches its sources (LM-053).

The staging deploy downloads only infra/staging, so the alert rules, the
exporters and the Grafana provisioning and dashboards are copied under
infra/staging/monitoring. `make staging-monitoring-sync`
refreshes the copies; this test fails when one is stale.
"""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MIRROR = ROOT / "infra/staging/monitoring"

PAIRS = {
    "infra/prometheus/alerts/ledgermesh.yml": "alerts/ledgermesh.yml",
    "infra/__init__.py": "mirror/infra/__init__.py",
    "infra/scripts/__init__.py": "mirror/infra/scripts/__init__.py",
    "infra/scripts/db.py": "mirror/infra/scripts/db.py",
    "infra/scripts/ops_exporter.py": "mirror/infra/scripts/ops_exporter.py",
    "infra/scripts/invariant_exporter.py": "mirror/infra/scripts/invariant_exporter.py",
    "tests/integration/invariants.py": "mirror/tests/integration/invariants.py",
    "infra/grafana/provisioning/dashboards/ledgermesh.yml": (
        "grafana/provisioning/dashboards/ledgermesh.yml"
    ),
    "infra/grafana/provisioning/datasources/prometheus.yml": (
        "grafana/provisioning/datasources/prometheus.yml"
    ),
    "infra/grafana/dashboards/ledgermesh-comparison.json": (
        "grafana/dashboards/ledgermesh-comparison.json"
    ),
}

# Written for staging, not copies: its own Prometheus config and the Jaeger
# datasource (Jaeger is served under /jaeger there).
STAGING_ONLY = {"prometheus.yml", "grafana/provisioning/datasources/jaeger.yml"}


@pytest.mark.parametrize(("source", "copy"), PAIRS.items())
def test_the_copy_is_identical_to_its_source(source, copy):
    assert (MIRROR / copy).read_bytes() == (ROOT / source).read_bytes(), (
        f"{copy} is stale: run `make staging-monitoring-sync` and commit the result"
    )


def test_nothing_else_is_mirrored_by_accident():
    mirrored = {
        str(path.relative_to(MIRROR))
        for path in MIRROR.rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    } - STAGING_ONLY
    assert mirrored == set(PAIRS.values())
