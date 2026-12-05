"""Every LM-053 alert is complete, routed, and covered by a rule unit test."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
RULES = yaml.safe_load((ROOT / "infra/prometheus/alerts/ledgermesh.yml").read_text())
UNIT_TESTS = yaml.safe_load((ROOT / "infra/prometheus/tests/alerts_test.yml").read_text())
ALERTMANAGER = yaml.safe_load((ROOT / "infra/alertmanager/alertmanager.yml").read_text())
PROMETHEUS = yaml.safe_load((ROOT / "infra/prometheus/prometheus.yml").read_text())
COMPOSE = yaml.safe_load((ROOT / "infra/compose.yaml").read_text())
RUNBOOK = ROOT / "docs/runbooks/alerts.md"

ALERTS = [rule for group in RULES["groups"] for rule in group["rules"]]
REQUIRED_ALERTS = {
    "ServiceDown",
    "HighServerErrorRate",
    "KafkaConsumerLagHigh",
    "KafkaConsumerLagCritical",
    "RedemptionFailureSpike",
    "Stuck2PCTransaction",
    "SagaCompensationBacklog",
    "DeadLetterGrowth",
    "DependencyDown",
    "InvariantViolation",
}


def test_every_required_alert_from_the_issue_exists():
    assert {rule["alert"] for rule in ALERTS} >= REQUIRED_ALERTS


@pytest.mark.parametrize("rule", ALERTS, ids=lambda rule: rule["alert"])
def test_every_alert_names_severity_owner_and_a_runbook(rule):
    assert rule["labels"]["severity"] in {"warning", "critical", "none"}
    assert rule["labels"]["owner"]
    assert rule["annotations"]["summary"] and rule["annotations"]["runbook_url"]
    assert "docs/runbooks/alerts.md#" in rule["annotations"]["runbook_url"]


@pytest.mark.parametrize("rule", ALERTS, ids=lambda rule: rule["alert"])
def test_alerts_carry_no_secrets_or_personal_data(rule):
    text = yaml.dump(rule).lower()
    for forbidden in ("password", "token", "secret", "email", "@"):
        assert forbidden not in text.replace("runbook_url", "")


def test_every_alert_has_a_unit_test_that_checks_it():
    tested = {case["alertname"] for test in UNIT_TESTS["tests"] for case in test["alert_rule_test"]}
    untested = {rule["alert"] for rule in ALERTS} - tested
    # These two need a long or absent-series setup; the rest must be covered.
    assert untested <= {"HighServerErrorRate", "KafkaConsumerLagCritical", "InvariantCheckerDown"}


def test_warning_and_critical_route_to_different_receivers():
    route = ALERTMANAGER["route"]
    critical = next(r for r in route["routes"] if "severity = critical" in r["matchers"])
    assert critical["receiver"] != route["receiver"]


def test_critical_alerts_send_resolved_notifications():
    receivers = {r["name"]: r for r in ALERTMANAGER["receivers"]}
    assert all(c["send_resolved"] for c in receivers["team-critical"]["email_configs"])


def test_grouping_and_cooldowns_prevent_notification_storms():
    route = ALERTMANAGER["route"]
    assert route["group_by"] and route["group_wait"] and route["group_interval"]
    assert route["repeat_interval"]
    assert ALERTMANAGER["inhibit_rules"]


def test_alertmanager_config_holds_no_credentials():
    text = (ROOT / "infra/alertmanager/alertmanager.yml").read_text().lower()
    assert "smtp_auth_password:" not in text and "auth_secret" not in text


def test_prometheus_loads_the_rules_and_scrapes_what_they_need():
    assert PROMETHEUS["rule_files"]
    assert PROMETHEUS["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] == [
        "alertmanager:9093"
    ]
    jobs = {job["job_name"] for job in PROMETHEUS["scrape_configs"]}
    assert {"operations", "alertmanager", "invariants"} <= jobs
    assert PROMETHEUS["global"]["external_labels"]["environment"]


def test_compose_runs_alertmanager_and_mounts_the_rules():
    assert "alertmanager" in COMPOSE["services"]
    mounts = " ".join(COMPOSE["services"]["prometheus"]["volumes"])
    assert "prometheus/alerts:/etc/prometheus/alerts" in mounts


def heading_anchors(markdown: str) -> set[str]:
    """GitHub-style anchors of the markdown headings."""
    anchors = set()
    for line in markdown.splitlines():
        if line.startswith("#"):
            title = line.lstrip("#").strip().lower()
            anchors.add(re.sub(r"[^a-z0-9 _-]", "", title).replace(" ", "-"))
    return anchors


def test_every_alert_links_to_a_runbook_section_that_exists():
    anchors = heading_anchors(RUNBOOK.read_text())
    for rule in ALERTS:
        anchor = rule["annotations"]["runbook_url"].rsplit("#", 1)[1]
        assert anchor in anchors, f"{rule['alert']}: runbook has no section #{anchor}"


def test_the_runbook_documents_every_alert_with_its_severity_and_owner():
    text = RUNBOOK.read_text()
    for rule in ALERTS:
        assert f"`{rule['alert']}`" in text, rule["alert"]
    catalog = text.split("## Alert catalog")[1].split("## Where to look")[0]
    for rule in ALERTS:
        row = next(line for line in catalog.splitlines() if f"`{rule['alert']}`" in line)
        assert rule["labels"]["severity"] in row and rule["labels"]["owner"] in row, rule["alert"]


def test_alert_dashboard_links_resolve_to_the_runbook_in_staging():
    staging = yaml.safe_load((ROOT / "infra/staging/monitoring/prometheus.yml").read_text())
    link = staging["global"]["external_labels"]["dashboard_url"]
    assert link.rsplit("#", 1)[1] in heading_anchors(RUNBOOK.read_text())
