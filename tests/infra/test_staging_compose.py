"""infra/staging/compose.yaml: the hosted staging stack keeps its guarantees (LM-048).

Read as YAML, offline. Live proof (ports, topics, prepared transactions,
database isolation, persistence) is `infra/staging/stack.sh verify all`
against a running stack; see docs/deployment/staging.md.
"""

import importlib.util
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
STAGING = ROOT / "infra" / "staging"
COMPOSE = yaml.safe_load((STAGING / "compose.yaml").read_text())
LOCAL = yaml.safe_load((ROOT / "infra" / "compose.yaml").read_text())
SERVICES = COMPOSE["services"]

DATABASES = {
    "coordinator-db": "COORDINATOR_DB_PASSWORD",
    "wallet-db": "WALLET_DB_PASSWORD",
    "catalog-db": "CATALOG_DB_PASSWORD",
    "audit-ledger-db": "AUDIT_LEDGER_DB_PASSWORD",
    "identity-db": "IDENTITY_DB_PASSWORD",
}
# API -> (database service, password variable, image variable)
APIS = {
    "coordinator": ("coordinator-db", "COORDINATOR_DB_PASSWORD", "LEDGERMESH_COORDINATOR_IMAGE"),
    "wallet": ("wallet-db", "WALLET_DB_PASSWORD", "LEDGERMESH_WALLET_IMAGE"),
    "catalog": ("catalog-db", "CATALOG_DB_PASSWORD", "LEDGERMESH_CATALOG_IMAGE"),
    "audit-ledger": (
        "audit-ledger-db",
        "AUDIT_LEDGER_DB_PASSWORD",
        "LEDGERMESH_AUDIT_LEDGER_IMAGE",
    ),
}
# Worker -> (API it shares an image and database with, module it runs). The
# Coordinator's Saga worker runs inside each Coordinator under its leadership
# lease (LM-058), so it has no container of its own.
WORKERS = {
    "wallet-saga": ("wallet", "services.wallet.app.saga_worker"),
    "catalog-saga": ("catalog", "services.catalog.app.saga_worker"),
    "audit-consumer": ("audit-ledger", "services.audit_ledger.app.event_worker"),
}


# Monitoring and alerting (LM-053).
EXPORTERS = {"ops-exporter", "invariant-exporter"}
MONITORING = {"prometheus", "alertmanager"}
# Passwordless sign-in and its demo inbox (LM-052); identity-db is in DATABASES.
SIGNIN = {"identity", "mailpit"}
# Tracing and dashboards: the local stack's Jaeger and Grafana (LM-033/LM-034).
OBSERVABILITY = {"jaeger", "grafana"}


# Failure scenario lab (LM-058): leader election and the lab service.
LEADERSHIP = {"etcd", "coordinator-b", "lab"}


def test_stack_has_exactly_the_expected_services():
    assert set(SERVICES) == {
        "kafka",
        "caddy",
        "web",
        *LEADERSHIP,
        *DATABASES,
        *APIS,
        *WORKERS,
        *EXPORTERS,
        *MONITORING,
        *SIGNIN,
        *OBSERVABILITY,
    }


def test_only_caddy_publishes_host_ports_and_only_tcp_80_and_443():
    published = {name for name, service in SERVICES.items() if service.get("ports")}
    assert published == {"caddy"}
    assert SERVICES["caddy"]["ports"] == [
        "${LEDGERMESH_HTTP_PORT:-80}:80/tcp",
        "${LEDGERMESH_HTTPS_PORT:-443}:443/tcp",
    ]
    for service in SERVICES.values():
        assert "network_mode" not in service
        assert "expose" not in service


@pytest.mark.parametrize("name", sorted(SERVICES))
def test_every_service_has_restart_logging_and_limits(name):
    service = SERVICES[name]
    assert service["restart"] == "unless-stopped"
    assert service["logging"]["driver"] == "json-file"
    assert service["logging"]["options"]["max-size"]
    assert service["logging"]["options"]["max-file"]
    limits = service["deploy"]["resources"]["limits"]
    assert re.fullmatch(r"\d+[mg]", limits["memory"])
    assert float(limits["cpus"]) > 0


@pytest.mark.parametrize("name", sorted(set(SERVICES) - set(WORKERS) - EXPORTERS))
def test_apis_and_infrastructure_have_health_checks(name):
    healthcheck = SERVICES[name]["healthcheck"]
    assert healthcheck["test"]
    assert not healthcheck.get("disable")


@pytest.mark.parametrize("name", sorted(WORKERS))
def test_workers_disable_the_http_health_check_they_cannot_pass(name):
    # The image HEALTHCHECK calls /health; workers have no HTTP server.
    assert SERVICES[name]["healthcheck"] == {"disable": True}


def test_kafka_has_no_external_listener_and_no_topic_auto_creation():
    env = SERVICES["kafka"]["environment"]
    assert env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] == "false"
    for key in (
        "KAFKA_LISTENERS",
        "KAFKA_ADVERTISED_LISTENERS",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
    ):
        assert "EXTERNAL" not in env[key]
    assert env["KAFKA_ADVERTISED_LISTENERS"] == "INTERNAL://kafka:19092"
    assert SERVICES["kafka"]["image"] == LOCAL["services"]["kafka"]["image"]
    # Its own fixed cluster id, never the local stack's.
    assert env["CLUSTER_ID"] != LOCAL["services"]["kafka"]["environment"]["CLUSTER_ID"]
    assert re.fullmatch(r"[A-Za-z0-9_-]{22}", env["CLUSTER_ID"])


@pytest.mark.parametrize(("name", "password"), sorted(DATABASES.items()))
def test_databases_enable_prepared_transactions_and_require_their_own_password(name, password):
    service = SERVICES[name]
    local = LOCAL["services"][name]
    assert service["image"] == local["image"]
    command = " ".join(service["command"])
    match = re.search(r"max_prepared_transactions=(\d+)", command)
    assert match and int(match.group(1)) > 0
    env = service["environment"]
    assert env["POSTGRES_USER"] == local["environment"]["POSTGRES_USER"]
    assert env["POSTGRES_DB"] == local["environment"]["POSTGRES_DB"]
    # Required, never defaulted.
    assert env["POSTGRES_PASSWORD"].startswith("${" + password + ":?")


def test_each_database_has_a_distinct_password_variable():
    variables = [
        SERVICES[name]["environment"]["POSTGRES_PASSWORD"].split(":?")[0] for name in DATABASES
    ]
    assert len(set(variables)) == len(DATABASES)


@pytest.mark.parametrize(("name", "spec"), sorted(APIS.items()))
def test_apis_run_published_images_in_staging_mode_with_their_own_database(name, spec):
    database, password, image = spec
    service = SERVICES[name]
    env = service["environment"]
    assert service["image"].startswith("${" + image + ":?")
    assert "build" not in service
    assert "command" not in service  # the image's start-service.sh
    assert env["LEDGERMESH_ENV"] == "staging"
    assert env["RUN_MIGRATIONS"] == "false"
    user = SERVICES[database]["environment"]["POSTGRES_USER"]
    db_name = SERVICES[database]["environment"]["POSTGRES_DB"]
    assert env["DATABASE_URL"] == (
        f"postgresql+psycopg://{user}:${{{password}:?{password} is required}}"
        f"@{database}:5432/{db_name}"
    )
    assert env["KAFKA_BOOTSTRAP_SERVERS"] == "kafka:19092"


def test_coordinator_keeps_the_local_recovery_and_participant_settings():
    staging = SERVICES["coordinator"]["environment"]
    local = LOCAL["services"]["coordinator"]["environment"]
    for key in (
        "COORDINATOR_RECOVERY_ENABLED",
        "COORDINATOR_RECOVERY_INTERVAL_SECONDS",
        "WALLET_URL",
        "CATALOG_URL",
    ):
        assert staging[key] == local[key]


@pytest.mark.parametrize(("name", "spec"), sorted(WORKERS.items()))
def test_workers_run_an_existing_module_from_their_service_image(name, spec):
    api, module = spec
    service = SERVICES[name]
    assert service["command"] == ["python", "-m", module]
    assert importlib.util.find_spec(module) is not None
    assert service["image"] == SERVICES[api]["image"]
    env = service["environment"]
    assert env["DATABASE_URL"] == SERVICES[api]["environment"]["DATABASE_URL"]
    assert env["KAFKA_BOOTSTRAP_SERVERS"] == "kafka:19092"
    assert env["LEDGERMESH_ENV"] == "staging"
    assert service["depends_on"] == {api: {"condition": "service_healthy"}}


def test_coordinator_saga_worker_can_reach_the_catalog():
    # services/coordinator/app/saga_worker.py reads CATALOG_URL; it runs
    # inside the Coordinators now (LM-058).
    for name in ("coordinator", "coordinator-b"):
        assert SERVICES[name]["environment"]["CATALOG_URL"] == "http://catalog:8002"


def test_two_coordinators_elect_a_leader_through_etcd():
    # LM-058: identical Coordinators; leadership on, through the one etcd node.
    assert SERVICES["coordinator-b"] == SERVICES["coordinator"]
    env = SERVICES["coordinator"]["environment"]
    assert env["COORDINATOR_LEADERSHIP_ENABLED"] == "true"
    assert env["ETCD_ENDPOINTS"] == "http://etcd:2379"
    assert env["LEDGERMESH_OPERATOR_TOKEN"].startswith("${LEDGERMESH_OPERATOR_TOKEN:?")
    assert SERVICES["coordinator"]["depends_on"]["etcd"] == {"condition": "service_healthy"}
    # Leadership-enabled Saga processing must run inside the Coordinator API
    # (services/coordinator/app/saga_worker.py refuses to run on its own).
    for name, service in SERVICES.items():
        assert "services.coordinator.app.saga_worker" not in str(service.get("command")), name


def test_etcd_keeps_its_data_on_the_data_disk():
    # The Wallet remembers the highest fencing token; a reset etcd would start
    # tokens again at 1 and every commit would be refused as stale.
    etcd = SERVICES["etcd"]
    (volume,) = etcd["volumes"]
    assert volume == "${LEDGERMESH_DATA_DIR:?LEDGERMESH_DATA_DIR is required}/etcd:/etcd-data"
    assert "--data-dir=/etcd-data" in etcd["command"]
    assert etcd["networks"] == ["backend"]
    assert "ports" not in etcd
    assert etcd["image"] == LOCAL["services"]["etcd-1"]["image"]


def test_lab_runs_from_the_coordinator_image_with_no_database_or_public_route():
    lab = SERVICES["lab"]
    env = lab["environment"]
    assert lab["image"] == SERVICES["coordinator"]["image"]
    assert "services.lab.app.main:app" in lab["command"]
    assert importlib.util.find_spec("services.lab.app.main") is not None
    assert env["LEDGERMESH_ENV"] == "staging"
    assert env["LAB_COORDINATOR_URLS"] == (
        "coordinator=http://coordinator:8000,coordinator-b=http://coordinator-b:8000"
    )
    assert env["LAB_INVARIANTS_URL"] == "http://invariant-exporter:9105/metrics"
    # Trace links open Jaeger through the gateway, behind the viewer login.
    assert env["LAB_TRACE_URL"] == (
        "https://${LEDGERMESH_SITE_ADDRESS:?LEDGERMESH_SITE_ADDRESS is required}"
        "/jaeger/trace/{trace_id}"
    )
    assert "--query.base-path=/jaeger" in SERVICES["jaeger"]["command"]
    assert "DATABASE_URL" not in env
    assert set(lab["networks"]) == {"backend", "proxy"}
    assert "ports" not in lab
    caddyfile = (STAGING / "Caddyfile").read_text()
    assert "lab:8090" not in caddyfile


def test_only_caddy_has_egress_and_caddy_cannot_reach_data():
    assert COMPOSE["networks"]["backend"] == {"internal": True}
    assert COMPOSE["networks"]["proxy"] == {"internal": True}
    assert COMPOSE["networks"]["edge"] == {}
    assert set(SERVICES["caddy"]["networks"]) == {"edge", "proxy"}
    for name in ("kafka", *DATABASES, *WORKERS):
        assert SERVICES[name]["networks"] == ["backend"], name
    # The APIs reach Caddy and the data tier only: no network with egress, so
    # no route to the GCE metadata server and the VM service account's token.
    for name in APIS:
        assert set(SERVICES[name]["networks"]) == {"backend", "proxy"}, name
    # Alertmanager is the one other container with egress: it must reach the
    # SMTP relay. The DOCKER-USER rule below still blocks the metadata server.
    on_egress = {name for name, svc in SERVICES.items() if "edge" in svc.get("networks", [])}
    assert on_egress == {"caddy", "alertmanager"}
    assert set(SERVICES["alertmanager"]["networks"]) == {"backend", "edge"}
    for name in (*EXPORTERS, "prometheus"):
        assert SERVICES[name]["networks"] == ["backend"], name
    # The web app (LM-051) calls the APIs over the proxy network and has no
    # database, Kafka or egress.
    assert SERVICES["web"]["networks"] == ["proxy"]
    # LM-058: etcd is data tier; the second Coordinator is an API; the lab
    # needs Kafka (backend) and is called by the web app (proxy).
    assert SERVICES["etcd"]["networks"] == ["backend"]
    assert set(SERVICES["coordinator-b"]["networks"]) == {"backend", "proxy"}
    assert set(SERVICES["lab"]["networks"]) == {"backend", "proxy"}


def test_vm_blocks_container_traffic_to_the_metadata_server():
    startup = (STAGING / "vm-startup.sh").read_text()
    assert "METADATA_RULE=(DOCKER-USER -d 169.254.169.254/32 -j REJECT)" in startup
    # Applied on every boot and every Docker start, then checked.
    assert 'iptables -I "${METADATA_RULE[@]}"' in startup
    assert 'iptables -C "${METADATA_RULE[@]}" ||' in startup
    assert "ExecStartPost=" in startup


def test_caddy_is_pinned_by_digest_and_mounts_persistent_certificates():
    caddy = SERVICES["caddy"]
    assert re.fullmatch(r"caddy:[0-9.]+-alpine@sha256:[0-9a-f]{64}", caddy["image"])
    volumes = caddy["volumes"]
    assert "./Caddyfile:/etc/caddy/Caddyfile:ro" in volumes
    assert any(volume.endswith("/caddy/data:/data") for volume in volumes)


def test_all_data_lives_under_the_data_directory():
    mounts = {
        "kafka": "/var/lib/kafka/data",
        **{name: "/var/lib/postgresql/data" for name in DATABASES},
    }
    for name, target in mounts.items():
        (volume,) = SERVICES[name]["volumes"]
        assert volume.startswith("${LEDGERMESH_DATA_DIR:?"), name
        assert volume.endswith(":" + target), name
    assert "volumes" not in COMPOSE  # no named volumes on the boot disk


def test_kafka_uid_is_the_same_in_the_startup_script_and_stack_script():
    pattern = re.compile(r"^KAFKA_UID=(\d+)$", re.MULTILINE)
    startup = pattern.findall((STAGING / "vm-startup.sh").read_text())
    stack = pattern.findall((STAGING / "stack.sh").read_text())
    assert startup == stack and len(startup) == 1


# ---- monitoring and alerting (LM-053) -------------------------------------------------


def test_no_monitoring_container_publishes_a_port():
    for name in (*EXPORTERS, *MONITORING):
        assert "ports" not in SERVICES[name], name


def test_monitoring_images_are_pinned_and_run_unprivileged():
    for name in MONITORING:
        assert re.search(r":v\d+\.\d+\.\d+$", SERVICES[name]["image"]), name
        assert SERVICES[name]["user"] == "65534:65534"


def test_exporters_mount_the_release_read_only_and_hold_no_secrets_in_the_file():
    for name in EXPORTERS:
        volumes = SERVICES[name]["volumes"]
        assert volumes and all(v.endswith(":ro") for v in volumes), name
        environment = SERVICES[name]["environment"]
        # Each database password comes from its required variable, never inline.
        for key, value in environment.items():
            if key.endswith("_DATABASE_URL"):
                assert ":${" in value and ":?" in value, key


def test_every_monitoring_mount_stays_inside_infra_staging():
    # The deploy downloads only infra/staging, so nothing may mount from outside it.
    for name in (*EXPORTERS, *MONITORING):
        for volume in SERVICES[name].get("volumes", []):
            source = volume.split(":")[0]
            if source.startswith("${"):
                continue  # the data directory
            assert source.startswith("./") and ".." not in source, (name, volume)
            assert (STAGING / source).exists(), (name, volume)


def test_workers_expose_metrics_on_the_private_network():
    for name in WORKERS:
        assert SERVICES[name]["environment"]["LEDGERMESH_METRICS_HOST"] == "0.0.0.0"


def test_staging_prometheus_scrapes_every_container_it_alerts_on():
    config = yaml.safe_load((STAGING / "monitoring" / "prometheus.yml").read_text())
    targets = {
        target
        for job in config["scrape_configs"]
        for group in job["static_configs"]
        for target in group["targets"]
    }
    assert {"coordinator:8000", "wallet:8001", "catalog:8002", "audit-ledger:8003"} <= targets
    assert {
        "coordinator-b:8000",
        "wallet-saga:9101",
        "catalog-saga:9102",
        "audit-consumer:9104",
    } <= (targets)
    assert {"invariant-exporter:9105", "ops-exporter:9106", "alertmanager:9093"} <= targets
    assert config["global"]["external_labels"]["environment"] == "staging"
    assert config["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] == [
        "alertmanager:9093"
    ]
    # Every target is a container that exists in the stack.
    for target in targets:
        assert target.split(":")[0] in SERVICES, target


def test_alertmanager_template_keeps_the_password_out_of_the_config():
    text = (STAGING / "alertmanager.yml.tmpl").read_text()
    assert "smtp_auth_password_file: /etc/alertmanager/smtp_password" in text
    assert "smtp_auth_password:" not in text
    assert "smtp_require_tls: true" in text


def test_web_app_runs_from_a_published_image_in_staging_mode():
    # LM-051: the landing page and guest demo. Every image holds every
    # service's code, so the web app runs from the Coordinator image.
    web = SERVICES["web"]
    env = web["environment"]
    assert web["image"] == SERVICES["coordinator"]["image"]
    assert "build" not in web
    assert "services.web.app.main:app" in web["command"]
    assert importlib.util.find_spec("services.web.app.main") is not None
    assert env["LEDGERMESH_ENV"] == "staging"
    # Both Coordinators: a follower's 503 falls over to the leader (LM-058).
    assert env["COORDINATOR_URL"] == "http://coordinator:8000,http://coordinator-b:8000"
    assert env["LAB_URL"] == "http://lab:8090"
    assert env["LAB_ACCESS_CODE"].startswith("${LAB_ACCESS_CODE:?")
    assert env["WALLET_URL"] == "http://wallet:8001"
    assert env["CATALOG_URL"] == "http://catalog:8002"
    assert env["WEB_SESSION_SECRET"].startswith("${WEB_SESSION_SECRET:?")
    assert env["WEB_COOKIE_SECURE"] == "true"
    assert "DATABASE_URL" not in env and "KAFKA_BOOTSTRAP_SERVERS" not in env
    assert set(web["depends_on"]) == {"coordinator", "wallet", "catalog"}
    assert "web" in SERVICES["caddy"]["depends_on"]


# ---- passwordless sign-in and the demo inbox (LM-052) ----------------------------------


def test_web_reaches_identity_without_waiting_for_it():
    web = SERVICES["web"]
    assert web["environment"]["IDENTITY_URL"] == "http://identity:8005"
    # The guest demo starts even if sign-in is down.
    assert "identity" not in web["depends_on"]


def test_identity_runs_from_the_coordinator_image_with_its_own_database():
    identity = SERVICES["identity"]
    env = identity["environment"]
    assert identity["image"] == SERVICES["coordinator"]["image"]
    assert "build" not in identity and "ports" not in identity
    assert "services.identity.app.main:app" in identity["command"]
    assert importlib.util.find_spec("services.identity.app.main") is not None
    assert env["LEDGERMESH_ENV"] == "staging"
    assert env["RUN_MIGRATIONS"] == "false"  # stack.sh migrates it with the others
    assert env["DATABASE_URL"] == (
        "postgresql+psycopg://identity:${IDENTITY_DB_PASSWORD:?IDENTITY_DB_PASSWORD is required}"
        "@identity-db:5432/identity"
    )
    assert set(identity["networks"]) == {"backend", "proxy"}
    assert set(identity["depends_on"]) == {"identity-db", "mailpit"}
    assert identity["deploy"]["resources"]["limits"]["memory"] == "256m"


def test_identity_links_point_at_the_public_site_and_mail_stays_in_the_demo_inbox():
    env = SERVICES["identity"]["environment"]
    assert env["IDENTITY_LOGIN_LINK_URL"] == (
        "https://${LEDGERMESH_SITE_ADDRESS:?LEDGERMESH_SITE_ADDRESS is required}/auth/verify"
    )
    assert env["IDENTITY_SMTP_HOST"] == "mailpit"
    assert env["IDENTITY_SMTP_PORT"] == "1025"
    assert env["IDENTITY_SMTP_DEMO_INBOX"] == "true"
    # No real SMTP provider and no credentials: nothing can reach a real mailbox.
    assert not {"IDENTITY_SMTP_USERNAME", "IDENTITY_SMTP_SECRET"} & set(env)


def test_the_staging_identity_settings_are_accepted_by_the_service():
    from services.identity.app.settings import IdentitySettings

    env = dict(SERVICES["identity"]["environment"])
    env["IDENTITY_LOGIN_LINK_URL"] = "https://34-83-5-88.sslip.io/auth/verify"
    env["IDENTITY_EMAIL_FROM"] = "LedgerMesh <no-reply@34-83-5-88.sslip.io>"
    settings = IdentitySettings.from_env(env)
    assert settings.secure_cookies and settings.smtp_demo_inbox


def test_mailpit_is_pinned_private_and_serves_its_ui_under_inbox():
    mailpit = SERVICES["mailpit"]
    assert mailpit["image"] == LOCAL["services"]["mailpit"]["image"]
    assert re.fullmatch(r"axllent/mailpit:v\d+\.\d+\.\d+", mailpit["image"])
    assert "ports" not in mailpit and "volumes" not in mailpit
    assert mailpit["environment"]["MP_WEBROOT"] == "/inbox/"
    assert set(mailpit["networks"]) == {"backend", "proxy"}
    assert mailpit["deploy"]["resources"]["limits"]["memory"] == "128m"


def test_stack_migrates_and_starts_identity_and_the_inbox():
    stack = (STAGING / "stack.sh").read_text()
    assert '"identity:identity:8005:identity-db:identity:identity"' in stack
    assert (
        'for spec in "${DB_SERVICES[@]}"; do\n    service="$(field "$spec" 1)"\n    module' in stack
    )
    assert re.search(r"^DATA_TIER=\(.*\bidentity-db\b", stack, re.MULTILINE)
    assert re.search(r"^GATEWAY_TIER=\(.*\bmailpit identity\b", stack, re.MULTILINE)
    assert re.search(r"^PASSWORD_KEYS=\(.*\bIDENTITY_DB_PASSWORD\b", stack, re.MULTILINE)
    assert "postgres/identity" in stack


# ---- tracing and dashboards: Jaeger and Grafana behind the viewer login ------------------

# 16 GB VM (e2-standard-4): the limits together must leave room for the OS,
# Docker and the page cache.
VM_MEMORY_BUDGET_GIB = 13


def gib(memory: str) -> float:
    number, unit = float(memory[:-1]), memory[-1]
    return number / 1024 if unit == "m" else number


def test_observability_reuses_the_local_images_and_publishes_nothing():
    for name in OBSERVABILITY:
        service = SERVICES[name]
        assert service["image"] == LOCAL["services"][name]["image"], name
        assert re.search(r":\d+\.\d+\.\d+$", service["image"]), name
        assert "ports" not in service and "expose" not in service, name
        # backend: spans in, Prometheus reads. proxy: Caddy. Never edge (egress).
        assert set(service["networks"]) == {"backend", "proxy"}, name


def test_observability_memory_is_bounded_and_the_vm_keeps_headroom():
    assert gib(SERVICES["jaeger"]["deploy"]["resources"]["limits"]["memory"]) <= 1
    assert gib(SERVICES["grafana"]["deploy"]["resources"]["limits"]["memory"]) <= 0.5
    total = sum(gib(s["deploy"]["resources"]["limits"]["memory"]) for s in SERVICES.values())
    assert total <= VM_MEMORY_BUDGET_GIB, f"{total:.2f} GiB of limits on a 16 GB VM"


def test_jaeger_keeps_a_bounded_number_of_traces_in_memory_under_jaeger():
    jaeger = SERVICES["jaeger"]
    env = jaeger["environment"]
    assert env["SPAN_STORAGE_TYPE"] == "memory"
    assert 0 < int(env["MEMORY_MAX_TRACES"]) <= 10_000
    assert env["COLLECTOR_OTLP_ENABLED"] == "true"
    assert "--query.base-path=/jaeger" in jaeger["command"]
    assert "volumes" not in jaeger


def test_every_traced_process_exports_to_jaeger_like_the_local_stack():
    local = LOCAL["services"]["coordinator"]["environment"]["OTEL_EXPORTER_OTLP_ENDPOINT"]
    assert local == "http://jaeger:4318"
    for name in (*APIS, *WORKERS):
        env = SERVICES[name]["environment"]
        assert env["OTEL_EXPORTER_OTLP_ENDPOINT"] == local, name
        assert "OTEL_SDK_DISABLED" not in env, name
        # Jaeger shares a network with each of them.
        assert "backend" in SERVICES[name]["networks"], name


def test_grafana_has_no_way_in_but_the_caddy_login_and_only_as_a_viewer():
    env = SERVICES["grafana"]["environment"]
    assert env["GF_AUTH_ANONYMOUS_ENABLED"] == "false"
    assert env["GF_AUTH_DISABLE_LOGIN_FORM"] == "true"
    assert env["GF_AUTH_BASIC_ENABLED"] == "false"
    assert env["GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION"] == "true"
    assert env["GF_USERS_ALLOW_SIGN_UP"] == "false"
    assert env["GF_USERS_ALLOW_ORG_CREATE"] == "false"
    assert env["GF_AUTH_PROXY_ENABLED"] == "true"
    assert env["GF_AUTH_PROXY_HEADER_NAME"] == "X-WEBAUTH-USER"
    assert env["GF_USERS_AUTO_ASSIGN_ORG_ROLE"] == "Viewer"
    assert not any("ADMIN_PASSWORD" in key or "ADMIN_USER" in key for key in env)
    assert env["GF_SERVER_SERVE_FROM_SUB_PATH"] == "true"
    assert env["GF_SERVER_ROOT_URL"].endswith("/grafana/")
    assert env["GF_SERVER_ROOT_URL"].startswith("https://${LEDGERMESH_SITE_ADDRESS:?")


def test_grafana_provisions_the_local_dashboards_and_both_datasources():
    volumes = SERVICES["grafana"]["volumes"]
    assert "./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro" in volumes
    assert "./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro" in volumes
    provisioning = STAGING / "monitoring" / "grafana" / "provisioning"
    datasources = {
        source["uid"]: source
        for path in (provisioning / "datasources").glob("*.yml")
        for source in yaml.safe_load(path.read_text())["datasources"]
    }
    assert datasources["prometheus"]["url"] == "http://prometheus:9090"
    assert datasources["jaeger"]["type"] == "jaeger"
    assert datasources["jaeger"]["url"] == "http://jaeger:16686/jaeger"
    home = SERVICES["grafana"]["environment"]["GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"]
    local_home = LOCAL["services"]["grafana"]["environment"][
        "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"
    ]
    assert home == local_home
    assert (STAGING / "monitoring/grafana/dashboards" / Path(home).name).is_file()


def test_observability_mounts_stay_inside_infra_staging():
    for name in OBSERVABILITY:
        for volume in SERVICES[name].get("volumes", []):
            source = volume.split(":")[0]
            assert source.startswith("./") and ".." not in source, (name, volume)
            assert (STAGING / source).exists(), (name, volume)


def test_caddy_requires_the_viewer_hash_and_does_not_wait_for_the_dashboards():
    caddy = SERVICES["caddy"]
    assert caddy["environment"]["LEDGERMESH_VIEWER_PASSWORD_HASH"].startswith(
        "${LEDGERMESH_VIEWER_PASSWORD_HASH:?"
    )
    # A broken Grafana or Jaeger must not keep the public gateway down.
    assert not OBSERVABILITY & set(caddy["depends_on"])
