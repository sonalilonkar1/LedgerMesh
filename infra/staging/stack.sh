#!/usr/bin/env bash
# Operate the hosted staging Compose stack (LM-048).
#
#   stack.sh [options] <command> [args]
#
# Commands
#   up                  Start the data tier, verify prepared transactions, run
#                       migrations and the LM-018 topic bootstrap, start
#                       everything, then run every check. Needs --sha or the
#                       LEDGERMESH_*_IMAGE variables.
#   migrate             Run `alembic upgrade head` for the four services and
#                       Identity (LM-052).
#   topics              Run the LM-018 topic bootstrap (idempotent).
#   verify <check>      prepared-transactions | topics | ports | egress |
#                       db-isolation | health | workers | alerting | all
#   ps                  Show the containers.
#   logs [service...]   Print recent logs (--tail, --follow).
#   collect-logs <out.tgz>
#                       Write a secret-free log bundle for debugging.
#   fixtures <run_id>   Create the hosted smoke suite's rows for one run
#                       (LM-050): fixtures.py runs inside the running wallet
#                       and catalog containers with each one's own database
#                       credentials, and only inserts smoke-<run_id>-* rows.
#   demo-rewards        Create the guest demo's demo-* rewards in the running
#                       catalog container, and restock them when low (LM-051).
#                       `up` runs it too. Also seeds the failure lab's lab-*
#                       rewards (LM-058), which the web app never lists.
#   lab-code            Print the failure lab's access code (LM-058), to give
#                       to the people running the demo. Run it on the VM only.
#   restart             Restart every container (data is kept).
#   down                Stop and remove the containers. Data on --data-dir is
#                       kept; this script never deletes data.
#
# Options
#   --env-file <path>       Rendered env file (default /etc/ledgermesh/staging.env,
#                           see render-env.sh). Must not be group/other readable.
#   --data-dir <path>       Absolute data directory (default /var/lib/ledgermesh).
#   --project-name <name>   Compose project (default ledgermesh-staging).
#   --sha <40-hex sha>      Use ghcr.io/sonalilonkar1/ledgermesh-<service>:<sha>.
#                           Without it, LEDGERMESH_*_IMAGE from the environment
#                           are used, or else the images of the running stack.
#   --wait-timeout <secs>   Bound for every wait (default 300).
#   --ca-file <path>        CA bundle for the HTTPS checks. Defaults to Caddy's
#                           local root CA when LEDGERMESH_TLS=internal.
#   --https-port <port>     Host HTTPS port for the checks (default
#                           LEDGERMESH_HTTPS_PORT or 443).
#   --tail <n>              Log lines per service for logs/collect-logs (default 2000).
#   --follow                Follow logs.
#   --prepared-max-age <s>  Fail when a prepared transaction is older (default 300).
#   --worker-window <s>     How long workers must stay up without restarting (default 20).
#   --phase-file <path>     Write the name of each `up` phase to this file as it
#                           starts, so a caller (deploy.sh, LM-049) can record
#                           which phase failed.
#   --skip-migrations       `up` only: do not run migrations. Used when rolling
#                           back: an older image cannot `upgrade head` from a
#                           newer schema revision it does not know.
#   --skip-topics           `up` only: do not run the topic bootstrap, and only
#                           check that this release's topics exist (a newer
#                           release may have added more). Used when rolling back.
#
# Compatible with bash 3.2 (macOS) as well as the VM's bash.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/compose.yaml"
REGISTRY="ghcr.io/sonalilonkar1"

# The apache/kafka image runs as this UID (checked with
# `docker run --rm --entrypoint id apache/kafka:4.4.0`); vm-startup.sh uses the same value.
KAFKA_UID=1000
# The prom/prometheus and prom/alertmanager images run as `nobody`.
MONITORING_UID=65534

ENV_FILE="/etc/ledgermesh/staging.env"
DATA_DIR="/var/lib/ledgermesh"
PROJECT="ledgermesh-staging"
SHA=""
WAIT_TIMEOUT=300
CA_FILE=""
HTTPS_PORT="${LEDGERMESH_HTTPS_PORT:-443}"
TAIL=2000
FOLLOW=0
PREPARED_MAX_AGE=300
WORKER_WINDOW=20
PHASE_FILE=""
SKIP_MIGRATIONS=0
SKIP_TOPICS=0

# service:module:port:db-service:db-user:db-name:image-variable
SERVICES=(
  "coordinator:coordinator:8000:coordinator-db:coordinator:coordinator:LEDGERMESH_COORDINATOR_IMAGE"
  "wallet:wallet:8001:wallet-db:wallet:wallet:LEDGERMESH_WALLET_IMAGE"
  "catalog:catalog:8002:catalog-db:catalog:catalog:LEDGERMESH_CATALOG_IMAGE"
  "audit-ledger:audit_ledger:8003:audit-ledger-db:audit_ledger:audit_ledger:LEDGERMESH_AUDIT_LEDGER_IMAGE"
)
# Services with a database but no image of their own: they run from the
# Coordinator image (LM-052 sign-in). Same fields, without the image variable.
SHARED_IMAGE_SERVICES=(
  "identity:identity:8005:identity-db:identity:identity"
)
DB_SERVICES=("${SERVICES[@]}" "${SHARED_IMAGE_SERVICES[@]}")
# The Coordinator's Saga worker runs inside each Coordinator, under its
# leadership lease (LM-058), so it is not a container of its own.
WORKERS=(wallet-saga catalog-saga audit-consumer)
# Monitoring and alerting (LM-053). The exporters have no health check, like the workers.
MONITORING_TIER=(prometheus alertmanager)
EXPORTERS=(ops-exporter invariant-exporter)
# Traces (LM-033): Jaeger starts with the data tier, so the services export to
# it from their first request. Grafana (LM-034) starts after Prometheus.
TRACING_TIER=(jaeger)
DASHBOARD_TIER=(grafana)
DATA_TIER=(kafka etcd coordinator-db wallet-db catalog-db audit-ledger-db identity-db)
GATEWAY_TIER=(coordinator coordinator-b wallet catalog audit-ledger mailpit identity lab web caddy)
PASSWORD_KEYS=(COORDINATOR_DB_PASSWORD WALLET_DB_PASSWORD CATALOG_DB_PASSWORD AUDIT_LEDGER_DB_PASSWORD IDENTITY_DB_PASSWORD)

die() {
  echo "stack: $*" >&2
  exit 1
}

log() {
  echo "stack: $*" >&2
}

phase() {
  # Record the `up` phase that is starting (see --phase-file).
  log "phase: $1"
  if [[ -n "$PHASE_FILE" ]]; then
    echo "$1" >"$PHASE_FILE"
  fi
}

usage() {
  sed -n '2,60p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

field() {
  # field <spec> <index>: one ':'-separated field of a SERVICES entry.
  echo "$1" | cut -d: -f"$2"
}

# ---- argument parsing -----------------------------------------------------------

ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --env-file) [[ $# -ge 2 ]] || die "$1 needs a value"; ENV_FILE="$2"; shift 2 ;;
    --data-dir) [[ $# -ge 2 ]] || die "$1 needs a value"; DATA_DIR="$2"; shift 2 ;;
    --project-name) [[ $# -ge 2 ]] || die "$1 needs a value"; PROJECT="$2"; shift 2 ;;
    --sha) [[ $# -ge 2 ]] || die "$1 needs a value"; SHA="$2"; shift 2 ;;
    --wait-timeout) [[ $# -ge 2 ]] || die "$1 needs a value"; WAIT_TIMEOUT="$2"; shift 2 ;;
    --ca-file) [[ $# -ge 2 ]] || die "$1 needs a value"; CA_FILE="$2"; shift 2 ;;
    --https-port) [[ $# -ge 2 ]] || die "$1 needs a value"; HTTPS_PORT="$2"; shift 2 ;;
    --tail) [[ $# -ge 2 ]] || die "$1 needs a value"; TAIL="$2"; shift 2 ;;
    --follow) FOLLOW=1; shift ;;
    --prepared-max-age) [[ $# -ge 2 ]] || die "$1 needs a value"; PREPARED_MAX_AGE="$2"; shift 2 ;;
    --worker-window) [[ $# -ge 2 ]] || die "$1 needs a value"; WORKER_WINDOW="$2"; shift 2 ;;
    --phase-file) [[ $# -ge 2 ]] || die "$1 needs a value"; PHASE_FILE="$2"; shift 2 ;;
    --skip-migrations) SKIP_MIGRATIONS=1; shift ;;
    --skip-topics) SKIP_TOPICS=1; shift ;;
    -h | --help) usage; exit 0 ;;
    *) ARGS+=("$1"); shift ;;
  esac
done
[[ ${#ARGS[@]} -ge 1 ]] || { usage >&2; exit 2; }
COMMAND="${ARGS[0]}"
CMD_ARGS=()
if [[ ${#ARGS[@]} -gt 1 ]]; then
  CMD_ARGS=("${ARGS[@]:1}")
fi

[[ "$PROJECT" =~ ^[a-z0-9][a-z0-9_-]*$ ]] || die "invalid --project-name: $PROJECT"
[[ "$DATA_DIR" == /* ]] || die "--data-dir must be an absolute path (Compose resolves relative paths against infra/staging/)"
for number in "$WAIT_TIMEOUT" "$TAIL" "$PREPARED_MAX_AGE" "$WORKER_WINDOW" "$HTTPS_PORT"; do
  [[ "$number" =~ ^[0-9]+$ ]] || die "expected a whole number, got: $number"
done
if [[ -n "$SHA" && ! "$SHA" =~ ^[0-9a-f]{40}$ ]]; then
  die "--sha must be a full 40-character lowercase commit SHA"
fi

# ---- environment -----------------------------------------------------------------

file_mode() {
  stat -c %a "$1" 2>/dev/null || stat -f %Lp "$1"
}

[[ -f "$ENV_FILE" ]] || die "env file not found: $ENV_FILE (render it with render-env.sh)"
mode="$(file_mode "$ENV_FILE")"
[[ "$mode" =~ ^[0-7]?[0-7]00$ ]] || die "$ENV_FILE has mode $mode; it contains secrets and must be 0600"

env_value() {
  # The last KEY=VALUE line for KEY; render-env.sh writes plain values, except
  # the viewer hash, which it single-quotes (it contains `$`).
  sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1 | sed "s/^'\(.*\)'$/\1/"
}

export LEDGERMESH_DATA_DIR="$DATA_DIR"
export LEDGERMESH_HTTPS_PORT="$HTTPS_PORT"

running_image() {
  docker ps -a \
    --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$1" \
    --format '{{.Image}}' | head -n 1
}

resolve_images() {
  # $1 = required|optional. Sets the four LEDGERMESH_*_IMAGE variables.
  local need="$1" spec service var current
  for spec in "${SERVICES[@]}"; do
    service="$(field "$spec" 1)"
    var="$(field "$spec" 7)"
    if [[ -n "$SHA" ]]; then
      export "$var=$REGISTRY/ledgermesh-$service:$SHA"
      continue
    fi
    current="${!var:-}"
    if [[ -z "$current" ]]; then
      current="$(running_image "$service")"
    fi
    if [[ -z "$current" ]]; then
      [[ "$need" == "optional" ]] || die "no image for $service: pass --sha or set $var"
      # Only to let Compose parse the file for ps/logs/down; nothing is pulled.
      current="not-deployed"
    fi
    export "$var=$current"
  done
}

COMPOSE=(docker compose -p "$PROJECT" -f "$COMPOSE_FILE" --env-file "$ENV_FILE")

compose() {
  "${COMPOSE[@]}" "$@"
}

prepare_dirs() {
  local dir
  for dir in kafka etcd postgres/coordinator postgres/wallet postgres/catalog postgres/audit-ledger postgres/identity caddy/data caddy/config prometheus alertmanager/config alertmanager/data; do
    mkdir -p "$DATA_DIR/$dir"
  done
  if [[ "$(id -u)" == "0" ]]; then
    chown "$KAFKA_UID:$KAFKA_UID" "$DATA_DIR/kafka"
    # The Prometheus and Alertmanager images run as `nobody`.
    chown -R "$MONITORING_UID:$MONITORING_UID" "$DATA_DIR/prometheus" "$DATA_DIR/alertmanager"
  fi
}

# Render Alertmanager's config from the env file (LM-053). Alertmanager cannot
# read environment variables, so the non-secret values are substituted into a
# template and the SMTP password goes in its own 0600 file. Without a relay
# the rules still evaluate but every notification is dropped; that is reported
# loudly by `verify alerting` instead of failing the deploy.
render_alerting() {
  local dir="$DATA_DIR/alertmanager/config" out host user from crit warn pass tmp
  host="$(env_value ALERT_SMTP_SMARTHOST)"
  user="$(env_value ALERT_SMTP_USERNAME)"
  from="$(env_value ALERT_EMAIL_FROM)"
  crit="$(env_value ALERT_EMAIL_CRITICAL)"
  warn="$(env_value ALERT_EMAIL_WARNING)"
  pass="$(env_value ALERT_SMTP_PASSWORD)"
  out="$dir/alertmanager.yml"
  tmp="$(mktemp "$dir/.alertmanager.XXXXXX")"
  local c=team-critical w=team-warning d=watchdog
  if [[ -z "$host" || -z "$user" || -z "$pass" || -z "$from" || -z "$crit" || -z "$warn" ]]; then
    echo "stack: alert delivery is NOT configured (set the ALERT_* keys; see docs/runbooks/alerts.md)" >&2
    c=blackhole w=blackhole d=blackhole
    host="localhost:25" user="unset" from="alerts@localhost" crit="alerts@localhost" warn="alerts@localhost"
    pass="unset"
    printf 'unconfigured\n' >"$dir/delivery"
  else
    printf 'configured\n' >"$dir/delivery"
  fi
  sed \
    -e "s|@ALERT_SMTP_SMARTHOST@|$host|g" \
    -e "s|@ALERT_SMTP_USERNAME@|$user|g" \
    -e "s|@ALERT_EMAIL_FROM@|$from|g" \
    -e "s|@ALERT_EMAIL_CRITICAL@|$crit|g" \
    -e "s|@ALERT_EMAIL_WARNING@|$warn|g" \
    -e "s|@CRITICAL_RECEIVER@|$c|g" \
    -e "s|@WARNING_RECEIVER@|$w|g" \
    -e "s|@WATCHDOG_RECEIVER@|$d|g" \
    "$SCRIPT_DIR/alertmanager.yml.tmpl" >"$tmp"
  mv -f "$tmp" "$out"
  (umask 077 && printf '%s' "$pass" >"$dir/smtp_password")
  chmod 0600 "$dir/smtp_password" "$out"
  if [[ "$(id -u)" == "0" ]]; then
    chown "$MONITORING_UID:$MONITORING_UID" "$dir/smtp_password" "$out" "$dir/delivery"
  fi
}

# ---- one-off steps -----------------------------------------------------------------

run_migrations() {
  local spec service module
  for spec in "${DB_SERVICES[@]}"; do
    service="$(field "$spec" 1)"
    module="$(field "$spec" 2)"
    log "migrating $service"
    compose run --rm --no-deps -T "$service" \
      alembic -c "services/$module/alembic.ini" upgrade head
  done
}

run_topics() {
  log "creating Kafka topics (LM-018 bootstrap)"
  # ledgermesh-topics is the messaging library's console script
  # (ledgermesh_messaging.topics:main), installed in every service image.
  compose run --rm --no-deps -T coordinator \
    ledgermesh-topics --bootstrap-servers kafka:19092 --replication-factor 1
}

create_fixtures() {
  # fixtures.py is piped into `python -` in each running API container, so it
  # uses that image's schema module and that service's own DATABASE_URL.
  local run_id="$1" service
  [[ "$run_id" =~ ^[a-z0-9]{6,40}$ ]] || die "fixtures needs a run id of 6-40 lowercase letters and digits"
  [[ -f "$SCRIPT_DIR/fixtures.py" ]] || die "$SCRIPT_DIR/fixtures.py is missing"
  for service in wallet catalog; do
    log "creating $service fixtures for run $run_id"
    compose exec -T "$service" python - "$service" --run-id "$run_id" <"$SCRIPT_DIR/fixtures.py" \
      || die "$service fixtures for run $run_id failed"
  done
}

create_demo_rewards() {
  # Like fixtures.py: Catalog's own image, schema and credentials (LM-051).
  [[ -f "$SCRIPT_DIR/demo_rewards.py" ]] || die "$SCRIPT_DIR/demo_rewards.py is missing"
  log "creating and restocking the guest demo rewards"
  compose exec -T catalog python - <"$SCRIPT_DIR/demo_rewards.py" \
    || die "the guest demo rewards could not be created"
}

# ---- checks ------------------------------------------------------------------------

verify_prepared_transactions() {
  local spec db user name value stats count age
  for spec in "${SERVICES[@]}"; do
    db="$(field "$spec" 4)"
    user="$(field "$spec" 5)"
    name="$(field "$spec" 6)"
    value="$(compose exec -T "$db" psql -U "$user" -d "$name" -Atqc "SHOW max_prepared_transactions")"
    if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
      die "$db: max_prepared_transactions=$value (must be > 0 for 2PC)"
    fi
    stats="$(compose exec -T "$db" psql -U "$user" -d "$name" -Atqc \
      "SELECT count(*), coalesce(floor(extract(epoch FROM now() - min(prepared))), 0)::bigint FROM pg_prepared_xacts")"
    count="${stats%%|*}"
    age="${stats##*|}"
    [[ "$count" =~ ^[0-9]+$ && "$age" =~ ^[0-9]+$ ]] || die "$db: unexpected pg_prepared_xacts result"
    echo "ok  $db max_prepared_transactions=$value prepared_now=$count oldest_age_s=$age"
    if [[ "$age" -gt "$PREPARED_MAX_AGE" ]]; then
      die "$db: a prepared transaction is ${age}s old (limit ${PREPARED_MAX_AGE}s); inspect it before it blocks rows (infra/README.md)"
    fi
  done
}

verify_topics() {
  local expected actual config name partitions found
  expected="$(compose run --rm --no-deps -T coordinator python -c \
    'from ledgermesh_messaging.topics import ALL_TOPICS
for t in ALL_TOPICS: print(t.name, t.partitions)')"
  [[ -n "$expected" ]] || die "could not read the LM-018 topic definitions"
  actual="$(compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:19092 --describe --exclude-internal \
    | awk '$1 == "Topic:" { for (i = 1; i <= NF; i++) if ($i == "PartitionCount:") print $2, $(i + 1) }')"
  while read -r name partitions; do
    found="$(echo "$actual" | awk -v n="$name" '$1 == n { print $2 }')"
    [[ -n "$found" ]] || die "topic $name is missing"
    [[ "$found" == "$partitions" ]] || die "topic $name has $found partitions, expected $partitions"
  done <<<"$expected"
  while read -r name partitions; do
    [[ -z "$name" ]] && continue
    # After a rollback a newer release's topics may remain; they are harmless.
    [[ "$SKIP_TOPICS" == 1 ]] && continue
    echo "$expected" | awk -v n="$name" '$1 == n { f = 1 } END { exit !f }' \
      || die "unexpected topic $name (auto-created or not defined by LM-018)"
  done <<<"$actual"
  echo "ok  $(echo "$expected" | wc -l | tr -d ' ') topics match the LM-018 definitions"
  config="$(compose exec -T kafka /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:19092 --entity-type brokers --entity-name 1 --describe --all)"
  grep -q 'auto.create.topics.enable=false' <<<"$config" \
    || die "auto.create.topics.enable is not false on the broker"
  echo "ok  auto.create.topics.enable=false"
}

project_containers() {
  docker ps -a --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Names}}'
}

verify_ports() {
  local name service bindings mode count=0
  while read -r name; do
    [[ -z "$name" ]] && continue
    count=$((count + 1))
    service="$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.service" }}' "$name")"
    bindings="$(docker inspect -f '{{ range $port, $b := .HostConfig.PortBindings }}{{ $port }} {{ end }}' "$name")"
    bindings="$(echo "$bindings" | tr ' ' '\n' | sed '/^$/d' | sort | tr '\n' ' ' | sed 's/ $//')"
    mode="$(docker inspect -f '{{ .HostConfig.NetworkMode }}' "$name")"
    [[ "$mode" != "host" ]] || die "$name uses host networking"
    if [[ "$service" == "caddy" ]]; then
      [[ "$bindings" == "443/tcp 80/tcp" ]] || die "caddy publishes '$bindings', expected only 80/tcp and 443/tcp"
    elif [[ -n "$bindings" ]]; then
      die "$name publishes host ports ($bindings); only caddy may"
    fi
  done <<<"$(project_containers)"
  [[ "$count" -gt 0 ]] || die "no containers found for project $PROJECT"
  echo "ok  only caddy publishes host ports (80/tcp, 443/tcp) across $count containers"
}

# Runs inside each API container with that service's own DATABASE_URL, so no
# password is ever passed on a command line. Own database: must connect.
# Every other service's database: must be rejected by authentication.
DB_ISOLATION_PY='
import os, sys
import psycopg
from sqlalchemy.engine import make_url

url = make_url(os.environ["DATABASE_URL"])
own = dict(user=url.username, password=url.password, connect_timeout=5)
with psycopg.connect(host=url.host, port=url.port or 5432, dbname=url.database, **own):
    pass
failed = False
for target in sys.argv[1:]:
    host, dbname = target.split("/")
    try:
        psycopg.connect(host=host, port=5432, dbname=dbname, **own).close()
    except psycopg.OperationalError as error:
        text = str(error)
        if "password authentication failed" in text or "does not exist" in text:
            print(f"ok  {url.username} rejected by {host}")
            continue
        print(f"FAIL {url.username} -> {host}: not an authentication rejection: {text}")
        failed = True
    else:
        print(f"FAIL {url.username} could log in to {host}/{dbname}")
        failed = True
sys.exit(1 if failed else 0)
'

verify_db_isolation() {
  local spec other service targets
  for spec in "${DB_SERVICES[@]}"; do
    service="$(field "$spec" 1)"
    targets=()
    for other in "${DB_SERVICES[@]}"; do
      [[ "$other" == "$spec" ]] && continue
      targets+=("$(field "$other" 4)/$(field "$other" 6)")
    done
    compose exec -T "$service" python -c "$DB_ISOLATION_PY" "${targets[@]}" \
      || die "$service: database isolation check failed"
  done
}

# Runs inside each API container: any HTTP answer (even 403/404) from the GCE
# metadata server means it is reachable; a connection error means blocked.
METADATA_PY='
import sys, urllib.error, urllib.request
try:
    urllib.request.urlopen("http://169.254.169.254/computeMetadata/v1/", timeout=3)
except urllib.error.HTTPError:
    pass
except OSError:
    sys.exit(0)
print("FAIL reached the GCE metadata server")
sys.exit(1)
'

verify_egress() {
  # Only Caddy may sit on a Docker network with internet egress (it needs it
  # for ACME), and no container may reach the metadata server: its token
  # belongs to the VM service account, which reads every database password.
  local name service network internal count=0 spec out status
  while read -r name; do
    [[ -z "$name" || "$name" == *-run-* ]] && continue
    count=$((count + 1))
    service="$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.service" }}' "$name")"
    for network in $(docker inspect -f '{{ range $n, $c := .NetworkSettings.Networks }}{{ $n }} {{ end }}' "$name"); do
      internal="$(docker network inspect -f '{{ .Internal }}' "$network")"
      if [[ "$internal" != "true" && "$service" != "caddy" && "$service" != "alertmanager" ]]; then
        die "$name is on network $network, which has internet egress; only caddy and alertmanager may be"
      fi
    done
  done <<<"$(project_containers)"
  [[ "$count" -gt 0 ]] || die "no containers found for project $PROJECT"
  echo "ok  only caddy and alertmanager (SMTP) are on a network with internet egress"
  for spec in "${DB_SERVICES[@]}"; do
    service="$(field "$spec" 1)"
    compose exec -T "$service" python -c "$METADATA_PY" \
      || die "$service: metadata check failed (the server is reachable or the check could not run)"
  done
  # Caddy has egress; the VM's DOCKER-USER rule (vm-startup.sh) rejects its
  # metadata traffic. Busybox wget prints "HTTP/" only when a server answered.
  status=0
  out="$(compose exec -T caddy wget -S -T 3 -O /dev/null http://169.254.169.254/computeMetadata/v1/ 2>&1)" \
    || status=$?
  if grep -q "HTTP/" <<<"$out"; then
    die "caddy can reach the GCE metadata server (exit $status)"
  fi
  # Alertmanager has egress for SMTP; the same DOCKER-USER rule must block it.
  status=0
  out="$(compose exec -T alertmanager wget -S -T 3 -O /dev/null http://169.254.169.254/computeMetadata/v1/ 2>&1)" \
    || status=$?
  if grep -q "HTTP/" <<<"$out"; then
    die "alertmanager can reach the GCE metadata server (exit $status)"
  fi
  echo "ok  no container reaches the GCE metadata server"
}

container_health() {
  docker inspect -f '{{ if .State.Health }}{{ .State.Health.Status }}{{ else }}none{{ end }}' "$1"
}

verify_health() {
  local name service health site tls ca path expected body deadline delay curl_args
  while read -r name; do
    [[ -z "$name" ]] && continue
    service="$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.service" }}' "$name")"
    [[ "$name" == *-run-* ]] && continue
    health="$(container_health "$name")"
    case "$service" in
      wallet-saga | catalog-saga | audit-consumer | ops-exporter | invariant-exporter) continue ;;
    esac
    [[ "$health" == "healthy" ]] || die "$service is $health"
    echo "ok  $service healthy"
  done <<<"$(project_containers)"

  site="$(env_value LEDGERMESH_SITE_ADDRESS)"
  tls="$(env_value LEDGERMESH_TLS)"
  ca="$CA_FILE"
  if [[ -z "$ca" && "$tls" == "internal" ]]; then
    ca="$DATA_DIR/caddy/data/caddy/pki/authorities/local/root.crt"
  fi
  curl_args=(--fail --silent --show-error --max-time 10 --resolve "$site:$HTTPS_PORT:127.0.0.1")
  if [[ -n "$ca" ]]; then
    curl_args+=(--cacert "$ca")
  fi
  deadline=$(($(date +%s) + WAIT_TIMEOUT))
  for path in /health /health/coordinator /health/wallet /health/catalog /health/audit-ledger; do
    expected="${path#/health/}"
    [[ "$path" == "/health" ]] && expected="coordinator"
    delay=1
    while true; do
      # Retried until the deadline: right after the first start the
      # certificate may still be being issued.
      body=""
      if [[ -z "$ca" || -f "$ca" ]]; then
        if ! body="$(curl "${curl_args[@]}" "https://$site:$HTTPS_PORT$path" 2>&1)"; then
          log "waiting for https://$site$path: $body"
          body=""
        fi
      fi
      if grep -Eq "\"service\": ?\"$expected\"" <<<"$body"; then
        echo "ok  https://$site$path -> $expected"
        break
      fi
      [[ "$(date +%s)" -lt "$deadline" ]] || die "https://$site:$HTTPS_PORT$path did not answer for $expected within ${WAIT_TIMEOUT}s"
      sleep "$delay"
      delay=$((delay * 2 > 10 ? 10 : delay * 2))
    done
  done
  # The public landing page (LM-051) is served by the web app through Caddy.
  if ! body="$(curl "${curl_args[@]}" "https://$site:$HTTPS_PORT/" 2>&1)"; then
    die "https://$site:$HTTPS_PORT/ did not answer: $body"
  fi
  grep -q 'id="try-demo"' <<<"$body" || die "https://$site/ is not the LedgerMesh landing page"
  echo "ok  https://$site/ -> landing page"
  # Passwordless sign-in (LM-052): the page is public.
  if ! body="$(curl "${curl_args[@]}" "https://$site:$HTTPS_PORT/signin" 2>&1)"; then
    die "https://$site:$HTTPS_PORT/signin did not answer: $body"
  fi
  grep -q 'id="signin-form"' <<<"$body" || die "https://$site/signin is not the sign-in page"
  echo "ok  https://$site/signin -> sign-in page"
  # Grafana, Jaeger and the sign-in demo inbox are behind the viewer login:
  # without it, 401. The same curl options without --fail, which would turn
  # the 401 into an error.
  local probe_args=() arg
  for arg in "${curl_args[@]}"; do
    [[ "$arg" == "--fail" ]] || probe_args+=("$arg")
  done
  for path in /grafana/ /jaeger/ /inbox/; do
    if ! body="$(curl "${probe_args[@]}" -o /dev/null -w '%{http_code}' "https://$site:$HTTPS_PORT$path" 2>&1)"; then
      die "https://$site:$HTTPS_PORT$path did not answer: $body"
    fi
    [[ "$body" == "401" ]] || die "https://$site$path answered $body without the viewer login, expected 401"
    echo "ok  https://$site$path -> 401 without the viewer login"
  done
}

worker_state() {
  local name
  name="$(docker ps -a --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$1" --format '{{.Names}}' | awk '!/-run-/' | head -n 1)"
  [[ -n "$name" ]] || { echo "missing"; return 0; }
  docker inspect -f '{{ .State.Status }} {{ .RestartCount }} {{ .State.StartedAt }}' "$name"
}

verify_workers() {
  local worker before after
  local states=()
  for worker in "${WORKERS[@]}"; do
    before="$(worker_state "$worker")"
    [[ "$before" == running\ * ]] || die "$worker is not running ($before)"
    states+=("$before")
  done
  sleep "$WORKER_WINDOW"
  local index=0
  for worker in "${WORKERS[@]}"; do
    after="$(worker_state "$worker")"
    [[ "$after" == "${states[$index]}" ]] \
      || die "$worker restarted or stopped during ${WORKER_WINDOW}s (before: ${states[$index]}, after: $after)"
    echo "ok  $worker running, no restarts in ${WORKER_WINDOW}s"
    index=$((index + 1))
  done
}

# Quiet readiness check for alerting (LM-050/LM-053): it reads state only and
# never fires or silences an alert, so a deploy sends no notification.
prom_get() { compose exec -T prometheus wget -qO- "http://127.0.0.1:9090$1"; }

verify_alerting() {
  local deadline body alert
  compose exec -T alertmanager wget -qO- http://127.0.0.1:9093/-/ready >/dev/null \
    || die "alertmanager is not ready"
  echo "ok  alertmanager is ready"
  prom_get /-/ready >/dev/null || die "prometheus is not ready"
  echo "ok  prometheus is ready"
  body="$(prom_get /api/v1/rules)" || die "could not read the alert rules"
  for alert in ServiceDown Stuck2PCTransaction SagaCompensationBacklog InvariantViolation Watchdog; do
    grep -q "\"name\":\"$alert\"" <<<"$body" || die "alert rule $alert is not loaded"
  done
  if grep -q '"health":"err"' <<<"$body"; then die "an alert rule failed to evaluate"; fi
  echo "ok  alert rules are loaded and evaluating"
  body="$(prom_get /api/v1/alertmanagers)" || die "could not read the alertmanager list"
  grep -q "alertmanager:9093" <<<"$body" || die "prometheus does not see alertmanager"
  echo "ok  prometheus is connected to alertmanager"
  # Targets need a scrape or two after a restart; wait for them before failing.
  deadline=$((SECONDS + 60))
  while true; do
    body="$(prom_get /api/v1/targets)" || die "could not read the scrape targets"
    grep -q '"health":"down"' <<<"$body" || break
    [[ $SECONDS -lt $deadline ]] || die "a scrape target is still down after 60s"
    sleep 5
  done
  echo "ok  every scrape target is up"
  if [[ "$(cat "$DATA_DIR/alertmanager/config/delivery" 2>/dev/null)" == "configured" ]]; then
    echo "ok  alert delivery is configured"
  else
    echo "WARN alert delivery is NOT configured: alerts are evaluated but no notification is sent" >&2
  fi
}

verify() {
  local check="${1:-}"
  case "$check" in
    prepared-transactions) verify_prepared_transactions ;;
    topics) verify_topics ;;
    ports) verify_ports ;;
    egress) verify_egress ;;
    db-isolation) verify_db_isolation ;;
    health) verify_health ;;
    workers) verify_workers ;;
    alerting) verify_alerting ;;
    all)
      verify_health
      verify_ports
      verify_egress
      verify_prepared_transactions
      verify_topics
      verify_db_isolation
      verify_workers
      verify_alerting
      ;;
    *) die "verify needs one of: prepared-transactions topics ports egress db-isolation health workers alerting all" ;;
  esac
}

# ---- logs ----------------------------------------------------------------------------

collect_logs() {
  local out="$1" work service key value
  [[ -n "$out" ]] || die "collect-logs needs an output path"
  umask 077
  work="$(mktemp -d)"
  # shellcheck disable=SC2064 # expand $work now
  trap "rm -rf '$work'" EXIT
  mkdir -p "$work/logs"
  compose ps -a >"$work/ps.txt"
  for service in $(compose config --services); do
    compose logs --no-color --timestamps --tail "$TAIL" "$service" >"$work/logs/$service.log" 2>&1
  done
  # Container state only; `docker inspect` in full would include the environment.
  while read -r name; do
    [[ -z "$name" ]] && continue
    docker inspect -f '{{ .Name }} image={{ .Config.Image }} status={{ .State.Status }} exit={{ .State.ExitCode }} restarts={{ .RestartCount }} started={{ .State.StartedAt }} health={{ if .State.Health }}{{ .State.Health.Status }}{{ else }}none{{ end }}' "$name"
  done <<<"$(project_containers)" >"$work/containers.txt"

  for key in "${PASSWORD_KEYS[@]}"; do
    value="$(env_value "$key")"
    [[ -n "$value" ]] || die "$key is missing from $ENV_FILE"
    LM_REDACT="$value" find "$work" -type f -exec perl -pi -e 's/\Q$ENV{LM_REDACT}\E/[REDACTED]/g' {} +
    if grep -rqF -- "$value" "$work"; then
      die "redaction failed for $key; the bundle was not written"
    fi
  done
  for key in ALERT_SMTP_PASSWORD WEB_SESSION_SECRET LEDGERMESH_VIEWER_PASSWORD_HASH LEDGERMESH_OPERATOR_TOKEN LAB_ACCESS_CODE; do
    value="$(env_value "$key")"
    [[ -n "$value" ]] || continue
    LM_REDACT="$value" find "$work" -type f -exec perl -pi -e 's/\Q$ENV{LM_REDACT}\E/[REDACTED]/g' {} +
    if grep -rqF -- "$value" "$work"; then
      die "redaction failed for $key; the bundle was not written"
    fi
  done
  # COPYFILE_DISABLE stops macOS tar adding AppleDouble files; ignored on Linux.
  COPYFILE_DISABLE=1 tar -czf "$out" -C "$work" .
  echo "stack: wrote $out (passwords redacted and checked)"
}

# ---- commands ------------------------------------------------------------------------

case "$COMMAND" in
  up)
    resolve_images required
    prepare_dirs
    phase data-tier
    compose up -d --wait --wait-timeout "$WAIT_TIMEOUT" "${DATA_TIER[@]}" "${TRACING_TIER[@]}"
    phase prepared-transactions
    verify_prepared_transactions
    if [[ "$SKIP_MIGRATIONS" == 1 ]]; then
      log "skipping migrations (--skip-migrations)"
    else
      phase migrations
      run_migrations
    fi
    phase topics
    if [[ "$SKIP_TOPICS" == 1 ]]; then
      log "skipping the topic bootstrap (--skip-topics)"
    else
      run_topics
    fi
    verify_topics
    phase services
    compose up -d --wait --wait-timeout "$WAIT_TIMEOUT" --remove-orphans "${DATA_TIER[@]}" "${TRACING_TIER[@]}" "${GATEWAY_TIER[@]}"
    phase demo-rewards
    create_demo_rewards
    # `compose up --wait` rejects containers whose health check is disabled,
    # so the workers start without it; `verify workers` checks them below.
    phase workers
    compose up -d "${WORKERS[@]}"
    log "starting monitoring and alerting"
    render_alerting
    compose up -d --wait --wait-timeout "$WAIT_TIMEOUT" "${MONITORING_TIER[@]}"
    # A new release changes only the mounted rules and config, which `up` does
    # not notice. SIGHUP reloads them without losing Prometheus's alert state.
    compose kill -s HUP "${MONITORING_TIER[@]}"
    compose up -d --wait --wait-timeout "$WAIT_TIMEOUT" "${DASHBOARD_TIER[@]}"
    compose up -d "${EXPORTERS[@]}"
    phase verify
    verify all
    phase complete
    log "stack is up and verified"
    ;;
  migrate) resolve_images required; run_migrations ;;
  topics) resolve_images required; run_topics ;;
  verify)
    resolve_images optional
    verify "${CMD_ARGS[0]:-}"
    ;;
  ps) resolve_images optional; compose ps -a ;;
  logs)
    resolve_images optional
    if [[ "$FOLLOW" == 1 ]]; then
      compose logs --timestamps --tail "$TAIL" --follow ${CMD_ARGS[@]+"${CMD_ARGS[@]}"}
    else
      compose logs --timestamps --tail "$TAIL" ${CMD_ARGS[@]+"${CMD_ARGS[@]}"}
    fi
    ;;
  collect-logs) resolve_images optional; collect_logs "${CMD_ARGS[0]:-}" ;;
  fixtures) resolve_images optional; create_fixtures "${CMD_ARGS[0]:-}" ;;
  demo-rewards) resolve_images optional; create_demo_rewards ;;
  lab-code)
    code="$(env_value LAB_ACCESS_CODE)"
    [[ -n "$code" ]] || die "LAB_ACCESS_CODE is missing from $ENV_FILE (re-render it with render-env.sh)"
    echo "$code"
    ;;
  restart) resolve_images optional; compose restart ;;
  down) resolve_images optional; compose down --remove-orphans ;;
  *) usage >&2; die "unknown command: $COMMAND" ;;
esac
