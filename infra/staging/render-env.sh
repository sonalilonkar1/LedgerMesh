#!/usr/bin/env bash
# Render the hosted staging environment file (LM-048).
#
#   render-env.sh [--source gcp|file:<path>] [--out <path>] [--project <id>]
#                 [--secret-prefix <prefix>]
#
# --source gcp (default, on the VM)
#     Reads the five database passwords and the viewer password hash from
#     Secret Manager with the VM's service account (gcloud uses the metadata
#     server credentials), and the
#     non-secret site address and ACME email from instance metadata
#     (ledgermesh-site-address, ledgermesh-acme-email) set by provision.sh.
# --source file:<path> (local validation)
#     Reads the same keys from a KEY=VALUE file such as infra/staging/.env.local.
#
# Alert delivery (LM-053) is optional: ALERT_SMTP_SMARTHOST, ALERT_SMTP_USERNAME,
# ALERT_EMAIL_FROM, ALERT_EMAIL_CRITICAL and ALERT_EMAIL_WARNING come from instance
# metadata (ledgermesh-alert-*), and ALERT_SMTP_PASSWORD from the secret
# <prefix>-alert-smtp-password. When any is absent none of them is written and
# stack.sh renders a configuration that sends nothing (and says so).
#
# LEDGERMESH_VIEWER_PASSWORD_HASH is the bcrypt hash of the one viewer login
# for /grafana/ and /jaeger/ (secret <prefix>-viewer-password-hash; Caddy's
# basic_auth checks it). It is required. Bcrypt hashes contain `$`, so it is
# written single-quoted: Docker Compose reads single-quoted values literally.
#
# WEB_SESSION_SECRET signs the guest demo's session cookies (LM-051). It is not
# a cloud secret: it is generated on the machine the first time and kept from
# the existing output file on every later render, so guest sessions survive a
# redeploy. A file source may set it; if it does not, the same rule applies.
# The failure scenario lab (LM-058) adds two more values handled the same way:
# LEDGERMESH_OPERATOR_TOKEN (64 hex characters; lets the lab call the
# Coordinators' operator-only step-down) and LAB_ACCESS_CODE (16 hex
# characters, short enough to type; starts lab runs from the web page). Read
# the code on the VM with `stack.sh lab-code`.
#
# The output (default /etc/ledgermesh/staging.env) is written atomically with
# mode 0600, owned by root when run as root. Values are validated and never
# printed. Docker Compose reads this file with --env-file; it is never
# committed, copied into a release record or included in a log bundle.
#
# Compatible with bash 3.2 (macOS) as well as the VM's bash.
set -euo pipefail

SOURCE="gcp"
OUT="/etc/ledgermesh/staging.env"
PROJECT=""
SECRET_PREFIX="ledgermesh-staging"
METADATA_URL="http://metadata.google.internal/computeMetadata/v1"

# Environment key -> Secret Manager secret suffix.
PASSWORD_KEYS=(COORDINATOR_DB_PASSWORD WALLET_DB_PASSWORD CATALOG_DB_PASSWORD AUDIT_LEDGER_DB_PASSWORD IDENTITY_DB_PASSWORD)
secret_suffix() {
  case "$1" in
    COORDINATOR_DB_PASSWORD) echo "coordinator-db-password" ;;
    WALLET_DB_PASSWORD) echo "wallet-db-password" ;;
    CATALOG_DB_PASSWORD) echo "catalog-db-password" ;;
    AUDIT_LEDGER_DB_PASSWORD) echo "audit-ledger-db-password" ;;
    IDENTITY_DB_PASSWORD) echo "identity-db-password" ;;
    LEDGERMESH_VIEWER_PASSWORD_HASH) echo "viewer-password-hash" ;;
    *) return 1 ;;
  esac
}

ALERT_KEYS=(ALERT_SMTP_SMARTHOST ALERT_SMTP_USERNAME ALERT_SMTP_PASSWORD ALERT_EMAIL_FROM ALERT_EMAIL_CRITICAL ALERT_EMAIL_WARNING)
alert_metadata_name() {
  case "$1" in
    ALERT_SMTP_SMARTHOST) echo "ledgermesh-alert-smtp-smarthost" ;;
    ALERT_SMTP_USERNAME) echo "ledgermesh-alert-smtp-username" ;;
    ALERT_EMAIL_FROM) echo "ledgermesh-alert-email-from" ;;
    ALERT_EMAIL_CRITICAL) echo "ledgermesh-alert-email-critical" ;;
    ALERT_EMAIL_WARNING) echo "ledgermesh-alert-email-warning" ;;
    *) return 1 ;;
  esac
}

die() {
  echo "render-env: $*" >&2
  exit 1
}

usage() {
  sed -n '2,31p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --source) [[ $# -ge 2 ]] || die "--source needs a value"; SOURCE="$2"; shift 2 ;;
    --out) [[ $# -ge 2 ]] || die "--out needs a value"; OUT="$2"; shift 2 ;;
    --project) [[ $# -ge 2 ]] || die "--project needs a value"; PROJECT="$2"; shift 2 ;;
    --secret-prefix) [[ $# -ge 2 ]] || die "--secret-prefix needs a value"; SECRET_PREFIX="$2"; shift 2 ;;
    -h | --help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

# Passwords are embedded in DATABASE_URL, so only URL-safe characters.
valid_password() { [[ "$1" =~ ^[A-Za-z0-9._~-]{16,128}$ ]]; }
valid_site() { [[ "$1" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$ ]]; }
# A bcrypt hash as `caddy hash-password` or `htpasswd -B` prints it.
valid_bcrypt() { [[ "$1" =~ ^\$2[aby]\$[0-9]{2}\$[./A-Za-z0-9]{53}$ ]]; }
valid_tls() { [[ "$1" == "internal" || "$1" =~ ^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$ ]]; }

# Values live in V_<KEY> variables (bash 3.2 has no associative arrays).
set_value() { printf -v "V_$1" '%s' "$2"; }
get_value() {
  local name="V_$1"
  printf '%s' "${!name:-}"
}

read_file_source() {
  local path="$1" line key value
  [[ -f "$path" ]] || die "source file not found: $path"
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" == \#* ]] && continue
    [[ "$line" == *=* ]] || die "malformed line in $path (expected KEY=VALUE)"
    key="${line%%=*}"
    value="${line#*=}"
    # A single-quoted value (as this script writes the viewer hash) is taken literally.
    if [[ "$value" == \'*\' && ${#value} -ge 2 ]]; then
      value="${value:1:${#value}-2}"
    fi
    case "$key" in
      LEDGERMESH_SITE_ADDRESS | LEDGERMESH_TLS | COORDINATOR_DB_PASSWORD | WALLET_DB_PASSWORD | CATALOG_DB_PASSWORD | AUDIT_LEDGER_DB_PASSWORD | IDENTITY_DB_PASSWORD | WEB_SESSION_SECRET \
        | LEDGERMESH_VIEWER_PASSWORD_HASH | LEDGERMESH_OPERATOR_TOKEN | LAB_ACCESS_CODE \
        | ALERT_SMTP_SMARTHOST | ALERT_SMTP_USERNAME | ALERT_SMTP_PASSWORD | ALERT_EMAIL_FROM | ALERT_EMAIL_CRITICAL | ALERT_EMAIL_WARNING)
        set_value "$key" "$value" ;;
      *) die "unexpected key in $path: $key" ;;
    esac
  done <"$path"
}

metadata_attribute() {
  curl --fail --silent --show-error --max-time 5 \
    -H "Metadata-Flavor: Google" "$METADATA_URL/instance/attributes/$1"
}

read_gcp_source() {
  command -v gcloud >/dev/null || die "gcloud is not installed"
  local key name value
  local cmd=(gcloud secrets versions access latest)
  if [[ -n "$PROJECT" ]]; then
    cmd+=(--project "$PROJECT")
  fi
  for key in "${PASSWORD_KEYS[@]}"; do
    name="${SECRET_PREFIX}-$(secret_suffix "$key")"
    if ! value="$("${cmd[@]}" --secret="$name")"; then
      die "could not read secret $name"
    fi
    set_value "$key" "$value"
  done
  name="${SECRET_PREFIX}-$(secret_suffix LEDGERMESH_VIEWER_PASSWORD_HASH)"
  if ! value="$("${cmd[@]}" --secret="$name")"; then
    die "could not read secret $name"
  fi
  set_value LEDGERMESH_VIEWER_PASSWORD_HASH "$value"
  value="$(metadata_attribute ledgermesh-site-address)" \
    || die "instance metadata ledgermesh-site-address is missing"
  set_value LEDGERMESH_SITE_ADDRESS "$value"
  value="$(metadata_attribute ledgermesh-acme-email)" \
    || die "instance metadata ledgermesh-acme-email is missing"
  set_value LEDGERMESH_TLS "$value"
  # Alert delivery is optional: a missing secret or attribute leaves it unset.
  for key in "${ALERT_KEYS[@]}"; do
    if [[ "$key" == ALERT_SMTP_PASSWORD ]]; then
      value="$("${cmd[@]}" --secret="${SECRET_PREFIX}-alert-smtp-password" 2>/dev/null)" || value=""
    else
      value="$(metadata_attribute "$(alert_metadata_name "$key")" 2>/dev/null)" || value=""
    fi
    [[ -z "$value" ]] || set_value "$key" "$value"
  done
}

case "$SOURCE" in
  gcp) read_gcp_source ;;
  file:?*) read_file_source "${SOURCE#file:}" ;;
  *) die "--source must be gcp or file:<path>" ;;
esac

for key in "${PASSWORD_KEYS[@]}"; do
  [[ -n "$(get_value "$key")" ]] || die "$key is missing"
  valid_password "$(get_value "$key")" || die "$key must be 16-128 characters of [A-Za-z0-9._~-]"
done
for key in "${PASSWORD_KEYS[@]}"; do
  for other in "${PASSWORD_KEYS[@]}"; do
    if [[ "$key" < "$other" && "$(get_value "$key")" == "$(get_value "$other")" ]]; then
      die "$key and $other must differ: each service has its own credentials"
    fi
  done
done
# Machine-generated values: given, else kept from the last render, else
# generated here. <key>:<random bytes>:<minimum length>
GENERATED_KEYS=(WEB_SESSION_SECRET:32:32 LEDGERMESH_OPERATOR_TOKEN:32:32 LAB_ACCESS_CODE:8:12)
previous_value() { sed -n "s/^$1=//p" "$OUT" | head -n 1; }
for spec in "${GENERATED_KEYS[@]}"; do
  key="${spec%%:*}"
  bytes="${spec#*:}"
  bytes="${bytes%%:*}"
  minimum="${spec##*:}"
  if [[ -z "$(get_value "$key")" && -f "$OUT" ]]; then
    set_value "$key" "$(previous_value "$key")"
  fi
  if [[ -z "$(get_value "$key")" ]]; then
    set_value "$key" "$(od -An -tx1 -N"$bytes" /dev/urandom | tr -d ' \n')"
  fi
  [[ "$(get_value "$key")" =~ ^[A-Za-z0-9._~-]{$minimum,128}$ ]] \
    || die "$key must be $minimum-128 characters of [A-Za-z0-9._~-]"
done
[[ "$(get_value WEB_SESSION_SECRET)" != "$(get_value LEDGERMESH_OPERATOR_TOKEN)" ]] \
  || die "WEB_SESSION_SECRET and LEDGERMESH_OPERATOR_TOKEN must differ"

[[ -n "$(get_value LEDGERMESH_VIEWER_PASSWORD_HASH)" ]] || die "LEDGERMESH_VIEWER_PASSWORD_HASH is missing"
valid_bcrypt "$(get_value LEDGERMESH_VIEWER_PASSWORD_HASH)" \
  || die "LEDGERMESH_VIEWER_PASSWORD_HASH must be a bcrypt hash (\$2a\$, \$2b\$ or \$2y\$)"

valid_site "$(get_value LEDGERMESH_SITE_ADDRESS)" || die "LEDGERMESH_SITE_ADDRESS is missing or not a hostname"
valid_tls "$(get_value LEDGERMESH_TLS)" || die "LEDGERMESH_TLS must be 'internal' or an email address"

# Alert delivery is all-or-nothing: a half-configured relay would silently drop alerts.
valid_hostport() { [[ "$1" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?:[0-9]{1,5}$ ]]; }
valid_user() { [[ "$1" =~ ^[A-Za-z0-9._@+%-]{1,128}$ ]]; }
valid_email() { [[ "$1" =~ ^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$ ]]; }
alert_set=0
for key in "${ALERT_KEYS[@]}"; do
  [[ -z "$(get_value "$key")" ]] || alert_set=$((alert_set + 1))
done
if [[ "$alert_set" -ne 0 && "$alert_set" -ne "${#ALERT_KEYS[@]}" ]]; then
  die "alert delivery is partly configured ($alert_set of ${#ALERT_KEYS[@]} ALERT_* values); set all or none"
fi
if [[ "$alert_set" -ne 0 ]]; then
  valid_hostport "$(get_value ALERT_SMTP_SMARTHOST)" || die "ALERT_SMTP_SMARTHOST must be host:port"
  valid_user "$(get_value ALERT_SMTP_USERNAME)" || die "ALERT_SMTP_USERNAME has unsupported characters"
  for key in ALERT_EMAIL_FROM ALERT_EMAIL_CRITICAL ALERT_EMAIL_WARNING; do
    valid_email "$(get_value "$key")" || die "$key must be an email address"
  done
  [[ "$(get_value ALERT_SMTP_PASSWORD)" =~ ^[[:print:]]{8,255}$ ]] \
    || die "ALERT_SMTP_PASSWORD must be 8-255 printable characters on one line"
fi

out_dir="$(dirname "$OUT")"
if [[ ! -d "$out_dir" ]]; then
  mkdir -p "$out_dir"
  chmod 0700 "$out_dir"
fi

umask 077
tmp="$(mktemp "$out_dir/.staging.env.XXXXXX")"
trap 'rm -f "$tmp"' EXIT
{
  echo "# Rendered by infra/staging/render-env.sh. Contains secrets: do not copy or commit."
  for key in LEDGERMESH_SITE_ADDRESS LEDGERMESH_TLS "${PASSWORD_KEYS[@]}" WEB_SESSION_SECRET LEDGERMESH_OPERATOR_TOKEN LAB_ACCESS_CODE; do
    printf '%s=%s\n' "$key" "$(get_value "$key")"
  done
  printf "%s='%s'\n" LEDGERMESH_VIEWER_PASSWORD_HASH "$(get_value LEDGERMESH_VIEWER_PASSWORD_HASH)"
  if [[ "$alert_set" -ne 0 ]]; then
    for key in "${ALERT_KEYS[@]}"; do
      printf '%s=%s\n' "$key" "$(get_value "$key")"
    done
  fi
} >"$tmp"
chmod 0600 "$tmp"
if [[ "$(id -u)" == "0" ]]; then
  chown root:root "$tmp"
fi
mv -f "$tmp" "$OUT"
trap - EXIT
echo "render-env: wrote $OUT (mode 0600, ${#PASSWORD_KEYS[@]} passwords and the viewer hash, values not shown)"
