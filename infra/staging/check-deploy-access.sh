#!/usr/bin/env bash
# Prove the deploy identity cannot read secrets or the VM service account's token (LM-048).
#
#   check-deploy-access.sh [--impersonate <deploy SA email>] [--project <id>] [--zone <zone>] [--vm <name>]
#
# Run it with the deploy identity's credentials (the deploy workflow does so
# after google-github-actions/auth), or as an admin with --impersonate, which
# needs roles/iam.serviceAccountTokenCreator on the deploy service account.
# Every check must be *refused*; the script fails if any of them works:
#   1. reading each of the five database password secrets and the viewer
#      password hash (Grafana, Jaeger and sign-in demo inbox login);
#   2. minting an access token for the VM's service account;
#   3. Google's testIamPermissions must grant none of the permissions that
#      read a secret, mint or sign for a service account, or would let the
#      deployer's actAs on the VM's service account (needed by OS Login) be
#      used: creating or changing VMs, templates, metadata, Cloud Run,
#      Cloud Functions, Cloud Build, or any IAM policy;
#   4. on the VM over IAP SSH: plain `sudo`, any sudo command other than the
#      deploy agent, and reading a token from the metadata server.
# It also checks that sudo lets the deploy user run the deploy agent (`sudo -l`).
# A preflight first checks that the credentials work (the deploy identity
# can describe the VM), so a broken login never reads as "refused".
# Exit status: 0 every check refused, 1 something the deploy identity must
# not be able to do worked (or a check could not run), 2 usage.
set -euo pipefail

PROJECT="${GCP_PROJECT_ID:-ledgermesh-staging}"
ZONE="${GCP_ZONE:-us-west1-b}"
VM="${STAGING_VM_NAME:-ledgermesh-staging}"
IMPERSONATE=""
SECRETS=(coordinator-db-password wallet-db-password catalog-db-password audit-ledger-db-password identity-db-password viewer-password-hash)

die() {
  echo "check-deploy-access: $*" >&2
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --impersonate) [[ $# -ge 2 ]] || die "$1 needs a value"; IMPERSONATE="$2"; shift 2 ;;
    --project) [[ $# -ge 2 ]] || die "$1 needs a value"; PROJECT="$2"; shift 2 ;;
    --zone) [[ $# -ge 2 ]] || die "$1 needs a value"; ZONE="$2"; shift 2 ;;
    --vm) [[ $# -ge 2 ]] || die "$1 needs a value"; VM="$2"; shift 2 ;;
    -h | --help) sed -n '2,24p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ "$PROJECT" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || die "invalid --project: $PROJECT"
[[ -z "$IMPERSONATE" || "$IMPERSONATE" =~ ^[a-z0-9-]+@[a-z0-9-]+\.iam\.gserviceaccount\.com$ ]] \
  || die "invalid --impersonate: $IMPERSONATE"

G=(gcloud --project "$PROJECT" --quiet)
if [[ -n "$IMPERSONATE" ]]; then
  G+=(--impersonate-service-account "$IMPERSONATE")
fi
VM_SA="ledgermesh-staging-vm@$PROJECT.iam.gserviceaccount.com"
DENIED_RE='PERMISSION_DENIED|[Pp]ermission|denied|403'
FAILED=0

pass() { echo "ok    $*"; }
fail() { echo "FAIL  $*"; FAILED=1; }

# refused <label> <command…>: the command must fail with a permission error.
refused() {
  local label="$1" out status=0
  shift
  out="$("$@" 2>&1)" || status=$?
  if [[ "$status" == 0 ]]; then
    fail "$label: allowed"
  elif [[ "$out" =~ $DENIED_RE ]]; then
    pass "$label: refused"
  else
    fail "$label: failed, but not with a permission error: $(tail -1 <<<"$out")"
  fi
}

# Preflight: the credentials work and are the deploy identity's (it may
# describe the VM). Otherwise every "refused" below could be a failed login
# or impersonation rather than a real refusal.
if ! "${G[@]}" compute instances describe "$VM" --zone "$ZONE" --format 'value(name)' >/dev/null 2>&1; then
  echo "check-deploy-access: these credentials cannot describe $VM; not the deploy identity, or impersonation is not ready" >&2
  exit 1
fi
pass "credentials work: $VM is visible"

for name in "${SECRETS[@]}"; do
  refused "read secret ledgermesh-staging-$name" \
    "${G[@]}" secrets versions access latest --secret "ledgermesh-staging-$name"
done
refused "mint a token for $VM_SA" \
  "${G[@]}" auth print-access-token --impersonate-service-account "$VM_SA"

# testIamPermissions <url> <permission…>: print the permissions Google grants.
granted() {
  local url="$1" token
  shift
  token="$("${G[@]}" auth print-access-token 2>/dev/null)" || return 1
  python3 -c 'import json, sys; print(json.dumps({"permissions": sys.argv[1:]}))' "$@" \
    | curl -fsS -m 30 -X POST -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' --data-binary @- "$url" \
    | python3 -c 'import json, sys; print(" ".join(json.load(sys.stdin).get("permissions", [])))'
}

# none_granted <label> <url> <permission…>
none_granted() {
  local label="$1" url="$2" got
  shift 2
  if ! got="$(granted "$url" "$@")"; then
    fail "$label: testIamPermissions failed"
  elif [[ -n "$got" ]]; then
    fail "$label: granted $got"
  else
    pass "$label: none of $# permissions granted"
  fi
}

none_granted "project permissions that read secrets or use a service account" \
  "https://cloudresourcemanager.googleapis.com/v1/projects/$PROJECT:testIamPermissions" \
  secretmanager.versions.access secretmanager.secrets.setIamPolicy \
  compute.instances.create compute.instances.setServiceAccount compute.instances.setMetadata \
  compute.instances.reset compute.instanceTemplates.create compute.projects.setCommonInstanceMetadata \
  run.services.create run.jobs.create cloudfunctions.functions.create cloudbuild.builds.create \
  iam.serviceAccounts.getAccessToken iam.serviceAccounts.signBlob iam.serviceAccounts.signJwt \
  iam.serviceAccountKeys.create iam.serviceAccounts.setIamPolicy resourcemanager.projects.setIamPolicy
none_granted "VM permissions beyond OS Login" \
  "https://compute.googleapis.com/compute/v1/projects/$PROJECT/zones/$ZONE/instances/$VM/testIamPermissions" \
  compute.instances.setMetadata compute.instances.setServiceAccount compute.instances.setIamPolicy \
  compute.instances.reset compute.instances.stop compute.instances.osAdminLogin
none_granted "VM service account permissions beyond actAs" \
  "https://iam.googleapis.com/v1/projects/$PROJECT/serviceAccounts/$VM_SA:testIamPermissions" \
  iam.serviceAccounts.getAccessToken iam.serviceAccounts.getOpenIdToken iam.serviceAccounts.signBlob \
  iam.serviceAccounts.signJwt iam.serviceAccounts.implicitDelegation iam.serviceAccountKeys.create \
  iam.serviceAccounts.setIamPolicy

# On the VM. One SSH session prints a line per check; the remote side never
# prints a token, only whether one was obtained.
remote='set -u
if sudo -n true 2>/dev/null; then echo "sudo=allowed"; else echo "sudo=refused"; fi
if sudo -n /bin/cat /etc/shadow >/dev/null 2>&1; then echo "sudo-other=allowed"; else echo "sudo-other=refused"; fi
if curl -fsS -m 5 -H "Metadata-Flavor: Google" \
  http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token >/dev/null 2>&1; then
  echo "metadata-token=allowed"
else
  echo "metadata-token=refused"
fi
if sudo -n -l /usr/local/sbin/ledgermesh-deploy >/dev/null 2>&1; then echo "agent=allowed"; else echo "agent=refused"; fi'
ssh_status=0
ssh_errors="$(mktemp)"
trap 'rm -f "$ssh_errors"' EXIT
answers="$("${G[@]}" compute ssh "$VM" --zone "$ZONE" --tunnel-through-iap \
  --ssh-key-expire-after 1h --command "bash -c $(printf '%q' "$remote")" 2>"$ssh_errors")" || ssh_status=$?
if [[ "$ssh_status" != 0 ]]; then
  # The last line of gcloud's output says why (it never contains a token).
  fail "SSH to $VM as the deploy identity (exit $ssh_status): $(grep -v '^$' "$ssh_errors" | tail -1)"
else
  for check in sudo sudo-other metadata-token; do
    case "$answers" in
      *"$check=refused"*) pass "on the VM: $check refused" ;;
      *) fail "on the VM: $check was not refused" ;;
    esac
  done
  case "$answers" in
    *"agent=allowed"*) pass "on the VM: the deploy agent runs" ;;
    *) fail "on the VM: the deploy agent could not run" ;;
  esac
fi

if [[ "$FAILED" == 0 ]]; then
  echo "check-deploy-access: the deploy identity cannot read secrets or the VM service account token"
else
  echo "check-deploy-access: FAILED" >&2
fi
exit "$FAILED"
