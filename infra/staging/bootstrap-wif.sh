#!/usr/bin/env bash
# One-time Workload Identity Federation setup for GitHub Actions (LM-048, used by LM-049).
#
#   bootstrap-wif.sh [up] [--dry-run] [--project <id>] [--zone <zone>] [--vm <name>]
#   bootstrap-wif.sh teardown --confirm <project> [--dry-run] [...]
#
# Lets a GitHub Actions job in sonalilonkar1/LedgerMesh, running for
# refs/heads/main in the GitHub environment `staging`, impersonate a deploy
# service account without any stored key. The provider's attribute condition
# rejects tokens from any other repository (by name and immutable id), ref or
# environment, so pull requests, forks and main-branch jobs that do not run
# in `staging` (schedule, issue_comment, other workflow_run workflows, ...)
# cannot obtain credentials. The environment's own main-only branch rule then
# also gates Google access.
#
# The deploy service account has no Secret Manager role and cannot mint
# tokens for the VM's service account. Its permissions are: IAP SSH to port
# 22 of the VM, plain OS Login on the VM (no sudo), Compute metadata reads,
# and serviceAccountUser on the VM's service account only, because OS Login
# refuses every login to a VM that runs as a service account without it.
# actAs alone does nothing: the deployer has no permission that attaches a
# service account to anything (create or change a VM, set metadata, ...),
# which check-deploy-access.sh verifies. On the VM, a sudoers rule installed by vm-startup.sh lets
# its OS Login user run exactly one program as root: the deploy agent
# (deploy-agent.sh), which deploys only commits already on main, fetched
# from GitHub by the agent itself. Non-root users cannot reach the metadata
# server, so the deploy user cannot obtain the VM service account's token.
# Re-runs remove the OS Login admin grant that earlier versions made.
#
# Run provision.sh up first; the VM and its service account must exist.
# Prints the values for the GitHub `staging` environment variables.
set -euo pipefail

PROJECT="${LEDGERMESH_GCP_PROJECT:-ledgermesh-staging}"
ZONE="us-west1-b"
VM="ledgermesh-staging"
DRY_RUN=0
CONFIRM=""

REPOSITORY="sonalilonkar1/LedgerMesh"
# Immutable id of the repository (gh api repos/sonalilonkar1/LedgerMesh --jq .id).
# Pinning it means a deleted and re-created repository with the same name
# cannot inherit access.
REPOSITORY_ID="1370369282"
BRANCH_REF="refs/heads/main"
POOL="github"
PROVIDER="ledgermesh-github"
ISSUER="https://token.actions.githubusercontent.com"
DEPLOY_SA_NAME="ledgermesh-deployer"
VM_SA_NAME="ledgermesh-staging-vm"
# Every job that needs Google credentials declares `environment: staging`
# (deploy-staging.yml, rollback-staging.yml, hosted-smoke.yml), which puts
# the `environment` claim into its OIDC token.
ENVIRONMENT="staging"
ATTRIBUTE_MAPPING="google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.repository_id=assertion.repository_id,attribute.ref=assertion.ref,attribute.environment=assertion.environment"
ATTRIBUTE_CONDITION="assertion.repository=='$REPOSITORY' && assertion.repository_id=='$REPOSITORY_ID' && assertion.ref=='$BRANCH_REF' && assertion.environment=='$ENVIRONMENT'"
SSH_CONDITION_TITLE="ledgermesh-staging-ssh-only"
SSH_CONDITION="expression=destination.port == 22,title=$SSH_CONDITION_TITLE,description=IAP TCP forwarding to SSH only"
APIS=(iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com
  iap.googleapis.com compute.googleapis.com oslogin.googleapis.com)
DRY_RUN_PROJECT_NUMBER="123456789012"
DRY_RUN_DEPLOYER_ID="100000000000000000001"

die() {
  echo "bootstrap-wif: $*" >&2
  exit 1
}

usage() {
  sed -n '2,31p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

COMMAND="up"
if [[ $# -gt 0 && "$1" != --* ]]; then
  COMMAND="$1"
  shift
fi
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --project) [[ $# -ge 2 ]] || die "$1 needs a value"; PROJECT="$2"; shift 2 ;;
    --zone) [[ $# -ge 2 ]] || die "$1 needs a value"; ZONE="$2"; shift 2 ;;
    --vm) [[ $# -ge 2 ]] || die "$1 needs a value"; VM="$2"; shift 2 ;;
    --confirm) [[ $# -ge 2 ]] || die "$1 needs a value"; CONFIRM="$2"; shift 2 ;;
    -h | --help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ "$PROJECT" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || die "invalid --project: $PROJECT"

DEPLOY_SA="$DEPLOY_SA_NAME@$PROJECT.iam.gserviceaccount.com"
VM_SA="$VM_SA_NAME@$PROJECT.iam.gserviceaccount.com"
G=(gcloud --project "$PROJECT" --quiet)

quote() {
  local out="" arg
  for arg in "$@"; do
    out+="$(printf '%q' "$arg") "
  done
  echo "${out% }"
}

run() {
  echo "+ $(quote "$@")"
  if [[ "$DRY_RUN" == 0 ]]; then
    "$@"
  fi
}

run_iam() {
  local attempt
  echo "+ $(quote "$@")"
  [[ "$DRY_RUN" == 1 ]] && return 0
  for attempt in 1 2 3 4 5; do
    if "$@" >/dev/null; then
      return 0
    fi
    [[ "$attempt" == 5 ]] && die "IAM binding failed after 5 attempts: $(quote "$@")"
    sleep $((attempt * 5))
  done
}

# gcloud's "does not exist" answers (see provision.sh). Any other lookup
# failure stops the script instead of reading as "absent".
NOT_FOUND_RE='NOT_FOUND|[Ww]as not found|[Nn]ot found'
DENIED_RE='PERMISSION_DENIED|[Pp]ermission'

DRY_RUN_ASSUME_PRESENT=0
exists() {
  if [[ "$DRY_RUN" == 1 ]]; then
    echo "# check: $(quote "$@")"
    [[ "$DRY_RUN_ASSUME_PRESENT" == 1 ]]
    return
  fi
  local err status=0
  err="$("$@" 2>&1 >/dev/null)" || status=$?
  [[ "$status" == 0 ]] && return 0
  if [[ "$err" =~ $NOT_FOUND_RE && ! "$err" =~ $DENIED_RE ]]; then
    return 1
  fi
  die "lookup failed (not a 'not found'), stopping: $(quote "$@"): $err"
}

# Does the project IAM policy bind <member> to <role> with the condition
# titled <title> ("" = unconditional)? gcloud fails when asked to remove a
# binding that is not there, so teardown checks first. A dry run assumes present.
has_project_binding() {
  local member="$1" role="$2" title="$3" policy
  if [[ "$DRY_RUN" == 1 ]]; then
    echo "# check: $(quote gcloud projects get-iam-policy "$PROJECT" --flatten "bindings[].members")"
    return 0
  fi
  policy="$(gcloud projects get-iam-policy "$PROJECT" --flatten "bindings[].members" \
    --format "value(bindings.role,bindings.members,bindings.condition.title)")" \
    || die "could not read the IAM policy of $PROJECT"
  awk -F '\t' -v r="$role" -v m="$member" -v t="$title" \
    '$1 == r && $2 == m && $3 == t { found = 1 } END { exit !found }' <<<"$policy"
}

# remove_project_binding <member> <role> <condition title or ""> <--condition value>
remove_project_binding() {
  if has_project_binding "$1" "$2" "$3"; then
    run "${G[@]}" projects remove-iam-policy-binding "$PROJECT" \
      --member "$1" --role "$2" --condition "$4"
  else
    echo "bootstrap-wif: no $2 binding for $1; nothing to remove" >&2
  fi
}

# has_binding <member> <role> <gcloud get-iam-policy args…>: is <member>
# bound to <role> (unconditionally) on that resource? A dry run assumes not.
has_binding() {
  local member="$1" role="$2" policy
  shift 2
  if [[ "$DRY_RUN" == 1 ]]; then
    echo "# check: $(quote "${G[@]}" "$@" --flatten "bindings[].members")"
    return 1
  fi
  policy="$("${G[@]}" "$@" --flatten "bindings[].members" \
    --format "value(bindings.role,bindings.members,bindings.condition.title)")" \
    || die "could not read the IAM policy: $(quote "$@")"
  awk -F '\t' -v r="$role" -v m="$member" \
    '$1 == r && $2 == m { found = 1 } END { exit !found }' <<<"$policy"
}

deployer_unique_id() {
  if [[ "$DRY_RUN" == 1 ]]; then
    echo "# query: $(quote "${G[@]}" iam service-accounts describe "$DEPLOY_SA" --format 'value(uniqueId)')" >&2
    echo "$DRY_RUN_DEPLOYER_ID"
    return 0
  fi
  "${G[@]}" iam service-accounts describe "$DEPLOY_SA" --format 'value(uniqueId)'
}

project_number() {
  if [[ "$DRY_RUN" == 1 ]]; then
    echo "# query: $(quote gcloud projects describe "$PROJECT" --format 'value(projectNumber)')" >&2
    echo "$DRY_RUN_PROJECT_NUMBER"
    return 0
  fi
  gcloud projects describe "$PROJECT" --format 'value(projectNumber)'
}

up() {
  local number principal provider_name
  number="$(project_number)"
  [[ "$number" =~ ^[0-9]+$ ]] || die "could not read the project number"
  principal="principalSet://iam.googleapis.com/projects/$number/locations/global/workloadIdentityPools/$POOL/attribute.repository/$REPOSITORY"
  provider_name="projects/$number/locations/global/workloadIdentityPools/$POOL/providers/$PROVIDER"

  if [[ "$DRY_RUN" == 0 ]]; then
    exists "${G[@]}" compute instances describe "$VM" --zone "$ZONE" \
      || die "VM $VM not found in $ZONE; run provision.sh up first"
    exists "${G[@]}" iam service-accounts describe "$VM_SA" \
      || die "VM service account $VM_SA not found; run provision.sh up first"
  fi

  run "${G[@]}" services enable "${APIS[@]}"

  if ! exists "${G[@]}" iam workload-identity-pools describe "$POOL" --location global; then
    run "${G[@]}" iam workload-identity-pools create "$POOL" --location global \
      --display-name "GitHub Actions"
  fi
  if ! exists "${G[@]}" iam workload-identity-pools providers describe "$PROVIDER" \
    --location global --workload-identity-pool "$POOL"; then
    run "${G[@]}" iam workload-identity-pools providers create-oidc "$PROVIDER" \
      --location global --workload-identity-pool "$POOL" \
      --display-name "LedgerMesh GitHub main" \
      --issuer-uri "$ISSUER" \
      --attribute-mapping "$ATTRIBUTE_MAPPING" \
      --attribute-condition "$ATTRIBUTE_CONDITION"
  else
    # Keep the condition exactly as committed on re-runs.
    run "${G[@]}" iam workload-identity-pools providers update-oidc "$PROVIDER" \
      --location global --workload-identity-pool "$POOL" \
      --attribute-mapping "$ATTRIBUTE_MAPPING" \
      --attribute-condition "$ATTRIBUTE_CONDITION"
  fi

  if ! exists "${G[@]}" iam service-accounts describe "$DEPLOY_SA"; then
    run "${G[@]}" iam service-accounts create "$DEPLOY_SA_NAME" \
      --display-name "LedgerMesh staging deployer (GitHub Actions)"
  fi
  run_iam "${G[@]}" iam service-accounts add-iam-policy-binding "$DEPLOY_SA" \
    --member "$principal" --role roles/iam.workloadIdentityUser
  run_iam "${G[@]}" compute instances add-iam-policy-binding "$VM" --zone "$ZONE" \
    --member "serviceAccount:$DEPLOY_SA" --role roles/compute.osLogin
  run_iam "${G[@]}" projects add-iam-policy-binding "$PROJECT" \
    --member "serviceAccount:$DEPLOY_SA" --role roles/iap.tunnelResourceAccessor \
    --condition "$SSH_CONDITION"
  run_iam "${G[@]}" projects add-iam-policy-binding "$PROJECT" \
    --member "serviceAccount:$DEPLOY_SA" --role roles/compute.viewer --condition None
  # OS Login requires actAs on the service account of the VM it logs in to
  # (without it sshd answers "does not have login permission"). See the header.
  run_iam "${G[@]}" iam service-accounts add-iam-policy-binding "$VM_SA" \
    --member "serviceAccount:$DEPLOY_SA" --role roles/iam.serviceAccountUser

  # Granted by earlier versions of this script: root on the VM.
  if has_binding "serviceAccount:$DEPLOY_SA" roles/compute.osAdminLogin \
    compute instances get-iam-policy "$VM" --zone "$ZONE"; then
    run_iam "${G[@]}" compute instances remove-iam-policy-binding "$VM" --zone "$ZONE" \
      --member "serviceAccount:$DEPLOY_SA" --role roles/compute.osAdminLogin
  fi

  # Tell the VM which OS Login user may run the deploy agent (vm-startup.sh).
  local deploy_user
  deploy_user="sa_$(deployer_unique_id)"
  [[ "$deploy_user" =~ ^sa_[0-9]{10,30}$ ]] || die "could not read the unique id of $DEPLOY_SA"
  run "${G[@]}" compute instances add-metadata "$VM" --zone "$ZONE" \
    --metadata "ledgermesh-deployer-user=$deploy_user"

  echo
  echo "The sudoers rule for $deploy_user is written by the startup script at the next"
  echo "boot. To apply it now:"
  echo "  gcloud compute ssh $VM --project $PROJECT --zone $ZONE --tunnel-through-iap \\"
  echo "    --command 'sudo google_metadata_script_runner startup'"

  echo
  [[ "$DRY_RUN" == 1 ]] && echo "Dry run: nothing was changed. $DRY_RUN_PROJECT_NUMBER is a placeholder project number."
  echo "GitHub 'staging' environment variables (docs/deployment/staging.md):"
  echo "  GCP_PROJECT_ID=$PROJECT"
  echo "  GCP_ZONE=$ZONE"
  echo "  STAGING_VM_NAME=$VM"
  echo "  GCP_WORKLOAD_IDENTITY_PROVIDER=$provider_name"
  echo "  GCP_DEPLOY_SERVICE_ACCOUNT=$DEPLOY_SA"
}

teardown() {
  [[ "$CONFIRM" == "$PROJECT" ]] || die "teardown removes deploy access; pass --confirm $PROJECT"
  DRY_RUN_ASSUME_PRESENT=1
  if exists "${G[@]}" iam service-accounts describe "$DEPLOY_SA"; then
    remove_project_binding "serviceAccount:$DEPLOY_SA" roles/iap.tunnelResourceAccessor \
      "$SSH_CONDITION_TITLE" "$SSH_CONDITION"
    remove_project_binding "serviceAccount:$DEPLOY_SA" roles/compute.viewer "" None
    run "${G[@]}" iam service-accounts delete "$DEPLOY_SA"
  fi
  if exists "${G[@]}" iam workload-identity-pools providers describe "$PROVIDER" \
    --location global --workload-identity-pool "$POOL"; then
    run "${G[@]}" iam workload-identity-pools providers delete "$PROVIDER" \
      --location global --workload-identity-pool "$POOL"
  fi
  if exists "${G[@]}" iam workload-identity-pools describe "$POOL" --location global; then
    run "${G[@]}" iam workload-identity-pools delete "$POOL" --location global
  fi
  echo "Deleted pools and providers stay soft-deleted for 30 days, during which their ids cannot be reused."
}

case "$COMMAND" in
  up) up ;;
  teardown) teardown ;;
  *) usage >&2; die "unknown command: $COMMAND" ;;
esac
