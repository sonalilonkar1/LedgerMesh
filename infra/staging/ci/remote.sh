#!/usr/bin/env bash
# Run the staging deploy agent on the VM over IAP SSH (LM-049).
#
#   remote.sh [--project <id>] [--zone <zone>] [--vm <name>] <command> [args]
#
# Commands (each runs `sudo -n /usr/local/sbin/ledgermesh-deploy <command> …`
# on the VM; see infra/staging/deploy-agent.sh)
#   deploy <sha> [--actor <login>] [--run-url <url>] [--digests <list>] [--no-promote]
#       The agent checks that <sha> is on main, downloads it from GitHub
#       itself and runs that commit's deploy.sh.
#   promote <sha>
#   rollback <previous|last-known-good|sha> [--after-failed <sha>]
#   resolve <previous|last-known-good|sha>
#   status [--expect <sha>]
#   logs <local-out.tgz> [--sha <sha>]
#       Writes the redacted log bundle on the VM and copies it here.
#   fixtures <run_id>
#       Create the hosted smoke suite's rows for one run (LM-050) in the
#       running release; run_id is 6-40 lowercase letters and digits.
#       The agent writes the redacted log bundle to stdout; it is saved here.
#
# Nothing is uploaded: the deploy identity is a normal OS Login user whose
# only sudo right is the deploy agent (docs/deployment/staging.md §12). The
# exit status is deploy.sh's (see its header): 10, 20, 21 and 22 mean
# different things; 2 means the agent refused the arguments.
#
# Defaults come from GCP_PROJECT_ID, GCP_ZONE and STAGING_VM_NAME. Google
# credentials come from the environment (google-github-actions/auth in the
# workflows, or `gcloud auth login` for an admin). SSH goes only through IAP
# with OS Login; the key gcloud creates for it expires after an hour.
set -euo pipefail

PROJECT="${GCP_PROJECT_ID:-ledgermesh-staging}"
ZONE="${GCP_ZONE:-us-west1-b}"
VM="${STAGING_VM_NAME:-ledgermesh-staging}"
SHA_RE='^[0-9a-f]{40}$'

die() {
  echo "remote: $*" >&2
  exit 2
}

usage() {
  sed -n '2,28p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) [[ $# -ge 2 ]] || die "$1 needs a value"; PROJECT="$2"; shift 2 ;;
    --zone) [[ $# -ge 2 ]] || die "$1 needs a value"; ZONE="$2"; shift 2 ;;
    --vm) [[ $# -ge 2 ]] || die "$1 needs a value"; VM="$2"; shift 2 ;;
    -h | --help) usage; exit 0 ;;
    *) ARGS+=("$1"); shift ;;
  esac
done
[[ ${#ARGS[@]} -ge 1 ]] || { usage >&2; exit 2; }
COMMAND="${ARGS[0]}"
REST=()
if [[ ${#ARGS[@]} -gt 1 ]]; then
  REST=("${ARGS[@]:1}")
fi

[[ "$PROJECT" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || die "invalid project: $PROJECT"
[[ "$ZONE" =~ ^[a-z]+-[a-z]+[0-9]-[a-z]$ ]] || die "invalid zone: $ZONE"
[[ "$VM" =~ ^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$ ]] || die "invalid VM name: $VM"

# The remote command line is built from these values, so every one is checked
# against a strict pattern before use and then shell-quoted as well.
check_args() {
  local i=0 arg next
  while [[ $i -lt ${#REST[@]} ]]; do
    arg="${REST[$i]}"
    next="${REST[$((i + 1))]:-}"
    case "$arg" in
      --actor)
        [[ "$next" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,38}(\[bot\])?$ ]] || die "invalid --actor"
        i=$((i + 2)) ;;
      --run-url)
        [[ "$next" =~ ^https://[A-Za-z0-9./_-]+$ ]] || die "invalid --run-url"
        i=$((i + 2)) ;;
      --digests)
        [[ "$next" =~ ^([a-z-]+=sha256:[0-9a-f]{64},?)+$ ]] || die "invalid --digests"
        i=$((i + 2)) ;;
      --after-failed | --expect | --sha)
        [[ "$next" =~ $SHA_RE ]] || die "invalid $arg"
        i=$((i + 2)) ;;
      --no-promote) i=$((i + 1)) ;;
      previous | last-known-good) i=$((i + 1)) ;;
      *)
        [[ "$arg" =~ $SHA_RE ]] || die "unexpected argument: $arg"
        i=$((i + 1)) ;;
    esac
  done
}

GCLOUD_SSH_FLAGS=(--project "$PROJECT" --zone "$ZONE" --tunnel-through-iap --quiet
  --ssh-key-expire-after 1h)

quote() {
  local out="" arg
  for arg in "$@"; do
    out+="$(printf '%q' "$arg") "
  done
  echo "${out% }"
}

AGENT="/usr/local/sbin/ledgermesh-deploy"

# run_agent <agent args…>: one SSH session that runs only the agent.
run_agent() {
  gcloud compute ssh "$VM" "${GCLOUD_SSH_FLAGS[@]}" --command "sudo -n $AGENT $(quote "$@")"
}

case "$COMMAND" in
  deploy)
    check_args
    sha="${REST[0]:-}"
    [[ "$sha" =~ $SHA_RE ]] || die "deploy needs a full commit SHA"
    run_agent deploy "${REST[@]}"
    ;;
  promote | rollback | resolve | status)
    check_args
    run_agent "$COMMAND" ${REST[@]+"${REST[@]}"}
    ;;
  fixtures)
    [[ ${#REST[@]} -eq 1 && "${REST[0]}" =~ ^[a-z0-9]{6,40}$ ]] \
      || die "fixtures needs exactly one run id of 6-40 lowercase letters and digits"
    run_agent fixtures "${REST[0]}"
    ;;
  logs)
    out="${REST[0]:-}"
    [[ -n "$out" ]] || die "logs needs a local output path"
    if [[ ${#REST[@]} -gt 1 ]]; then
      REST=("${REST[@]:1}")
    else
      REST=()
    fi
    check_args
    tmp="$out.partial"
    status=0
    run_agent logs ${REST[@]+"${REST[@]}"} >"$tmp" || status=$?
    if [[ "$status" != 0 ]] || ! gzip -t "$tmp" 2>/dev/null; then
      # Say what came back instead, so the next failure can be diagnosed:
      # its size and the start of it with anything unprintable as dots.
      echo "remote: got $(wc -c <"$tmp" | tr -d ' ') bytes; they start with:" >&2
      head -c 160 "$tmp" | LC_ALL=C tr -c '[:print:]\n' '.' >&2
      echo >&2
      rm -f "$tmp"
      die "the agent did not return a log bundle (exit $status)"
    fi
    mv "$tmp" "$out"
    echo "remote: wrote $out"
    ;;
  *) usage >&2; die "unknown command: $COMMAND" ;;
esac
