#!/usr/bin/env bash
# Staging deploy agent: the only command the deploy identity may run as root (LM-048).
#
#   ledgermesh-deploy deploy <sha> [--actor <login>] [--run-url <url>] [--digests <list>] [--no-promote]
#   ledgermesh-deploy promote <sha>
#   ledgermesh-deploy rollback <previous|last-known-good|sha> [--after-failed <sha>]
#   ledgermesh-deploy resolve <previous|last-known-good|sha>
#   ledgermesh-deploy status [--expect <sha>]
#   ledgermesh-deploy logs [--sha <sha>]        (writes a .tgz to stdout)
#   ledgermesh-deploy fixtures <run_id>         (hosted smoke rows, LM-050)
#
# vm-startup.sh installs this file, root-owned and read-only, as
# /usr/local/sbin/ledgermesh-deploy, and a sudoers rule that lets the deploy
# service account's OS Login user run this one program as root and nothing
# else. The deploy identity has plain OS Login (no sudo), no Secret Manager
# role and cannot act as the VM's service account; non-root users on the VM
# cannot reach the metadata server either (vm-startup.sh step 5).
#
# The agent trusts nothing the caller uploads. For `deploy` it:
#   1. checks every argument against a fixed pattern (no paths, no options
#      for deploy.sh other than the ones listed above);
#   2. asks GitHub whether <sha> is on main of the repository (compare API:
#      main must be identical to or ahead of <sha>), so only reviewed,
#      merged code can be deployed;
#   3. downloads that commit from GitHub itself and runs its
#      infra/staging/deploy.sh (LM-049).
# Every other command runs deploy.sh from the bundle of the release that is
# running now (/opt/ledgermesh/staging, root-owned).
#
# Configuration is fixed in this file. The LEDGERMESH_AGENT_* overrides used
# by the offline tests are honoured only when the agent does not run as root.
set -euo pipefail
umask 077

REPOSITORY="sonalilonkar1/LedgerMesh"
BRANCH="main"
GITHUB_API="https://api.github.com"
CODELOAD="https://codeload.github.com"
WORK_ROOT="/var/lib/ledgermesh/deploy-agent"
CURRENT_LINK="/opt/ledgermesh/staging"
PROTOCOLS="=https"
DEPLOY_OPTIONS=()

if [[ "$(id -u)" != 0 ]]; then
  REPOSITORY="${LEDGERMESH_AGENT_REPOSITORY:-$REPOSITORY}"
  GITHUB_API="${LEDGERMESH_AGENT_GITHUB_API:-$GITHUB_API}"
  CODELOAD="${LEDGERMESH_AGENT_CODELOAD:-$CODELOAD}"
  WORK_ROOT="${LEDGERMESH_AGENT_WORK_ROOT:-$WORK_ROOT}"
  CURRENT_LINK="${LEDGERMESH_AGENT_CURRENT_LINK:-$CURRENT_LINK}"
  PROTOCOLS="=https,file"
  if [[ -n "${LEDGERMESH_AGENT_DEPLOY_OPTIONS:-}" ]]; then
    read -r -a DEPLOY_OPTIONS <<<"$LEDGERMESH_AGENT_DEPLOY_OPTIONS"
  fi
fi

SHA_RE='^[0-9a-f]{40}$'

die() {
  echo "ledgermesh-deploy: $*" >&2
  exit 2
}

[[ $# -ge 1 ]] || die "usage: ledgermesh-deploy <deploy|promote|rollback|resolve|status|logs|fixtures> [args]"
COMMAND="$1"
shift
ARGS=("$@")

# check_args <allowed flags…>: every argument is a full SHA, a rollback
# keyword or one of the allowed flags with a value matching its pattern.
check_args() {
  local allowed=" $* " i=0 arg next
  while [[ $i -lt ${#ARGS[@]} ]]; do
    arg="${ARGS[$i]}"
    next="${ARGS[$((i + 1))]:-}"
    if [[ "$arg" == --* && "$allowed" != *" $arg "* ]]; then
      die "option not allowed for $COMMAND: $arg"
    fi
    case "$arg" in
      --actor)
        [[ "$next" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,38}(\[bot\])?$ ]] || die "invalid --actor"
        i=$((i + 2)) ;;
      --run-url)
        [[ "$next" =~ ^https://github\.com/[A-Za-z0-9._/-]+$ ]] || die "invalid --run-url"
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

fetch() {
  curl --fail --silent --show-error --location --proto "$PROTOCOLS" \
    --retry 3 --retry-delay 2 --max-time 120 \
    -H 'Accept: application/vnd.github+json' "$@"
}

# on_main <sha>: GitHub's compare of <sha>...main is "identical" or "ahead"
# (main contains <sha>). Anything else, including an API error, refuses.
on_main() {
  local status
  status="$(fetch "$GITHUB_API/repos/$REPOSITORY/compare/$1...$BRANCH" \
    | python3 -c 'import json, sys; print(json.load(sys.stdin).get("status", ""))')" \
    || die "could not ask GitHub whether $1 is on $BRANCH"
  [[ "$status" == identical || "$status" == ahead ]]
}

WORK=""
cleanup() {
  if [[ -n "$WORK" ]]; then
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

# fetch_bundle <sha>: infra/staging of that commit, from GitHub, into $WORK/bundle.
fetch_bundle() {
  local sha="$1" top
  install -d -m 0700 "$WORK_ROOT"
  WORK="$(mktemp -d "$WORK_ROOT/run.XXXXXX")"
  fetch -o "$WORK/source.tgz" "$CODELOAD/$REPOSITORY/tar.gz/$sha" \
    || die "could not download $sha from GitHub"
  # sed reads the whole listing: `head -1` would end the pipe early and
  # tar's SIGPIPE would fail it under pipefail on a full-size archive.
  top="$(tar -tzf "$WORK/source.tgz" | sed -n 1p)"
  top="${top%%/*}"
  [[ "$top" =~ ^[A-Za-z0-9._-]+-$sha$ ]] || die "unexpected archive layout for $sha: $top"
  mkdir "$WORK/src"
  tar -xzf "$WORK/source.tgz" -C "$WORK/src" --no-same-owner --no-same-permissions \
    "$top/infra/staging" || die "$sha has no infra/staging"
  mv "$WORK/src/$top/infra/staging" "$WORK/bundle"
  echo "$sha" >"$WORK/bundle/.bundle-revision"
  [[ -f "$WORK/bundle/deploy.sh" ]] || die "$sha has no infra/staging/deploy.sh"
}

CURRENT_DEPLOY="$CURRENT_LINK/deploy.sh"
need_current() {
  [[ -f "$CURRENT_DEPLOY" ]] || die "no release is installed at $CURRENT_LINK yet; deploy one first"
}

case "$COMMAND" in
  deploy)
    check_args --actor --run-url --digests --no-promote
    sha="${ARGS[0]:-}"
    [[ "$sha" =~ $SHA_RE ]] || die "deploy needs a full commit SHA first"
    on_main "$sha" || die "$sha is not on $BRANCH of $REPOSITORY; refusing to deploy it"
    fetch_bundle "$sha"
    status=0
    bash "$WORK/bundle/deploy.sh" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} deploy "${ARGS[@]}" || status=$?
    exit "$status"
    ;;
  promote)
    check_args
    [[ ${#ARGS[@]} -eq 1 ]] || die "promote takes exactly one SHA"
    need_current
    exec bash "$CURRENT_DEPLOY" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} promote "${ARGS[@]}"
    ;;
  rollback | resolve)
    if [[ "$COMMAND" == rollback ]]; then check_args --after-failed; else check_args; fi
    [[ ${#ARGS[@]} -ge 1 && "${ARGS[0]}" != --* ]] || die "$COMMAND needs a target"
    need_current
    exec bash "$CURRENT_DEPLOY" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} "$COMMAND" "${ARGS[@]}"
    ;;
  status)
    check_args --expect
    need_current
    exec bash "$CURRENT_DEPLOY" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} status ${ARGS[@]+"${ARGS[@]}"}
    ;;
  fixtures)
    [[ ${#ARGS[@]} -eq 1 && "${ARGS[0]}" =~ ^[a-z0-9]{6,40}$ ]] \
      || die "fixtures needs exactly one run id of 6-40 lowercase letters and digits"
    need_current
    exec bash "$CURRENT_DEPLOY" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} fixtures "${ARGS[0]}"
    ;;
  logs)
    check_args --sha
    need_current
    install -d -m 0700 "$WORK_ROOT"
    WORK="$(mktemp -d "$WORK_ROOT/run.XXXXXX")"
    # deploy.sh writes the redacted bundle into a root-only directory; only
    # its bytes leave, on stdout. No caller-chosen path is ever written.
    bash "$CURRENT_DEPLOY" ${DEPLOY_OPTIONS[@]+"${DEPLOY_OPTIONS[@]}"} logs "$WORK/logs.tgz" ${ARGS[@]+"${ARGS[@]}"} >&2
    cat "$WORK/logs.tgz"
    ;;
  *) die "unknown command: $COMMAND" ;;
esac
