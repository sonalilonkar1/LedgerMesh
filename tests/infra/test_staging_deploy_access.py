"""infra/staging/check-deploy-access.sh, offline (LM-048).

A fake ``gcloud`` answers as the deploy identity would: every secret read and
token request is refused, and the SSH session reports what the VM allowed.
The script must pass only when everything is refused except the deploy agent.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from .conftest import install

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "infra" / "staging" / "check-deploy-access.sh"

#   FAKE_ALLOW=<words>  a call containing <words> succeeds instead of being refused
#   FAKE_VM=<lines>     what the SSH session prints
#   FAKE_SSH_ERROR=<s>  the SSH session fails with this message
FAKE_GCLOUD = f"""#!{sys.executable}
import json, os, sys

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(args) + "\\n")
joined = " ".join(args)
if "compute ssh" in joined:
    if os.environ.get("FAKE_SSH_ERROR"):
        sys.stderr.write("WARNING: Using OS Login user [sa_1] instead\\n\\n")
        sys.stderr.write(os.environ["FAKE_SSH_ERROR"] + "\\n\\n")
        sys.exit(1)
    print(os.environ["FAKE_VM"])
    sys.exit(0)
if "print-access-token" in joined and "ledgermesh-staging-vm@" not in joined:
    print("deployer-token")
    sys.exit(0)
if "instances describe" in joined and not os.environ.get("FAKE_NO_LOGIN"):
    print("ledgermesh-staging")
    sys.exit(0)
allow = os.environ.get("FAKE_ALLOW")
if allow and allow in joined:
    print("value")
    sys.exit(0)
sys.stderr.write("ERROR: (gcloud) PERMISSION_DENIED: Permission denied on resource.\\n")
sys.exit(1)
"""

# Fake curl for testIamPermissions: FAKE_GRANTED='{"<url part>": ["perm", ...]}'.
FAKE_CURL = f"""#!{sys.executable}
import json, os, sys

args = sys.argv[1:]
url = args[-1]
assert "Authorization: Bearer deployer-token" in args, args
asked = json.load(sys.stdin)["permissions"]
granted = []
for part, perms in json.loads(os.environ.get("FAKE_GRANTED", "{{}}")).items():
    if part in url:
        granted += [p for p in perms if p in asked]
print(json.dumps({{"permissions": granted}} if granted else {{}}))
"""

REFUSED_VM = "sudo=refused\nsudo-other=refused\nmetadata-token=refused\nagent=allowed"


@pytest.fixture
def check(tmp_path: Path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    install(bin_dir / "gcloud", FAKE_GCLOUD)
    install(bin_dir / "curl", FAKE_CURL)
    log = tmp_path / "gcloud.log"

    def run(*args: str, **fake: str):
        env = {
            **os.environ,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_LOG": str(log),
            "FAKE_VM": REFUSED_VM,
            **fake,
        }
        result = subprocess.run(
            ["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True, check=False
        )
        calls = [json.loads(line) for line in log.read_text().splitlines()]
        log.unlink()
        return result, calls

    return run


def test_passes_when_every_path_to_a_secret_is_refused(check):
    result, calls = check(
        "--impersonate", "ledgermesh-deployer@ledgermesh-staging.iam.gserviceaccount.com"
    )

    assert result.returncode == 0, result.stdout + result.stderr
    secrets = [call for call in calls if "secrets" in call]
    assert sorted(call[call.index("--secret") + 1] for call in secrets) == [
        *(
            f"ledgermesh-staging-{name}-db-password"
            for name in ("audit-ledger", "catalog", "coordinator", "identity")
        ),
        "ledgermesh-staging-viewer-password-hash",
        "ledgermesh-staging-wallet-db-password",
    ]
    assert all("--impersonate-service-account" in call for call in calls)
    assert result.stdout.count("ok    ") == 15


@pytest.mark.parametrize(
    "allow",
    [
        "ledgermesh-staging-wallet-db-password",
        "ledgermesh-staging-viewer-password-hash",
        "print-access-token",
    ],
)
def test_fails_when_a_secret_or_the_vm_token_is_readable(check, allow):
    result, _ = check(FAKE_ALLOW=allow)

    assert result.returncode == 1
    assert "allowed" in result.stdout


@pytest.mark.parametrize("line", ["sudo=allowed", "sudo-other=allowed", "metadata-token=allowed"])
def test_fails_when_the_vm_lets_the_deploy_user_past_the_agent(check, line):
    name = line.split("=")[0]
    vm = "\n".join(
        entry if entry.split("=")[0] != name else line
        for entry in [
            "sudo=refused",
            "sudo-other=refused",
            "metadata-token=refused",
            "agent=allowed",
        ]
    )
    result, _ = check(FAKE_VM=vm)

    assert result.returncode == 1
    assert f"{name} was not refused" in result.stdout


def test_fails_when_the_deploy_agent_cannot_run(check):
    result, _ = check(
        FAKE_VM="sudo=refused\nsudo-other=refused\nmetadata-token=refused\nagent=refused"
    )

    assert result.returncode == 1
    assert "deploy agent could not run" in result.stdout


def test_a_failed_ssh_session_says_why(check):
    error = "ERROR: gcloud crashed (TypeError): quote_from_bytes() expected bytes"
    result, _ = check(FAKE_SSH_ERROR=error)

    assert result.returncode == 1
    assert (
        f"FAIL  SSH to ledgermesh-staging as the deploy identity (exit 1): {error}" in result.stdout
    )


def test_fails_when_the_credentials_do_not_work_instead_of_reporting_refusals(check):
    result, calls = check(FAKE_NO_LOGIN="1")

    assert result.returncode == 1
    assert "refused" not in result.stdout
    assert not [call for call in calls if "secrets" in call]


@pytest.mark.parametrize(
    ("resource", "permission"),
    [
        ("cloudresourcemanager", "compute.instances.create"),
        ("cloudresourcemanager", "secretmanager.versions.access"),
        ("instances/ledgermesh-staging", "compute.instances.setMetadata"),
        ("serviceAccounts/ledgermesh-staging-vm", "iam.serviceAccounts.getAccessToken"),
    ],
)
def test_fails_when_google_grants_a_permission_that_reaches_a_secret(check, resource, permission):
    result, _ = check(FAKE_GRANTED=json.dumps({resource: [permission]}))

    assert result.returncode == 1
    assert f"granted {permission}" in result.stdout
