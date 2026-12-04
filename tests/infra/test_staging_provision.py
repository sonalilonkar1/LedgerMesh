"""infra/staging/provision.sh and bootstrap-wif.sh, offline (LM-048).

A fake ``gcloud`` (and ``openssl``) is first on PATH. Dry runs must never call
it; the idempotency test lets it report every resource as present and checks
that nothing is created again.
"""

import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from .conftest import install

ROOT = Path(__file__).resolve().parents[2]
STAGING = ROOT / "infra" / "staging"
IAP_RANGE = "35.235.240.0/20"
UP_ARGS = [
    "--billing-account",
    "000000-000000-000000",
    "--acme-email",
    "ops@example.com",
    "--admin-member",
    "user:admin@example.com",
]

# Logs every call.
#   FAKE_PRESENT=1       every lookup finds an existing resource
#   FAKE_PRESENT=absent  every describe answers NOT_FOUND; lists are empty
#   otherwise            any call fails (dry runs must not call gcloud)
#   FAKE_FAIL=<words>    a call containing <words> fails with PERMISSION_DENIED
#   FAKE_POLICY          get-iam-policy output (role<TAB>member<TAB>condition title)
FAKE_GCLOUD = f"""#!{sys.executable}
import json, os, sys

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(args) + "\\n")
joined = " ".join(args)
if os.environ.get("FAKE_FAIL") and os.environ["FAKE_FAIL"] in joined:
    sys.stderr.write("ERROR: (gcloud) PERMISSION_DENIED: Permission denied.\\n")
    sys.exit(1)
if "get-iam-policy" in args:
    print(os.environ.get("FAKE_POLICY", ""))
    sys.exit(0)
if os.environ.get("FAKE_PRESENT") == "absent":
    if "describe" in args:
        sys.stderr.write("ERROR: (gcloud) NOT_FOUND: Requested entity was not found.\\n")
        sys.exit(1)
    sys.exit(0)
if os.environ.get("FAKE_PRESENT") != "1":
    sys.exit(99)
if "addresses describe" in joined and "value(address)" in joined:
    print("34.105.1.2")
elif "disks describe" in joined and "value(resourcePolicies)" in joined:
    print("https://www.googleapis.com/compute/v1/projects/p/regions/us-west1/resourcePolicies/ledgermesh-data-daily")
elif "secrets versions list" in joined:
    print("1")
elif "value(projectNumber)" in joined:
    print("123456789012")
elif "value(uniqueId)" in joined:
    print("112233445566778899001")
elif "billing budgets list" in joined:
    print("billingAccounts/000000-000000-000000/budgets/abc")
"""


@pytest.fixture
def gcloud(tmp_path: Path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    install(bin_dir / "gcloud", FAKE_GCLOUD)
    install(bin_dir / "openssl", f"#!{sys.executable}\nimport sys\nsys.exit(98)\n")
    log = tmp_path / "gcloud.log"

    def run(script: str, *args: str, present: bool | str = False, **fake: str):
        if log.exists():
            log.unlink()
        env = {
            **os.environ,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_LOG": str(log),
            "FAKE_PRESENT": present if isinstance(present, str) else ("1" if present else "0"),
            **fake,
        }
        env.pop("LEDGERMESH_GCP_PROJECT", None)
        result = subprocess.run(
            ["bash", str(STAGING / script), *args],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return result, calls

    return run


def commands(output: str) -> list[list[str]]:
    """The commands a dry run prints, as argument lists ('+ ' lines, pipelines skipped)."""
    return [
        shlex.split(line[2:])
        for line in output.splitlines()
        if line.startswith("+ ") and "|" not in line
    ]


def find(cmds: list[list[str]], *words: str) -> list[list[str]]:
    return [cmd for cmd in cmds if all(word in cmd for word in words)]


def flag(cmd: list[str], name: str) -> list[str]:
    return [cmd[i + 1] for i, arg in enumerate(cmd) if arg == name]


def test_up_dry_run_runs_nothing_and_prints_every_create(gcloud):
    result, calls = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)

    assert result.returncode == 0, result.stderr
    assert calls == []
    cmds = commands(result.stdout)
    assert all(cmd[0] == "gcloud" for cmd in cmds)
    assert all(flag(cmd, "--project") == ["ledgermesh-staging"] for cmd in cmds)
    for resource in (
        ["compute", "networks", "create"],
        ["compute", "networks", "subnets", "create"],
        ["compute", "addresses", "create"],
        ["iam", "service-accounts", "create"],
        ["compute", "resource-policies", "create", "snapshot-schedule"],
        ["compute", "disks", "create"],
        ["compute", "instances", "create"],
        ["billing", "budgets", "create"],
    ):
        assert find(cmds, *resource), resource
    assert len(find(cmds, "secrets", "create")) == 4
    assert "https://203-0-113-10.sslip.io" in result.stdout


def test_firewall_allows_only_web_publicly_and_ssh_from_iap(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    rules = find(commands(result.stdout), "firewall-rules", "create")

    assert len(rules) == 2
    by_ports = {flag(rule, "--rules")[0]: rule for rule in rules}
    assert set(by_ports) == {"tcp:80,tcp:443", "tcp:22"}
    assert flag(by_ports["tcp:80,tcp:443"], "--source-ranges") == ["0.0.0.0/0"]
    assert flag(by_ports["tcp:22"], "--source-ranges") == [IAP_RANGE]
    for rule in rules:
        assert flag(rule, "--network") == ["ledgermesh-staging"]
        assert flag(rule, "--direction") == ["INGRESS"]
        assert flag(rule, "--action") == ["ALLOW"]


def test_never_uses_the_default_network(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    for cmd in commands(result.stdout):
        assert "default" not in flag(cmd, "--network")
        assert "default" not in flag(cmd, "--subnet")


def test_vm_shape_disk_and_access_settings(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    (vm,) = find(commands(result.stdout), "instances", "create")

    assert flag(vm, "--machine-type") == ["e2-standard-4"]
    assert flag(vm, "--zone") == ["us-west1-b"]
    assert flag(vm, "--image-family") == ["debian-12"]
    assert flag(vm, "--image-project") == ["debian-cloud"]
    assert {"--shielded-secure-boot", "--shielded-vtpm"} <= set(vm)
    assert flag(vm, "--disk") == [
        "name=ledgermesh-data,device-name=ledgermesh-data,mode=rw,auto-delete=no"
    ]
    (metadata,) = flag(vm, "--metadata")
    assert "enable-oslogin=TRUE" in metadata
    assert "block-project-ssh-keys=TRUE" in metadata
    assert "ledgermesh-site-address=203-0-113-10.sslip.io" in metadata
    (from_file,) = flag(vm, "--metadata-from-file")
    files = dict(item.split("=", 1) for item in from_file.split(","))
    assert files["startup-script"].endswith("infra/staging/vm-startup.sh")
    assert files["ledgermesh-deploy-agent"].endswith("infra/staging/deploy-agent.sh")
    assert flag(vm, "--service-account") == [
        "ledgermesh-staging-vm@ledgermesh-staging.iam.gserviceaccount.com"
    ]


def test_admin_ssh_is_limited_to_port_22_through_iap(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    (binding,) = find(commands(result.stdout), "roles/iap.tunnelResourceAccessor")

    assert flag(binding, "--member") == ["user:admin@example.com"]
    assert flag(binding, "--condition")[0].startswith("expression=destination.port == 22,")
    assert find(commands(result.stdout), "roles/compute.osAdminLogin", "user:admin@example.com")


def test_secrets_are_readable_only_by_the_vm_service_account_one_by_one(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    bindings = find(commands(result.stdout), "secrets", "add-iam-policy-binding")

    assert len(bindings) == 4
    for binding in bindings:
        assert flag(binding, "--role") == ["roles/secretmanager.secretAccessor"]
        assert flag(binding, "--member") == [
            "serviceAccount:ledgermesh-staging-vm@ledgermesh-staging.iam.gserviceaccount.com"
        ]
    # No project-wide Secret Manager role.
    assert not find(commands(result.stdout), "projects", "roles/secretmanager.secretAccessor")
    assert result.stdout.count("openssl rand -hex 32 | tr -d") == 4


def test_budget_has_three_alert_thresholds_for_this_project(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    (budget,) = find(commands(result.stdout), "budgets", "create")

    assert flag(budget, "--threshold-rule") == ["percent=0.5", "percent=0.9", "percent=1.0"]
    assert flag(budget, "--filter-projects") == ["projects/ledgermesh-staging"]
    assert flag(budget, "--billing-account") == ["000000-000000-000000"]
    assert flag(budget, "--budget-amount") == ["50USD"]


def test_snapshot_schedule_is_daily_with_seven_day_retention(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS)
    (schedule,) = find(commands(result.stdout), "snapshot-schedule")

    assert "--daily-schedule" in schedule
    assert flag(schedule, "--max-retention-days") == ["7"]


@pytest.mark.parametrize(
    ("drop", "message"),
    [("--billing-account", "--billing-account"), ("--acme-email", "--acme-email")],
)
def test_up_requires_billing_account_and_acme_email(gcloud, drop, message):
    args = list(UP_ARGS)
    index = args.index(drop)
    del args[index : index + 2]
    result, calls = gcloud("provision.sh", "up", "--dry-run", *args)

    assert result.returncode != 0
    assert message in result.stderr
    assert calls == []


def test_admin_members_must_be_iam_principals(gcloud):
    result, _ = gcloud("provision.sh", "up", "--dry-run", *UP_ARGS, "--admin-member", "bob")
    assert result.returncode != 0
    assert "--admin-member" in result.stderr


def test_parameters_are_overridable(gcloud):
    result, _ = gcloud(
        "provision.sh",
        "up",
        "--dry-run",
        *UP_ARGS,
        "--project",
        "other-proj-1",
        "--zone",
        "us-west1-a",
    )
    assert result.returncode == 0, result.stderr
    cmds = commands(result.stdout)
    assert all(flag(cmd, "--project") == ["other-proj-1"] for cmd in cmds)
    assert flag(find(cmds, "instances", "create")[0], "--zone") == ["us-west1-a"]


def test_rerun_against_existing_resources_creates_nothing(gcloud):
    result, calls = gcloud("provision.sh", "up", *UP_ARGS, present=True)

    assert result.returncode == 0, result.stderr
    verbs = {" ".join(call[3:6]) for call in calls}  # after gcloud --project P --quiet
    assert not [call for call in calls if "create" in call or "create-oidc" in call]
    assert not [call for call in calls if "versions" in call and "add" in call]
    # The VM's startup script and metadata are refreshed instead.
    assert any("add-metadata" in call for call in calls)
    assert verbs


def test_teardown_requires_confirmation(gcloud):
    result, calls = gcloud("provision.sh", "teardown", "--dry-run")
    assert result.returncode != 0
    assert "--confirm ledgermesh-staging" in result.stderr
    assert calls == []


def test_teardown_dry_run_deletes_everything_up_created(gcloud):
    result, calls = gcloud(
        "provision.sh",
        "teardown",
        "--dry-run",
        "--confirm",
        "ledgermesh-staging",
        "--billing-account",
        "000000-000000-000000",
    )
    assert result.returncode == 0, result.stderr
    assert calls == []
    cmds = commands(result.stdout)
    for resource in (
        ["instances", "delete"],
        ["disks", "delete", "ledgermesh-data"],
        ["snapshots", "delete"],
        ["resource-policies", "delete"],
        ["addresses", "delete"],
        ["networks", "delete"],
        ["iam", "service-accounts", "delete"],
        ["budgets", "delete"],
    ):
        assert find(cmds, *resource), resource
    assert len(find(cmds, "firewall-rules", "delete")) == 2
    assert len(find(cmds, "secrets", "delete")) == 4
    assert "bootstrap-wif.sh teardown" in result.stdout


TEARDOWN = [
    "teardown",
    "--confirm",
    "ledgermesh-staging",
    "--billing-account",
    "000000-000000-000000",
]
ADMIN = "user:admin@example.com"
VM_SA = "serviceAccount:ledgermesh-staging-vm@ledgermesh-staging.iam.gserviceaccount.com"


def test_up_never_adds_a_password_when_the_version_list_fails(gcloud):
    result, calls = gcloud(
        "provision.sh", "up", *UP_ARGS, present=True, FAKE_FAIL="secrets versions list"
    )

    assert result.returncode != 0
    assert "could not list the versions" in result.stderr
    assert not [call for call in calls if "versions" in call and "add" in call]


def test_up_never_creates_a_second_budget_when_the_budget_list_fails(gcloud):
    result, calls = gcloud(
        "provision.sh", "up", *UP_ARGS, present=True, FAKE_FAIL="billing budgets list"
    )

    assert result.returncode != 0
    assert not [call for call in calls if "budgets" in call and "create" in call]


@pytest.mark.parametrize(
    "failing",
    ["compute disks describe", "compute snapshots list", "get-iam-policy"],
)
def test_teardown_stops_on_a_lookup_error_instead_of_reporting_success(gcloud, failing):
    result, _ = gcloud(
        "provision.sh",
        *TEARDOWN,
        "--admin-member",
        ADMIN,
        present=True,
        FAKE_FAIL=failing,
        FAKE_POLICY="",
    )

    assert result.returncode != 0
    assert "Teardown finished" not in result.stdout


def test_teardown_of_absent_resources_finishes_without_deleting(gcloud):
    result, calls = gcloud("provision.sh", *TEARDOWN, "--admin-member", ADMIN, present="absent")

    assert result.returncode == 0, result.stderr
    assert "Teardown finished" in result.stdout
    assert not [call for call in calls if "delete" in call or "remove-iam-policy-binding" in call]


def test_teardown_removes_only_the_bindings_that_exist(gcloud):
    policy = "\n".join(
        [
            f"roles/compute.viewer\t{ADMIN}\t",
            f"roles/logging.logWriter\t{VM_SA}\t",
            "roles/iap.tunnelResourceAccessor\tuser:other@example.com\tledgermesh-staging-ssh-only",
        ]
    )
    result, calls = gcloud(
        "provision.sh",
        *TEARDOWN,
        "--admin-member",
        ADMIN,
        "--admin-member",
        ADMIN,
        present=True,
        FAKE_POLICY=policy,
    )

    assert result.returncode == 0, result.stderr
    removed = [
        (flag(call, "--member")[0], flag(call, "--role")[0])
        for call in calls
        if "remove-iam-policy-binding" in call
    ]
    # The admin's IAP binding is already gone; the admin is listed twice.
    assert sorted(set(removed)) == [
        (VM_SA, "roles/logging.logWriter"),
        (ADMIN, "roles/compute.viewer"),
    ]
    assert "Teardown finished" in result.stdout


@pytest.mark.parametrize("command", ["stop", "start", "status"])
def test_lifecycle_commands_dry_run(gcloud, command):
    result, calls = gcloud("provision.sh", command, "--dry-run")
    assert result.returncode == 0, result.stderr
    assert calls == []


# ---- bootstrap-wif.sh ---------------------------------------------------------------


def test_wif_condition_restricts_to_this_repository_main_and_staging(gcloud):
    result, calls = gcloud("bootstrap-wif.sh", "--dry-run")

    assert result.returncode == 0, result.stderr
    assert calls == []
    (provider,) = find(commands(result.stdout), "create-oidc")
    assert flag(provider, "--attribute-condition") == [
        "assertion.repository=='sonalilonkar1/LedgerMesh'"
        " && assertion.repository_id=='1370369282'"
        " && assertion.ref=='refs/heads/main'"
        " && assertion.environment=='staging'"
    ]
    assert flag(provider, "--issuer-uri") == ["https://token.actions.githubusercontent.com"]
    assert "attribute.ref=assertion.ref" in flag(provider, "--attribute-mapping")[0]
    assert "attribute.environment=assertion.environment" in flag(provider, "--attribute-mapping")[0]


DEPLOYER = "serviceAccount:ledgermesh-deployer@ledgermesh-staging.iam.gserviceaccount.com"
# Roles that would let the deploy identity read a database password: directly,
# as root on the VM (which can use the VM's service account), by minting tokens
# for the VM's service account, or by attaching that service account (actAs,
# which OS Login needs) to a VM or metadata the deployer controls.
SECRET_PATHS = {
    "roles/owner",
    "roles/editor",
    "roles/compute.admin",
    "roles/compute.instanceAdmin",
    "roles/compute.instanceAdmin.v1",
    "roles/run.admin",
    "roles/run.developer",
    "roles/cloudfunctions.developer",
    "roles/cloudbuild.builds.editor",
    "roles/compute.osAdminLogin",
    "roles/iam.serviceAccountTokenCreator",
    "roles/iam.workloadIdentityUser",
    "roles/secretmanager.admin",
    "roles/secretmanager.secretAccessor",
}


def deployer_grants(cmds: list[list[str]]) -> list[tuple[str, str]]:
    """(resource kind, role) of every grant to the deploy service account."""

    def kind(cmd: list[str]) -> str:
        if "instances" in cmd:
            return "instance"
        return "service-account" if "service-accounts" in cmd else "project"

    return sorted(
        (kind(cmd), flag(cmd, "--role")[0])
        for cmd in cmds
        if "add-iam-policy-binding" in cmd and DEPLOYER in cmd
    )


def test_deployer_gets_least_privilege(gcloud):
    result, _ = gcloud("bootstrap-wif.sh", "--dry-run")
    cmds = commands(result.stdout)

    assert deployer_grants(cmds) == [
        ("instance", "roles/compute.osLogin"),
        ("project", "roles/compute.viewer"),
        ("project", "roles/iap.tunnelResourceAccessor"),
        ("service-account", "roles/iam.serviceAccountUser"),
    ]
    # actAs (OS Login requires it) is granted on the VM's service account only.
    (act_as,) = find(cmds, "roles/iam.serviceAccountUser")
    assert "ledgermesh-staging-vm@ledgermesh-staging.iam.gserviceaccount.com" in act_as
    (impersonation,) = find(cmds, "roles/iam.workloadIdentityUser")
    assert flag(impersonation, "--member")[0].endswith(
        "/workloadIdentityPools/github/attribute.repository/sonalilonkar1/LedgerMesh"
    )
    (tunnel,) = find(cmds, "roles/iap.tunnelResourceAccessor")
    assert flag(tunnel, "--condition")[0].startswith("expression=destination.port == 22,")


def test_deploy_identity_cannot_reach_secrets_or_the_vm_service_account(gcloud):
    """No grant to the deployer opens any path to a secret value or a VM SA token."""
    for dry_run in (True, False):
        result, calls = gcloud(
            "bootstrap-wif.sh", *(["--dry-run"] if dry_run else []), present=True
        )
        assert result.returncode == 0, result.stderr
        cmds = commands(result.stdout) if dry_run else calls
        granted = {role for _, role in deployer_grants(cmds)}
        assert not granted & SECRET_PATHS, granted & SECRET_PATHS
        assert not [cmd for cmd in cmds if "secrets" in cmd and DEPLOYER in cmd]
        # On the VM's service account the deployer gets actAs only.
        assert {
            flag(cmd, "--role")[0]
            for cmd in cmds
            if "service-accounts" in cmd
            and "add-iam-policy-binding" in cmd
            and DEPLOYER in cmd
            and "ledgermesh-staging-vm@ledgermesh-staging.iam.gserviceaccount.com" in cmd
        } == {"roles/iam.serviceAccountUser"}


def test_wif_removes_the_root_grant_from_earlier_runs(gcloud):
    result, calls = gcloud(
        "bootstrap-wif.sh",
        present=True,
        FAKE_POLICY=(
            f"roles/compute.osAdminLogin\t{DEPLOYER}\t\nroles/iam.serviceAccountUser\t{DEPLOYER}\t"
        ),
    )

    assert result.returncode == 0, result.stderr
    removed = sorted(
        ("instances" in call, flag(call, "--role")[0])
        for call in calls
        if "remove-iam-policy-binding" in call
    )
    assert removed == [(True, "roles/compute.osAdminLogin")]


def test_wif_names_the_deploy_os_login_user_for_the_vm(gcloud):
    result, calls = gcloud("bootstrap-wif.sh", present=True)

    assert result.returncode == 0, result.stderr
    (metadata,) = [call for call in calls if "add-metadata" in call]
    assert flag(metadata, "--metadata") == ["ledgermesh-deployer-user=sa_112233445566778899001"]
    assert not [call for call in calls if "remove-iam-policy-binding" in call]


def test_wif_prints_the_github_environment_variables(gcloud):
    result, _ = gcloud("bootstrap-wif.sh", "--dry-run")
    for name in (
        "GCP_PROJECT_ID=",
        "GCP_ZONE=",
        "STAGING_VM_NAME=",
        "GCP_WORKLOAD_IDENTITY_PROVIDER=projects/",
        "GCP_DEPLOY_SERVICE_ACCOUNT=ledgermesh-deployer@",
    ):
        assert name in result.stdout


def test_wif_teardown_requires_confirmation(gcloud):
    result, _ = gcloud("bootstrap-wif.sh", "teardown", "--dry-run")
    assert result.returncode != 0
    result, calls = gcloud(
        "bootstrap-wif.sh", "teardown", "--dry-run", "--confirm", "ledgermesh-staging"
    )
    assert result.returncode == 0, result.stderr
    assert calls == []
    assert find(commands(result.stdout), "workload-identity-pools", "delete")


def test_wif_teardown_skips_bindings_that_are_already_gone(gcloud):
    deployer = DEPLOYER
    result, calls = gcloud(
        "bootstrap-wif.sh",
        "teardown",
        "--confirm",
        "ledgermesh-staging",
        present=True,
        FAKE_POLICY=f"roles/compute.viewer\t{deployer}\t",
    )

    assert result.returncode == 0, result.stderr
    removed = [flag(call, "--role")[0] for call in calls if "remove-iam-policy-binding" in call]
    assert removed == ["roles/compute.viewer"]


def test_wif_teardown_stops_on_a_lookup_error(gcloud):
    result, calls = gcloud(
        "bootstrap-wif.sh",
        "teardown",
        "--confirm",
        "ledgermesh-staging",
        present=True,
        FAKE_FAIL="service-accounts describe",
    )

    assert result.returncode != 0
    assert not [call for call in calls if "delete" in call]
