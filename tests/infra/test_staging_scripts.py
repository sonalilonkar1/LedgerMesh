"""infra/staging shell scripts, offline (LM-048).

- Every script parses (`bash -n`) and fails closed (`set -euo pipefail`).
- render-env.sh writes a 0600 file, validates values and never prints them.
- stack.sh refuses unsafe inputs, and its log bundle is redacted: a fake
  ``docker`` prints the database passwords into service logs, and the bundle
  must contain none of them.
- stack.sh's port check fails when anything but Caddy publishes a port.
"""

import json
import os
import re
import stat
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest
import yaml

from .conftest import install

ROOT = Path(__file__).resolve().parents[2]
STAGING = ROOT / "infra" / "staging"
SCRIPTS = sorted(STAGING.glob("*.sh"))
PASSWORDS = {
    "COORDINATOR_DB_PASSWORD": "coordinator-test-pw-0123456789",  # gitleaks:allow
    "WALLET_DB_PASSWORD": "wallet-test-pw-0123456789",  # gitleaks:allow
    "CATALOG_DB_PASSWORD": "catalog.test~pw-0123456789",
    "AUDIT_LEDGER_DB_PASSWORD": "audit_ledger-test-pw-0123456789",  # gitleaks:allow
    "IDENTITY_DB_PASSWORD": "identity-test-pw-0123456789",  # gitleaks:allow
}
SHA = "0123456789abcdef0123456789abcdef01234567"
SESSION_SECRET = "web-session-test-secret-0123456789abcdef"
# bcrypt of a throwaway test password (htpasswd -nbB), for the viewer login.
VIEWER_HASH = "$2y$10$TLydLC95C.aNo8U3aXRFGOh/sxd1Ods1.dtIRRvdSv1eTrEutHV4C"  # gitleaks:allow


def write_env(path: Path, **overrides: str) -> Path:
    values = {
        "LEDGERMESH_SITE_ADDRESS": "localhost",
        "LEDGERMESH_TLS": "internal",
        **PASSWORDS,
        "LEDGERMESH_VIEWER_PASSWORD_HASH": VIEWER_HASH,
    }
    values.update(overrides)
    path.write_text("".join(f"{key}={value}\n" for key, value in values.items()))
    path.chmod(0o600)
    return path


def run(script: str, *args: str, env: dict[str, str] | None = None):
    return subprocess.run(
        ["bash", str(STAGING / script), *args],
        env={**os.environ, **(env or {})},
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda path: path.name)
def test_script_parses_and_fails_closed(script):
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0
    text = script.read_text()
    assert text.startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in text
    assert "|| true" not in text
    assert os.access(script, os.X_OK), f"{script.name} is not executable"


# ---- render-env.sh ------------------------------------------------------------------


def test_render_from_file_writes_a_private_file_and_prints_no_values(tmp_path):
    source = write_env(tmp_path / "source.env")
    out = tmp_path / "etc" / "staging.env"

    result = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))

    assert result.returncode == 0, result.stderr
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    rendered = rendered_values(out)
    secret = rendered.pop("WEB_SESSION_SECRET")
    operator_token = rendered.pop("LEDGERMESH_OPERATOR_TOKEN")
    lab_code = rendered.pop("LAB_ACCESS_CODE")
    assert rendered == {
        "LEDGERMESH_SITE_ADDRESS": "localhost",
        "LEDGERMESH_TLS": "internal",
        **PASSWORDS,
        # Single-quoted: Docker Compose would otherwise expand the `$` in it.
        "LEDGERMESH_VIEWER_PASSWORD_HASH": f"'{VIEWER_HASH}'",
    }
    for value in (*PASSWORDS.values(), secret, operator_token, lab_code):
        assert value not in result.stdout + result.stderr


def rendered_values(out: Path) -> dict[str, str]:
    return dict(
        line.split("=", 1) for line in out.read_text().splitlines() if not line.startswith("#")
    )


def test_render_generates_the_guest_session_secret_once_and_keeps_it(tmp_path):
    # LM-051: generated on the machine, then kept so guest sessions survive a redeploy.
    source = write_env(tmp_path / "source.env")
    out = tmp_path / "staging.env"

    first = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))
    secret = rendered_values(out)["WEB_SESSION_SECRET"]
    second = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert re.fullmatch(r"[0-9a-f]{64}", secret)
    assert rendered_values(out)["WEB_SESSION_SECRET"] == secret
    other = tmp_path / "other.env"
    run("render-env.sh", "--source", f"file:{source}", "--out", str(other))
    assert rendered_values(other)["WEB_SESSION_SECRET"] != secret


def test_render_generates_the_lab_secrets_once_and_keeps_them(tmp_path):
    # LM-058: the operator token (Coordinator step-down) and the lab access
    # code are generated on the machine and kept across renders, like the
    # guest session secret.
    source = write_env(tmp_path / "source.env")
    out = tmp_path / "staging.env"

    assert run("render-env.sh", "--source", f"file:{source}", "--out", str(out)).returncode == 0
    first = rendered_values(out)
    assert run("render-env.sh", "--source", f"file:{source}", "--out", str(out)).returncode == 0
    second = rendered_values(out)

    assert re.fullmatch(r"[0-9a-f]{64}", first["LEDGERMESH_OPERATOR_TOKEN"])
    assert re.fullmatch(r"[0-9a-f]{16}", first["LAB_ACCESS_CODE"])
    for key in ("LEDGERMESH_OPERATOR_TOKEN", "LAB_ACCESS_CODE"):
        assert second[key] == first[key]
    assert first["LEDGERMESH_OPERATOR_TOKEN"] != first["WEB_SESSION_SECRET"]


def test_render_rejects_a_short_lab_code(tmp_path):
    source = write_env(tmp_path / "source.env", LAB_ACCESS_CODE="short")
    out = tmp_path / "staging.env"

    result = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))

    assert result.returncode != 0
    assert "LAB_ACCESS_CODE must be 12-128 characters" in result.stderr
    assert "short" not in result.stdout + result.stderr
    assert not out.exists()


def test_stack_prints_the_lab_code_only_on_request():
    text = (STAGING / "stack.sh").read_text()
    assert "lab-code)" in text
    assert 'echo "$code"' in text
    # And never in a log bundle.
    assert "LEDGERMESH_OPERATOR_TOKEN LAB_ACCESS_CODE; do" in text


def test_render_uses_a_given_guest_session_secret(tmp_path):
    given = "given-guest-session-secret-0123456789abcdef"
    source = write_env(tmp_path / "source.env", WEB_SESSION_SECRET=given)
    out = tmp_path / "staging.env"

    result = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))

    assert result.returncode == 0, result.stderr
    assert rendered_values(out)["WEB_SESSION_SECRET"] == given


def test_the_local_example_renders(tmp_path):
    out = tmp_path / "staging.env"
    result = run(
        "render-env.sh", "--source", f"file:{STAGING / '.env.local.example'}", "--out", str(out)
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"WALLET_DB_PASSWORD": "short"}, "WALLET_DB_PASSWORD"),
        ({"WALLET_DB_PASSWORD": "has@at/and:colon-0123456789"}, "WALLET_DB_PASSWORD"),
        ({"CATALOG_DB_PASSWORD": PASSWORDS["WALLET_DB_PASSWORD"]}, "must differ"),
        ({"LEDGERMESH_TLS": "not-an-email"}, "LEDGERMESH_TLS"),
        ({"LEDGERMESH_SITE_ADDRESS": "bad host"}, "LEDGERMESH_SITE_ADDRESS"),
        ({"WEB_SESSION_SECRET": "too-short"}, "WEB_SESSION_SECRET"),
        ({"LEDGERMESH_VIEWER_PASSWORD_HASH": ""}, "LEDGERMESH_VIEWER_PASSWORD_HASH"),
        ({"LEDGERMESH_VIEWER_PASSWORD_HASH": "plain-password"}, "bcrypt"),
        ({"LEDGERMESH_VIEWER_PASSWORD_HASH": VIEWER_HASH[:-1]}, "bcrypt"),
        ({"UNEXPECTED": "x"}, "unexpected key"),
    ],
)
def test_render_rejects_bad_values_without_writing(tmp_path, overrides, message):
    source = write_env(tmp_path / "source.env", **overrides)
    out = tmp_path / "staging.env"

    result = run("render-env.sh", "--source", f"file:{source}", "--out", str(out))

    assert result.returncode != 0
    assert message in result.stderr
    assert not out.exists()


def test_render_from_gcp_reads_each_secret_and_the_metadata(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    secrets = {f"ledgermesh-staging-{k.lower().replace('_', '-')}": v for k, v in PASSWORDS.items()}
    secrets["ledgermesh-staging-viewer-password-hash"] = VIEWER_HASH
    install(
        bin_dir / "gcloud",
        f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
open({str(log)!r}, "a").write(json.dumps(args) + "\\n")
name = next(a.split("=", 1)[1] for a in args if a.startswith("--secret="))
sys.stdout.write(json.loads({json.dumps(json.dumps(secrets))})[name] + "\\n")
""",
    )
    install(
        bin_dir / "curl",
        f"""#!{sys.executable}
import sys
url = sys.argv[-1]
assert "Metadata-Flavor: Google" in sys.argv
print({{"ledgermesh-site-address": "34-105-1-2.sslip.io",
        "ledgermesh-acme-email": "ops@example.com"}}[url.rsplit("/", 1)[1]], end="")
""",
    )
    out = tmp_path / "staging.env"

    result = run(
        "render-env.sh",
        "--out",
        str(out),
        env={"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"},
    )

    assert result.returncode == 0, result.stderr
    text = out.read_text()
    assert "LEDGERMESH_SITE_ADDRESS=34-105-1-2.sslip.io\n" in text
    assert "LEDGERMESH_TLS=ops@example.com\n" in text
    for key, value in PASSWORDS.items():
        assert f"{key}={value}\n" in text  # trailing newline from gcloud stripped
    assert re.search(r"^WEB_SESSION_SECRET=[0-9a-f]{64}$", text, re.MULTILINE)
    assert f"LEDGERMESH_VIEWER_PASSWORD_HASH='{VIEWER_HASH}'\n" in text
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    # The optional alert SMTP secret is also tried; it is absent here.
    read = [a for call in calls for a in call if a.startswith("--secret=")]
    assert sorted(a for a in read if "alert" not in a) == sorted(
        f"--secret={name}" for name in secrets
    )
    assert "ALERT_" not in text


# ---- stack.sh --------------------------------------------------------------------------

# Fake docker. `docker compose ... logs` leaks every password into the output;
# `docker inspect` answers port bindings from FAKE_BINDINGS (container -> list)
# and networks from FAKE_NETWORKS (container -> list); FAKE_EXTERNAL lists the
# networks that are not internal; `compose exec <service>` exits with
# FAKE_EXEC[service] (default 0) and prints FAKE_EXEC_OUT[service].
FAKE_DOCKER = f"""#!{sys.executable}
import json, os, sys

args = sys.argv[1:]
passwords = json.loads(os.environ["FAKE_PASSWORDS"])
containers = json.loads(os.environ.get("FAKE_BINDINGS", "{{}}"))
networks = json.loads(os.environ.get("FAKE_NETWORKS", "{{}}"))
if args[0] == "compose":
    rest = args[args.index("--env-file") + 2:]
    if rest[0] == "exec":
        service = rest[2]
        print(json.loads(os.environ.get("FAKE_EXEC_OUT", "{{}}")).get(service, ""))
        sys.exit(json.loads(os.environ.get("FAKE_EXEC", "{{}}")).get(service, 0))
    if rest[:2] == ["config", "--services"]:
        print("kafka\\nwallet\\ncaddy")
    elif rest[0] == "logs":
        print("2026-11-27T00:00:00Z connecting with " + " ".join(passwords.values()))
    elif rest[0] == "ps":
        print("NAME STATUS")
    sys.exit(0)
if args[0] == "ps":
    for name in containers or networks:
        print(name)
    sys.exit(0)
if args[:2] == ["network", "inspect"]:
    external = os.environ.get("FAKE_EXTERNAL", "lmtest_edge").split()
    print("false" if args[-1] in external else "true")
    sys.exit(0)
if args[0] == "inspect":
    template, name = args[2], args[3]
    if "com.docker.compose.service" in template:
        print(name.split("-")[1])
    elif "NetworkSettings.Networks" in template:
        print(" ".join(networks[name]) + " ")
    elif "PortBindings" in template:
        print(" ".join(containers[name]))
    elif "NetworkMode" in template:
        print("lm-backend")
    else:
        print(name + " status=running")
    sys.exit(0)
sys.exit(97)
"""


@pytest.fixture
def stack(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    install(bin_dir / "docker", FAKE_DOCKER)
    # As render-env.sh writes it: the viewer hash single-quoted.
    env_file = write_env(
        tmp_path / "staging.env",
        WEB_SESSION_SECRET=SESSION_SECRET,
        LEDGERMESH_VIEWER_PASSWORD_HASH=f"'{VIEWER_HASH}'",
    )
    data_dir = tmp_path / "data"

    def call(
        *args: str,
        bindings: dict[str, list[str]] | None = None,
        env_path: Path = env_file,
        **fake: str,
    ):
        return run(
            "stack.sh",
            "--env-file",
            str(env_path),
            "--data-dir",
            str(data_dir),
            "--project-name",
            "lmtest",
            "--sha",
            SHA,
            *args,
            env={
                "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
                "FAKE_PASSWORDS": json.dumps(
                    {
                        **PASSWORDS,
                        "WEB_SESSION_SECRET": SESSION_SECRET,
                        "LEDGERMESH_VIEWER_PASSWORD_HASH": VIEWER_HASH,
                    }
                ),
                "FAKE_BINDINGS": json.dumps(bindings or {}),
                **fake,
            },
        )

    return call


def test_collect_logs_redacts_every_password(stack, tmp_path):
    out = tmp_path / "logs.tgz"
    result = stack("collect-logs", str(out))

    assert result.returncode == 0, result.stderr
    with tarfile.open(out) as bundle:
        members = [m for m in bundle.getmembers() if m.isfile()]
        contents = "".join(bundle.extractfile(m).read().decode(errors="replace") for m in members)
    assert {Path(m.name).name for m in members} >= {
        "kafka.log",
        "wallet.log",
        "caddy.log",
        "ps.txt",
    }
    assert "[REDACTED]" in contents
    for value in (*PASSWORDS.values(), SESSION_SECRET, VIEWER_HASH):
        assert value not in contents


def test_port_check_passes_when_only_caddy_publishes_80_and_443(stack):
    result = stack(
        "verify",
        "ports",
        bindings={"lmtest-caddy-1": ["80/tcp", "443/tcp"], "lmtest-kafka-1": []},
    )
    assert result.returncode == 0, result.stderr
    assert "only caddy publishes" in result.stdout


@pytest.mark.parametrize(
    "bindings",
    [
        {"lmtest-caddy-1": ["80/tcp", "443/tcp"], "lmtest-wallet-1": ["8001/tcp"]},
        {"lmtest-caddy-1": ["80/tcp", "443/tcp", "2019/tcp"]},
        {"lmtest-caddy-1": ["80/tcp", "443/udp"]},
        {},
    ],
)
def test_port_check_fails_on_any_other_published_port(stack, bindings):
    result = stack("verify", "ports", bindings=bindings)
    assert result.returncode != 0


NETWORKS = {
    "lmtest-caddy-1": ["lmtest_edge", "lmtest_proxy"],
    "lmtest-wallet-1": ["lmtest_backend", "lmtest_proxy"],
    "lmtest-kafka-1": ["lmtest_backend"],
}


def test_egress_check_passes_when_only_caddy_has_egress_and_metadata_is_blocked(stack):
    result = stack(
        "verify",
        "egress",
        FAKE_NETWORKS=json.dumps(NETWORKS),
        FAKE_EXEC=json.dumps({"caddy": 1}),
        FAKE_EXEC_OUT=json.dumps({"caddy": "wget: can't connect to remote host"}),
    )
    assert result.returncode == 0, result.stderr
    assert "only caddy and alertmanager (SMTP) are on a network with internet egress" in (
        result.stdout
    )
    assert "no container reaches the GCE metadata server" in result.stdout


def test_egress_check_fails_when_an_api_is_on_a_network_with_egress(stack):
    networks = {**NETWORKS, "lmtest-wallet-1": ["lmtest_backend", "lmtest_edge"]}
    result = stack("verify", "egress", FAKE_NETWORKS=json.dumps(networks))
    assert result.returncode != 0
    assert "lmtest-wallet-1 is on network lmtest_edge" in result.stderr


@pytest.mark.parametrize(
    ("exec_status", "exec_out", "message"),
    [
        ({"wallet": 1}, {}, "wallet: metadata check failed"),
        ({"caddy": 8}, {"caddy": "  HTTP/1.1 403 Forbidden"}, "caddy can reach"),
    ],
    ids=["api", "caddy"],
)
def test_egress_check_fails_when_a_container_reaches_the_metadata_server(
    stack, exec_status, exec_out, message
):
    result = stack(
        "verify",
        "egress",
        FAKE_NETWORKS=json.dumps(NETWORKS),
        FAKE_EXEC=json.dumps(exec_status),
        FAKE_EXEC_OUT=json.dumps(exec_out),
    )
    assert result.returncode != 0
    assert message in result.stderr


def test_stack_refuses_a_readable_env_file(stack, tmp_path):
    env_file = write_env(tmp_path / "loose.env")
    env_file.chmod(0o644)
    result = stack("ps", env_path=env_file)
    assert result.returncode != 0
    assert "must be 0600" in result.stderr


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--data-dir", "relative/data", "ps"], "absolute"),
        (["--sha", "abc123", "ps"], "40-character"),
        (["--project-name", "Bad Name", "ps"], "project-name"),
        (["verify", "everything"], "verify needs one of"),
    ],
)
def test_stack_rejects_unsafe_arguments(stack, args, message):
    result = stack(*args)
    assert result.returncode != 0
    assert message in result.stderr


def test_stack_waits_on_every_health_checked_service_and_starts_the_workers():
    # `compose up --wait` rejects containers whose health check is disabled,
    # so stack.sh waits on the data tier, APIs and Caddy, then starts the workers.
    text = (STAGING / "stack.sh").read_text()

    def array(name: str) -> set[str]:
        match = re.search(rf"^{name}=\(([^)]*)\)", text, re.MULTILINE)
        assert match, name
        return set(match.group(1).split())

    services = yaml.safe_load((STAGING / "compose.yaml").read_text())["services"]
    unchecked = {n for n, s in services.items() if s.get("healthcheck") == {"disable": True}}
    assert array("WORKERS") | array("EXPORTERS") == unchecked
    waited = (
        array("DATA_TIER")
        | array("TRACING_TIER")
        | array("GATEWAY_TIER")
        | array("MONITORING_TIER")
        | array("DASHBOARD_TIER")
    )
    assert waited == set(services) - unchecked


# ---- vm-startup.sh: the data disk -----------------------------------------------------


def disk_section() -> str:
    """vm-startup.sh's probe-and-format step, up to reading the disk's UUID."""
    text = (STAGING / "vm-startup.sh").read_text()
    start = text.index('if [[ ! -e "$DATA_DEVICE" ]]')
    end = text.index('uuid="$(blkid -s UUID')
    return text[start:end]


@pytest.mark.parametrize(
    ("blkid_status", "formats", "ok"),
    [(0, False, True), (2, True, True), (4, False, False), (8, False, False)],
    ids=["has-filesystem", "empty-disk", "probe-error", "ambivalent"],
)
def test_startup_formats_the_data_disk_only_when_blkid_finds_nothing(
    tmp_path, blkid_status, formats, ok
):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    install(
        bin_dir / "blkid",
        f'#!/usr/bin/env bash\necho "probe message" >&2\nexit {blkid_status}\n',
    )
    marker = tmp_path / "formatted"
    install(bin_dir / "mkfs.ext4", f'#!/usr/bin/env bash\ntouch "{marker}"\n')
    device = tmp_path / "disk"
    device.write_text("")
    script = (
        "set -euo pipefail\n"
        'log() { echo "ledgermesh-startup: $*"; }\n'
        f'DATA_DEVICE="{device}"\n' + disk_section() + "echo reached-mount\n"
    )
    result = subprocess.run(
        ["bash", "-c", script],
        env={**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"},
        capture_output=True,
        text=True,
        check=False,
    )

    assert marker.exists() is formats
    assert (result.returncode == 0) is ok, result.stdout + result.stderr
    assert ("reached-mount" in result.stdout) is ok
    if not ok:
        assert f"exited {blkid_status} (probe message)" in result.stdout


# ---- vm-startup.sh: deploy identity limits -------------------------------------------


def test_startup_blocks_the_metadata_server_for_every_non_root_process():
    text = (STAGING / "vm-startup.sh").read_text()
    rule = "OUTPUT -d 169.254.169.254/32 -p tcp -m owner ! --uid-owner 0 -j REJECT"
    assert f"HOST_METADATA_RULE=({rule})" in text
    assert 'iptables -C "${HOST_METADATA_RULE[@]}" || {' in text


def test_startup_sudoers_rule_allows_only_the_deploy_agent():
    text = (STAGING / "vm-startup.sh").read_text()
    rule = text[text.index("<<SUDOERS\n") + len("<<SUDOERS\n") : text.index("\nSUDOERS\n")]
    lines = [line for line in rule.splitlines() if line and not line.startswith("#")]
    assert lines == [
        "Defaults!$AGENT env_reset, !setenv",
        "$deployer ALL=(root) NOPASSWD: $AGENT",
    ]
    assert 'AGENT="/usr/local/sbin/ledgermesh-deploy"' in text
    # Only a service-account OS Login name is accepted, the file is checked
    # with visudo first, and it is removed when no deploy user is configured.
    assert '"$deployer" =~ ^sa_[0-9]{10,30}$' in text
    assert 'visudo -cqf "$sudoers_tmp"' in text
    assert 'install -o root -g root -m 0440 "$sudoers_tmp" "$SUDOERS"' in text
    assert text.count('rm -f "$SUDOERS"') == 2


# ---- alert delivery settings (LM-053) ------------------------------------------------

ALERT_FILE = """\
LEDGERMESH_SITE_ADDRESS=localhost
LEDGERMESH_TLS=internal
COORDINATOR_DB_PASSWORD=aaaaaaaaaaaaaaaa-coordinator
WALLET_DB_PASSWORD=bbbbbbbbbbbbbbbb-wallet
CATALOG_DB_PASSWORD=cccccccccccccccc-catalog
AUDIT_LEDGER_DB_PASSWORD=dddddddddddddddd-audit
IDENTITY_DB_PASSWORD=eeeeeeeeeeeeeeee-identity
"""
ALERT_FILE += f"LEDGERMESH_VIEWER_PASSWORD_HASH={VIEWER_HASH}\n"
ALERT_SETTINGS = {
    "ALERT_SMTP_SMARTHOST": "smtp.example.com:587",
    "ALERT_SMTP_USERNAME": "apikey",
    "ALERT_SMTP_PASSWORD": "relay-secret-value",
    "ALERT_EMAIL_FROM": "alerts@example.com",
    "ALERT_EMAIL_CRITICAL": "oncall@example.com",
    "ALERT_EMAIL_WARNING": "team@example.com",
}


def render_with(tmp_path, extra: dict[str, str]):
    source = tmp_path / "source.env"
    source.write_text(ALERT_FILE + "".join(f"{k}={v}\n" for k, v in extra.items()))
    out = tmp_path / "staging.env"
    return run("render-env.sh", "--source", f"file:{source}", "--out", str(out)), out


def test_render_env_carries_alert_settings_only_when_all_are_present(tmp_path):
    result, out = render_with(tmp_path, ALERT_SETTINGS)
    assert result.returncode == 0, result.stderr
    text = out.read_text()
    for key, value in ALERT_SETTINGS.items():
        assert f"{key}={value}\n" in text
    assert "relay-secret-value" not in result.stdout + result.stderr  # values never printed
    assert (out.stat().st_mode & 0o777) == 0o600


def test_render_env_without_alert_settings_writes_none(tmp_path):
    result, out = render_with(tmp_path, {})
    assert result.returncode == 0, result.stderr
    assert "ALERT_" not in out.read_text()


def test_render_env_rejects_a_half_configured_relay(tmp_path):
    partial = {k: v for k, v in ALERT_SETTINGS.items() if k != "ALERT_SMTP_PASSWORD"}
    result, _ = render_with(tmp_path, partial)
    assert result.returncode != 0
    assert "partly configured" in result.stderr


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("ALERT_SMTP_SMARTHOST", "smtp.example.com"),
        ("ALERT_EMAIL_CRITICAL", "not-an-address"),
        ("ALERT_SMTP_USERNAME", "bad|user"),
    ],
)
def test_render_env_rejects_malformed_alert_settings(tmp_path, key, value):
    result, _ = render_with(tmp_path, {**ALERT_SETTINGS, key: value})
    assert result.returncode != 0
    assert key in result.stderr
