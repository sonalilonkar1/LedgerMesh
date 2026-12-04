"""infra/staging/deploy-agent.sh, offline (LM-048).

The agent is the only program the deploy identity may run as root. GitHub is
replaced by ``file://`` URLs (allowed only when the agent is not root): a
compare answer per commit and a source archive whose infra/staging/deploy.sh
records how it was called.
"""

import io
import json
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
AGENT = ROOT / "infra" / "staging" / "deploy-agent.sh"
REPO = "sonalilonkar1/LedgerMesh"
ON_MAIN = "a" * 40
OFF_MAIN = "b" * 40
DIGESTS = ",".join(
    f"{name}=sha256:{'c' * 64}" for name in ("coordinator", "wallet", "catalog", "audit-ledger")
)

# Records its arguments, its directory and the bundle revision, then exits
# with FAKE_DEPLOY_EXIT. `logs <out>` writes a small archive to <out>.
FAKE_DEPLOY = """#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
revision="$(cat "$here/.bundle-revision" 2>/dev/null || echo none)"
printf '%s\\n' "$(printf '%s ' "$@")|$here|$revision" >>"$FAKE_DEPLOY_LOG"
for ((i = 1; i <= $#; i++)); do
  if [[ "${!i}" == logs ]]; then
    j=$((i + 1))
    printf 'log-bundle' >"${!j}"
  fi
done
exit "${FAKE_DEPLOY_EXIT:-0}"
"""


def source_archive(sha: str, *, with_deploy: bool = True, extra_files: int = 0) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        files = {"README.md": "x", "infra/staging/compose.yaml": "services: {}\n"}
        files.update({f"services/file{i:05}.py": "x = 1\n" for i in range(extra_files)})
        if with_deploy:
            files["infra/staging/deploy.sh"] = FAKE_DEPLOY
        for name, text in files.items():
            data = text.encode()
            info = tarfile.TarInfo(f"LedgerMesh-{sha}/{name}")
            info.size = len(data)
            info.mode = 0o755
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


@pytest.fixture
def agent(tmp_path: Path):
    api = tmp_path / "api" / "repos" / REPO / "compare"
    api.mkdir(parents=True)
    for sha, status in ((ON_MAIN, "ahead"), (OFF_MAIN, "diverged")):
        (api / f"{sha}...main").write_text(json.dumps({"status": status}))
    codeload = tmp_path / "codeload" / REPO / "tar.gz"
    codeload.mkdir(parents=True)
    for sha in (ON_MAIN, OFF_MAIN):
        (codeload / sha).write_bytes(source_archive(sha))
    current = tmp_path / "current"
    current.mkdir()
    (current / "deploy.sh").write_text(FAKE_DEPLOY)
    log = tmp_path / "deploy.log"

    def run(*args: str, **env: str):
        if log.exists():
            log.unlink()
        result = subprocess.run(
            ["bash", str(AGENT), *args],
            env={
                **os.environ,
                "LEDGERMESH_AGENT_GITHUB_API": f"file://{tmp_path / 'api'}",
                "LEDGERMESH_AGENT_CODELOAD": f"file://{tmp_path / 'codeload'}",
                "LEDGERMESH_AGENT_WORK_ROOT": str(tmp_path / "work"),
                "LEDGERMESH_AGENT_CURRENT_LINK": str(current),
                "FAKE_DEPLOY_LOG": str(log),
                **env,
            },
            capture_output=True,
            check=False,
        )
        calls = []
        if log.exists():
            calls = [line.split("|") for line in log.read_text().splitlines()]
        return result, calls

    run.tmp = tmp_path
    run.current = current
    return run


def test_deploy_runs_deploy_sh_of_the_commit_downloaded_from_github(agent):
    result, calls = agent(
        "deploy",
        ON_MAIN,
        "--actor",
        "octocat",
        "--run-url",
        "https://github.com/sonalilonkar1/LedgerMesh/actions/runs/1",
        "--digests",
        DIGESTS,
        "--no-promote",
    )

    assert result.returncode == 0, result.stderr
    ((args, bundle, revision),) = calls
    assert args.split() == [
        "deploy",
        ON_MAIN,
        "--actor",
        "octocat",
        "--run-url",
        "https://github.com/sonalilonkar1/LedgerMesh/actions/runs/1",
        "--digests",
        DIGESTS,
        "--no-promote",
    ]
    assert bundle.startswith(str(agent.tmp / "work"))
    assert revision == ON_MAIN
    # The downloaded source is removed afterwards.
    assert list((agent.tmp / "work").iterdir()) == []


def test_deploy_handles_a_full_size_repository_archive(agent):
    # A real archive lists thousands of entries; reading only its first line
    # must not break the pipe (SIGPIPE under pipefail, exit 141).
    (agent.tmp / "codeload" / REPO / "tar.gz" / ON_MAIN).write_bytes(
        source_archive(ON_MAIN, extra_files=20_000)
    )
    result, calls = agent("deploy", ON_MAIN)

    assert result.returncode == 0, result.stderr
    assert len(calls) == 1


def test_deploy_refuses_a_commit_that_is_not_on_main(agent):
    result, calls = agent("deploy", OFF_MAIN)

    assert result.returncode == 2
    assert b"is not on main" in result.stderr
    assert calls == []


def test_deploy_refuses_when_github_cannot_answer(agent):
    unknown = "d" * 40
    result, calls = agent("deploy", unknown)

    assert result.returncode == 2
    assert b"could not ask GitHub" in result.stderr
    assert calls == []


def test_deploy_refuses_an_archive_without_deploy_sh(agent):
    (agent.tmp / "codeload" / REPO / "tar.gz" / ON_MAIN).write_bytes(
        source_archive(ON_MAIN, with_deploy=False)
    )
    result, calls = agent("deploy", ON_MAIN)

    assert result.returncode == 2
    assert b"no infra/staging/deploy.sh" in result.stderr
    assert calls == []


def test_deploy_passes_on_the_deploy_exit_status(agent):
    result, calls = agent("deploy", ON_MAIN, FAKE_DEPLOY_EXIT="20")

    assert result.returncode == 20
    assert len(calls) == 1


@pytest.mark.parametrize(
    "args",
    [
        ["deploy", "HEAD"],
        ["deploy", "a" * 39],
        ["deploy", ON_MAIN, "--env-file", "/tmp/x"],
        ["deploy", ON_MAIN, "--image-source", "local"],
        ["deploy", ON_MAIN, "--secrets-source", "file:/tmp/x"],
        ["deploy", ON_MAIN, "--data-dir", "/"],
        ["deploy", ON_MAIN, "--actor", "x; rm -rf /"],
        ["deploy", ON_MAIN, "--run-url", "https://evil.example/run"],
        ["deploy", ON_MAIN, "--digests", "coordinator=latest"],
        ["deploy", ON_MAIN, "--expect", ON_MAIN],
        ["promote", ON_MAIN, ON_MAIN],
        ["promote", "--no-promote"],
        ["rollback", "../../etc"],
        ["rollback", "previous", "--digests", DIGESTS],
        ["status", "--expect", "main"],
        ["logs", "/tmp/out.tgz"],
        ["logs", "--owner", "0:0"],
        ["exec", "bash"],
        ["fixtures"],
        ["fixtures", "short"],
        ["fixtures", "Run-12345"],
        ["fixtures", "gh12a1", "gh12a2"],
        [],
    ],
    ids=lambda args: " ".join(args)[:40] or "no-args",
)
def test_agent_rejects_anything_outside_its_fixed_commands(agent, args):
    result, calls = agent(*args)

    assert result.returncode == 2, result.stderr
    assert calls == []


@pytest.mark.parametrize(
    "args",
    [
        ["promote", ON_MAIN],
        ["rollback", "previous"],
        ["rollback", "last-known-good", "--after-failed", OFF_MAIN],
        ["rollback", ON_MAIN],
        ["resolve", "last-known-good"],
        ["status"],
        ["status", "--expect", ON_MAIN],
        ["fixtures", "gh12a1"],
    ],
    ids=lambda args: " ".join(args)[:40],
)
def test_other_commands_use_the_running_release_bundle(agent, args):
    result, calls = agent(*args)

    assert result.returncode == 0, result.stderr
    ((called, bundle, _),) = calls
    assert called.split() == args
    assert bundle == str(agent.current)


def test_other_commands_need_a_running_release(agent):
    (agent.current / "deploy.sh").unlink()
    result, calls = agent("status")

    assert result.returncode == 2
    assert b"no release is installed" in result.stderr
    assert calls == []


def test_logs_writes_the_archive_to_stdout_and_no_caller_path(agent):
    result, calls = agent("logs", "--sha", ON_MAIN)

    assert result.returncode == 0, result.stderr
    assert result.stdout == b"log-bundle"
    ((called, _, _),) = calls
    out = called.split()[1]
    assert out.startswith(str(agent.tmp / "work"))
    assert called.split()[2:] == ["--sha", ON_MAIN]
    assert list((agent.tmp / "work").iterdir()) == []


def test_test_overrides_are_ignored_when_running_as_root():
    text = AGENT.read_text()
    overrides = text[text.index('if [[ "$(id -u)" != 0 ]]; then') :]
    overrides = overrides[: overrides.index("\nfi\n")]
    # Every LEDGERMESH_AGENT_* variable is read inside the non-root branch only.
    assert text.count("LEDGERMESH_AGENT_") - text[: text.index("set -euo")].count(
        "LEDGERMESH_AGENT_"
    ) == overrides.count("LEDGERMESH_AGENT_")
    assert 'PROTOCOLS="=https"' in text
    assert 'REPOSITORY="sonalilonkar1/LedgerMesh"' in text
