"""Contract tests for remote execution command construction.

A recording runner records every command while returning the same canned
outputs DryRunRunner does (PID, poll "done", exit "0", $HOME), so the whole
sync → run → tar flow runs deterministically with no real SSH and we can assert
on the exact commands issued. It can also fail chosen commands, to pin that a
lost or uncertain remote state never leads to a tar or a removal.
"""

import re
import subprocess
from pathlib import Path, PurePosixPath

import pytest
from click.testing import CliRunner

from simctl import main, remote, runner

HOST = "sukun@ethp2p"
CWD = PurePosixPath("/home/remote-user/eth-slot-sim")
RUNS = f"{CWD}/runs"
# The CLI syncs the repo to $HOME/<repo dir name> on the remote.
CLI_RUNS = f"/home/remote-user/{runner.get_root().name}/runs"
FOREVER = 10**9


class RecordingRunner(remote.DryRunRunner):
    def __init__(self, fail: dict[str, int] | None = None, poll_failures: int = 0) -> None:
        self.run_calls: list[tuple[list[str], Path | None]] = []
        self.ssh_calls: list[str] = []
        self.fail = fail or {}
        self.poll_failures = poll_failures

    def run_cmd(self, cmd, capture_output=False, cwd=None):
        self.run_calls.append((list(cmd), cwd))
        return super().run_cmd(cmd, capture_output, cwd)

    def ssh_cmd(self, host, cmd, capture_output=False):
        self.ssh_calls.append(cmd)
        if "kill -0" in cmd and self.poll_failures:
            self.poll_failures -= 1
            return subprocess.CompletedProcess(["ssh", host, cmd], 255, b"", b"")
        for needle, rc in self.fail.items():
            if needle in cmd:
                return subprocess.CompletedProcess(["ssh", host, cmd], rc, b"", b"")
        return super().ssh_cmd(host, cmd, capture_output)


def _runner(**kw) -> tuple[remote.Runner, RecordingRunner]:
    r = remote.Runner(dry_run=True)
    rec = RecordingRunner(**kw)
    r._runner = rec
    return r, rec


def _destructive(calls: list[str]) -> list[str]:
    return [c for c in calls if "tar -czf" in c or "rm -rf" in c]


def test_sync_to_remote_rsync_command():
    r, rec = _runner()
    res, remote_path = r.sync_to_remote(HOST, Path("/home/sukun/dev/eth-slot-sim"))

    assert res.returncode == 0
    # $HOME resolved via the canned response → $HOME/<basename>.
    assert remote_path == PurePosixPath("/home/remote-user/eth-slot-sim")

    rsync = next(cmd for cmd, _ in rec.run_calls if cmd[0] == "rsync")
    assert "--filter=:- .gitignore" in rsync
    assert "--exclude" in rsync and ".git" in rsync and ".jj" in rsync
    assert rsync[-2] == "eth-slot-sim/"
    assert rsync[-1] == f"{HOST}:/home/remote-user/eth-slot-sim/"


def test_run_remote_simctl_starts_nohup_and_reads_exit():
    r, rec = _runner()
    rc = r.run_remote_simctl(HOST, CWD, ["run", "--config", "configs/smoke.yaml"])

    assert rc == 0  # canned exit-code file is "0"
    start = rec.ssh_calls[0]
    assert "uv sync --quiet" in start
    assert "uv run simctl run --config configs/smoke.yaml" in start
    assert "nohup" in start and "echo $!" in start
    # The flow polls liveness then reads the exit-code file.
    assert any("kill -0" in c for c in rec.ssh_calls)
    assert any(c.startswith("cat ") and ".exit" in c for c in rec.ssh_calls)


def test_run_remote_simctl_retries_failed_polls():
    r, rec = _runner(poll_failures=2)
    rc = r.run_remote_simctl(HOST, CWD, ["run"], poll_interval=0, max_poll_failures=3)

    assert rc == 0
    assert sum("kill -0" in c for c in rec.ssh_calls) == 3


@pytest.mark.parametrize("kw", [
    pytest.param({"poll_failures": FOREVER}, id="lost-contact"),
    pytest.param({"fail": {"bash -lc 'set -euo": 255}}, id="start-failed"),
    pytest.param({"fail": {"cat /home/remote-user/eth-slot-sim/.simctl-remote.log.exit": 1}},
                 id="no-exit-file"),
])
def test_run_remote_simctl_unconfirmed_is_none(kw):
    r, rec = _runner(**kw)
    rc = r.run_remote_simctl(HOST, CWD, ["run"], poll_interval=0, max_poll_failures=3)

    assert rc is None
    assert sum("kill -0" in c for c in rec.ssh_calls) <= 3


def test_tar_and_cleanup_tars_and_removes_only_the_run_dir():
    r, rec = _runner()
    rc = r.tar_and_cleanup(HOST, CWD, "runs", "run-x")

    assert rc == 0
    tars = [c for c in rec.ssh_calls if "tar -czf" in c]
    assert len(tars) == 2
    assert f"tar -czf {RUNS}/run-x.tar.gz -C {RUNS} run-x" in tars[0]
    # The parquet-only view: the same run dir minus the raw logs and the built binary.
    assert f"{RUNS}/run-x-parquet.tar.gz" in tars[1]
    assert "--exclude=shadow.data" in tars[1] and "--exclude=slot-sim-node" in tars[1]
    assert f"-C {RUNS} run-x" in tars[1]
    # rm only after BOTH tarballs, and only the run dir: it must be the last ssh command.
    assert rec.ssh_calls[-1] == f"bash -lc 'rm -rf -- {RUNS}/run-x'"
    assert all("rm -rf" not in c for c in rec.ssh_calls[:-1])


@pytest.mark.parametrize("needle", [
    pytest.param(f"test ! -e {RUNS}/run-x.tar.gz", id="full-tarball-exists"),
    pytest.param(f"test ! -e {RUNS}/run-x-parquet.tar.gz", id="parquet-tarball-exists"),
    pytest.param(f"test -d {RUNS}/run-x", id="no-run-dir"),
])
def test_tar_and_cleanup_refuses(needle):
    r, rec = _runner(fail={needle: 1})
    rc = r.tar_and_cleanup(HOST, CWD, "runs", "run-x")

    assert rc != 0
    assert _destructive(rec.ssh_calls) == []


@pytest.mark.parametrize("name", ["", ".", "..", "a/b"])
def test_tar_and_cleanup_rejects_a_path_as_run_name(name):
    r, rec = _runner()
    assert r.tar_and_cleanup(HOST, CWD, "runs", name) != 0
    assert rec.ssh_calls == []


# --- CLI wiring: `simctl run|compare --remote --dry-run` forwards the right args ---


def test_cli_run_remote_forwards_args():
    res = CliRunner().invoke(
        main.cli,
        ["run", "--config", "configs/smoke.yaml", "--remote", HOST,
         "--dry-run", "--output-dir", "runs/mainnet"],
    )
    assert res.exit_code == 0, res.output
    m = re.search(
        r"uv run simctl run --config configs/smoke.yaml --output-dir runs/mainnet "
        r"--run-name (run-\d{8}-\d{6}-\d{3}-[0-9a-f]{6}-n25-D8)",
        res.output,
    )
    assert m, res.output
    assert "rsync" in res.output and "--filter=:- .gitignore" in res.output
    run_dir = f"{CLI_RUNS}/mainnet/{m[1]}"
    assert f"{run_dir}.tar.gz" in res.output and f"{run_dir}-parquet.tar.gz" in res.output
    assert f"rm -rf -- {run_dir}'" in res.output


def test_cli_compare_remote_forwards_args():
    res = CliRunner().invoke(
        main.cli,
        ["compare", "--config", "configs/smoke.yaml", "--remote", HOST, "--dry-run",
         "--run-name", "run-x"],
    )
    assert res.exit_code == 0, res.output
    assert "uv run simctl compare --config configs/smoke.yaml --output-dir ./runs " \
        "--run-name run-x" in res.output
    assert f"rm -rf -- {CLI_RUNS}/run-x'" in res.output


def test_cli_remote_lost_contact_tars_and_removes_nothing(monkeypatch):
    class LostContact(RecordingRunner):
        def __init__(self) -> None:
            super().__init__(poll_failures=FOREVER)

    monkeypatch.setattr(remote, "DryRunRunner", LostContact)
    monkeypatch.setattr(remote.time, "sleep", lambda _: None)
    res = CliRunner().invoke(
        main.cli,
        ["run", "--config", "configs/smoke.yaml", "--remote", HOST, "--dry-run",
         "--run-name", "run-x"],
    )
    assert res.exit_code == main.UNCONFIRMED_EXIT, res.output
    assert "Lost contact" in res.output and f"{CLI_RUNS}/run-x" in res.output
    assert "tar -czf" not in res.output and "rm -rf" not in res.output


def test_cli_run_dry_run_honours_run_name(tmp_path):
    args = ["run", "--config", "configs/smoke.yaml", "--dry-run",
            "--output-dir", str(tmp_path), "--run-name", "run-x"]
    res = CliRunner().invoke(main.cli, args)
    assert res.exit_code == 0, res.output
    assert (tmp_path / "run-x" / "shadow.yaml").exists()
    # An existing run dir is never reused.
    assert isinstance(CliRunner().invoke(main.cli, args).exception, FileExistsError)
