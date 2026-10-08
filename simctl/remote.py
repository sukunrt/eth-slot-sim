"""Remote execution support for simctl.

Runs a simulation on a remote host exactly as it would run locally: rsync the
repo (respecting .gitignore), `uv sync` + build + run there, then tar the one run dir
this invocation made into two tarballs next to it and remove the dir. The whole repo is
synced, so relative paths (e.g. ``configs/smoke.yaml``) resolve identically on the remote.
"""

import shlex
import subprocess
import time
from pathlib import Path, PurePosixPath


def run_path(cwd: PurePosixPath, output_dir: str, run_name: str) -> PurePosixPath:
    """The remote run dir: output_dir (absolute, or relative to cwd) / run_name."""
    out = PurePosixPath(output_dir)
    return (out if out.is_absolute() else cwd / out) / run_name


class SubprocessRunner:
    """Executes commands using subprocess."""

    def run_cmd(
        self, cmd: list[str], capture_output: bool = False, cwd: Path | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(cmd, capture_output=capture_output, cwd=cwd)

    def ssh_cmd(
        self, host: str, cmd: str, capture_output: bool = False
    ) -> subprocess.CompletedProcess[bytes]:
        return self.run_cmd(["ssh", "-n", "-T", host, cmd], capture_output=capture_output)


class DryRunRunner:
    """Prints commands without executing them.

    Returns canned outputs for the captured commands the flow inspects (PID,
    poll status, exit code, $HOME) so a --dry-run prints every command and the
    poll loop terminates instead of hanging.
    """

    def run_cmd(
        self, cmd: list[str], capture_output: bool = False, cwd: Path | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        cwd_str = f" (cwd: {cwd})" if cwd else ""
        print(f"[dry-run] {' '.join(cmd)}{cwd_str}")
        return subprocess.CompletedProcess(cmd, 0, b"", b"")

    def ssh_cmd(
        self, host: str, cmd: str, capture_output: bool = False
    ) -> subprocess.CompletedProcess[bytes]:
        print(f"[dry-run] ssh {host}: {cmd}")
        if not capture_output:
            return subprocess.CompletedProcess(["ssh", host, cmd], 0, b"", b"")

        if "kill -0" in cmd:
            return subprocess.CompletedProcess(["ssh", host, cmd], 0, b"done\n", b"")

        if "cat" in cmd and ".exit" in cmd:
            return subprocess.CompletedProcess(["ssh", host, cmd], 0, b"0\n", b"")

        if "$HOME" in cmd:
            return subprocess.CompletedProcess(["ssh", host, cmd], 0, b"/home/remote-user", b"")

        return subprocess.CompletedProcess(["ssh", host, cmd], 0, b"123\n", b"")


class Runner:
    """High-level remote execution runner."""

    def __init__(self, dry_run: bool):
        self._runner = DryRunRunner() if dry_run else SubprocessRunner()

    def sync_to_remote(
        self, host: str, local_dir: Path
    ) -> tuple[subprocess.CompletedProcess[bytes], PurePosixPath]:
        """Rsync local directory to remote host under the remote user's $HOME.

        Respects .gitignore files in the directory tree.

        Returns the rsync CompletedProcess and the resolved remote path
        ($HOME/<basename> on the remote). The remote path is returned even on
        failure so callers can include it in diagnostics.
        """
        remote_path = PurePosixPath(f"~/{local_dir.name}")
        home_res = self._runner.ssh_cmd(host, 'printf %s "$HOME"', capture_output=True)
        if home_res.returncode == 0:
            remote_home = home_res.stdout.decode().strip()
            if remote_home:
                remote_path = PurePosixPath(remote_home) / local_dir.name

        mkdir_res = self._runner.ssh_cmd(host, f"mkdir -p -- {shlex.quote(str(remote_path))}")
        if mkdir_res.returncode != 0:
            return mkdir_res, remote_path

        cmd = [
            "rsync",
            "-avP",
            "--exclude",
            ".git",
            "--exclude",
            ".jj",
            "--filter=:- .gitignore",
            str(local_dir.name) + "/",
            f"{host}:{shlex.quote(str(remote_path) + '/')}",
        ]
        return self._runner.run_cmd(cmd, cwd=local_dir.parent), remote_path

    def run_remote_simctl(
        self,
        host: str,
        cwd: PurePosixPath,
        simctl_args: list[str],
        log_path: str = ".simctl-remote.log",
        poll_interval: int = 10,
        max_poll_failures: int = 30,
    ) -> int | None:
        """Run simctl on remote host and poll for completion.

        Args:
            host: Remote host in user@hostname format
            cwd: Working directory on remote (absolute posix path)
            simctl_args: Arguments to pass to simctl command
            log_path: Path on remote host for log output
            poll_interval: Seconds between status checks
            max_poll_failures: Consecutive failed polls before the flow gives up

        Returns:
            Exit code from the remote simctl process, read from its exit file. None when
            the process is not confirmed done (no start, lost contact, no exit file): the
            caller must then not touch the remote run dir.
        """
        args_str = " ".join(shlex.quote(arg) for arg in simctl_args)

        log_path_resolved = PurePosixPath(log_path)
        if not log_path_resolved.is_absolute():
            log_path_resolved = cwd / log_path_resolved

        log_path_remote = str(log_path_resolved)
        exit_code_path = f"{log_path_remote}.exit"

        inner_script = (
            f"cd {shlex.quote(str(cwd))} && "
            f"uv run simctl {args_str}; "
            f"rc=$?; "
            f'printf %s "$rc" > {shlex.quote(exit_code_path)}; '
            f'exit "$rc"'
        )
        start_script = (
            f"set -euo pipefail; "
            f"mkdir -p -- {shlex.quote(str(log_path_resolved.parent))}; "
            f"cd {shlex.quote(str(cwd))}; "
            f"uv sync --quiet 1>&2; "
            f"rm -f -- {shlex.quote(exit_code_path)}; "
            f"nohup bash -lc {shlex.quote(inner_script)} "
            f"> {shlex.quote(log_path_remote)} 2>&1 & "
            f"echo $!"
        )

        remote_cmd = f"bash -lc {shlex.quote(start_script)}"
        result = self._runner.ssh_cmd(host, remote_cmd, capture_output=True)
        if result.returncode != 0:
            print(f"Failed to start the remote process (exit code {result.returncode}): "
                  f"{result.stderr.decode().strip()}")
            return None

        pid = result.stdout.decode().strip()
        if not pid.isdigit():
            print(f"Failed to parse remote PID from output: {pid!r}. "
                  f"Check {log_path_remote} on {host}.")
            return None

        print(f"Started remote process with PID {pid}")

        poll_script = f"kill -0 {pid} 2>/dev/null && echo running || echo done"
        poll_cmd = f"bash -lc {shlex.quote(poll_script)}"
        failures = 0
        while True:
            check = self._runner.ssh_cmd(host, poll_cmd, capture_output=True)
            if check.returncode != 0:
                failures += 1
                print(f"Poll {failures}/{max_poll_failures} failed (exit code {check.returncode})")
                if failures >= max_poll_failures:
                    print(f"Lost contact with {host}. The remote process may still run. "
                          f"Check on {host}: `kill -0 {pid}`, log {log_path_remote}, "
                          f"exit code file {exit_code_path}.")
                    return None
            else:
                failures = 0
                if check.stdout.decode().strip() == "done":
                    break
                print(f"Process {pid} still running...")
            time.sleep(poll_interval)

        # Show logs
        log_res = self._runner.ssh_cmd(host, f"cat {shlex.quote(log_path_remote)}")
        if log_res.returncode != 0:
            print(f"Failed to read remote log {log_path_remote!r} (exit code {log_res.returncode})")

        exit_res = self._runner.ssh_cmd(
            host, f"cat {shlex.quote(exit_code_path)}", capture_output=True
        )
        if exit_res.returncode != 0:
            print(f"Failed to read the exit code file {exit_code_path} on {host} "
                  f"(exit code {exit_res.returncode}).")
            return None

        exit_code_raw = exit_res.stdout.decode().strip()
        try:
            return int(exit_code_raw)
        except ValueError:
            print(f"Failed to parse remote exit code from {exit_code_path!r}: {exit_code_raw!r}")
            return None

    def tar_and_cleanup(
        self, host: str, cwd: PurePosixPath, output_dir: str, run_name: str
    ) -> int:
        """Tar one remote run dir (full + parquet-only views) and remove it.

        Creates <run_name>.tar.gz (everything, the durable raw artifact) and
        <run_name>-parquet.tar.gz (minus shadow.data and the built binary — small enough to
        pull for analysis; check_arrivals runs on the extracted dir directly) next to the
        run dir, then removes the run dir only. Other runs in output_dir are not touched.
        Refuses, with no tar and no removal, if the run dir is missing or either tarball
        already exists. The removal only happens after BOTH tarballs succeed.

        Returns:
            0 on success, or a non-zero exit code on failure
        """
        if run_name in ("", ".", "..") or "/" in run_name:
            print(f"Refusing to tar: run name {run_name!r} is not a plain directory name")
            return 1
        run_dir = run_path(cwd, output_dir, run_name)
        parent_dir = run_dir.parent
        tars = [
            (str(parent_dir / f"{run_name}.tar.gz"), ""),
            (
                str(parent_dir / f"{run_name}-parquet.tar.gz"),
                "--exclude=shadow.data --exclude=slot-sim-node ",
            ),
        ]

        checks = [(f"test -d {shlex.quote(str(run_dir))}", f"no run dir {run_dir}")]
        checks += [(f"test ! -e {shlex.quote(t)}", f"{t} already exists") for t, _ in tars]
        for check, problem in checks:
            res = self._runner.ssh_cmd(host, f"bash -lc {shlex.quote(check)}")
            if res.returncode != 0:
                print(f"Refusing to tar: {problem} (exit code {res.returncode}). "
                      "Nothing tarred or removed.")
                return res.returncode

        for tar_path, excludes in tars:
            tar_script = (
                f"tar -czf {shlex.quote(tar_path)} {excludes}"
                f"-C {shlex.quote(str(parent_dir))} "
                f"{shlex.quote(run_name)}"
            )
            print(f"Creating tarball {tar_path}...")
            tar_res = self._runner.ssh_cmd(host, f"bash -lc {shlex.quote(tar_script)}")
            if tar_res.returncode != 0:
                print(f"Failed to create tarball {tar_path!r} (exit code {tar_res.returncode})")
                return tar_res.returncode
            print(f"Tarball created at {tar_path}")

        rm_cmd = f"rm -rf -- {shlex.quote(str(run_dir))}"
        rm_res = self._runner.ssh_cmd(host, f"bash -lc {shlex.quote(rm_cmd)}")
        if rm_res.returncode != 0:
            print(f"Failed to remove {run_dir!r} (exit code {rm_res.returncode})")
            return rm_res.returncode

        print(f"Removed {run_dir}")
        return 0
