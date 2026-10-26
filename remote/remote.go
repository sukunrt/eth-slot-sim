// Package remote runs a simctl command on a remote host exactly as it runs locally: rsync the
// repo (respecting .gitignore), build and run simctl there under nohup, poll until it exits,
// then tar the one run dir it made into two tarballs next to it and remove the dir. The whole
// repo is synced, so relative paths (configs/x.yaml) resolve the same on the remote.
package remote

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type result struct {
	code   int
	stdout string
	stderr string
}

type executor interface {
	run(dir string, capture bool, name string, args ...string) result
	ssh(host, cmd string, capture bool) result
}

type shell struct{}

func (shell) run(dir string, capture bool, name string, args ...string) result {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	var out, errOut strings.Builder
	if capture {
		cmd.Stdout, cmd.Stderr = &out, &errOut
	} else {
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	}
	err := cmd.Run()
	code := 0
	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		code = ee.ExitCode()
	} else if err != nil {
		code = 127
		errOut.WriteString(err.Error())
	}
	return result{code, out.String(), errOut.String()}
}

func (s shell) ssh(host, cmd string, capture bool) result {
	return s.run("", capture, "ssh", "-n", "-T", host, cmd)
}

// dry prints the commands instead, and returns canned output for the ones the flow reads
// (PID, poll state, exit code, $HOME), so a dry run terminates.
type dry struct{}

func (dry) run(dir string, _ bool, name string, args ...string) result {
	cwd := ""
	if dir != "" {
		cwd = " (cwd: " + dir + ")"
	}
	fmt.Printf("[dry-run] %s %s%s\n", name, strings.Join(args, " "), cwd)
	return result{}
}

func (dry) ssh(host, cmd string, capture bool) result {
	fmt.Printf("[dry-run] ssh %s: %s\n", host, cmd)
	switch {
	case !capture:
		return result{}
	case strings.Contains(cmd, "kill -0"):
		return result{stdout: "done\n"}
	case strings.Contains(cmd, "cat") && strings.Contains(cmd, ".exit"):
		return result{stdout: "0\n"}
	case strings.Contains(cmd, "$HOME"):
		return result{stdout: "/home/remote-user"}
	}
	return result{stdout: "123\n"}
}

type Runner struct {
	PollInterval time.Duration
	MaxPollFails int
	exec         executor
}

// New runs commands, or with dryRun only prints them.
func New(dryRun bool) *Runner {
	var e executor = shell{}
	if dryRun {
		e = dry{}
	}
	return &Runner{PollInterval: 10 * time.Second, MaxPollFails: 30, exec: e}
}

func bashLC(script string) string {
	return "bash -lc " + Quote(script)
}

// Quote is POSIX shell quoting (Python's shlex.quote).
func Quote(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			strings.ContainsRune("@%+=:,./-_", c)) {
			safe = false
			break
		}
	}
	if safe {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'"'"'`) + "'"
}

// RunPath is the remote run dir: outputDir (absolute, or relative to cwd) / runName.
func RunPath(cwd, outputDir, runName string) string {
	if path.IsAbs(outputDir) {
		return path.Join(outputDir, runName)
	}
	return path.Join(cwd, outputDir, runName)
}

// Sync rsyncs localDir to $HOME/<basename> on host. It returns the remote path even on
// failure, for diagnostics.
func (r *Runner) Sync(host, localDir string) (string, error) {
	base := filepath.Base(localDir)
	remote := "~/" + base
	if home := r.exec.ssh(host, `printf %s "$HOME"`, true); home.code == 0 {
		if h := strings.TrimSpace(home.stdout); h != "" {
			remote = path.Join(h, base)
		}
	}
	if res := r.exec.ssh(host, "mkdir -p -- "+Quote(remote), false); res.code != 0 {
		return remote, fmt.Errorf("mkdir %s on %s: exit %d", remote, host, res.code)
	}
	res := r.exec.run(filepath.Dir(localDir), false, "rsync", "-avP", "--exclude", ".git",
		"--exclude", ".jj", "--filter=:- .gitignore", base+"/", host+":"+Quote(remote+"/"))
	if res.code != 0 {
		return remote, fmt.Errorf("rsync to %s: exit %d", host, res.code)
	}
	return remote, nil
}

// Simctl builds and runs `simctl args` in cwd on host under nohup and polls until it exits.
// It returns the remote exit code, or ok false when the process is not confirmed done (no
// start, lost contact, no exit file): the caller must then not touch the remote run dir.
func (r *Runner) Simctl(host, cwd string, args []string) (code int, ok bool) {
	logPath := path.Join(cwd, ".simctl-remote.log")
	exitPath := logPath + ".exit"
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = Quote(a)
	}
	inner := fmt.Sprintf("cd %s && go build -buildvcs=false -o .simctl ./cmd/simctl && "+
		"./.simctl %s; rc=$?; printf %%s \"$rc\" > %s; exit \"$rc\"",
		Quote(cwd), strings.Join(quoted, " "), Quote(exitPath))
	start := fmt.Sprintf("set -euo pipefail; mkdir -p -- %s; cd %s; uv sync --quiet 1>&2; "+
		"rm -f -- %s; nohup bash -lc %s > %s 2>&1 & echo $!",
		Quote(path.Dir(logPath)), Quote(cwd), Quote(exitPath), Quote(inner), Quote(logPath))
	res := r.exec.ssh(host, bashLC(start), true)
	if res.code != 0 {
		fmt.Printf("Failed to start the remote process (exit code %d): %s\n", res.code,
			strings.TrimSpace(res.stderr))
		return 0, false
	}
	pid := strings.TrimSpace(res.stdout)
	if _, err := strconv.Atoi(pid); err != nil {
		fmt.Printf("Failed to parse remote PID from output: %q. Check %s on %s.\n", pid, logPath, host)
		return 0, false
	}
	fmt.Printf("Started remote process with PID %s\n", pid)

	poll := bashLC(fmt.Sprintf("kill -0 %s 2>/dev/null && echo running || echo done", pid))
	for fails := 0; ; {
		check := r.exec.ssh(host, poll, true)
		if check.code != 0 {
			fails++
			fmt.Printf("Poll %d/%d failed (exit code %d)\n", fails, r.MaxPollFails, check.code)
			if fails >= r.MaxPollFails {
				fmt.Printf("Lost contact with %s. The remote process may still run. Check on %s: "+
					"`kill -0 %s`, log %s, exit code file %s.\n", host, host, pid, logPath, exitPath)
				return 0, false
			}
		} else {
			fails = 0
			if strings.TrimSpace(check.stdout) == "done" {
				break
			}
			fmt.Printf("Process %s still running...\n", pid)
		}
		time.Sleep(r.PollInterval)
	}

	if res := r.exec.ssh(host, "cat "+Quote(logPath), false); res.code != 0 {
		fmt.Printf("Failed to read remote log %q (exit code %d)\n", logPath, res.code)
	}
	exit := r.exec.ssh(host, "cat "+Quote(exitPath), true)
	if exit.code != 0 {
		fmt.Printf("Failed to read the exit code file %s on %s (exit code %d).\n", exitPath, host,
			exit.code)
		return 0, false
	}
	code, err := strconv.Atoi(strings.TrimSpace(exit.stdout))
	if err != nil {
		fmt.Printf("Failed to parse remote exit code from %q: %q\n", exitPath, exit.stdout)
		return 0, false
	}
	return code, true
}

// TarAndCleanup tars one remote run dir twice — <run>.tar.gz (everything, the durable raw
// artifact) and <run>-parquet.tar.gz (without shadow.data and the binary, small enough to
// pull for analysis) — next to it, then removes the run dir only. It refuses, with nothing
// tarred or removed, when the run dir is missing or either tarball exists. The removal runs
// only after both tarballs succeed. It returns 0 on success, else a non-zero exit code.
func (r *Runner) TarAndCleanup(host, cwd, outputDir, runName string) int {
	if runName == "" || runName == "." || runName == ".." || strings.Contains(runName, "/") {
		fmt.Printf("Refusing to tar: run name %q is not a plain directory name\n", runName)
		return 1
	}
	runDir := RunPath(cwd, outputDir, runName)
	parent := path.Dir(runDir)
	tars := []struct{ path, excludes string }{
		{path.Join(parent, runName+".tar.gz"), ""},
		{path.Join(parent, runName+"-parquet.tar.gz"), "--exclude=shadow.data --exclude=slot-sim-node "},
	}
	checks := [][2]string{{"test -d " + Quote(runDir), "no run dir " + runDir}}
	for _, t := range tars {
		checks = append(checks, [2]string{"test ! -e " + Quote(t.path), t.path + " already exists"})
	}
	for _, c := range checks {
		if res := r.exec.ssh(host, bashLC(c[0]), false); res.code != 0 {
			fmt.Printf("Refusing to tar: %s (exit code %d). Nothing tarred or removed.\n", c[1], res.code)
			return res.code
		}
	}
	for _, t := range tars {
		script := fmt.Sprintf("tar -czf %s %s-C %s %s", Quote(t.path), t.excludes, Quote(parent),
			Quote(runName))
		fmt.Printf("Creating tarball %s...\n", t.path)
		if res := r.exec.ssh(host, bashLC(script), false); res.code != 0 {
			fmt.Printf("Failed to create tarball %q (exit code %d)\n", t.path, res.code)
			return res.code
		}
		fmt.Printf("Tarball created at %s\n", t.path)
	}
	if res := r.exec.ssh(host, bashLC("rm -rf -- "+Quote(runDir)), false); res.code != 0 {
		fmt.Printf("Failed to remove %q (exit code %d)\n", runDir, res.code)
		return res.code
	}
	fmt.Printf("Removed %s\n", runDir)
	return 0
}
