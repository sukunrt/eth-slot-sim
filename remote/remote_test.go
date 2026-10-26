package remote

import (
	"io"
	"os"
	"slices"
	"strings"
	"testing"
)

const (
	host = "sukun@ethp2p"
	cwd  = "/home/remote-user/eth-slot-sim"
	runs = cwd + "/runs"
)

func stdout(t *testing.T, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = w
	out := make(chan string)
	go func() {
		data, _ := io.ReadAll(r)
		out <- string(data)
	}()
	defer func() { os.Stdout = orig }()
	f()
	w.Close()
	return <-out
}

func sshCmds(out string) []string {
	var cmds []string
	for line := range strings.Lines(out) {
		if cmd, ok := strings.CutPrefix(line, "[dry-run] ssh "+host+": "); ok {
			cmds = append(cmds, strings.TrimSuffix(cmd, "\n"))
		}
	}
	return cmds
}

func dryRunner() *Runner {
	r := New(true)
	r.PollInterval = 0
	return r
}

func TestSyncRsyncCommand(t *testing.T) {
	var remotePath string
	var err error
	out := stdout(t, func() {
		remotePath, err = dryRunner().Sync(host, "/home/sukun/dev/eth-slot-sim")
	})
	if err != nil {
		t.Fatal(err)
	}
	// $HOME resolved via the canned response.
	if remotePath != cwd {
		t.Errorf("remote path %q, want %q", remotePath, cwd)
	}
	rsync := "[dry-run] rsync -avP --exclude .git --exclude .jj --filter=:- .gitignore " +
		"eth-slot-sim/ " + host + ":" + cwd + "/ (cwd: /home/sukun/dev)\n"
	if !strings.Contains(out, rsync) {
		t.Errorf("output lacks %q:\n%s", rsync, out)
	}
}

func TestSimctlStartsNohupAndReadsExit(t *testing.T) {
	var code int
	var ok bool
	out := stdout(t, func() {
		code, ok = dryRunner().Simctl(host, cwd, []string{"run", "--config", "configs/smoke.yaml"})
	})
	if !ok || code != 0 {
		t.Fatalf("Simctl = %d, %v; want 0, true (canned exit file)", code, ok)
	}
	cmds := sshCmds(out)
	if len(cmds) == 0 {
		t.Fatalf("no ssh commands:\n%s", out)
	}
	for _, want := range []string{
		"uv sync --quiet", "go build", "./.simctl run --config configs/smoke.yaml", "nohup",
		"echo $!",
	} {
		if !strings.Contains(cmds[0], want) {
			t.Errorf("start command lacks %q: %s", want, cmds[0])
		}
	}
	if !slices.ContainsFunc(cmds, func(c string) bool { return strings.Contains(c, "kill -0") }) {
		t.Error("no liveness poll")
	}
	readsExit := func(c string) bool {
		return strings.HasPrefix(c, "cat ") && strings.Contains(c, ".exit")
	}
	if !slices.ContainsFunc(cmds, readsExit) {
		t.Error("exit-code file not read")
	}
}

func TestTarAndCleanupTarsAndRemovesOnlyTheRunDir(t *testing.T) {
	var rc int
	out := stdout(t, func() { rc = dryRunner().TarAndCleanup(host, cwd, "runs", "run-x") })
	if rc != 0 {
		t.Fatalf("rc = %d, want 0", rc)
	}
	cmds := sshCmds(out)
	var tars []string
	for _, c := range cmds {
		if strings.Contains(c, "tar -czf") {
			tars = append(tars, c)
		}
	}
	if len(tars) != 2 {
		t.Fatalf("tar commands %q, want 2", tars)
	}
	full := "tar -czf " + runs + "/run-x.tar.gz -C " + runs + " run-x"
	if !strings.Contains(tars[0], full) {
		t.Errorf("full tar %q lacks %q", tars[0], full)
	}
	// The parquet-only view: the same run dir minus the raw logs and the built binary.
	for _, want := range []string{
		runs + "/run-x-parquet.tar.gz", "--exclude=shadow.data", "--exclude=slot-sim-node",
		"-C " + runs + " run-x",
	} {
		if !strings.Contains(tars[1], want) {
			t.Errorf("parquet tar %q lacks %q", tars[1], want)
		}
	}
	// rm only after both tarballs, and only the run dir.
	if last, want := cmds[len(cmds)-1], "bash -lc 'rm -rf -- "+runs+"/run-x'"; last != want {
		t.Errorf("last command %q, want %q", last, want)
	}
	for _, c := range cmds[:len(cmds)-1] {
		if strings.Contains(c, "rm -rf") {
			t.Errorf("rm before the tarballs: %q", c)
		}
	}
}

func TestTarAndCleanupRejectsAPathAsRunName(t *testing.T) {
	for _, name := range []string{"", ".", "..", "a/b"} {
		t.Run(name, func(t *testing.T) {
			var rc int
			out := stdout(t, func() { rc = dryRunner().TarAndCleanup(host, cwd, "runs", name) })
			if rc == 0 {
				t.Error("rc = 0, want a refusal")
			}
			if cmds := sshCmds(out); len(cmds) != 0 {
				t.Errorf("ran %q", cmds)
			}
		})
	}
}

// recorder answers like dry but records every ssh command, and fails the commands that
// contain a key of fail and the first pollFails liveness polls: a lost or uncertain remote
// state must never lead to a tar or a removal.
type recorder struct {
	dry
	cmds      []string
	fail      map[string]int
	pollFails int
}

func (r *recorder) ssh(host, cmd string, capture bool) result {
	r.cmds = append(r.cmds, cmd)
	if strings.Contains(cmd, "kill -0") && r.pollFails > 0 {
		r.pollFails--
		return result{code: 255}
	}
	for needle, code := range r.fail {
		if strings.Contains(cmd, needle) {
			return result{code: code}
		}
	}
	return r.dry.ssh(host, cmd, capture)
}

func (r *recorder) count(needle string) int {
	n := 0
	for _, c := range r.cmds {
		if strings.Contains(c, needle) {
			n++
		}
	}
	return n
}

func recording(rec *recorder) *Runner {
	return &Runner{MaxPollFails: 3, exec: rec}
}

func TestSimctlRetriesFailedPolls(t *testing.T) {
	rec := &recorder{pollFails: 2}
	var code int
	var ok bool
	stdout(t, func() { code, ok = recording(rec).Simctl(host, cwd, []string{"run"}) })
	if !ok || code != 0 {
		t.Fatalf("Simctl = %d, %v; want 0, true", code, ok)
	}
	if n := rec.count("kill -0"); n != 3 {
		t.Errorf("%d polls, want 3", n)
	}
}

func TestSimctlUnconfirmed(t *testing.T) {
	for name, rec := range map[string]*recorder{
		"lost-contact": {pollFails: 1 << 30},
		"start-failed": {fail: map[string]int{"bash -lc 'set -euo": 255}},
		"no-exit-file": {fail: map[string]int{"cat " + cwd + "/.simctl-remote.log.exit": 1}},
	} {
		t.Run(name, func(t *testing.T) {
			var ok bool
			stdout(t, func() { _, ok = recording(rec).Simctl(host, cwd, []string{"run"}) })
			if ok {
				t.Error("confirmed, want unconfirmed")
			}
			if n := rec.count("kill -0"); n > 3 {
				t.Errorf("%d polls, want ≤ 3", n)
			}
		})
	}
}

func TestTarAndCleanupRefuses(t *testing.T) {
	for name, needle := range map[string]string{
		"full-tarball-exists":    "test ! -e " + runs + "/run-x.tar.gz",
		"parquet-tarball-exists": "test ! -e " + runs + "/run-x-parquet.tar.gz",
		"no-run-dir":             "test -d " + runs + "/run-x",
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{fail: map[string]int{needle: 1}}
			var rc int
			stdout(t, func() { rc = recording(rec).TarAndCleanup(host, cwd, "runs", "run-x") })
			if rc == 0 {
				t.Error("rc = 0, want a refusal")
			}
			if n := rec.count("tar -czf") + rec.count("rm -rf"); n != 0 {
				t.Errorf("ran destructive commands: %q", rec.cmds)
			}
		})
	}
}
