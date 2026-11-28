package main

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

const host = "sukun@ethp2p"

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

func inRepoRoot(t *testing.T) string {
	t.Helper()
	t.Chdir("../..")
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return "/home/remote-user/" + filepath.Base(root)
}

func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var err error
	out := stdout(t, func() { err = run(args) })
	return out, err
}

func TestRunRemoteForwardsArgs(t *testing.T) {
	remoteRoot := inRepoRoot(t)
	out, err := runCLI(t, "run", "--config", "cmd/simctl/testdata/smoke.yaml", "--remote", host,
		"--dry-run", "--output-dir", "runs/mainnet")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	m := regexp.MustCompile(`\./\.simctl run --config cmd/simctl/testdata/smoke\.yaml ` +
		`--output-dir runs/mainnet --run-name (run-\d{8}-\d{6}-\d{3}-[0-9a-f]{6}-n25-D8)`).
		FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("no forwarded simctl command:\n%s", out)
	}
	runDir := remoteRoot + "/runs/mainnet/" + m[1]
	for _, want := range []string{
		"rsync", "--filter=:- .gitignore", runDir + ".tar.gz", runDir + "-parquet.tar.gz",
		"rm -rf -- " + runDir + "'",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q", want)
		}
	}
}

func TestCompareRemoteForwardsArgs(t *testing.T) {
	remoteRoot := inRepoRoot(t)
	out, err := runCLI(t, "compare", "--config", "cmd/simctl/testdata/smoke.yaml", "--remote", host,
		"--dry-run", "--run-name", "run-x")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{
		"./.simctl compare --config cmd/simctl/testdata/smoke.yaml --output-dir ./runs --run-name run-x",
		"rm -rf -- " + remoteRoot + "/runs/run-x'",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

func TestRunDryRunHonoursRunName(t *testing.T) {
	inRepoRoot(t)
	dir := t.TempDir()
	args := []string{"run", "--config", "cmd/simctl/testdata/smoke.yaml", "--dry-run",
		"--output-dir", dir, "--run-name", "run-x"}
	if out, err := runCLI(t, args...); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, "run-x", "shadow.yaml")); err != nil {
		t.Fatal(err)
	}
	// An existing run dir is never reused.
	if _, err := runCLI(t, args...); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("second run: %v, want %v", err, fs.ErrExist)
	}
}

// A fake go records what the simnet backend is handed: three run paths, nothing else.
func TestRunSimnetPassesTheThreeRunPaths(t *testing.T) {
	bin := t.TempDir()
	record := filepath.Join(bin, "record")
	script := "#!/bin/sh\nprintf %s \"$SIMRUN_PARAMS\" > '" + record + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	dir := t.TempDir()
	if err := runSimnet(dir); err != nil {
		t.Fatal(err)
	}
	paramsPath, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "simnet_params.json"); string(paramsPath) != want {
		t.Errorf("SIMRUN_PARAMS = %q, want %q", paramsPath, want)
	}
	data, err := os.ReadFile(filepath.Join(dir, "simnet_params.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"topology":   filepath.Join(dir, "topology.json"),
		"schedule":   filepath.Join(dir, "schedule.json"),
		"csv":        filepath.Join(dir, "simnet_arrivals.csv"),
		"publishes":  filepath.Join(dir, "simnet_publishes.csv"),
		"inclusions": filepath.Join(dir, "simnet_inclusions.csv"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("params = %v, want %v", got, want)
	}
}
