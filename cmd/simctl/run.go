package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/shadow"
)

// repoRoot is the nearest ancestor of the working directory with a go.mod: the builds, the
// simnet test and the analysis scripts run there.
func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("no go.mod above the working directory: run simctl in the repo")
		}
		dir = parent
	}
}

// newRunName is a fresh run dir name: timestamp, random suffix, node count and D.
func newRunName(c *config.Config) string {
	now := time.Now()
	suffix := make([]byte, 3)
	rand.Read(suffix)
	return fmt.Sprintf("run-%s-%03d-%s-n%d-D%d", now.Format("20060102-150405"),
		now.Nanosecond()/1_000_000, hex.EncodeToString(suffix), c.Topology.NumNodes,
		c.Gossipsub.D)
}

// createRunDir makes the run dir. A given name must be a plain name that does not exist yet
// (a --remote run sets it, so the local side knows which dir to tar).
func createRunDir(outputDir string, c *config.Config, runName string) (string, error) {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return "", err
	}
	if runName != "" {
		if filepath.Base(runName) != runName || runName == "." || runName == ".." {
			return "", fmt.Errorf("run name %q is not a plain directory name", runName)
		}
		dir := filepath.Join(outputDir, runName)
		return dir, os.Mkdir(dir, 0o755)
	}
	for range 20 {
		dir := filepath.Join(outputDir, newRunName(c))
		err := os.Mkdir(dir, 0o755)
		if err == nil {
			return dir, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
	}
	return "", errors.New("could not create a unique run directory after 20 attempts")
}

// prepareRunDir writes everything but the binary and the Shadow output: topology.json,
// schedule.json, config.yaml (the config as given) and shadow.yaml. The run is drawn first,
// so a bad config leaves no run dir.
func prepareRunDir(c *config.Config, outputDir, runName string) (string, error) {
	for _, note := range schedule.Notes(c) {
		fmt.Println(note)
	}
	a, topo, err := schedule.Generate(c)
	if err != nil {
		return "", err
	}
	dir, err := createRunDir(outputDir, c, runName)
	if err != nil {
		return "", err
	}
	if err := topo.Save(filepath.Join(dir, "topology.json")); err != nil {
		return "", err
	}
	schedulePath, err := filepath.Abs(filepath.Join(dir, "schedule.json"))
	if err != nil {
		return "", err
	}
	if err := a.Save(schedulePath); err != nil {
		return "", err
	}
	cfg, err := c.YAML()
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), cfg, 0o644); err != nil {
		return "", err
	}
	err = shadow.Write(filepath.Join(dir, "shadow.yaml"), c, topo, schedulePath,
		"./slot-sim-node")
	return dir, err
}

// command runs name in dir with its output in logPath (stdout when empty).
func command(dir, logPath string, env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if logPath != "" {
		f, err := os.Create(logPath)
		if err != nil {
			return err
		}
		defer f.Close()
		cmd.Stdout, cmd.Stderr = f, f
	}
	return cmd.Run()
}

// runShadow builds slot-sim-node into the run dir and runs Shadow there, logging to
// shadow.log. It returns Shadow's exit code.
func runShadow(dir string) (int, error) {
	root, err := repoRoot()
	if err != nil {
		return 0, err
	}
	bin, err := filepath.Abs(filepath.Join(dir, "slot-sim-node"))
	if err != nil {
		return 0, err
	}
	if err := command(root, "", nil, "go", "build", "-buildvcs=false", "-o", bin,
		"./cmd/slot-sim-node"); err != nil {
		return 0, fmt.Errorf("build slot-sim-node: %w", err)
	}
	err = command(dir, filepath.Join(dir, "shadow.log"), nil, "shadow", "shadow.yaml")
	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		return ee.ExitCode(), nil
	}
	return 0, err
}

func simulate(c *config.Config, outputDir, runName string) error {
	dir, err := prepareRunDir(c, outputDir, runName)
	if err != nil {
		return err
	}
	code, err := runShadow(dir)
	if err != nil {
		return err
	}
	fmt.Printf("Shadow completed. Results in: %s\nExit code: %d\n", dir, code)
	if code != 0 {
		return exitError(code)
	}
	convertToParquet(dir)
	return nil
}

// analysis runs a Python module of analysis/ on the run dir.
func analysis(dir, module string) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	return command(root, "", nil, "uv", "run", "python", "-m", "analysis."+module, abs)
}

// convertToParquet writes the parquet event tables, so analysis never re-parses the slog
// output and a remote run can tar the small parquet view. The raw logs stay the source of
// truth, so a failure only warns.
func convertToParquet(dir string) {
	if err := analysis(dir, "to_parquet"); err != nil {
		fmt.Printf("WARNING: parquet conversion failed (%v); analyze from the raw logs\n", err)
	}
}

// runSimnet runs the in-process backend on the run dir's topology.json and schedule.json
// under synctest, the only clock under which simnet's timing means anything. synctest runs
// only under `go test`, so the backend is a test, given its paths through SIMRUN_PARAMS. It
// writes simnet_arrivals.csv, simnet_publishes.csv and simnet_inclusions.csv, and logs to
// simnet.log.
func runSimnet(dir string) error {
	root, err := repoRoot()
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	params, err := json.MarshalIndent(map[string]string{
		"topology":   filepath.Join(abs, "topology.json"),
		"schedule":   filepath.Join(abs, "schedule.json"),
		"csv":        filepath.Join(abs, "simnet_arrivals.csv"),
		"publishes":  filepath.Join(abs, "simnet_publishes.csv"),
		"inclusions": filepath.Join(abs, "simnet_inclusions.csv"),
	}, "", "  ")
	if err != nil {
		return err
	}
	paramsPath := filepath.Join(abs, "simnet_params.json")
	if err := os.WriteFile(paramsPath, append(params, '\n'), 0o644); err != nil {
		return err
	}
	err = command(root, filepath.Join(abs, "simnet.log"), []string{"SIMRUN_PARAMS=" + paramsPath},
		"go", "test", "-tags", "simnetrun", "-run", "TestRun", "-count=1", "-timeout", "600s",
		"./simnetrun")
	if err != nil {
		return fmt.Errorf("simnet failed (%w); see %s/simnet.log", err, abs)
	}
	return nil
}

// compare runs one run dir on both backends, so only the network differs, then prints the
// side-by-side arrival CDFs (analysis/compare.py, which also writes compare.json).
func compare(c *config.Config, outputDir, runName string) error {
	dir, err := prepareRunDir(c, outputDir, runName)
	if err != nil {
		return err
	}
	code, err := runShadow(dir)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("shadow failed (exit %d); see %s/shadow.log", code, dir)
	}
	if err := runSimnet(dir); err != nil {
		return err
	}
	return analysis(dir, "compare")
}
