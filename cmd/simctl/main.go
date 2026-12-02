// Command simctl runs one slot simulation: it draws the run from a config, writes the run dir
// (schedule.json, topology.json, config.yaml, shadow.yaml), builds slot-sim-node and runs
// Shadow, locally or on a remote host. compare runs the same run dir on Shadow and simnet and
// prints the arrival-CDF comparison.
//
//	go run ./cmd/simctl run --config configs/<x>.yaml [--remote user@host] [--dry-run]
//	go run ./cmd/simctl compare --config configs/<x>.yaml [--remote user@host]
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/remote"
	"github.com/ethp2p/slot-sim/schedule"
)

// unconfirmedExit (EX_TEMPFAIL): the remote run is not confirmed done, so nothing was tarred
// or removed.
const unconfirmedExit = 75

// exitError carries a child's exit code out of main.
type exitError int

func (e exitError) Error() string { return fmt.Sprintf("exit status %d", int(e)) }

func main() {
	if err := run(os.Args[1:]); err != nil {
		if code, ok := errors.AsType[exitError](err); ok {
			os.Exit(int(code))
		}
		fmt.Fprintln(os.Stderr, "simctl:", err)
		os.Exit(1)
	}
}

func usage() error {
	return errors.New("usage: simctl run|compare --config X [--output-dir D] [--remote H] [--dry-run]")
}

func run(args []string) error {
	if len(args) == 0 {
		return usage()
	}
	command := args[0]
	if command != "run" && command != "compare" {
		return usage()
	}
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	configPath := fs.String("config", "", "path to the run config YAML (required)")
	outputDir := fs.String("output-dir", "./runs", "parent directory for the run output")
	host := fs.String("remote", "", "run on a remote host (user@hostname)")
	dryRun := fs.Bool("dry-run", false, "with --remote, print the rsync/ssh commands; "+
		"else write the run dir without building or running shadow (run only)")
	runName := fs.String("run-name", "", "the run dir name (set by a --remote run)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	if err := schedule.Validate(cfg); err != nil {
		return fmt.Errorf("%s: %w", *configPath, err)
	}
	if *host != "" {
		return runRemote(*host, command, *configPath, *outputDir, *runName, cfg, *dryRun)
	}
	switch {
	case command == "compare":
		return compare(cfg, *outputDir, *runName)
	case *dryRun:
		dir, err := prepareRunDir(cfg, *outputDir, *runName)
		if err != nil {
			return err
		}
		fmt.Printf("[dry-run] wrote %s/shadow.yaml (binary not built, shadow not run)\n", dir)
		return nil
	}
	return simulate(cfg, *outputDir, *runName)
}

// runRemote syncs the repo, runs `simctl <command>` there exactly as locally, then tars this
// run's dir and removes it. The run name is fixed here, so only this run is touched.
func runRemote(host, command, configPath, outputDir, runName string, cfg *config.Config,
	dry bool) error {
	if runName == "" {
		runName = newRunName(cfg)
	}
	root, err := repoRoot()
	if err != nil {
		return err
	}
	r := remote.New(dry)
	fmt.Printf("Syncing to %s...\n", host)
	cwd, err := r.Sync(host, root)
	if err != nil {
		return err
	}
	// go.mod replaces go-waggle with ../go-waggle, so the remote build needs it too.
	if _, err := r.Sync(host, filepath.Join(filepath.Dir(root), "go-waggle")); err != nil {
		return err
	}
	fmt.Printf("Running %s on %s:%s...\n", runName, host, cwd)
	args := []string{command, "--config", configPath, "--output-dir", outputDir, "--run-name", runName}
	code, ok := r.Simctl(host, cwd, args)
	if !ok {
		fmt.Printf("Remote run state unknown. Nothing tarred or removed. Run dir: %s\n",
			remote.RunPath(cwd, outputDir, runName))
		return exitError(unconfirmedExit)
	}
	if rc := r.TarAndCleanup(host, cwd, outputDir, runName); code == 0 {
		code = rc
	}
	if code != 0 {
		return exitError(code)
	}
	return nil
}
