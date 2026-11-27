//go:build simnetrun

// This file is compiled only with -tags simnetrun, so the normal `go test ./...`
// suite never builds or runs it. simctl sets the tag (and SIMRUN_PARAMS) to drive
// a simnet comparison run; see package doc.

package simnetrun

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/topology"
)

// params is only the per-run paths: the scenario itself lives in schedule.json, which both
// backends read. CSV takes the arrivals, Publishes and Inclusions the other two event tables.
// simctl writes it as JSON and points SIMRUN_PARAMS at it.
type params struct {
	Topology   string `json:"topology"`
	Schedule   string `json:"schedule"`
	CSV        string `json:"csv"`
	Publishes  string `json:"publishes"`
	Inclusions string `json:"inclusions"`
}

// TestRun is the simnet backend: it runs the scenario over a simctl topology.json +
// schedule.json under synctest's virtual clock and writes the arrival CSV the comparison
// consumes. It is a test because synctest — the only clock under which simnet's timing is
// meaningful — runs only under `go test`. The simnetrun build tag keeps it out of the
// normal suite; SIMRUN_PARAMS supplies the run.
func TestRun(t *testing.T) {
	path := os.Getenv("SIMRUN_PARAMS")
	if path == "" {
		t.Skip("set SIMRUN_PARAMS=<params.json> to run the simnet backend")
	}
	p := loadParams(t, path)

	topo, err := topology.Load(p.Topology)
	if err != nil {
		t.Fatalf("load topology %s: %v", p.Topology, err)
	}
	a, err := schedule.Load(p.Schedule)
	if err != nil {
		t.Fatalf("load schedule %s: %v", p.Schedule, err)
	}

	// rec is filled by bubble goroutines; read it only after the bubble exits, so
	// the CSV write stays outside synctest (no file I/O against the fake clock).
	rec := metrics.NewRecorder()
	synctest.Test(t, func(t *testing.T) {
		nw, err := netsim.NewFromTopology(topo)
		if err != nil {
			t.Fatalf("NewFromTopology: %v", err)
		}
		t.Cleanup(nw.Close)

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		programStart := time.Now()
		var wg sync.WaitGroup
		for i := range a.Params.N {
			wg.Go(func() {
				if err := driver.RunNode(ctx, nw, rec, a, i, programStart); err != nil {
					t.Errorf("node %d: %v", i, err)
				}
			})
		}
		wg.Wait()
	})

	writeCSV(t, p.CSV, rec)
	writeFile(t, p.Publishes, rec.WritePublishCSV)
	writeFile(t, p.Inclusions, rec.WriteInclusionCSV)
}

func writeFile(t *testing.T, path string, write func(io.Writer) error) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer f.Close()
	if err := write(f); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func loadParams(t *testing.T, path string) params {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read params %s: %v", path, err)
	}
	var p params
	if err := json.Unmarshal(data, &p); err != nil {
		t.Fatalf("parse params %s: %v", path, err)
	}
	return p
}

func writeCSV(t *testing.T, path string, rec *metrics.Recorder) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create csv %s: %v", path, err)
	}
	defer f.Close()
	if err := rec.WriteCSV(f); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	arr := rec.Arrivals()
	delays := make([]time.Duration, len(arr))
	for i, a := range arr {
		delays[i] = a.Delay
	}
	s := metrics.Summarize(delays)
	t.Logf("simnet (synctest) CDF over %d arrivals: p50=%v p90=%v p99=%v p100=%v",
		s.Count, s.P50, s.P90, s.P99, s.P100)
}
