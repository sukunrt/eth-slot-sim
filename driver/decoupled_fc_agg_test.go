package driver_test

import (
	"slices"
	"sync"
	"testing"
	"time"

	ma "github.com/multiformats/go-multiaddr"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// dialRecorder wraps a node's Network to record which peers it resolves (i.e. dials) and when, so a
// test can isolate the per-finality-slot pre-join dials (those at time ≥ runStart) from the base
// dials at bring-up.
type dialRecorder struct {
	inner node.Network
	mu    sync.Mutex
	dials []struct {
		peer int
		at   time.Time
	}
}

func (d *dialRecorder) PeerAddr(nodeNum int) ma.Multiaddr {
	d.mu.Lock()
	d.dials = append(d.dials, struct {
		peer int
		at   time.Time
	}{nodeNum, time.Now()})
	d.mu.Unlock()
	return d.inner.PeerAddr(nodeNum)
}

func (d *dialRecorder) after(runStart time.Time) []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []int
	for _, pd := range d.dials {
		if !pd.at.Before(runStart) {
			out = append(out, pd.peer)
		}
	}
	return out
}

// aggHostNodes returns the distinct host nodes of an aggregator ref list, in order.
func aggHostNodes(refs []schedule.AttesterRef) []int {
	var out []int
	for _, r := range refs {
		if !slices.Contains(out, r.Node) {
			out = append(out, r.Node)
		}
	}
	return out
}

// A plan that draws finality aggregators with no valid aggregation fraction would publish at
// slot start and tear the pre-join down before the attestation burst — the runner refuses to build.
func TestFinalityAggregatorsWithoutFractionPanic(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("want panic: finality aggregators drawn but the aggregation fraction unset")
		}
	}()
	a := segregatedAggAssignment(8, 8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}},
		[][][]int{{{0, 3}, {1, 2}}, {{0, 3}, {1, 2}}}, 2)
	dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
		FCAttestationOffset: time.Second} // RoundAggregationFraction unset
	buildDecoupledScenario(t, a, 4*time.Second, nil, metrics.NewRecorder(), 4, dc)
}
