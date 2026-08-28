package driver_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/schedule"
)

// netsim is the in-process Backend RunNode runs over.
var _ driver.Backend = (*netsim.Netsim)(nil)

// testRun is the run section the ported fleet tests share. The cadence constraint is
// startup − mesh_join_stagger > a few gossipsub heartbeats (700 ms each), else a
// worst-case-staggered joiner has no settle before slot 0. rpc_log_node must be set
// explicitly: 0 names node 0.
func testRun() schedule.Run {
	return schedule.Run{
		SlotMs: 12000, BlockSize: 1024, D: 8, Dlo: 6, Dhi: 12,
		StartupMs: 3000, DialStaggerMs: 1000, MeshJoinStaggerMs: 1000, DrainMs: 12000,
		RPCLogNode: -1, Transport: "classic",
	}
}

// fleetNetsim builds the in-process network for an assignment and copies its graph into
// a.Peers — the peers section simctl writes for a real run, which is what RunNode dials.
func fleetNetsim(t *testing.T, a *schedule.Assignment, cfg netsim.Config) *netsim.Netsim {
	t.Helper()
	nw, err := netsim.NewWithSchedule(a, cfg)
	if err != nil {
		t.Fatalf("netsim: %v", err)
	}
	t.Cleanup(nw.Close)
	attachPeers(a, nw)
	return nw
}

func attachPeers(a *schedule.Assignment, nw *netsim.Netsim) {
	a.Peers = make([][]int, a.Params.N)
	for i := range a.Params.N {
		a.Peers[i] = nw.Peers(i)
	}
}

// runFleet runs one driver.RunNode goroutine per node and waits for them all, returning
// the runStart they shared (programStart + startup) — the origin every publish-instant
// assertion is relative to.
func runFleet(t *testing.T, ctx context.Context, be driver.Backend,
	a *schedule.Assignment, tracer metrics.Tracer) time.Time {
	t.Helper()
	programStart := time.Now()
	var wg sync.WaitGroup
	for i := range a.Params.N {
		wg.Go(func() {
			if err := driver.RunNode(ctx, be, tracer, a, i, programStart); err != nil {
				t.Errorf("RunNode %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	return programStart.Add(time.Duration(a.Run.StartupMs) * time.Millisecond)
}

type recvCall struct {
	node, slot, origin int
}

// fakeTracer records calls; concurrency-safe (publish/receive fire from
// separate goroutines).
type fakeTracer struct {
	mu    sync.Mutex
	pubs  []recvCall // node field unused for publishes
	recvs []recvCall
}

func (f *fakeTracer) OnPublish(id metrics.MsgID, _ bool, _ time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pubs = append(f.pubs, recvCall{slot: id.Slot, origin: id.Origin})
}

func (f *fakeTracer) OnReceive(rcv int, id metrics.MsgID, _ time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recvs = append(f.recvs, recvCall{rcv, id.Slot, id.Origin})
}

// A block-only NodeRunner publishes its node's block duty; a peer records it, and the
// runner skips its own loopback (origin == self). Drives the full fleet for one slot.
func TestNodeRunnerPublishesBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &schedule.Assignment{
			Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1},
			Run:    testRun(),
		}
		a.Run.VerifyMs = 10
		nw, err := netsim.New(netsim.Config{
			N: 2, P: 1, Seed: 1,
			MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("netsim: %v", err)
		}
		t.Cleanup(nw.Close)
		attachPeers(a, nw)

		tr := &fakeTracer{}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		runFleet(t, ctx, nw, a, tr) // slot 0 → node 0 proposes

		if want := (recvCall{slot: 0, origin: 0}); len(tr.pubs) != 1 || tr.pubs[0] != want {
			t.Fatalf("pubs = %+v, want one %+v", tr.pubs, want)
		}
		if want := (recvCall{1, 0, 0}); len(tr.recvs) != 1 || tr.recvs[0] != want {
			t.Fatalf("recvs = %+v, want one %+v (peer records, proposer skips loopback)", tr.recvs, want)
		}
	})
}
