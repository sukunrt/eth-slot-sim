package driver_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// buildNode0 runs the config builder for node 0 over a throwaway 2-node netsim.
func buildNode0(t *testing.T, a *schedule.Assignment) (*node.Node, error) {
	t.Helper()
	nw, err := netsim.New(netsim.Config{
		N: 2, P: 1, Seed: 1, MinLatency: time.Millisecond, MaxLatency: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("netsim: %v", err)
	}
	t.Cleanup(nw.Close)
	nd, _, err := driver.NewNodeFromSchedule(a, 0, nw.Host(0), nw, metrics.NewRecorder())
	return nd, err
}

// The cross-checks that used to be scattered over the Shadow binary's flag parsing (and
// its settle-window assertion) are one set of errors on the schedule's run section.
func TestNewNodeFromScheduleRejects(t *testing.T) {
	decoupledPlan := func() *schedule.Assignment {
		return &schedule.Assignment{
			Params:              schedule.Params{N: 2, Seed: 1, NumSlots: 1, AcSlotsPerFinalitySlot: 1},
			FinalitySubscribers: [][]int{{0, 1}},
			FinalitySubnetOf:    []int{0, 0},
			ValidatorsPerSubnet: []int{2},
			Slots:               []schedule.SlotPlan{{Slot: 0}},
			Run:                 testRun(),
		}
	}
	cases := []struct {
		name string
		want string
		mut  func(*schedule.Assignment)
	}{
		{"settle window", "must exceed mesh_join_stagger_ms", func(a *schedule.Assignment) {
			a.Run.StartupMs = a.Run.MeshJoinStaggerMs
		}},
		{"decoupled without a plan", "no finality chain", func(a *schedule.Assignment) {
			a.Run.Decoupled, a.Run.K, a.Run.FCVoteOffsetMs, a.Run.FCAggFraction = true, 1, 100, 50
			a.FinalitySubscribers, a.FinalitySubnetOf = nil, nil
		}},
		{"variant mismatch", "fc_segregated", func(a *schedule.Assignment) {
			a.Run.Decoupled, a.Run.K, a.Run.FCVoteOffsetMs = true, 1, 100
			a.Run.FCSegregated, a.Run.FCRoundAggFraction = true, 67
		}},
		{"segregated without decoupled", "needs decoupled", func(a *schedule.Assignment) {
			a.Run.FCSegregated = true
		}},
		{"partial without a flood", "needs attest or decoupled", func(a *schedule.Assignment) {
			a.Run.Transport = "partial"
		}},
		{"epbs without a block size", "consensus_block_size", func(a *schedule.Assignment) {
			a.Run.EPBS = true
		}},
		{"unknown transport", "want classic or partial", func(a *schedule.Assignment) {
			a.Run.Transport = "quic"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := decoupledPlan()
			tc.mut(a)
			_, err := buildNode0(t, a)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

// An empty plan is block-only: attest/sync are forced off silently, so the builder does
// not index the zero view's duty slices (which would panic at slot 0).
func TestNewNodeFromScheduleEmptyPlanForcesEmitOff(t *testing.T) {
	a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1}, Run: testRun()}
	a.Run.Attest, a.Run.Sync = true, true
	if _, err := buildNode0(t, a); err != nil {
		t.Fatalf("block-only build: %v", err)
	}
}

// gossipsub_bandwidth_log is opt-in: only when set does the node get a bandwidth logger.
func TestNewNodeFromScheduleBandwidthLog(t *testing.T) {
	for _, on := range []bool{false, true} {
		a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1},
			Run: testRun()}
		a.Run.GossipsubBandwidthLog = on
		nd, err := buildNode0(t, a)
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		if set := nd.BandwidthLogger != nil; set != on {
			t.Fatalf("gossipsub_bandwidth_log=%v: logger set = %v", on, set)
		}
	}
}
