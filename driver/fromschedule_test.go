package driver_test

import (
	"maps"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"weak"

	"github.com/ethp2p/slot-sim/config"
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

// staggerRun is a valid stagger section: 75% of 12s − 2s tail ⇒ buckets 0..6 at 1s steps.
func staggerRun() config.DecoupledConsensus {
	return config.DecoupledConsensus{Enabled: true, RoundAggregationFraction: 75,
		FCAttestationStagger: true, FCAttestationStaggerTailMs: 2000,
		FCAttestationStaggerStepMs: 1000}
}

func pqRun() config.PQ {
	return config.PQ{Enabled: true, SignatureSize: 2404, ProofSize: 300_000,
		MergeMode: config.PQMergeProofAggregators, InclusionDelaySlots: 2, XMSSVerifyMs: 0.5,
		AggregateVerifyMs: 6, MergedVerifyMs: 9}
}

// committeesPlan makes decoupledPlan an FC-committees plan: X = 2 over its one subnet.
func committeesPlan(a *schedule.Assignment) {
	a.Run.DecoupledConsensus = config.DecoupledConsensus{Enabled: true,
		RoundAggregationFraction: 75, FCCommitteesPerSubnetPerSlot: 2}
	a.Params.FCCommitteesPerSubnetPerSlot = 2
	a.Slots[0].FinalityAttestationBuckets = [][]int{{0, 1}}
	a.Slots[0].FinalityAggregators = [][]schedule.AttesterRef{
		{{Node: 0, Val: 0, Subnet: 0}}, {{Node: 1, Val: 1, Subnet: 0}}}
}

// The cross-checks that used to be scattered over the Shadow binary's flag parsing (and
// its settle-window assertion) are one set of errors on the schedule's run section.
func TestNewNodeFromScheduleRejects(t *testing.T) {
	decoupledPlan := func() *schedule.Assignment {
		a := &schedule.Assignment{
			Params:              schedule.Params{N: 2, Seed: 1, NumSlots: 1, AcSlotsPerFinalitySlot: 1},
			FinalitySubscribers: [][]int{{0, 1}},
			FinalitySubnetOf:    []int{0, 0},
			ValidatorsPerSubnet: []int{2},
			FinalityRoundOf:     []int{0, 0},
			Slots:               []schedule.SlotPlan{{Slot: 0}},
			Run:                 testRun(),
		}
		a.Slots[0].FinalityAttestationBuckets = [][]int{{0, 6}}
		return a
	}
	cases := []struct {
		name string
		want string
		mut  func(*schedule.Assignment)
	}{
		{"settle window", "must exceed mesh_join_stagger_seconds", func(a *schedule.Assignment) {
			a.Run.StartupSeconds = a.Run.MeshJoinStaggerSeconds
		}},
		{"decoupled without a plan", "no finality chain", func(a *schedule.Assignment) {
			a.Run.DecoupledConsensus = config.DecoupledConsensus{Enabled: true,
				FCAttestationOffsetMs: 100, RoundAggregationFraction: 50}
			a.FinalitySubscribers, a.FinalitySubnetOf = nil, nil
		}},
		{"epbs without a block size", "consensus_block_size", func(a *schedule.Assignment) {
			a.Run.EPBS.Enabled = true
		}},
		{"stagger without the draw", "finality_attestation_buckets", func(a *schedule.Assignment) {
			a.Run.DecoupledConsensus = staggerRun()
			a.Slots[0].FinalityAttestationBuckets = nil
		}},
		{"draw without the stagger", "finality_attestation_buckets", func(a *schedule.Assignment) {
			a.Run.DecoupledConsensus.Enabled = true
			a.Run.DecoupledConsensus.RoundAggregationFraction = 75
		}},
		{"stagger without a step", "step_ms", func(a *schedule.Assignment) {
			a.Run.DecoupledConsensus = staggerRun()
			a.Run.DecoupledConsensus.FCAttestationStaggerStepMs = 0
		}},
		// 75% of 12s − 2s tail = 7s: bucket 7 publishes at 7s, on the bound.
		{"bucket past the tail", "not before 7s", func(a *schedule.Assignment) {
			a.Run.DecoupledConsensus = staggerRun()
			a.Slots[0].FinalityAttestationBuckets = [][]int{{0, 7}}
		}},
		{"committees not in the plan", "the plan has 1", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Params.FCCommitteesPerSubnetPerSlot = 0
		}},
		{"committees without the draw", "finality_attestation_buckets",
			func(a *schedule.Assignment) {
				committeesPlan(a)
				a.Slots[0].FinalityAttestationBuckets = nil
			}},
		{"committees with the stagger", "excludes fc_attestation_stagger",
			func(a *schedule.Assignment) {
				committeesPlan(a)
				a.Run.DecoupledConsensus.FCAttestationStagger = true
			}},
		{"committee position past X", "committee position 2", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Slots[0].FinalityAttestationBuckets = [][]int{{0, 2}}
		}},
		{"aggregators per subnet", "want 2 committees", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Slots[0].FinalityAggregators = a.Slots[0].FinalityAggregators[:1]
		}},
		{"pq without votes", "no attestations and is not decoupled",
			func(a *schedule.Assignment) {
				a.Run.PQ = pqRun()
			}},
		{"pq with sync aggregators", "draws sync aggregators", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Run.PQ = pqRun()
			a.Run.Sync.Enabled = true
			a.SyncSubscribers = [][]int{{0, 1}}
			a.Slots[0].SyncAggregators = [][]int{{0}}
		}},
		{"proof aggregators without pq", "pq is off", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Params.ProofAggregators = 1
		}},
		{"proof aggregators without a fan-in", "merge_fan_in", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Params.ProofAggregators = 1
			a.Run.PQ = pqRun()
		}},
		{"pq without a merge mode", "merge_mode", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Run.PQ = pqRun()
			a.Run.PQ.MergeMode = ""
		}},
		{"proposer merge with proof aggregators", "draws proof aggregators",
			func(a *schedule.Assignment) {
				committeesPlan(a)
				a.Params.ProofAggregators = 1
				a.Run.PQ = pqRun()
				a.Run.PQ.MergeMode, a.Run.PQ.MergeFanIn, a.Run.PQ.InclusionDelaySlots =
					config.PQMergeProposer, 16, 2
			}},
		{"proposer merge without a delay", "inclusion_delay_slots", func(a *schedule.Assignment) {
			committeesPlan(a)
			a.Run.PQ = pqRun()
			a.Run.PQ.MergeMode, a.Run.PQ.MergeFanIn = config.PQMergeProposer, 16
			a.Run.PQ.InclusionDelaySlots = 0
		}},
		{"aggregator merge without a delay", "inclusion_delay_slots",
			func(a *schedule.Assignment) {
				committeesPlan(a)
				a.Run.PQ = pqRun()
				a.Run.PQ.InclusionDelaySlots = 0
			}},
		{"aggregator merge after the block", "not before the block",
			func(a *schedule.Assignment) {
				committeesPlan(a)
				a.Run.PQ = pqRun()
				a.Run.PQ.MergeDueMs = 100_000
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
	t.Run("valid stagger", func(t *testing.T) {
		a := decoupledPlan()
		a.Run.DecoupledConsensus = staggerRun()
		if _, err := buildNode0(t, a); err != nil {
			t.Fatalf("err = %v, want nil (bucket 6 publishes before 7s)", err)
		}
	})
	t.Run("valid committees", func(t *testing.T) {
		a := decoupledPlan()
		committeesPlan(a)
		if _, err := buildNode0(t, a); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
	})
	t.Run("valid pq", func(t *testing.T) {
		a := decoupledPlan()
		committeesPlan(a)
		a.Run.PQ = pqRun()
		nd, err := buildNode0(t, a)
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		ms := time.Millisecond
		if got, want := nd.PerItem, map[node.Kind]time.Duration{
			node.KindAttestation: ms / 2, node.KindSyncMessage: ms / 2, node.KindACVote: ms / 2,
			node.KindFinalityAttestation: ms / 2, node.KindPTCVote: ms / 2,
			node.KindAggregate: 6 * ms, node.KindFinalityAggregate: 6 * ms,
			node.KindMergedAggregate: 9 * ms,
		}; !maps.Equal(got, want) {
			t.Fatalf("PerItem = %v, want %v", got, want)
		}
	})
}

// An empty plan is block-only: attest/sync are forced off silently, so the builder does
// not index the zero view's duty slices (which would panic at slot 0).
func TestNewNodeFromScheduleEmptyPlanForcesEmitOff(t *testing.T) {
	a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1}, Run: testRun()}
	a.Run.Attestation.Enabled, a.Run.Sync.Enabled = true, true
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

// A built node holds its own view, not the schedule: under Shadow every process loads the
// whole schedule, and RunNode drops it after the build.
func TestBuiltNodeDoesNotHoldTheSchedule(t *testing.T) {
	a, err := schedule.Load(filepath.Join("..", "schedule", "testdata", "run_schedule.json"))
	if err != nil {
		t.Fatal(err)
	}
	whole := weak.Make(a)
	nd, err := buildNode0(t, a)
	if err != nil {
		t.Fatal(err)
	}
	a = nil
	runtime.GC()
	if whole.Value() != nil {
		t.Fatal("the node or its runner holds the schedule")
	}
	runtime.KeepAlive(nd)
}
