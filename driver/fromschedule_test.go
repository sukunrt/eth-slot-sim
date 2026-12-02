package driver_test

import (
	"maps"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/sukunrt/go-waggle/pollinate"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/topology"
)

// buildNode0 runs the config builder for node 0 over a throwaway 2-node netsim.
func buildNode0(t *testing.T, a *schedule.Assignment) *node.Node {
	t.Helper()
	nw := newNetsim(t, fixedParams(2, 1), topology.Groups{})
	nd, _ := driver.NewNodeFromSchedule(a, 0, nw.Host(0), nw, metrics.NewRecorder())
	return nd
}

// Under pq each hop verifies with the pq times: XMSS per signed message, and the aggregate
// and merged-proof times per aggregate.
func TestNewNodeFromSchedulePQVerifyTimes(t *testing.T) {
	a := &schedule.Assignment{
		Params:              schedule.Params{N: 2, Seed: 1, NumSlots: 1, AcSlotsPerFinalitySlot: 1},
		FinalitySubscribers: [][]int{{0, 1}},
		FinalitySubnetOf:    []int{0, 0},
		ValidatorsPerSubnet: []int{2},
		FinalityRoundOf:     []int{0, 0},
		Slots:               []schedule.SlotPlan{{Slot: 0}},
		Run:                 testRun(),
	}
	a.Run.DecoupledConsensus = config.DecoupledConsensus{Enabled: true,
		RoundAggregationFraction: 75}
	a.Run.PQ = config.PQ{Enabled: true, SignatureSize: 2404, ProofSize: 300_000,
		MergeMode: config.PQMergeProposer, InclusionDelaySlots: 2, MergeFanIn: 16,
		XMSSVerifyMs: 0.5, AggregateVerifyMs: 6, MergedVerifyMs: 9}
	ms := time.Millisecond
	if got, want := buildNode0(t, a).PerItem, map[node.Kind]time.Duration{
		node.KindAttestation: ms / 2, node.KindSyncMessage: ms / 2, node.KindACVote: ms / 2,
		node.KindFinalityAttestation: ms / 2, node.KindPTCVote: ms / 2,
		node.KindAggregate: 6 * ms, node.KindFinalityAggregate: 6 * ms,
		node.KindMergedAggregate: 9 * ms,
	}; !maps.Equal(got, want) {
		t.Fatalf("PerItem = %v, want %v", got, want)
	}
}

// An empty plan is block-only: attest/sync are forced off silently, so the builder does
// not index the zero view's duty slices (which would panic at slot 0).
func TestNewNodeFromScheduleEmptyPlanForcesEmitOff(t *testing.T) {
	a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1}, Run: testRun()}
	a.Run.Attestation.Enabled, a.Run.Sync.Enabled = true, true
	buildNode0(t, a)
}

// gossipsub_bandwidth_log is opt-in: only when set does the node get a bandwidth logger.
func TestNewNodeFromScheduleBandwidthLog(t *testing.T) {
	for _, on := range []bool{false, true} {
		a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1},
			Run: testRun()}
		a.Run.GossipsubBandwidthLog = on
		nd := buildNode0(t, a)
		if set := nd.BandwidthLogger != nil; set != on {
			t.Fatalf("gossipsub_bandwidth_log=%v: logger set = %v", on, set)
		}
	}
}

// transport: pollinate gives the node the Pollinate config: pollinate.DefaultConfig at the default
// knobs, and a piece about the size of the gossipsub message. gossipsub gives none.
func TestNewNodeFromSchedulePollinate(t *testing.T) {
	bls := pollinate.DefaultConfig()
	bls.SignatureSize = 232
	pq := pollinate.DefaultConfig()
	pq.RequestTimeout, pq.SyncTick, pq.SignatureSize = 2*time.Second, 0, 2000
	for _, tc := range []struct {
		name, transport string
		pq              bool
		set             func(*config.Pollinate)
		want            *node.PollinateConfig
	}{
		{"empty", "", false, nil, nil},
		{"gossipsub", config.TransportGossipsub, false, nil, nil},
		{"pollinate_bls", config.TransportPollinate, false, nil,
			&node.PollinateConfig{Protocol: bls, CommitteeSize: 6, NumSlots: 1}},
		{"pollinate_pq", config.TransportPollinate, true,
			func(p *config.Pollinate) { p.RequestTimeoutMs, p.SyncTickMs = 2000, 0 },
			&node.PollinateConfig{Protocol: pq, CommitteeSize: 6, NumSlots: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1, Sc: 6},
				Slots: []schedule.SlotPlan{{Slot: 0}}, Run: testRun()}
			a.Run.Attestation.Transport, a.Run.Pollinate = tc.transport, config.DefaultPollinate()
			if tc.set != nil {
				tc.set(&a.Run.Pollinate)
			}
			if tc.pq {
				a.Run.PQ = config.PQ{Enabled: true, SignatureSize: 2000, ProofSize: 300_000,
					MergeMode: config.PQMergeProposer, InclusionDelaySlots: 1, MergeFanIn: 16}
				a.Run.Attestation.Enabled = true
			}
			if got := buildNode0(t, a).Pollinate; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Pollinate = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// only maps to the runner's stages on the wire and keeps the node off the block topics; a full
// run maps to the zero value.
func TestNewNodeFromScheduleOnly(t *testing.T) {
	both := []string{config.OnlyAggregations, config.OnlyAttestations}
	for _, tc := range []struct {
		only []string
		want *driver.OnlyParams
	}{
		{nil, nil},
		{[]string{}, nil},
		{[]string{config.OnlyAttestations},
			&driver.OnlyParams{Attestations: true, AssumedParticipation: 0.5}},
		{[]string{config.OnlyAggregations},
			&driver.OnlyParams{Aggregates: true, AssumedParticipation: 0.5}},
		{both, &driver.OnlyParams{Attestations: true, Aggregates: true,
			AssumedParticipation: 0.5}},
	} {
		a := &schedule.Assignment{Params: schedule.Params{N: 2, Seed: 1, NumSlots: 1},
			Run: testRun()}
		a.Run.Only, a.Run.AssumedParticipation = tc.only, 0.5
		nw := newNetsim(t, fixedParams(2, 1), topology.Groups{})
		nd, r := driver.NewNodeFromSchedule(a, 0, nw.Host(0), nw, metrics.NewRecorder())
		if got := driver.OnlyOf(r); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("only %q: OnlyParams %+v, want %+v", tc.only, got, tc.want)
		}
		if nd.NoBlockTopics != (tc.want != nil) {
			t.Errorf("only %q: NoBlockTopics = %v", tc.only, nd.NoBlockTopics)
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
	nd := buildNode0(t, a)
	a = nil
	runtime.GC()
	if whole.Value() != nil {
		t.Fatal("the node or its runner holds the schedule")
	}
	runtime.KeepAlive(nd)
}
