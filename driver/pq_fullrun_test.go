package driver_test

import (
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/plan"
	"github.com/ethp2p/slot-sim/schedule"
)

// dcYAML is a small decoupled run; a pq or sync block may be appended.
const dcYAML = `
topology: {num_nodes: 12, degree: 4, seed: 3, super_node_fraction: 0.5}
attestation: {enabled: false, validators: 96}
data_columns: {num_columns: 8}
decoupled_consensus:
  ac_vote_size: 8
  ac_slots_per_finality_slot: 2
  fs_subnets: 4
  finality_attestation_aggregators: 2
  round_aggregation_fraction: 50
  fc_committees_per_subnet_per_slot: 2
epbs: {consensus_block_size: 4096, ptc_size: 8}
num_slots: 3
block_size: 4096
startup_seconds: 3
dial_stagger_seconds: 1
mesh_join_stagger_seconds: 1
drain_seconds: 12
seed: 4
`

// runConfig plans yaml into schedule.json and runs it through RunNode on simnet.
func runConfig(t *testing.T, yaml string,
	check func(t *testing.T, a *schedule.Assignment, clock *pubClock, runStart time.Time)) {
	t.Helper()
	c, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	p, err := plan.Build(c)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := p.Write(dir); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		a, err := schedule.Load(filepath.Join(dir, "schedule.json"))
		if err != nil {
			t.Fatal(err)
		}
		nw := fleetNetsim(t, a, netsim.Config{N: a.Params.N, P: 4, Seed: 1,
			MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond})
		clock := &pubClock{Recorder: metrics.NewRecorder(), at: map[metrics.MsgID]time.Time{}}
		runStart := runFleet(t, nw, a, clock)
		check(t, a, clock, runStart)
	})
}

// PQ end to end over simnet: a config goes through the plan into schedule.json, and RunNode (the
// path both backends take) runs it. Every round's FC attestations reach their subnet, and each
// proof aggregator publishes one merged aggregate that reaches every other node.
func TestPQFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := dcYAML + "pq: {merge_mode: proof_aggregators, inclusion_delay_slots: 2, " +
		"proof_size: 20000, " +
		"proof_aggregators: 2, merge_fan_in: 6, merge_due_ms: 11000}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		receivers := map[metrics.MsgID]map[int]bool{}
		for _, ar := range clock.Arrivals() {
			if ar.ID.Kind == node.KindMergedAggregate {
				if receivers[ar.ID] == nil {
					receivers[ar.ID] = map[int]bool{}
				}
				receivers[ar.ID][ar.Node] = true
			}
		}
		for slot := range a.Params.NumSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			aggs := a.Slots[slot].ProofAggregators
			if len(aggs) != 2 {
				t.Fatalf("slot %d proof aggregators %v, want 2", slot, aggs)
			}
			for _, agg := range aggs {
				id := metrics.MergedAggregateID(slot, agg)
				if _, ok := clock.at[id]; !ok {
					t.Errorf("slot %d: node %d published no merged aggregate", slot, agg)
				}
				if got := len(receivers[id]); got != a.Params.N-1 {
					t.Errorf("slot %d node %d merged aggregate reached %d nodes, want %d",
						slot, agg, got, a.Params.N-1)
				}
			}
		}
		if len(receivers) != 2*a.Params.NumSlots {
			t.Fatalf("%d merged aggregates arrived, want %d", len(receivers), 2*a.Params.NumSlots)
		}

		// Block n + 2 includes, by its proposer, the merged aggregate of round n with the most
		// bits: the bits of the FC aggregates its merge took.
		mergedBits := map[metrics.MsgID]int{}
		for _, m := range clock.Merges() {
			n := 0
			for _, in := range m.Inputs {
				n += ones(clock.Bits(metrics.FinalityAggregateID(m.Round, in.Committee,
					in.Aggregator)))
			}
			mergedBits[metrics.MergedAggregateID(m.Round, m.Node)] = n
		}
		incs := clock.Inclusions()
		if len(incs) != a.Params.NumSlots-2 {
			t.Fatalf("inclusions %+v, want one per block 2..%d", incs, a.Params.NumSlots-1)
		}
		for _, in := range incs {
			if in.ID.Kind != node.KindMergedAggregate || in.Node != a.Slots[in.Slot].Proposer ||
				in.ID.Slot != in.Slot-2 {
				t.Fatalf("inclusion %+v: want a round %d merged aggregate by proposer %d",
					in, in.Slot-2, a.Slots[in.Slot].Proposer)
			}
			for id, n := range mergedBits {
				if id.Slot == in.ID.Slot && n > mergedBits[in.ID] {
					t.Errorf("block %d includes %+v (%d bits), not %+v (%d bits)", in.Slot,
						in.ID, mergedBits[in.ID], id, n)
				}
			}
		}
	})
}

// The proposer merge end to end: the proposer of slot n + 2 merges round n's FC aggregates
// into its consensus block. In this small run every merge holds all 8 committees and ends by
// its block instant; every consensus block reaches every other node, and nothing is gossiped as
// a merged aggregate.
func TestPQProposerFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := strings.Replace(dcYAML, "num_slots: 3", "num_slots: 4", 1) +
		"pq: {merge_mode: proposer, inclusion_delay_slots: 2, proof_size: 20000, " +
		"merge_fan_in: 16}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		runStart time.Time) {
		slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
		merges := clock.Merges()
		if len(merges) != a.Params.NumSlots-2 {
			t.Fatalf("merges %+v, want one per round 0..%d", merges, a.Params.NumSlots-3)
		}
		for _, m := range merges {
			if m.Node != a.Slots[m.Round+2].Proposer || m.Committees != 8 || m.Total != 8 ||
				m.End.After(m.Due) ||
				!m.RoundStart.Equal(runStart.Add(time.Duration(m.Round)*slotDur)) {
				t.Errorf("merge %+v: want slot %d's proposer %d, 8 of 8, ending by due",
					m, m.Round+2, a.Slots[m.Round+2].Proposer)
			}
		}
		blockReceivers := map[int]map[int]bool{}
		for _, ar := range clock.Arrivals() {
			switch ar.ID.Kind {
			case node.KindMergedAggregate:
				t.Fatalf("merged aggregate gossiped under the proposer merge: %+v", ar)
			case node.KindConsensusBlock:
				if blockReceivers[ar.ID.Slot] == nil {
					blockReceivers[ar.ID.Slot] = map[int]bool{}
				}
				blockReceivers[ar.ID.Slot][ar.Node] = true
			}
		}
		// Block n + 2 includes, by its proposer, exactly the FC aggregates its merge of round n
		// took.
		want := map[metrics.Inclusion]bool{}
		for _, m := range merges {
			for _, in := range m.Inputs {
				want[metrics.Inclusion{Node: m.Node, Slot: m.Round + 2,
					ID: metrics.FinalityAggregateID(m.Round, in.Committee, in.Aggregator)}] = true
			}
		}
		incs := clock.Inclusions()
		if len(incs) != len(want) {
			t.Fatalf("%d inclusions, want %d", len(incs), len(want))
		}
		for _, in := range incs {
			if !want[in] {
				t.Errorf("inclusion %+v not a merged input", in)
			}
		}
		for slot := range a.Params.NumSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			if got := len(blockReceivers[slot]); got != a.Params.N-1 {
				t.Errorf("slot %d consensus block reached %d nodes, want %d", slot, got,
					a.Params.N-1)
			}
		}
	})
}

// legacyPQYAML is legacyYAML with four slots, so blocks 2 and 3 include rounds 0 and 1, and a
// sync committee, which under pq sends messages and no contributions.
var legacyPQYAML = strings.Replace(legacyYAML, "num_slots: 3", "num_slots: 4", 1) +
	"sync: {size: 6, subnets: 2}\n"

// PQ on legacy attestations: aggregators prove, each proof aggregator merges the slot's 4
// committees and gossips one merged aggregate to every other node, and block n + 2 includes the
// merged aggregate of slot n with the most bits. Sync members vote; nobody contributes.
func TestLegacyPQFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := legacyPQYAML + "pq: {merge_mode: proof_aggregators, inclusion_delay_slots: 2, " +
		"proof_size: 20000, proof_aggregators: 2, merge_fan_in: 4, merge_due_ms: 11000}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		receivers := map[metrics.MsgID]map[int]bool{}
		for _, ar := range clock.Arrivals() {
			switch ar.ID.Kind {
			case node.KindMergedAggregate:
				if receivers[ar.ID] == nil {
					receivers[ar.ID] = map[int]bool{}
				}
				receivers[ar.ID][ar.Node] = true
			case node.KindSyncContribution:
				t.Fatalf("sync contribution under pq: %+v", ar)
			}
		}
		for slot := range a.Params.NumSlots {
			assertSyncCoverageNoLeakage(t, a, clock.Recorder, slot)
			for _, agg := range a.Slots[slot].ProofAggregators {
				id := metrics.MergedAggregateID(slot, agg)
				if got := len(receivers[id]); got != a.Params.N-1 {
					t.Errorf("slot %d node %d merged aggregate reached %d nodes, want %d",
						slot, agg, got, a.Params.N-1)
				}
			}
		}
		if len(receivers) != 2*a.Params.NumSlots {
			t.Fatalf("%d merged aggregates arrived, want %d", len(receivers), 2*a.Params.NumSlots)
		}
		mergedBits := map[metrics.MsgID]int{}
		for _, m := range clock.Merges() {
			if m.Committees != 4 || m.Total != 4 {
				t.Errorf("merge %+v: want 4 of 4 committees", m)
			}
			n := 0
			for _, in := range m.Inputs {
				n += ones(clock.Bits(metrics.AggregateID(m.Round, in.Committee, in.Aggregator)))
			}
			mergedBits[metrics.MergedAggregateID(m.Round, m.Node)] = n
		}
		incs := clock.Inclusions()
		if len(incs) != a.Params.NumSlots-2 {
			t.Fatalf("inclusions %+v, want one per block 2..%d", incs, a.Params.NumSlots-1)
		}
		for _, in := range incs {
			if in.ID.Kind != node.KindMergedAggregate || in.Node != a.Slots[in.Slot].Proposer ||
				in.ID.Slot != in.Slot-2 || mergedBits[in.ID] == 0 {
				t.Fatalf("inclusion %+v: want a slot %d merged aggregate by proposer %d",
					in, in.Slot-2, a.Slots[in.Slot].Proposer)
			}
			for id, n := range mergedBits {
				if id.Slot == in.ID.Slot && n > mergedBits[in.ID] {
					t.Errorf("block %d includes %+v (%d bits), not %+v (%d bits)", in.Slot,
						in.ID, mergedBits[in.ID], id, n)
				}
			}
		}
	})
}

// The proposer merge on legacy attestations: the proposer of slot n + 2 merges slot n's 4
// committees by its block instant, and its block includes exactly the aggregates it merged.
func TestLegacyPQProposerFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := legacyPQYAML + "pq: {merge_mode: proposer, inclusion_delay_slots: 2, " +
		"proof_size: 20000, merge_fan_in: 16}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		runStart time.Time) {
		slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
		merges := clock.Merges()
		if len(merges) != a.Params.NumSlots-2 {
			t.Fatalf("merges %+v, want one per slot 0..%d", merges, a.Params.NumSlots-3)
		}
		want := map[metrics.Inclusion]bool{}
		for _, m := range merges {
			if m.Node != a.Slots[m.Round+2].Proposer || m.Committees != 4 || m.Total != 4 ||
				m.End.After(m.Due) ||
				!m.RoundStart.Equal(runStart.Add(time.Duration(m.Round)*slotDur)) {
				t.Errorf("merge %+v: want slot %d's proposer %d, 4 of 4, ending by due",
					m, m.Round+2, a.Slots[m.Round+2].Proposer)
			}
			for _, in := range m.Inputs {
				want[metrics.Inclusion{Node: m.Node, Slot: m.Round + 2,
					ID: metrics.AggregateID(m.Round, in.Committee, in.Aggregator)}] = true
			}
		}
		incs := clock.Inclusions()
		if len(incs) != len(want) {
			t.Fatalf("%d inclusions, want %d", len(incs), len(want))
		}
		for _, in := range incs {
			if !want[in] {
				t.Errorf("inclusion %+v not a merged input", in)
			}
		}
		for _, ar := range clock.Arrivals() {
			if ar.ID.Kind == node.KindMergedAggregate {
				t.Fatalf("merged aggregate gossiped under the proposer merge: %+v", ar)
			}
		}
	})
}

// PQ with sync on decoupled consensus: sync messages reach their subnets, nobody contributes,
// the finality chain runs, and the proposer of slot n + 2 merges round n.
func TestDecoupledSyncPQFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := strings.Replace(dcYAML, "num_slots: 3", "num_slots: 4", 1) +
		"sync: {size: 6, subnets: 2}\n" +
		"pq: {merge_mode: proposer, inclusion_delay_slots: 2, proof_size: 20000, " +
		"merge_fan_in: 16}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		for _, ar := range clock.Arrivals() {
			if ar.ID.Kind == node.KindSyncContribution {
				t.Fatalf("sync contribution under pq: %+v", ar)
			}
		}
		for slot := range a.Params.NumSlots {
			assertSyncCoverageNoLeakage(t, a, clock.Recorder, slot)
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
		if got := len(clock.Merges()); got != a.Params.NumSlots-2 {
			t.Fatalf("%d merges, want %d", got, a.Params.NumSlots-2)
		}
		if len(clock.Inclusions()) == 0 {
			t.Fatal("no inclusions")
		}
	})
}

// PQ on legacy attestations with data columns: the columns reach their custodians, each merged
// aggregate reaches every other node, and blocks 2 and 3 each include one.
func TestLegacyColumnsPQFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := strings.NewReplacer("data_columns: {enabled: false}", "data_columns: {num_columns: 8}",
		"num_slots: 3", "num_slots: 4").Replace(legacyYAML) +
		"pq: {merge_mode: proof_aggregators, inclusion_delay_slots: 2, proof_size: 20000, " +
		"proof_aggregators: 2, merge_fan_in: 4, merge_due_ms: 11000}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		columns := 0
		receivers := map[metrics.MsgID]map[int]bool{}
		for _, ar := range clock.Arrivals() {
			switch ar.ID.Kind {
			case node.KindColumn:
				columns++
			case node.KindMergedAggregate:
				if receivers[ar.ID] == nil {
					receivers[ar.ID] = map[int]bool{}
				}
				receivers[ar.ID][ar.Node] = true
			}
		}
		if columns == 0 {
			t.Fatal("no columns arrived")
		}
		if len(receivers) != 2*a.Params.NumSlots {
			t.Fatalf("%d merged aggregates arrived, want %d", len(receivers), 2*a.Params.NumSlots)
		}
		for id, nodes := range receivers {
			if len(nodes) != a.Params.N-1 {
				t.Errorf("%+v reached %d nodes, want %d", id, len(nodes), a.Params.N-1)
			}
		}
		for _, in := range clock.Inclusions() {
			if in.ID.Kind != node.KindMergedAggregate || in.ID.Slot != in.Slot-2 {
				t.Fatalf("inclusion %+v: want a slot %d merged aggregate", in, in.Slot-2)
			}
		}
		if got := len(clock.Inclusions()); got != a.Params.NumSlots-2 {
			t.Fatalf("%d inclusions, want %d", got, a.Params.NumSlots-2)
		}
	})
}
