package driver_test

import (
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// legacyYAML is a small legacy run: 4 committees of 6 with aggregators, three slots, so blocks 1
// and 2 include the aggregates of slots 0 and 1. The epbs line is appended.
const legacyYAML = `
topology: {num_nodes: 12, degree: 4, seed: 3, super_node_fraction: 0.5}
attestation: {validators: 96, committees: 4, committee_size: 6, subnet_count: 4,
  subnets_per_node: 2, subscribe_floor: 4, target_aggregators: 2}
data_columns: {enabled: false}
num_slots: 3
block_size: 4096
startup_seconds: 3
dial_stagger_seconds: 1
mesh_join_stagger_seconds: 1
drain_seconds: 12
seed: 4
`

// assertInclusions: the block of each slot s ≥ d includes, by its proposer, one aggregate of kind
// from slot s − d for each committee that has one published, and that one has the most bits of
// the committee's aggregates (all arrive before the block here).
func assertInclusions(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, kind node.Kind,
	d int) {
	t.Helper()
	best := map[[2]int]int{} // (slot, committee) → the most bits
	for _, p := range rec.Publishes() {
		if p.ID.Kind == kind {
			k := [2]int{p.ID.Slot, p.ID.Subnet}
			best[k] = max(best[k], ones(p.Bits))
		}
	}
	got := map[[2]int]bool{}
	for _, in := range rec.Inclusions() {
		if in.ID.Kind != kind {
			continue
		}
		k := [2]int{in.ID.Slot, in.ID.Subnet}
		if in.Node != a.Slots[in.Slot].Proposer || in.ID.Slot != in.Slot-d || got[k] {
			t.Fatalf("inclusion %+v: want one per committee of slot %d, by proposer %d",
				in, in.Slot-d, a.Slots[in.Slot].Proposer)
		}
		got[k] = true
		if n := ones(rec.Bits(in.ID)); n != best[k] || n == 0 {
			t.Errorf("inclusion %+v has %d bits, want the most, %d", in, n, best[k])
		}
	}
	for k := range best {
		if k[0]+d < a.Params.NumSlots && !got[k] {
			t.Errorf("slot %d committee %d: no aggregate included in block %d", k[0], k[1], k[0]+d)
		}
	}
	if len(got) == 0 {
		t.Fatal("no inclusions")
	}
}

// Legacy aggregates go into the next block, with ePBS (the consensus block) and without.
func TestLegacyInclusionFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	for name, epbs := range map[string]string{
		"epbs":    "epbs: {consensus_block_size: 2048, ptc_size: 0}\n",
		"no_epbs": "epbs: {enabled: false}\n",
	} {
		t.Run(name, func(t *testing.T) {
			runPQConfig(t, legacyYAML+epbs, func(t *testing.T, a *schedule.Assignment,
				clock *pubClock, _ time.Time) {
				assertInclusions(t, a, clock.Recorder, node.KindAggregate, 1)
			})
		})
	}
}

// BLS FC aggregates of round n go into block n + 1.
func TestBLSFCInclusionFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	runPQConfig(t, pqFullRunYAML, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		assertInclusions(t, a, clock.Recorder, node.KindFinalityAggregate, 1)
		for _, in := range clock.Inclusions() {
			if in.ID.Kind != node.KindFinalityAggregate {
				t.Fatalf("inclusion %+v under BLS, want only FC aggregates", in)
			}
		}
	})
}
