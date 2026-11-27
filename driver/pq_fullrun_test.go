package driver_test

import (
	"path/filepath"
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

const pqFullRunYAML = `
topology: {num_nodes: 12, degree: 4, seed: 3, super_node_fraction: 0.5}
attestation: {enabled: false, validators: 96}
data_columns: {num_columns: 8}
decoupled_consensus:
  ac_vote_size: 8
  ac_slots_per_finality_slot: 2
  fs_subnets: 4
  finality_attestation_aggregators: 2
  validator_segregation: true
  round_aggregation_fraction: 50
  fc_committees_per_subnet_per_slot: 2
epbs: {consensus_block_size: 4096, ptc_size: 8}
pq:
  merge_mode: proof_aggregators
  proof_size: 20000
  proof_aggregators: 2
  merge_fan_in: 6
  merge_due_ms: 11000
num_slots: 3
block_size: 4096
startup_seconds: 3
dial_stagger_seconds: 1
mesh_join_stagger_seconds: 1
drain_seconds: 12
seed: 4
`

// PQ end to end over simnet: a config goes through the plan into schedule.json, and RunNode (the
// path both backends take) runs it. Every round's FC attestations reach their subnet, and each
// proof aggregator publishes one merged aggregate that reaches every other node.
func TestPQFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	c, err := config.Parse([]byte(pqFullRunYAML))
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
		runFleet(t, nw, a, clock)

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
	})
}
