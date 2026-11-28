package driver_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/schedule"
)

// Decoupled consensus without supernodes: no full-custody backbone, every node custodies 2 of 8
// columns and proposes in turn. Each proposer publishes the columns it does not custody by
// fanout; every column still reaches exactly its custodians, and every round's FC attestations
// their subnet.
func TestDecoupledWithoutSupernodesFromConfig(t *testing.T) {
	yaml := strings.NewReplacer(
		"super_node_fraction: 0.5", "super_node_fraction: 0",
		"data_columns: {num_columns: 8}", "data_columns: {num_columns: 8, custody_floor: 2}",
	).Replace(dcYAML)
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		if len(a.FullCustody) != 0 {
			t.Fatalf("full_custody = %v, want none", a.FullCustody)
		}
		fanout := false
		for slot := range a.Params.NumSlots {
			p := a.Slots[slot].Proposer
			fanout = fanout || len(a.Node(p).CustodyColumns) < a.NumColumns
			assertColumnCoverageNoLeakage(t, a, clock.Recorder, slot)
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
		if !fanout {
			t.Fatal("every proposer custodies every column: the fanout path is not exercised")
		}
		if !slices.ContainsFunc(a.Slots, func(s schedule.SlotPlan) bool { return s.Proposer != 0 }) {
			t.Fatal("proposers do not rotate over the nodes")
		}
	})
}
