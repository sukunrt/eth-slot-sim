package driver_test

import (
	"slices"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// pollinateYAML is a PQ attestation-only run on Pollinate. A node subscribes 2 of the 4 subnets,
// so it publishes some duties on subnets it only joined.
const pollinateYAML = `
topology: {num_nodes: 12, degree: 4, seed: 3, super_node_fraction: 0.5}
attestation: {validators: 96, committees: 4, committee_size: 6, subnet_count: 4,
  subnets_per_node: 2, subscribe_floor: 4, transport: pollinate}
data_columns: {enabled: false}
pq: {merge_mode: proposer, inclusion_delay_slots: 1}
only: [attestations]
num_slots: 3
startup_seconds: 3
dial_stagger_seconds: 1
mesh_join_stagger_seconds: 1
drain_seconds: 12
seed: 4
`

// Every attestation reaches exactly its subnet's subscribers over Pollinate, also the duties
// published on a subnet the node only joined.
func TestPollinateAttestations(t *testing.T) {
	runConfig(t, pollinateYAML, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		assertOnlyKinds(t, clock, node.KindAttestation)
		want, joinOnly := 0, 0
		for _, sp := range a.Slots {
			for _, seats := range sp.Committees {
				for _, ref := range seats {
					want++
					if !slices.Contains(a.SubnetSubscribers[ref.Subnet], ref.Node) {
						joinOnly++
					}
				}
			}
		}
		if joinOnly == 0 {
			t.Fatal("no duty on a subnet its node does not subscribe")
		}
		if got := assertNoBlockVotes(t, clock, node.KindAttestation); got != want {
			t.Fatalf("%d attestations published, want the plan's %d", got, want)
		}
		for slot := range a.Params.NumSlots {
			assertCoverageNoLeakage(t, a, clock.Recorder, slot)
		}
	})
}
