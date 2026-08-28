package driver_test

import (
	"slices"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/schedule"
)

// oneCommitteeColumns extends oneCommittee with a full-custody proposer (node 0, outside the
// committee) that originates every column, and makes the committee's attesters custody all
// numColumns columns — so the gate (vote block iff block AND all custody columns) can be
// exercised against the attestation vote.
func oneCommitteeColumns(n int, attesters []int, numColumns int) *schedule.Assignment {
	a := oneCommittee(n, attesters)
	a.NumColumns = numColumns
	a.FullCustody = []int{0} // node 0: the full-custody proposer / relay backbone
	custodiers := append([]int{0}, attesters...)
	slices.Sort(custodiers)
	cols := make([][]int, numColumns)
	for i := range cols {
		cols[i] = slices.Clone(custodiers)
	}
	a.ColumnSubscribers = cols
	a.Slots[0].Proposer = 0
	return a
}

// dropColumnTo installs a test-only OnReceive filter on node victim that holds back column
// col (mirroring buildScenario's suppressBlock) — so the victim never completes custody.
func dropColumnTo(s *scenario, victim, col int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindColumn && int(rec.Obj.(*pb.Column).Column) == col {
			return
		}
		orig(rec)
	}
}
