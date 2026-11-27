package schedule

import "sync"

// The finality position space: a finality attestation's committee position is the rank of its
// validator among the ascending validators of its cell (it deals the FC committees and the
// stagger buckets). The cell is the subnet's whole per-validator draw in
// base mode, the (subnet, round) intersection under segregation. Derived purely from
// FinalitySubnetOf (+ FinalityRoundOf), so the planner and the nodes agree by construction
// with no schedule.json change; cell sizes equal the carried ValidatorsPerSubnet /
// ValidatorsPerRoundSubnet counts (pinned by position_test.go).
type finalityRanks struct {
	once  sync.Once
	cells [][][]int // [subnet][round] → ascending validator ids (a single round in base mode)
	pos   []int     // [val] → rank within its cell
}

// finalityRanks builds (once) and returns the cell and rank tables. Iterating validators in
// ascending id order makes each cell ascending and the rank its append index.
func (a *Assignment) finalityRanks() ([][][]int, []int) {
	r := &a.ranks
	r.once.Do(func() {
		rounds := 1
		if a.Segregated() {
			rounds = a.Params.AcSlotsPerFinalitySlot
		}
		subnets := 0
		for _, s := range a.FinalitySubnetOf {
			subnets = max(subnets, s+1)
		}
		r.cells = make([][][]int, subnets)
		for s := range r.cells {
			r.cells[s] = make([][]int, rounds)
		}
		r.pos = make([]int, len(a.FinalitySubnetOf))
		for val, s := range a.FinalitySubnetOf {
			round := 0
			if a.Segregated() {
				round = a.FinalityRoundOf[val]
			}
			r.pos[val] = len(r.cells[s][round])
			r.cells[s][round] = append(r.cells[s][round], val)
		}
	})
	return r.cells, r.pos
}

// round reduces a finality group key to its rank-table round: group % k under segregation
// (every AC slot is a round), the single row 0 in base mode (the key is the finality slot).
func (a *Assignment) round(group int) int {
	if a.Segregated() {
		return group % a.Params.AcSlotsPerFinalitySlot
	}
	return 0
}

// FinalityPosition returns val's finality-attestation committee position — its rank within its
// (subnet[, round]) cell. -1 when val is out of range.
func (a *Assignment) FinalityPosition(val int) int {
	_, pos := a.finalityRanks()
	if val < 0 || val >= len(pos) {
		return -1
	}
	return pos[val]
}

// FinalityCellSize returns the attesting population of one (subnet, group key) cell. 0 when out
// of range.
func (a *Assignment) FinalityCellSize(subnet, group int) int {
	cells, _ := a.finalityRanks()
	if subnet < 0 || subnet >= len(cells) {
		return 0
	}
	return len(cells[subnet][a.round(group)])
}
