package schedule

import (
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/ethp2p/slot-sim/config"
)

// The contract test: a schedule.json that the planner produced unmarshals into the Go
// structs and the accessors agree with the raw data. A renamed/missing field would leave a
// struct field zero and the self-consistency checks would fail.
func TestLoadFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	// Knobs survived the round-trip (catches field-name drift).
	if a.Params.N != 6 || a.Params.V != 12 || a.Params.C != 2 || a.Params.Sc != 3 {
		t.Fatalf("params = %+v, want n6 v12 c2 sc3", a.Params)
	}
	if a.Params.SubscribeFloor != 2 || a.Params.NumSlots != 1 {
		t.Fatalf("params = %+v, want floor2 slots1", a.Params)
	}

	// Subscribe set: C subnets, each ≥ floor distinct sorted nodes, in range.
	if len(a.SubnetSubscribers) != a.Params.C {
		t.Fatalf("subnet_subscribers len %d, want %d", len(a.SubnetSubscribers), a.Params.C)
	}
	for subnet, members := range a.SubnetSubscribers {
		if len(members) < min(a.Params.SubscribeFloor, a.Params.N) {
			t.Fatalf("subnet %d has %d subscribers, want ≥%d", subnet, len(members), a.Params.SubscribeFloor)
		}
		if !slices.IsSorted(members) {
			t.Fatalf("subnet %d subscribers %v not sorted", subnet, members)
		}
		for _, m := range members {
			if m < 0 || m >= a.Params.N {
				t.Fatalf("subnet %d subscriber %d out of range", subnet, m)
			}
		}
	}

	if len(a.Slots) != a.Params.NumSlots {
		t.Fatalf("slots len %d, want %d", len(a.Slots), a.Params.NumSlots)
	}
	for _, sp := range a.Slots {
		if len(sp.Committees) != a.Params.C {
			t.Fatalf("slot %d committees %d, want %d", sp.Slot, len(sp.Committees), a.Params.C)
		}
		if !slices.Equal(sp.SubnetOf, []int{0, 1}) {
			t.Fatalf("slot %d subnet_of %v, want [0 1]", sp.Slot, sp.SubnetOf)
		}
		for ci, com := range sp.Committees {
			if len(com) != a.Params.Sc {
				t.Fatalf("slot %d committee %d size %d, want %d", sp.Slot, ci, len(com), a.Params.Sc)
			}
			for pos, r := range com {
				if r.Position != pos || r.Node != r.Val%a.Params.N || r.Subnet != sp.SubnetOf[ci] {
					t.Fatalf("slot %d committee %d ref %+v inconsistent", sp.Slot, ci, r)
				}
			}
		}
	}

	// Proposer survived the round-trip (one per slot, in range).
	if !a.Node(a.Slots[0].Proposer).Proposes[0] {
		t.Fatalf("node %d does not propose slot 0", a.Slots[0].Proposer)
	}
	for _, sp := range a.Slots {
		if sp.Proposer < 0 || sp.Proposer >= a.Params.N {
			t.Fatalf("slot %d proposer %d out of range", sp.Slot, sp.Proposer)
		}
	}

	// Aggregators: ⊆ the subnet's subscribers, count == min(target, |subscribers|), sorted.
	if a.Params.TargetAggregators != 16 {
		t.Fatalf("params = %+v, want target_aggregators16", a.Params)
	}
	for _, sp := range a.Slots {
		if len(sp.Aggregators) != a.Params.C {
			t.Fatalf("slot %d aggregators %d, want %d", sp.Slot, len(sp.Aggregators), a.Params.C)
		}
		for ci, aggs := range sp.Aggregators {
			subs := a.SubnetSubscribers[sp.SubnetOf[ci]]
			if len(aggs) != min(a.Params.TargetAggregators, len(subs)) {
				t.Fatalf("slot %d committee %d aggregators %d, want %d", sp.Slot, ci,
					len(aggs), min(a.Params.TargetAggregators, len(subs)))
			}
			if !slices.IsSorted(aggs) {
				t.Fatalf("slot %d committee %d aggregators %v not sorted", sp.Slot, ci, aggs)
			}
			for _, ag := range aggs {
				if !slices.Contains(subs, ag) {
					t.Fatalf("slot %d committee %d aggregator %d not a subscriber", sp.Slot, ci, ag)
				}
			}
		}
	}
	for node := range a.Params.N {
		v := a.Node(node)
		for slot := range a.Params.NumSlots {
			if got, want := v.AttestDuties[slot], rawDuties(a, node, slot); !slices.Equal(got, want) {
				t.Fatalf("node %d slot %d duties = %v, want %v", node, slot, got, want)
			}
		}
		for _, subnet := range v.SubscribedSubnets {
			if !slices.Contains(a.SubnetSubscribers[subnet], node) {
				t.Fatalf("node %d SubscribedSubnets includes %d but isn't a member", node, subnet)
			}
		}
	}
}

// TestLoadDecoupledFixtureContract guards the schema of the decoupled-consensus fields: a
// schedule.json that the planner produced unmarshals into the structs and the accessors agree.
// A renamed/missing json tag would leave a field zero.
func TestLoadDecoupledFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "segregated_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := a.Params
	if p.N != 12 || p.V != 24 || p.AcVoteSize != 4 || p.AcSlotsPerFinalitySlot != 2 ||
		p.FsSubnets != 3 || p.FinalityAttestationAggregators != 2 {
		t.Fatalf("params = %+v, want n12 v24 acVote4 k2 fs3 attAggs2", p)
	}

	// Every node subscribes at least one finality subnet (the receiver core); ids in range.
	seen := make([]bool, p.N)
	for _, members := range a.FinalitySubscribers {
		for _, node := range members {
			if node < 0 || node >= p.N {
				t.Fatalf("finality subscriber %d out of range", node)
			}
			seen[node] = true
		}
	}
	if slices.Contains(seen, false) {
		t.Fatalf("finality subnets do not cover every node: %v", seen)
	}
	// FinalitySubnetOf partitions the VALIDATOR set: one subnet per validator, in range, and
	// ValidatorsPerSubnet is exactly that draw's per-subnet counts.
	if len(a.FinalitySubnetOf) != p.V {
		t.Fatalf("finality_subnet_of len %d, want V=%d", len(a.FinalitySubnetOf), p.V)
	}
	counts := make([]int, p.FsSubnets)
	for val, s := range a.FinalitySubnetOf {
		if s < 0 || s >= p.FsSubnets {
			t.Fatalf("finality_subnet_of[%d] = %d out of range", val, s)
		}
		counts[s]++
	}
	if !slices.Equal(counts, a.ValidatorsPerSubnet) {
		t.Fatalf("validators_per_subnet %v != draw counts %v", a.ValidatorsPerSubnet, counts)
	}

	for _, sp := range a.Slots {
		if len(sp.ACVoters) != p.AcVoteSize {
			t.Fatalf("slot %d ac_voters = %d, want %d", sp.Slot, len(sp.ACVoters), p.AcVoteSize)
		}
		if len(sp.Committees) != 0 {
			t.Fatalf("slot %d has committees under decoupled", sp.Slot)
		}
		for _, r := range sp.ACVoters {
			if r.Node != r.Val%p.N {
				t.Fatalf("slot %d ac voter %+v: node != val%%N", sp.Slot, r)
			}
		}
		if len(sp.FinalityAggregators) != p.FsSubnets {
			t.Fatalf("slot %d aggregators = %d, want %d", sp.Slot, len(sp.FinalityAggregators), p.FsSubnets)
		}
		// Aggregators are VALIDATOR refs from the entire set; the host node carries the duty.
		for subnet, aggs := range sp.FinalityAggregators {
			if len(aggs) != min(p.FinalityAttestationAggregators, p.V) {
				t.Fatalf("slot %d subnet %d aggregators = %d, want %d",
					sp.Slot, subnet, len(aggs), min(p.FinalityAttestationAggregators, p.V))
			}
			for _, r := range aggs {
				if r.Node != r.Val%p.N || r.Subnet != subnet {
					t.Fatalf("slot %d subnet %d aggregator %+v inconsistent", sp.Slot, subnet, r)
				}
			}
		}
	}

	// Accessors agree with the raw structure.
	for node := range p.N {
		v := a.Node(node)
		if !v.FinalityMember || len(v.FinalitySubnets) == 0 {
			t.Fatalf("node %d is not a finality member", node)
		}
		for _, s := range v.FinalitySubnets {
			if !slices.Contains(a.FinalitySubscribers[s], node) {
				t.Fatalf("node %d FinalitySubnets = %v inconsistent with FinalitySubscribers",
					node, v.FinalitySubnets)
			}
		}
		// One duty per hosted round-0 validator (uniform v%N here), on its drawn subnet, at its
		// cell rank (the rank itself is pinned by position_test.go).
		duties := a.Node(node).FinalityAttestationDuties[0]
		var wantDuties []AttestDuty
		for val := node; val < p.V; val += p.N {
			if a.FinalityRoundOf[val] != 0 {
				continue
			}
			subnet, pos := a.FinalitySubnetOf[val], a.FinalityPosition(val)
			wantDuties = append(wantDuties, AttestDuty{
				Subnet: subnet, Val: val, Position: pos, Committee: subnet, Index: pos})
		}
		if !slices.Equal(duties, wantDuties) {
			t.Fatalf("node %d FinalityAttestationDuties = %v, want %v", node, duties, wantDuties)
		}
	}
	// FinalityAggregations agrees with the slot's refs (deduped to subnets).
	for n := range a.Slots {
		refs := a.Slots[n].FinalityAggregators
		for node := range p.N {
			var want []int
			for subnet, aggs := range refs {
				for _, r := range aggs {
					if r.Node == node && !slices.Contains(want, subnet) {
						want = append(want, subnet)
					}
				}
			}
			if got := a.Node(node).FinalityAggregations[n]; !slices.Equal(got, want) {
				t.Fatalf("node %d FinalityAggregations(%d) = %v, want %v", node, n, got, want)
			}
		}
	}
}

// TestLoadSegregatedFixtureContract guards the schema of the validator-segregation fields: a
// schedule.json produced by the planner with validator_segregation on unmarshals into the new
// fields and the slot-keyed accessors agree.
func TestLoadSegregatedFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "segregated_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := a.Params
	if p.N != 12 || p.V != 24 || p.AcSlotsPerFinalitySlot != 2 || p.FsSubnets != 3 ||
		p.FinalityAttestationAggregators != 2 {
		t.Fatalf("params = %+v, want n12 v24 k2 fs3 attAggs2", p)
	}
	k := p.AcSlotsPerFinalitySlot

	// FinalityRoundOf partitions the VALIDATOR set into k rounds, and
	// ValidatorsPerRoundSubnet is exactly the two draws' (round, subnet) cell counts.
	if len(a.FinalityRoundOf) != p.V {
		t.Fatalf("finality_round_of len %d, want V=%d", len(a.FinalityRoundOf), p.V)
	}
	cells := make([][]int, k)
	for r := range cells {
		cells[r] = make([]int, p.FsSubnets)
	}
	for val, r := range a.FinalityRoundOf {
		if r < 0 || r >= k {
			t.Fatalf("finality_round_of[%d] = %d out of range", val, r)
		}
		cells[r][a.FinalitySubnetOf[val]]++
	}
	if len(a.ValidatorsPerRoundSubnet) != k {
		t.Fatalf("validators_per_round_subnet rows = %d, want k=%d",
			len(a.ValidatorsPerRoundSubnet), k)
	}
	for r := range cells {
		if !slices.Equal(cells[r], a.ValidatorsPerRoundSubnet[r]) {
			t.Fatalf("validators_per_round_subnet[%d] = %v, want draw counts %v",
				r, a.ValidatorsPerRoundSubnet[r], cells[r])
		}
	}
	for s := range p.FsSubnets { // column sums = the subnet draw's counts
		sum := 0
		for r := range k {
			sum += a.ValidatorsPerRoundSubnet[r][s]
		}
		if sum != a.ValidatorsPerSubnet[s] {
			t.Fatalf("subnet %d round-cell sum %d != validators_per_subnet %d",
				s, sum, a.ValidatorsPerSubnet[s])
		}
	}

	// EVERY slot carries a fresh per-round aggregator draw (not just boundaries).
	for _, sp := range a.Slots {
		if len(sp.FinalityAggregators) != p.FsSubnets {
			t.Fatalf("slot %d aggregators = %d, want %d (every slot is a round)",
				sp.Slot, len(sp.FinalityAggregators), p.FsSubnets)
		}
		for subnet, aggs := range sp.FinalityAggregators {
			if len(aggs) != min(p.FinalityAttestationAggregators, p.V) {
				t.Fatalf("slot %d subnet %d aggregators = %d, want %d",
					sp.Slot, subnet, len(aggs), min(p.FinalityAttestationAggregators, p.V))
			}
			for _, r := range aggs {
				if r.Node != r.Val%p.N || r.Subnet != subnet {
					t.Fatalf("slot %d subnet %d aggregator %+v inconsistent", sp.Slot, subnet, r)
				}
			}
		}
	}

	// FinalityAttestationDuties(s): exactly the hosted validators whose round is s % k, on their
	// drawn subnets. Over one full finality slot every hosted validator appears exactly once.
	for node := range p.N {
		for slot := range len(a.Slots) {
			var want []AttestDuty
			for val := node; val < p.V; val += p.N {
				if a.FinalityRoundOf[val] == slot%k {
					subnet, pos := a.FinalitySubnetOf[val], a.FinalityPosition(val)
					want = append(want, AttestDuty{Subnet: subnet, Val: val, Position: pos,
						Committee: subnet, Index: pos})
				}
			}
			if got := a.Node(node).FinalityAttestationDuties[slot]; !slices.Equal(got, want) {
				t.Fatalf("node %d FinalityAttestationDuties(%d) = %v, want %v",
					node, slot, got, want)
			}
		}
		var fslotVals []int
		for slot := range k {
			for _, d := range a.Node(node).FinalityAttestationDuties[slot] {
				fslotVals = append(fslotVals, d.Val)
			}
		}
		slices.Sort(fslotVals)
		var hosted []int
		for val := node; val < p.V; val += p.N {
			hosted = append(hosted, val)
		}
		if !slices.Equal(fslotVals, hosted) {
			t.Fatalf("node %d attests %v over a finality slot, want every hosted validator once %v",
				node, fslotVals, hosted)
		}
	}

	// FinalityAggregations(s) is keyed by the AC slot itself: slot s's refs, deduped to subnets.
	for slot := range len(a.Slots) {
		refs := a.Slots[slot].FinalityAggregators
		for node := range p.N {
			var want []int
			for subnet, aggs := range refs {
				for _, r := range aggs {
					if r.Node == node && !slices.Contains(want, subnet) {
						want = append(want, subnet)
					}
				}
			}
			if got := a.Node(node).FinalityAggregations[slot]; !slices.Equal(got, want) {
				t.Fatalf("node %d FinalityAggregations(%d) = %v, want %v", node, slot, got, want)
			}
		}
	}
}

// maxBucket is the highest FC-attestation bucket in the plan, -1 when it draws none.
func maxBucket(a *Assignment) int {
	m := -1
	for _, sp := range a.Slots {
		for _, cell := range sp.FinalityAttestationBuckets {
			for _, b := range cell {
				m = max(m, b)
			}
		}
	}
	return m
}

// TestLoadStaggeredFixtureContract guards the FC-attestation stagger draw: every slot carries
// one bucket per (subnet, round) cell position, the deal is balanced per cell, and each
// finality duty carries its cell position's bucket.
func TestLoadStaggeredFixtureContract(t *testing.T) {
	plain, err := Load(filepath.Join("testdata", "segregated_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if maxBucket(plain) != -1 {
		t.Fatal("a plan without the stagger draw has buckets")
	}
	a, err := Load(filepath.Join("testdata", "staggered_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	const buckets = 3
	if got := maxBucket(a); got != buckets-1 {
		t.Fatalf("max bucket = %d, want %d", got, buckets-1)
	}
	for _, sp := range a.Slots {
		if len(sp.FinalityAttestationBuckets) != a.Params.FsSubnets {
			t.Fatalf("slot %d buckets = %d subnets, want %d",
				sp.Slot, len(sp.FinalityAttestationBuckets), a.Params.FsSubnets)
		}
		for subnet, cell := range sp.FinalityAttestationBuckets {
			if len(cell) != a.FinalityCellSize(subnet, sp.Slot) {
				t.Fatalf("slot %d subnet %d buckets = %d, want the cell size %d",
					sp.Slot, subnet, len(cell), a.FinalityCellSize(subnet, sp.Slot))
			}
			sizes := make([]int, buckets)
			for _, b := range cell {
				sizes[b]++
			}
			if slices.Max(sizes)-slices.Min(sizes) > 1 {
				t.Fatalf("slot %d subnet %d bucket sizes %v differ by > 1", sp.Slot, subnet, sizes)
			}
		}
	}
	for node := range a.Params.N {
		for slot, duties := range a.Node(node).FinalityAttestationDuties {
			for _, d := range duties {
				want := a.Slots[slot].FinalityAttestationBuckets[d.Subnet][d.Position]
				if d.Bucket != want {
					t.Fatalf("node %d slot %d duty %+v: bucket %d, want %d",
						node, slot, d, d.Bucket, want)
				}
			}
		}
	}
}

// TestLoadCommitteesFixtureContract guards FC committees (X = 2, S = 3): X·S aggregator lists
// per slot with committee c on subnet c % S, committee positions below X on every duty,
// aggregations as committee indices, and committee sizes that sum to the cell sizes.
func TestLoadCommitteesFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "committees_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	const x = 2
	s := a.Params.FsSubnets
	if a.FinalityCommittees() != x || maxBucket(a) != x-1 {
		t.Fatalf("FinalityCommittees() = %d, max bucket %d, want %d, %d",
			a.FinalityCommittees(), maxBucket(a), x, x-1)
	}
	for _, sp := range a.Slots {
		if len(sp.FinalityAggregators) != x*s {
			t.Fatalf("slot %d: %d aggregator lists, want %d",
				sp.Slot, len(sp.FinalityAggregators), x*s)
		}
		for c, refs := range sp.FinalityAggregators {
			for _, r := range refs {
				if r.Subnet != c%s {
					t.Fatalf("slot %d committee %d ref %+v: subnet, want %d", sp.Slot, c, r, c%s)
				}
			}
		}
	}
	for node := range a.Params.N {
		v := a.Node(node)
		for n, sizes := range v.FinalityCommitteeSizes {
			for subnet := range s {
				got, want := sizes[subnet]+sizes[s+subnet], a.FinalityCellSize(subnet, n)
				if got != want {
					t.Fatalf("round %d subnet %d: committee sizes sum %d, want cell size %d",
						n, subnet, got, want)
				}
			}
		}
		for n, cs := range v.FinalityAggregations {
			for _, c := range cs {
				if !slices.ContainsFunc(a.Slots[n].FinalityAggregators[c],
					func(r AttesterRef) bool { return r.Node == node }) {
					t.Fatalf("node %d round %d aggregates committee %d without a duty", node, n, c)
				}
			}
		}
	}
	if got := a.Node(0).FinalityCommitteeSizes; len(got) != a.Params.NumSlots {
		t.Fatalf("FinalityCommitteeSizes has %d rounds, want %d", len(got), a.Params.NumSlots)
	}
	// Each committee's duties carry c = bucket·S + subnet and the indices 0 .. size−1, once each.
	for n := range a.Params.NumSlots {
		indices := map[int][]int{}
		for node := range a.Params.N {
			for _, d := range a.Node(node).FinalityAttestationDuties[n] {
				if d.Committee != d.Bucket*s+d.Subnet {
					t.Fatalf("round %d duty %+v: committee, want %d", n, d, d.Bucket*s+d.Subnet)
				}
				indices[d.Committee] = append(indices[d.Committee], d.Index)
			}
		}
		sizes := a.Node(0).FinalityCommitteeSizes[n]
		for c, idx := range indices {
			slices.Sort(idx)
			for i, got := range idx {
				if got != i {
					t.Fatalf("round %d committee %d indices %v, want 0..%d", n, c, idx, sizes[c]-1)
				}
			}
			if len(idx) != sizes[c] {
				t.Fatalf("round %d committee %d: %d duties, want %d", n, c, len(idx), sizes[c])
			}
		}
	}
}

// finalityAttestationDuties (the derivation View materializes) filters the hosted validators by
// round (slot % k), in both the uniform and the ValidatorCounts hosting models. Duty positions are
// the (subnet, round) cell ranks (pinned in position_test.go). Each section builds a fresh Assignment — the rank tables are
// built once per Assignment, so the draws must not be mutated after first use.
func TestFinalityAttestationDuties(t *testing.T) {
	segregated := func() *Assignment {
		return &Assignment{
			Params:           Params{N: 3, V: 6, AcSlotsPerFinalitySlot: 2},
			FinalitySubnetOf: []int{1, 0, 0, 1, 0, 1},
			FinalityRoundOf:  []int{0, 1, 0, 0, 1, 1},
			// Cells: (s1,r0)={0,3}, (s0,r1)={1,4}, (s0,r0)={2}, (s1,r1)={5}.
		}
	}
	// Uniform hosting (v % N): node 0 hosts vals 0 (round 0) and 3 (round 0).
	a := segregated()
	if got := a.finalityAttestationDuties(0, 0); !slices.Equal(got, []AttestDuty{
		{Subnet: 1, Val: 0, Position: 0, Committee: 1, Index: 0},
		{Subnet: 1, Val: 3, Position: 1, Committee: 1, Index: 1},
	}) {
		t.Fatalf("node0 FinalityAttestationDuties(0) = %v, want [(1,0,p0) (1,3,p1)]", got)
	}
	if got := a.finalityAttestationDuties(0, 1); got != nil {
		t.Fatalf("node0 FinalityAttestationDuties(1) = %v, want nil (both vals are round 0)", got)
	}
	// Round arithmetic uses slot % k: slot 2 is round 0 again.
	if got := a.finalityAttestationDuties(0, 2); len(got) != 2 {
		t.Fatalf("node0 FinalityAttestationDuties(2) = %v, want round-0 duties again", got)
	}
	// ValidatorCounts hosting: node 0 hosts vals 0,1,2 — rounds 0,1,0.
	a = segregated()
	a.ValidatorCounts = []int{3, 1, 2}
	if got := a.finalityAttestationDuties(0, 1); !slices.Equal(got, []AttestDuty{
		{Subnet: 0, Val: 1, Position: 0, Committee: 0, Index: 0},
	}) {
		t.Fatalf("node0 counts FinalityAttestationDuties(1) = %v, want [(0,1,p0)]", got)
	}
	if got := a.finalityAttestationDuties(0, 0); !slices.Equal(got, []AttestDuty{
		{Subnet: 1, Val: 0, Position: 0, Committee: 1, Index: 0},
		{Subnet: 0, Val: 2, Position: 0, Committee: 0, Index: 0},
	}) {
		t.Fatalf("node0 counts FinalityAttestationDuties(0) = %v, want [(1,0,p0) (0,2,p0)]", got)
	}
}

func rawDuties(a *Assignment, node, slot int) []AttestDuty {
	var out []AttestDuty
	for _, com := range a.Slots[slot].Committees {
		for _, r := range com {
			if r.Node == node {
				out = append(out, AttestDuty{Subnet: r.Subnet, Val: r.Val, Position: r.Position})
			}
		}
	}
	return out
}

// CustodyColumns / IsFullCustody / ColumnSubscribersOf expose the data-column custody set
// carried in schedule.json: a full-custody node holds every column (the relay backbone); an
// ordinary node holds its seeded-random membership in column_subscribers.
func TestCustodyColumns(t *testing.T) {
	a := &Assignment{
		Params:     Params{N: 5, V: 8, NumSlots: 1},
		NumColumns: 4,
		// full-custody nodes 0,1 hold all columns; ordinary 2,3,4 drew subsets.
		FullCustody: []int{0, 1},
		ColumnSubscribers: [][]int{
			{0, 1, 2},    // column 0
			{0, 1, 3},    // column 1
			{0, 1, 2, 4}, // column 2
			{0, 1, 4},    // column 3
		},
		Slots: []SlotPlan{{Slot: 0, Proposer: 0}},
	}

	if !a.Node(0).FullCustody || !a.Node(1).FullCustody {
		t.Fatal("nodes 0,1 should be full-custody")
	}
	if a.Node(2).FullCustody {
		t.Fatal("node 2 should not be full-custody")
	}
	// Full-custody node holds every column.
	if got := a.Node(0).CustodyColumns; !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("node0 custody = %v, want all 4 columns", got)
	}
	// Ordinary nodes hold their column_subscribers membership (sorted).
	if got := a.Node(2).CustodyColumns; !slices.Equal(got, []int{0, 2}) {
		t.Fatalf("node2 custody = %v, want [0 2]", got)
	}
	if got := a.Node(4).CustodyColumns; !slices.Equal(got, []int{2, 3}) {
		t.Fatalf("node4 custody = %v, want [2 3]", got)
	}
	if got := a.Node(3).CustodyColumns; !slices.Equal(got, []int{1}) {
		t.Fatalf("node3 custody = %v, want [1]", got)
	}
	if got := a.ColumnSubscribers[2]; !slices.Equal(got, []int{0, 1, 2, 4}) {
		t.Fatalf("ColumnSubscribers[2] = %v, want [0 1 2 4]", got)
	}
}

// SyncSubnet / SyncSubscribersOf / SyncAggregateSubnets expose the sync-committee membership
// carried in schedule.json: a member is on exactly one subnet (round-robin), and the per-slot
// sync aggregators are drawn from a subnet's members.
func TestSyncMembership(t *testing.T) {
	a := &Assignment{
		Params: Params{N: 6, NumSlots: 1},
		// 4 members: subnet 0 = {0,2}, subnet 1 = {4,5}; nodes 1,3 are non-members.
		SyncSubscribers: [][]int{{0, 2}, {4, 5}},
		Slots: []SlotPlan{{
			Slot:            0,
			SyncAggregators: [][]int{{0}, {4, 5}}, // subnet 0 → {0}; subnet 1 → {4,5}
		}},
	}
	// SyncSubnet: members map to their one subnet; non-members return (-1,false).
	for node, want := range map[int]int{0: 0, 2: 0, 4: 1, 5: 1} {
		if v := a.Node(node); !v.SyncMember || v.SyncSubnet != want {
			t.Fatalf("node %d SyncSubnet = (%d,%v), want (%d,true)", node, v.SyncSubnet, v.SyncMember, want)
		}
	}
	for _, node := range []int{1, 3} {
		if v := a.Node(node); v.SyncMember || v.SyncSubnet != -1 {
			t.Fatalf("node %d SyncSubnet = (%d,%v), want (-1,false)", node, v.SyncSubnet, v.SyncMember)
		}
	}
	if got := a.SyncSubscribers[1]; !slices.Equal(got, []int{4, 5}) {
		t.Fatalf("SyncSubscribers[1] = %v, want [4 5]", got)
	}
	// SyncAggregateSubnets: the subnets whose aggregator set includes the node.
	if got := a.Node(5).SyncAggregateSubnets[0]; !slices.Equal(got, []int{1}) {
		t.Fatalf("node5 SyncAggregateSubnets = %v, want [1]", got)
	}
	if got := a.Node(0).SyncAggregateSubnets[0]; !slices.Equal(got, []int{0}) {
		t.Fatalf("node0 SyncAggregateSubnets = %v, want [0]", got)
	}
	// A member that isn't an aggregator this slot aggregates nothing.
	if got := a.Node(2).SyncAggregateSubnets[0]; got != nil {
		t.Fatalf("node2 SyncAggregateSubnets = %v, want nil", got)
	}
}

// ACVoteDuties / FinalitySubnets / FinalityAttestationDuties / FinalitySubscribersOf / FinalityAggregations
// expose the decoupled-consensus membership carried in schedule.json: a per-slot flat AC-voter set
// (no subnets), the finality subnets' node subscribe sets (the stable receiver core), a VALIDATOR
// partition (finality_subnet_of — each hosted validator attests on its drawn subnet), and the
// per-finality-slot aggregator refs on the boundary slot (validators from the entire set; the host
// node carries the duty).
func TestDecoupledMembership(t *testing.T) {
	a := &Assignment{
		Params: Params{N: 6, V: 12, AcSlotsPerFinalitySlot: 2, NumSlots: 2},
		// Finality subscribe sets: subnet 0 = {0,2,4}, subnet 1 = {1,3,4,5} (node 4 on both).
		FinalitySubscribers: [][]int{{0, 2, 4}, {1, 3, 4, 5}},
		// The validator partition: val → subnet, independent of hosting.
		FinalitySubnetOf:         []int{0, 1, 0, 1, 0, 1, 1, 0, 0, 1, 0, 1},
		FinalityRoundOf:          make([]int, 12), // every validator attests in round 0
		ValidatorsPerSubnet:      []int{6, 6},
		ValidatorsPerRoundSubnet: [][]int{{6, 6}, {0, 0}},
		Slots: []SlotPlan{
			{
				Slot:     0,
				ACVoters: []AttesterRef{{Node: 0, Val: 0}, {Node: 1, Val: 7}, {Node: 0, Val: 6}},
				// Aggregator refs: node 0 aggregates subnet 0 and —
				// via two of its validators (dedup) — subnet 1; node 3 aggregates subnet 1. Node 0
				// is NOT a member of subnet 1: aggregators come from the whole validator set.
				FinalityAggregators: [][]AttesterRef{
					{{Node: 0, Val: 0, Subnet: 0}},
					{{Node: 3, Val: 9, Subnet: 1}, {Node: 0, Val: 6, Subnet: 1}, {Node: 0, Val: 0, Subnet: 1}},
				},
			},
			{Slot: 1, ACVoters: []AttesterRef{{Node: 2, Val: 2}}},
		},
	}

	// ACVoteDuties: node 0 votes vals 0 and 6 in slot 0 (k>1), node 1 votes val 7; non-voters get nil.
	if got := a.Node(0).ACVoteDuties[0]; len(got) != 2 || got[0].Val != 0 || got[1].Val != 6 {
		t.Fatalf("node0 ACVoteDuties(0) = %+v, want vals [0 6]", got)
	}
	if got := a.Node(2).ACVoteDuties[0]; got != nil {
		t.Fatalf("node2 ACVoteDuties(0) = %+v, want nil (not a voter)", got)
	}
	if got := a.Node(2).ACVoteDuties[1]; len(got) != 1 || got[0].Val != 2 {
		t.Fatalf("node2 ACVoteDuties(1) = %+v, want val [2]", got)
	}

	// FinalitySubnets: every subnet a node subscribes, in subnet order; node 4 is on both.
	for node, want := range map[int][]int{0: {0}, 2: {0}, 4: {0, 1}, 1: {1}, 3: {1}, 5: {1}} {
		if v := a.Node(node); !v.FinalityMember || !slices.Equal(v.FinalitySubnets, want) {
			t.Fatalf("node %d FinalitySubnets = (%v,%v), want (%v,true)",
				node, v.FinalitySubnets, v.FinalityMember, want)
		}
	}

	// FinalityAttestationDuties: one (val, subnet) pair per hosted validator (uniform v%N), the
	// subnet from finality_subnet_of — a node's keys can land on several subnets. Positions are the
	// subnet cells' ranks: subnet0 = {0,2,4,7,8,10}, subnet1 = {1,3,5,6,9,11}.
	if got := a.Node(0).FinalityAttestationDuties[0]; !slices.Equal(got, []AttestDuty{
		{Subnet: 0, Val: 0, Position: 0, Committee: 0, Index: 0},
		{Subnet: 1, Val: 6, Position: 3, Committee: 1, Index: 3},
	}) {
		t.Fatalf("node0 FinalityAttestationDuties = %v, want [(0,0,p0) (1,6,p3)]", got)
	}
	if got := a.Node(5).FinalityAttestationDuties[0]; !slices.Equal(got, []AttestDuty{
		{Subnet: 1, Val: 5, Position: 2, Committee: 1, Index: 2},
		{Subnet: 1, Val: 11, Position: 5, Committee: 1, Index: 5},
	}) {
		t.Fatalf("node5 FinalityAttestationDuties = %v, want [(1,5,p2) (1,11,p5)]", got)
	}

	if got := a.FinalitySubscribers[1]; !slices.Equal(got, []int{1, 3, 4, 5}) {
		t.Fatalf("FinalitySubscribers[1] = %v, want [1 3 4 5]", got)
	}

	// FinalityAggregations(0): node 0 aggregates both subnets (its
	// two refs on subnet 1 dedup to one duty); node 3 only subnet 1; node 2 none.
	if got := a.Node(0).FinalityAggregations[0]; !slices.Equal(got, []int{0, 1}) {
		t.Fatalf("node0 FinalityAggregations(0) = %v, want [0 1]", got)
	}
	if got := a.Node(3).FinalityAggregations[0]; !slices.Equal(got, []int{1}) {
		t.Fatalf("node3 FinalityAggregations(0) = %v, want [1]", got)
	}
	if got := a.Node(2).FinalityAggregations[0]; got != nil {
		t.Fatalf("node2 FinalityAggregations(0) = %v, want nil", got)
	}
	if got := a.Node(0).FinalityAggregations[1]; got != nil {
		t.Fatalf("node0 FinalityAggregations(1) = %v, want nil (slot 1 draws none)", got)
	}
	if got := len(a.Node(0).FinalityAggregations); got != 2 {
		t.Fatalf("len(FinalityAggregations) = %d, want 2 rounds (one per AC slot)", got)
	}
}

// The run-section contract: the run section of a generated schedule.json unmarshals into
// config.Config with every field as the fixture YAML sets it (or its default). A renamed or
// dropped key leaves a field zero and fails here. TestRunFixtureIsCurrent asserts the fixture
// is current.
func TestLoadRunFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "run_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := config.Config{
		NumSlots: 4, SlotDurationSeconds: 10, BlockSize: 65536, VerifyDelayMs: 12,
		OffsetMs: 100, JitterMs: 1500, StartupSeconds: 45, DialStaggerSeconds: 2,
		MeshJoinStaggerSeconds: 20, DrainSeconds: 25, StopTimeMinutes: 5, LogLevel: "info",
		Seed: 5, RPCLogNode: -1, GossipsubBandwidthLog: true, AssumedParticipation: 1,
		Topology: config.Topology{NumNodes: 12, Degree: 5, Seed: 3, SuperNodeFraction: 0.5,
			LatencyMultiple: 2, MinLatencyMs: 1, HomeUploadMbps: 25, HomeDownloadMbps: 50,
			SuperUploadMbps: 1024, SuperDownloadMbps: 1024},
		Gossipsub: config.Gossipsub{D: 7, DLow: 5, DHigh: 11},
		Attestation: config.Attestation{
			Enabled: false, Validators: 24, Committees: 1, CommitteeSize: 2, SubnetCount: 64,
			SubnetsPerNode: 2, SubscribeFloor: 2, AttestationDueMs: 3500, PrepMs: 25,
			VerifyDelayMs: 11, PerItemMs: 0.02, BatchWindowMs: 9, BatchMaxItems: 250,
			TargetAggregators: 16, AggregateDueMs: 7500, Transport: config.TransportPollinate,
		},
		Pollinate: config.Pollinate{DMD: 9, MDTickMs: 40, DSync: 2, SyncTickMs: 400,
			RequestTimeoutMs: 250, DForward: 2, DPublish: 7, BatchSize: 12},
		Woof: config.Woof{PushPeers: 3, PushPhaseMs: 200, AnnounceIntervalMs: 40,
			MaxRequestsPerPeer: 2, RequestDelayMs: 90, RequestTimeoutMs: 400,
			RequestTimeoutNsPerByte: 12000, ServeLimit: 2, ClockDisparityMs: 400},
		DataColumns: config.DataColumns{Enabled: true, NumColumns: 4, Blobs: 7, CustodyFloor: 2,
			FullCustodyFraction: 0.5, ColumnBackboneFloor: 3, VerifyServiceMs: 5,
			VerifyParallelismSuper: 12, VerifyParallelismRegular: 3},
		// pq zeroes the unset sync aggregation.
		Sync: config.Sync{Enabled: true, Size: 6, Subnets: 2},
		DecoupledConsensus: config.DecoupledConsensus{Enabled: true, AcVoteSize: 6,
			AcSlotsPerFinalitySlot: 2, FsSubnets: 3, FinalityAttestationAggregators: 2,
			FCAttestationOffsetMs: 1500, RoundAggregationFraction: 70,
			FCAttestationStagger: true, FCAttestationStaggerTailMs: 1500,
			FCAttestationStaggerStepMs: 500, FCCommitteesPerSubnetPerSlot: 1},
		EPBS: config.EPBS{Enabled: true, ConsensusBlockSize: 3072, PayloadOffsetMs: 400,
			PayloadJitterMs: 600, PTCSize: 5, PTCDueMs: 8500},
		PQ: config.PQ{Enabled: true, SignatureSize: 2000, ProofSize: 250000,
			MergeMode: config.PQMergeProofAggregators, ProofAggregators: 3,
			InclusionDelaySlots: 2, MergeFanIn: 8, MergeDueMs: 9500, ProveMsPerSignature: 0.7,
			MergeMsPerProof: 80, XMSSVerifyMs: 0.02, AggregateVerifyMs: 5, MergedVerifyMs: 8,
			SupersetAggregates: true, AggregateTransport: config.TransportWoof},
		ValidatorDistribution: config.DefaultValidatorDistribution(),
	}
	if !reflect.DeepEqual(a.Run, want) {
		t.Fatalf("run = %+v, want %+v", a.Run, want)
	}

	// The peers section replaces the old -peer-nums flag: one sorted, in-range, symmetric
	// neighbour list per node.
	if len(a.Peers) != a.Params.N {
		t.Fatalf("peers len %d, want %d", len(a.Peers), a.Params.N)
	}
	for i, ps := range a.Peers {
		if !slices.IsSorted(ps) {
			t.Fatalf("peers[%d] = %v not sorted", i, ps)
		}
		for _, p := range ps {
			if p < 0 || p >= a.Params.N || p == i {
				t.Fatalf("peers[%d] = %v out of range", i, ps)
			}
			if !slices.Contains(a.Peers[p], i) {
				t.Fatalf("peers[%d] has %d but peers[%d] lacks %d", i, p, p, i)
			}
		}
		if !slices.Equal(ps, a.PeersOf(i)) {
			t.Fatalf("PeersOf(%d) = %v, want %v", i, a.PeersOf(i), ps)
		}
	}
	// A node outside the table dials nothing rather than panicking (hand-built test
	// assignments leave Peers nil).
	if got := a.PeersOf(a.Params.N); got != nil {
		t.Fatalf("PeersOf(out of range) = %v, want nil", got)
	}
}
