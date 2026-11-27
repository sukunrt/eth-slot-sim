package schedule

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// pyParams has the Python planner's Params(n, v, c, sc) defaults: DrawParams has none.
func pyParams(n, v, c, sc int) DrawParams {
	return DrawParams{
		N: n, V: v, C: c, Sc: sc,
		SubnetCount: 64, SubnetsPerNode: 2, SubscribeFloor: 10, TargetAggregators: 16,
		Seed: 1, NumSlots: 1,
		CustodyFloor: 8, FullCustodyFraction: 0.5, ColumnBackboneFloor: 3,
		SyncTargetAggregators: 16, FCCommitteesPerSubnetPerSlot: 1,
		Dist: "uniform", RegularWeights: []float64{0.65, 0.25, 0.10},
		SuperMin: 1, SuperMax: 1000, SuperMean: 200, DistSeed: 7,
	}
}

func with(p DrawParams, f func(*DrawParams)) DrawParams {
	f(&p)
	return p
}

func decoupledParams() DrawParams {
	return with(pyParams(16, 32, 0, 0), func(p *DrawParams) {
		p.NumColumns, p.Decoupled, p.NumSlots = 8, true, 4
		p.AcVoteSize, p.AcSlotsPerFinalitySlot = 8, 2
		p.FsSubnets, p.FinalityAttestationAggregators = 2, 2
	})
}

func segregatedParams() DrawParams {
	return with(decoupledParams(), func(p *DrawParams) { p.ValidatorSegregation = true })
}

func tieredParams() DrawParams {
	return with(decoupledParams(), func(p *DrawParams) { p.Dist = "tiered" })
}

// F = round(0.5·8) = 4 full-custody nodes, above the backbone floor.
var decoupledSupers = []int{0, 1, 2, 3, 4, 5, 6, 7}

func mustGenerate(t *testing.T, p DrawParams, supers []int) *Assignment {
	t.Helper()
	a, err := Generate(p, supers)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return a
}

func jsonMap(t *testing.T, a *Assignment) map[string]any {
	t.Helper()
	data, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func jsonSlots(t *testing.T, a *Assignment) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, s := range jsonMap(t, a)["slots"].([]any) {
		out = append(out, s.(map[string]any))
	}
	return out
}

func sortedDistinct(xs []int) bool {
	for i := 1; i < len(xs); i++ {
		if xs[i-1] >= xs[i] {
			return false
		}
	}
	return true
}

func subset(a, b []int) bool {
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

func countDistinct[T any](xs []T) int {
	seen := map[string]bool{}
	for _, x := range xs {
		seen[fmt.Sprint(x)] = true
	}
	return len(seen)
}

func attesters(sp SlotPlan) []AttesterRef {
	var out []AttesterRef
	for _, com := range sp.Committees {
		out = append(out, com...)
	}
	return out
}

func TestGenerateValidatorToNodeIsPartition(t *testing.T) {
	p := with(pyParams(16, 32, 1, 8), func(p *DrawParams) { p.NumSlots = 3 })
	a := mustGenerate(t, p, nil)
	for _, sp := range a.Slots {
		for _, r := range attesters(sp) {
			if r.Node != r.Val%p.N || r.Val < 0 || r.Val >= p.V {
				t.Fatalf("slot %d: ref %+v not on node val %% N", sp.Slot, r)
			}
		}
	}
}

func TestGenerateExactlyCCommitteesOfSc(t *testing.T) {
	p := with(pyParams(16, 32, 2, 4), func(p *DrawParams) { p.NumSlots = 5 })
	a := mustGenerate(t, p, nil)
	if len(a.Slots) != p.NumSlots {
		t.Fatalf("slots = %d, want %d", len(a.Slots), p.NumSlots)
	}
	for _, sp := range a.Slots {
		if len(sp.Committees) != p.C {
			t.Fatalf("slot %d: %d committees, want %d", sp.Slot, len(sp.Committees), p.C)
		}
		for _, com := range sp.Committees {
			if len(com) != p.Sc {
				t.Fatalf("slot %d: committee size %d, want %d", sp.Slot, len(com), p.Sc)
			}
			for pos, r := range com {
				if r.Position != pos {
					t.Fatalf("slot %d: position %d at index %d", sp.Slot, r.Position, pos)
				}
			}
		}
		vals := map[int]bool{}
		for _, r := range attesters(sp) {
			vals[r.Val] = true
		}
		if len(vals) != p.C*p.Sc {
			t.Fatalf("slot %d: %d distinct attesters, want %d", sp.Slot, len(vals), p.C*p.Sc)
		}
	}
}

func TestGenerateCommitteeToSubnetIsIdentity(t *testing.T) {
	p := with(pyParams(8, 64, 4, 8), func(p *DrawParams) { p.NumSlots = 2 })
	a := mustGenerate(t, p, nil)
	for _, sp := range a.Slots {
		if !slices.Equal(sp.SubnetOf, []int{0, 1, 2, 3}) {
			t.Fatalf("slot %d: subnet_of = %v, want identity", sp.Slot, sp.SubnetOf)
		}
		for ci, com := range sp.Committees {
			for _, r := range com {
				if r.Subnet != ci {
					t.Fatalf("slot %d: committee %d ref on subnet %d", sp.Slot, ci, r.Subnet)
				}
			}
		}
	}
}

func TestGenerateSubnetSubscribersMeetFloor(t *testing.T) {
	p := pyParams(30, 60, 4, 4)
	a := mustGenerate(t, p, nil)
	if len(a.SubnetSubscribers) != p.C {
		t.Fatalf("subnet_subscribers len %d, want %d", len(a.SubnetSubscribers), p.C)
	}
	seen := map[int]bool{}
	for s, members := range a.SubnetSubscribers {
		if len(members) < min(p.SubscribeFloor, p.N) {
			t.Fatalf("subnet %d: %d subscribers < floor", s, len(members))
		}
		if !sortedDistinct(members) {
			t.Fatalf("subnet %d: %v not sorted distinct", s, members)
		}
		for _, m := range members {
			if m < 0 || m >= p.N {
				t.Fatalf("subnet %d: subscriber %d out of range", s, m)
			}
			seen[m] = true
		}
	}
	if len(seen) != p.N {
		t.Fatalf("%d of %d nodes subscribe a subnet", len(seen), p.N)
	}
}

func TestGenerateSubnetSubscribersFloorCappedAtN(t *testing.T) {
	a := mustGenerate(t, pyParams(5, 10, 1, 2), nil)
	if len(a.SubnetSubscribers[0]) != 5 {
		t.Fatalf("subscribers = %v, want all 5 nodes", a.SubnetSubscribers[0])
	}
}

func TestGenerateDeterministicPerSeed(t *testing.T) {
	base := with(pyParams(16, 64, 2, 8), func(p *DrawParams) { p.Seed, p.NumSlots = 7, 3 })
	if !reflect.DeepEqual(mustGenerate(t, base, nil), mustGenerate(t, base, nil)) {
		t.Fatal("same seed, different plans")
	}
	other := with(base, func(p *DrawParams) { p.Seed = 8 })
	if reflect.DeepEqual(mustGenerate(t, other, nil), mustGenerate(t, base, nil)) {
		t.Fatal("seed+1 gave the same plan")
	}
}

// The contract tests in schedule_test.go load these files, so the Go draw must still
// produce them byte-for-byte.
func TestGenerateMatchesCommittedFixtures(t *testing.T) {
	decoupled := with(pyParams(12, 24, 0, 0), func(p *DrawParams) {
		p.NumColumns, p.Decoupled, p.NumSlots = 4, true, 4
		p.AcVoteSize, p.AcSlotsPerFinalitySlot = 4, 2
		p.FsSubnets, p.FinalityAttestationAggregators = 3, 2
	})
	segregated := with(decoupled, func(p *DrawParams) { p.ValidatorSegregation = true })
	cases := []struct {
		fixture string
		p       DrawParams
		supers  []int
	}{
		{"schedule.json", with(pyParams(6, 12, 2, 3), func(p *DrawParams) {
			p.SubnetsPerNode, p.SubscribeFloor = 1, 2
		}), nil},
		{"decoupled_schedule.json", decoupled, decoupledSupers},
		{"segregated_schedule.json", segregated, decoupledSupers},
		{"staggered_schedule.json", with(segregated, func(p *DrawParams) {
			p.FCAttestationStaggerBuckets = 3
		}), decoupledSupers},
		{"committees_schedule.json", with(segregated, func(p *DrawParams) {
			p.FCCommitteesPerSubnetPerSlot = 2
		}), decoupledSupers},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", tc.fixture))
			if err != nil {
				t.Fatal(err)
			}
			var want map[string]any
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			got := jsonMap(t, mustGenerate(t, tc.p, tc.supers))
			delete(got, "run")
			for k := range want {
				if !reflect.DeepEqual(got[k], want[k]) {
					t.Errorf("key %q differs from the fixture", k)
				}
			}
			for k := range got {
				if _, ok := want[k]; !ok {
					t.Errorf("key %q not in the fixture", k)
				}
			}
		})
	}
}

func TestGenerateProposersAreSupernodesRoundRobin(t *testing.T) {
	p := with(pyParams(10, 40, 2, 4), func(p *DrawParams) { p.NumSlots = 5 })
	supers := []int{9, 3, 5}
	a := mustGenerate(t, p, supers)
	var got []int
	for _, sp := range a.Slots {
		got = append(got, sp.Proposer)
	}
	if want := []int{3, 5, 9, 3, 5}; !slices.Equal(got, want) {
		t.Fatalf("proposers = %v, want %v", got, want)
	}
}

func TestGenerateProposersCyclicWithoutSupernodes(t *testing.T) {
	p := with(pyParams(4, 16, 1, 2), func(p *DrawParams) { p.NumSlots = 6 })
	want := []int{0, 1, 2, 3, 0, 1}
	for _, supers := range [][]int{nil, {}} {
		var got []int
		for _, sp := range mustGenerate(t, p, supers).Slots {
			got = append(got, sp.Proposer)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("supers %v: proposers = %v, want %v", supers, got, want)
		}
	}
}

func TestGenerateAggregatorsAreSubscribers(t *testing.T) {
	p := with(pyParams(40, 80, 4, 4), func(p *DrawParams) {
		p.TargetAggregators, p.NumSlots = 6, 3
	})
	a := mustGenerate(t, p, nil)
	for _, sp := range a.Slots {
		if len(sp.Aggregators) != p.C {
			t.Fatalf("slot %d: %d aggregator lists, want %d", sp.Slot, len(sp.Aggregators), p.C)
		}
		for ci, aggs := range sp.Aggregators {
			subs := a.SubnetSubscribers[sp.SubnetOf[ci]]
			if len(aggs) != min(p.TargetAggregators, len(subs)) {
				t.Fatalf("slot %d committee %d: %d aggregators", sp.Slot, ci, len(aggs))
			}
			if !sortedDistinct(aggs) || !subset(aggs, subs) {
				t.Fatalf("slot %d committee %d: aggregators %v, subscribers %v",
					sp.Slot, ci, aggs, subs)
			}
		}
	}
}

func TestGenerateAggregatorsClampedToSubscribers(t *testing.T) {
	p := with(pyParams(12, 24, 1, 2), func(p *DrawParams) { p.SubscribeFloor = 5 })
	a := mustGenerate(t, p, nil)
	subs := a.SubnetSubscribers[0]
	if len(subs) > p.TargetAggregators {
		t.Fatalf("%d subscribers > target %d", len(subs), p.TargetAggregators)
	}
	if !slices.Equal(a.Slots[0].Aggregators[0], subs) {
		t.Fatalf("aggregators %v, want every subscriber %v", a.Slots[0].Aggregators[0], subs)
	}
}

func TestGenerateColumnCustody(t *testing.T) {
	p := with(pyParams(20, 40, 2, 4), func(p *DrawParams) { p.NumColumns, p.NumSlots = 32, 4 })
	a := mustGenerate(t, p, decoupledSupers)
	if len(a.FullCustody) != 4 || !subset(a.FullCustody, decoupledSupers) ||
		!sortedDistinct(a.FullCustody) {
		t.Fatalf("full_custody = %v, want 4 sorted supernodes", a.FullCustody)
	}
	if len(a.ColumnSubscribers) != p.NumColumns {
		t.Fatalf("column_subscribers len %d, want %d", len(a.ColumnSubscribers), p.NumColumns)
	}
	held := map[int]int{}
	for col, members := range a.ColumnSubscribers {
		if !subset(a.FullCustody, members) {
			t.Fatalf("column %d lacks the backbone: %v", col, members)
		}
		if !sortedDistinct(members) {
			t.Fatalf("column %d: %v not sorted distinct", col, members)
		}
		for _, m := range members {
			if m < 0 || m >= p.N {
				t.Fatalf("column %d: custodian %d out of range", col, m)
			}
			held[m]++
		}
	}
	for node := range p.N {
		want := p.CustodyFloor
		if slices.Contains(a.FullCustody, node) {
			want = p.NumColumns
		}
		if held[node] != want {
			t.Fatalf("node %d holds %d columns, want %d", node, held[node], want)
		}
	}
	for _, sp := range a.Slots {
		if !slices.Contains(a.FullCustody, sp.Proposer) {
			t.Fatalf("slot %d proposer %d not full-custody", sp.Slot, sp.Proposer)
		}
	}
}

func TestGenerateSyncSubscribersPartitionEven(t *testing.T) {
	p := with(pyParams(40, 80, 2, 4), func(p *DrawParams) {
		p.SyncSize, p.SyncSubnets, p.NumSlots = 20, 4, 2
	})
	a := mustGenerate(t, p, nil)
	if len(a.SyncSubscribers) != p.SyncSubnets {
		t.Fatalf("sync_subscribers len %d, want %d", len(a.SyncSubscribers), p.SyncSubnets)
	}
	var flat []int
	for _, subs := range a.SyncSubscribers {
		flat = append(flat, subs...)
	}
	if len(flat) != p.SyncSize || countDistinct(flat) != p.SyncSize {
		t.Fatalf("members %v, want %d distinct", flat, p.SyncSize)
	}
	for _, m := range flat {
		if m < 0 || m >= p.N {
			t.Fatalf("member %d out of range", m)
		}
	}
	lo, hi := p.SyncSize/p.SyncSubnets, p.SyncSize/p.SyncSubnets
	if p.SyncSize%p.SyncSubnets != 0 {
		hi++
	}
	for i, subs := range a.SyncSubscribers {
		if len(subs) < lo || len(subs) > hi || !sortedDistinct(subs) {
			t.Fatalf("sync subnet %d: %v, want %d..%d sorted distinct", i, subs, lo, hi)
		}
	}
}

func TestGenerateSyncAggregatorsClamped(t *testing.T) {
	p := with(pyParams(40, 80, 2, 4), func(p *DrawParams) {
		p.SyncSize, p.SyncSubnets, p.SyncTargetAggregators, p.NumSlots = 20, 4, 3, 3
	})
	a := mustGenerate(t, p, nil)
	for _, sp := range a.Slots {
		if len(sp.SyncAggregators) != p.SyncSubnets {
			t.Fatalf("slot %d: %d sync aggregator lists", sp.Slot, len(sp.SyncAggregators))
		}
		for i, aggs := range sp.SyncAggregators {
			subs := a.SyncSubscribers[i]
			if len(aggs) != min(p.SyncTargetAggregators, len(subs)) ||
				!sortedDistinct(aggs) || !subset(aggs, subs) {
				t.Fatalf("slot %d subnet %d: aggregators %v, members %v", sp.Slot, i, aggs, subs)
			}
		}
	}
}

func TestGenerateDisabledPhasesOmitKeys(t *testing.T) {
	a := mustGenerate(t, pyParams(8, 16, 2, 4), []int{0, 1})
	d := jsonMap(t, a)
	for _, k := range []string{
		"column_subscribers", "full_custody", "num_columns", "sync_subscribers",
		"finality_subscribers", "validators_per_subnet", "finality_subnet_of",
	} {
		if _, ok := d[k]; ok {
			t.Errorf("key %q present with its phase off", k)
		}
	}
	if _, ok := d["params"].(map[string]any)["ac_vote_size"]; ok {
		t.Error("params.ac_vote_size present with decoupled off")
	}
	for _, s := range jsonSlots(t, a) {
		for _, k := range []string{"sync_aggregators", "ac_voters", "finality_aggregators"} {
			if _, ok := s[k]; ok {
				t.Errorf("slot key %q present with its phase off", k)
			}
		}
	}
}

func TestGenerateErrors(t *testing.T) {
	columns := func(p *DrawParams) { p.NumColumns = 16 }
	cases := []struct {
		name   string
		p      DrawParams
		supers []int
		match  string
	}{
		{"oversized_committees", pyParams(4, 8, 2, 8), nil, ""},
		{"too_many_committees_for_subnets", pyParams(200, 200, 65, 1), nil, ""},
		{"full_custody_below_backbone_floor", with(pyParams(10, 20, 1, 2), columns),
			[]int{0, 1, 2, 3}, ""},
		{"columns_require_supernodes", with(pyParams(10, 20, 1, 2), columns), []int{}, ""},
		{"sync_size_exceeds_n", with(pyParams(8, 16, 1, 2), func(p *DrawParams) {
			p.SyncSize, p.SyncSubnets = 10, 2
		}), nil, ""},
		{"sync_subnets_exceeds_size", with(pyParams(20, 40, 1, 2), func(p *DrawParams) {
			p.SyncSize, p.SyncSubnets = 4, 8
		}), nil, ""},
		{"decoupled_requires_columns", with(decoupledParams(), func(p *DrawParams) {
			p.NumColumns = 0
		}), decoupledSupers, ""},
		{"ac_vote_size_exceeds_v", with(decoupledParams(), func(p *DrawParams) {
			p.AcVoteSize = 100
		}), decoupledSupers, ""},
		{"fs_subnets_exceeds_n", with(decoupledParams(), func(p *DrawParams) {
			p.FsSubnets = 100
		}), decoupledSupers, ""},
		{"segregation_requires_decoupled", with(pyParams(8, 16, 2, 4), func(p *DrawParams) {
			p.ValidatorSegregation = true
		}), []int{0, 1}, ""},
		{"tiered_requires_supers", tieredParams(), []int{}, "supernodes"},
		{"stagger_requires_segregation", with(decoupledParams(), func(p *DrawParams) {
			p.FCAttestationStaggerBuckets = 3
		}), decoupledSupers, "validator_segregation"},
		{"fc_committees_at_least_one", with(decoupledParams(), func(p *DrawParams) {
			p.FCCommitteesPerSubnetPerSlot = 0
		}), decoupledSupers, ">= 1"},
		{"fc_committees_require_segregation", with(decoupledParams(), func(p *DrawParams) {
			p.FCCommitteesPerSubnetPerSlot = 2
		}), decoupledSupers, "validator_segregation"},
		{"fc_committees_exclude_stagger", with(segregatedParams(), func(p *DrawParams) {
			p.FCAttestationStaggerBuckets, p.FCCommitteesPerSubnetPerSlot = 3, 2
		}), decoupledSupers, "stagger"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Generate(tc.p, tc.supers)
			if err == nil {
				t.Fatal("Generate succeeded, want an error")
			}
			if !strings.Contains(err.Error(), tc.match) {
				t.Fatalf("error %q does not mention %q", err, tc.match)
			}
		})
	}
}

func TestGenerateFinalitySubscribersAttestationStyle(t *testing.T) {
	p := with(decoupledParams(), func(p *DrawParams) { p.FsSubnets = 4 })
	a := mustGenerate(t, p, decoupledSupers)
	if len(a.FinalitySubscribers) != 4 {
		t.Fatalf("finality_subscribers len %d, want 4", len(a.FinalitySubscribers))
	}
	counts := map[int]int{}
	for i, subs := range a.FinalitySubscribers {
		if !sortedDistinct(subs) || len(subs) < 10 {
			t.Fatalf("finality subnet %d: %v, want ≥10 sorted distinct", i, subs)
		}
		for _, node := range subs {
			if node < 0 || node >= 16 {
				t.Fatalf("finality subnet %d: node %d out of range", i, node)
			}
			counts[node]++
		}
	}
	for node := range 16 {
		if counts[node] < 2 {
			t.Fatalf("node %d on %d finality subnets, want ≥2", node, counts[node])
		}
	}
}

func TestGenerateFinalitySubnetOfPartitionsValidators(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	if len(a.FinalitySubnetOf) != 32 {
		t.Fatalf("finality_subnet_of len %d, want 32", len(a.FinalitySubnetOf))
	}
	for v, s := range a.FinalitySubnetOf {
		if s < 0 || s >= 2 {
			t.Fatalf("validator %d on subnet %d", v, s)
		}
	}
}

func TestGenerateFinalitySubnetOfTieredCoversEmergentV(t *testing.T) {
	a := mustGenerate(t, tieredParams(), decoupledSupers)
	if len(a.FinalitySubnetOf) != a.Params.V {
		t.Fatalf("finality_subnet_of len %d, want V=%d", len(a.FinalitySubnetOf), a.Params.V)
	}
	for v, s := range a.FinalitySubnetOf {
		if s < 0 || s >= 2 {
			t.Fatalf("validator %d on subnet %d", v, s)
		}
	}
}

func TestGenerateValidatorsPerSubnetCountsDraw(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	want := make([]int, 2)
	for _, s := range a.FinalitySubnetOf {
		want[s]++
	}
	if !slices.Equal(a.ValidatorsPerSubnet, want) {
		t.Fatalf("validators_per_subnet = %v, want %v", a.ValidatorsPerSubnet, want)
	}
}

func TestGenerateACVotersFreshPerSlot(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	var seen [][]int
	for _, sp := range a.Slots {
		if len(sp.ACVoters) != 8 {
			t.Fatalf("slot %d: %d AC voters, want 8", sp.Slot, len(sp.ACVoters))
		}
		var vals []int
		for _, r := range sp.ACVoters {
			if r.Val < 0 || r.Val >= 32 || r.Node != r.Val%16 {
				t.Fatalf("slot %d: bad AC voter %+v", sp.Slot, r)
			}
			vals = append(vals, r.Val)
		}
		if countDistinct(vals) != 8 {
			t.Fatalf("slot %d: AC voters %v not distinct", sp.Slot, vals)
		}
		if len(sp.Committees) != 0 || len(sp.SubnetOf) != 0 || len(sp.Aggregators) != 0 {
			t.Fatalf("slot %d: committees on the AC", sp.Slot)
		}
		slices.Sort(vals)
		seen = append(seen, vals)
	}
	if countDistinct(seen) < 2 {
		t.Fatal("AC voters not re-drawn per slot")
	}
}

// With this seed and sparse subscribe sets, some aggregator's host must sit outside its
// subnet: aggregators come from the whole validator set, not the members.
func TestGenerateFCAggregatorsFromEntireValidatorSet(t *testing.T) {
	p := with(decoupledParams(), func(p *DrawParams) {
		p.NumSlots, p.FsSubnets, p.SubnetsPerNode, p.SubscribeFloor = 8, 4, 1, 1
	})
	a := mustGenerate(t, p, decoupledSupers)
	for _, sp := range a.Slots {
		for subnet, aggs := range sp.FinalityAggregators {
			for _, r := range aggs {
				if !slices.Contains(a.FinalitySubscribers[subnet], r.Node) {
					return
				}
			}
		}
	}
	t.Fatal("every aggregator host is a subnet member; want draws from the whole set")
}

func TestGenerateDecoupledProposersAreFullCustody(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	if len(a.FullCustody) == 0 {
		t.Fatal("no full-custody set")
	}
	for _, sp := range a.Slots {
		if !slices.Contains(a.FullCustody, sp.Proposer) {
			t.Fatalf("slot %d proposer %d not full-custody", sp.Slot, sp.Proposer)
		}
	}
}

func TestGenerateFinalityRoundOfPartitionsValidators(t *testing.T) {
	a := mustGenerate(t, segregatedParams(), decoupledSupers)
	if len(a.FinalityRoundOf) != 32 {
		t.Fatalf("finality_round_of len %d, want 32", len(a.FinalityRoundOf))
	}
	for v, r := range a.FinalityRoundOf {
		if r < 0 || r >= 2 {
			t.Fatalf("validator %d in round %d", v, r)
		}
	}
}

func TestGenerateFinalityRoundOfTieredCoversEmergentV(t *testing.T) {
	p := with(segregatedParams(), func(p *DrawParams) { p.Dist = "tiered" })
	a := mustGenerate(t, p, decoupledSupers)
	if len(a.FinalityRoundOf) != a.Params.V {
		t.Fatalf("finality_round_of len %d, want V=%d", len(a.FinalityRoundOf), a.Params.V)
	}
	for v, r := range a.FinalityRoundOf {
		if r < 0 || r >= 2 {
			t.Fatalf("validator %d in round %d", v, r)
		}
	}
}

func TestGenerateValidatorsPerRoundSubnetCountsDraws(t *testing.T) {
	a := mustGenerate(t, segregatedParams(), decoupledSupers)
	want := [][]int{{0, 0}, {0, 0}}
	for v, r := range a.FinalityRoundOf {
		want[r][a.FinalitySubnetOf[v]]++
	}
	if !reflect.DeepEqual(a.ValidatorsPerRoundSubnet, want) {
		t.Fatalf("validators_per_round_subnet = %v, want %v", a.ValidatorsPerRoundSubnet, want)
	}
	total := 0
	for s, count := range a.ValidatorsPerSubnet {
		col := 0
		for _, row := range a.ValidatorsPerRoundSubnet {
			col += row[s]
		}
		if col != count {
			t.Fatalf("subnet %d: rounds sum to %d, want %d", s, col, count)
		}
		total += col
	}
	if total != 32 {
		t.Fatalf("cells sum to %d, want V=32", total)
	}
}

// Base decoupled: aggregators ride only the finality-boundary slot (k=2). Segregated:
// every AC slot is a round with a fresh draw.
func TestGenerateFCAggregatorsPerSlotDraw(t *testing.T) {
	for _, segregated := range []bool{false, true} {
		t.Run(fmt.Sprintf("segregated=%v", segregated), func(t *testing.T) {
			p := decoupledParams()
			if segregated {
				p = with(segregatedParams(), func(p *DrawParams) { p.NumSlots = 8 })
			}
			a := mustGenerate(t, p, decoupledSupers)
			var seen [][]int
			for _, sp := range a.Slots {
				if !segregated && sp.Slot%2 != 0 {
					if sp.FinalityAggregators != nil {
						t.Fatalf("slot %d: aggregators off the boundary", sp.Slot)
					}
					continue
				}
				if len(sp.FinalityAggregators) != 2 {
					t.Fatalf("slot %d: %d aggregator lists, want 2",
						sp.Slot, len(sp.FinalityAggregators))
				}
				var vals []int
				for subnet, aggs := range sp.FinalityAggregators {
					if len(aggs) != 2 {
						t.Fatalf("slot %d subnet %d: %d aggregators", sp.Slot, subnet, len(aggs))
					}
					var sv []int
					for pos, r := range aggs {
						if r.Val < 0 || r.Val >= 32 || r.Node != r.Val%16 ||
							r.Subnet != subnet || r.Position != pos {
							t.Fatalf("slot %d subnet %d: bad ref %+v", sp.Slot, subnet, r)
						}
						sv = append(sv, r.Val)
					}
					if countDistinct(sv) != len(sv) {
						t.Fatalf("slot %d subnet %d: repeated validators %v", sp.Slot, subnet, sv)
					}
					vals = append(vals, sv...)
				}
				seen = append(seen, vals)
			}
			if segregated && countDistinct(seen) < 2 {
				t.Fatal("round aggregators not re-drawn per AC slot")
			}
		})
	}
}

func TestGenerateSegregationOffOmitsKeys(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	d := jsonMap(t, a)
	for _, k := range []string{"finality_round_of", "validators_per_round_subnet"} {
		if _, ok := d[k]; ok {
			t.Errorf("key %q present without segregation", k)
		}
	}
	for i, s := range jsonSlots(t, a) {
		if _, ok := s["finality_aggregators"]; ok != (i%2 == 0) {
			t.Errorf("slot %d: finality_aggregators present = %v", i, ok)
		}
	}
}

func TestGenerateFCAttestationBucketsDealtPerCell(t *testing.T) {
	p := with(segregatedParams(), func(p *DrawParams) {
		p.V, p.NumSlots, p.FCAttestationStaggerBuckets = 64, 6, 3
	})
	a := mustGenerate(t, p, decoupledSupers)
	if !reflect.DeepEqual(a, mustGenerate(t, p, decoupledSupers)) {
		t.Fatal("same params, different plans")
	}
	for _, sp := range a.Slots {
		cells := a.ValidatorsPerRoundSubnet[sp.Slot%2]
		if len(sp.FinalityAttestationBuckets) != len(cells) {
			t.Fatalf("slot %d: %d bucket cells, want %d",
				sp.Slot, len(sp.FinalityAttestationBuckets), len(cells))
		}
		for subnet, buckets := range sp.FinalityAttestationBuckets {
			if len(buckets) != cells[subnet] {
				t.Fatalf("slot %d subnet %d: %d positions, want %d",
					sp.Slot, subnet, len(buckets), cells[subnet])
			}
			sizes := make([]int, 3)
			for _, b := range buckets {
				if b < 0 || b >= 3 {
					t.Fatalf("slot %d subnet %d: bucket %d", sp.Slot, subnet, b)
				}
				sizes[b]++
			}
			if slices.Max(sizes)-slices.Min(sizes) > 1 {
				t.Fatalf("slot %d subnet %d: bucket sizes %v", sp.Slot, subnet, sizes)
			}
		}
	}
	if s0, s2 := a.Slots[0], a.Slots[2]; reflect.DeepEqual(s0.FinalityAttestationBuckets,
		s2.FinalityAttestationBuckets) {
		t.Fatal("same round, same deal; want a fresh deal per slot")
	}
}

func TestGenerateFCAttestationBucketsAbsentWithoutStagger(t *testing.T) {
	for _, s := range jsonSlots(t, mustGenerate(t, segregatedParams(), decoupledSupers)) {
		if _, ok := s["finality_attestation_buckets"]; ok {
			t.Fatalf("slot %v: finality_attestation_buckets without the stagger", s["slot"])
		}
	}
}

// X = 3, S = 2: six aggregator lists per slot, committee c on subnet c % 2. The first S lists
// are the one-committee draw, and the committee deal is the 3-bucket stagger deal.
func TestGenerateFCCommitteesDraw(t *testing.T) {
	base := with(segregatedParams(), func(p *DrawParams) { p.V, p.NumSlots = 64, 4 })
	a := mustGenerate(t, with(base, func(p *DrawParams) {
		p.FCCommitteesPerSubnetPerSlot = 3
	}), decoupledSupers)
	one := mustGenerate(t, base, decoupledSupers)
	staggered := mustGenerate(t, with(base, func(p *DrawParams) {
		p.FCAttestationStaggerBuckets = 3
	}), decoupledSupers)
	for i, sp := range a.Slots {
		if len(sp.FinalityAggregators) != 6 {
			t.Fatalf("slot %d: %d committees, want 6", i, len(sp.FinalityAggregators))
		}
		for c, aggs := range sp.FinalityAggregators {
			if len(aggs) != 2 {
				t.Fatalf("slot %d committee %d: %d aggregators, want 2", i, c, len(aggs))
			}
			for _, r := range aggs {
				if r.Subnet != c%2 {
					t.Fatalf("slot %d committee %d: ref on subnet %d", i, c, r.Subnet)
				}
			}
		}
		if !reflect.DeepEqual(sp.FinalityAggregators[:2], one.Slots[i].FinalityAggregators) {
			t.Fatalf("slot %d: first committees differ from the one-committee draw", i)
		}
		if want := staggered.Slots[i].FinalityAttestationBuckets; !reflect.DeepEqual(
			sp.FinalityAttestationBuckets, want) {
			t.Fatalf("slot %d: committee deal differs from the stagger deal", i)
		}
	}
	key := "fc_committees_per_subnet_per_slot"
	if got := jsonMap(t, a)["params"].(map[string]any)[key]; got != 3.0 {
		t.Fatalf("params.%s = %v, want 3", key, got)
	}
	if _, ok := jsonMap(t, one)["params"].(map[string]any)[key]; ok {
		t.Fatalf("params.%s present with one committee", key)
	}
}

func TestGenerateAggregatorsVaryAcrossSlots(t *testing.T) {
	p := with(pyParams(40, 80, 2, 4), func(p *DrawParams) {
		p.SubscribeFloor, p.TargetAggregators, p.Seed, p.NumSlots = 20, 4, 7, 4
	})
	var perSlot [][]int
	for _, sp := range mustGenerate(t, p, nil).Slots {
		perSlot = append(perSlot, sp.Aggregators[0])
	}
	if countDistinct(perSlot) < 2 {
		t.Fatal("aggregators not re-drawn per slot")
	}
}

func TestGenerateTieredCounts(t *testing.T) {
	a := mustGenerate(t, tieredParams(), decoupledSupers)
	if len(a.ValidatorCounts) != 16 {
		t.Fatalf("validator_counts len %d, want 16", len(a.ValidatorCounts))
	}
	sum := 0
	for node, c := range a.ValidatorCounts {
		if slices.Contains(decoupledSupers, node) {
			if c < 1 || c > 1000 {
				t.Fatalf("supernode %d hosts %d", node, c)
			}
		} else if c < 1 || c > 3 {
			t.Fatalf("regular node %d hosts %d", node, c)
		}
		sum += c
	}
	if a.Params.V != sum {
		t.Fatalf("V = %d, want Σ counts = %d", a.Params.V, sum)
	}
	if _, ok := jsonMap(t, a)["validator_counts"]; !ok {
		t.Fatal("validator_counts missing from JSON")
	}
}

func TestGenerateTieredRefsUseContiguousRanges(t *testing.T) {
	a := mustGenerate(t, tieredParams(), decoupledSupers)
	starts := []int{0}
	for _, c := range a.ValidatorCounts {
		starts = append(starts, starts[len(starts)-1]+c)
	}
	check := func(r AttesterRef) {
		if r.Val < starts[r.Node] || r.Val >= starts[r.Node+1] {
			t.Fatalf("validator %d not in node %d's range [%d, %d)",
				r.Val, r.Node, starts[r.Node], starts[r.Node+1])
		}
	}
	for _, sp := range a.Slots {
		for _, r := range sp.ACVoters {
			check(r)
		}
		for _, aggs := range sp.FinalityAggregators {
			for _, r := range aggs {
				check(r)
			}
		}
	}
	want := make([]int, len(a.ValidatorsPerSubnet))
	for _, s := range a.FinalitySubnetOf {
		want[s]++
	}
	if !slices.Equal(a.ValidatorsPerSubnet, want) {
		t.Fatalf("validators_per_subnet = %v, want %v", a.ValidatorsPerSubnet, want)
	}
	total := 0
	for _, c := range want {
		total += c
	}
	if total != a.Params.V {
		t.Fatalf("Σ validators_per_subnet = %d, want V=%d", total, a.Params.V)
	}
}

func TestGenerateTieredDeterministicPerDistSeed(t *testing.T) {
	a := mustGenerate(t, tieredParams(), decoupledSupers)
	b := mustGenerate(t, tieredParams(), decoupledSupers)
	if !slices.Equal(a.ValidatorCounts, b.ValidatorCounts) {
		t.Fatal("same dist_seed, different counts")
	}
	c := mustGenerate(t, with(tieredParams(), func(p *DrawParams) { p.DistSeed = 8 }),
		decoupledSupers)
	if slices.Equal(a.ValidatorCounts, c.ValidatorCounts) {
		t.Fatal("dist_seed+1 gave the same counts")
	}
}

func TestGenerateTieredSuperMeanCalibrated(t *testing.T) {
	p := with(tieredParams(), func(p *DrawParams) { p.N, p.FsSubnets = 1000, 4 })
	supers := make([]int, 500)
	for i := range supers {
		supers[i] = i
	}
	a := mustGenerate(t, p, supers)
	sum := 0
	for _, node := range supers {
		sum += a.ValidatorCounts[node]
	}
	if mean := float64(sum) / float64(len(supers)); mean < 0.85*200 || mean > 1.15*200 {
		t.Fatalf("supernode mean %v, want within 15%% of 200", mean)
	}
}

func TestGenerateExplicitCounts(t *testing.T) {
	counts := make([]int, 16)
	sum := 0
	for i := range counts {
		counts[i] = i + 1
		sum += i + 1
	}
	p := with(decoupledParams(), func(p *DrawParams) {
		p.Dist, p.ExplicitCounts = "explicit", counts
	})
	a := mustGenerate(t, p, decoupledSupers)
	if !slices.Equal(a.ValidatorCounts, counts) || a.Params.V != sum {
		t.Fatalf("counts %v V %d, want %v V %d", a.ValidatorCounts, a.Params.V, counts, sum)
	}
	p.ExplicitCounts = []int{1, 2}
	if _, err := Generate(p, decoupledSupers); err == nil ||
		!strings.Contains(err.Error(), "length N") {
		t.Fatalf("short explicit_counts: err = %v, want a length N error", err)
	}
}

func TestGenerateUniformOmitsValidatorCounts(t *testing.T) {
	a := mustGenerate(t, decoupledParams(), decoupledSupers)
	if a.ValidatorCounts != nil {
		t.Fatalf("validator_counts = %v under uniform", a.ValidatorCounts)
	}
	if _, ok := jsonMap(t, a)["validator_counts"]; ok {
		t.Fatal("validator_counts in JSON under uniform")
	}
}

// PQ: P distinct nodes per round from their own stream, so the other draws do not move; none
// at P = 0, and segregation is required.
func TestGenerateProofAggregators(t *testing.T) {
	base := mustGenerate(t, segregatedParams(), decoupledSupers)
	a := mustGenerate(t, with(segregatedParams(), func(p *DrawParams) { p.ProofAggregators = 3 }),
		decoupledSupers)
	if a.Params.ProofAggregators != 3 || base.Params.ProofAggregators != 0 {
		t.Fatalf("params proof_aggregators = %d, base %d", a.Params.ProofAggregators,
			base.Params.ProofAggregators)
	}
	var rounds [][]int
	for s, sp := range a.Slots {
		if len(sp.ProofAggregators) != 3 || !slices.IsSorted(sp.ProofAggregators) ||
			len(slices.Compact(slices.Clone(sp.ProofAggregators))) != 3 {
			t.Fatalf("slot %d proof aggregators %v, want 3 sorted distinct", s, sp.ProofAggregators)
		}
		for _, n := range sp.ProofAggregators {
			if n < 0 || n >= a.Params.N {
				t.Fatalf("slot %d proof aggregator %d out of range", s, n)
			}
		}
		if base.Slots[s].ProofAggregators != nil {
			t.Fatalf("slot %d: proof aggregators drawn at P = 0", s)
		}
		sp.ProofAggregators = nil
		if !reflect.DeepEqual(sp, base.Slots[s]) {
			t.Fatalf("slot %d: the proof draw moved another draw", s)
		}
		rounds = append(rounds, a.Slots[s].ProofAggregators)
	}
	if slices.EqualFunc(rounds[1:], rounds[:len(rounds)-1], slices.Equal) {
		t.Fatal("same proof aggregators every round; want a fresh draw per round")
	}
	for name, p := range map[string]DrawParams{
		"base mode": with(decoupledParams(), func(p *DrawParams) { p.ProofAggregators = 1 }),
		"above N":   with(segregatedParams(), func(p *DrawParams) { p.ProofAggregators = 17 }),
	} {
		if _, err := Generate(p, decoupledSupers); err == nil {
			t.Errorf("%s: Generate succeeded, want an error", name)
		}
	}
	v := a.Node(a.Slots[0].ProofAggregators[0])
	if !v.HasProofAggregators || !v.ProofAggregator[0] || len(v.ProofAggregator) != len(a.Slots) {
		t.Fatalf("view: has %v, rounds %v", v.HasProofAggregators, v.ProofAggregator)
	}
	if bv := base.Node(0); bv.HasProofAggregators || bv.ProofAggregator != nil {
		t.Fatal("view without the draw has proof aggregators")
	}
}
