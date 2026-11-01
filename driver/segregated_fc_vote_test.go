package driver_test

import (
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// segregatedFCAssignment is decoupledFCAssignment's segregation twin: the per-validator round
// draw roundOf joins subnetOf (V = len = len(subnetOf); v's host is v % N), the (round, subnet)
// cell counts are accumulated from the two, and aggregators — slotAggs[slot][subnet] = validator
// ids — ride EVERY slot (each AC slot is a round). slotAggs may be nil (no aggregation phase:
// isolates the vote, like the base fixture).
func segregatedFCAssignment(
	n, k int, subnets [][]int, subnetOf, roundOf []int, slotAggs [][][]int, proposer, numSlots int,
) *schedule.Assignment {
	vps := make([]int, len(subnets))
	for _, s := range subnetOf {
		vps[s]++
	}
	vprs := make([][]int, k)
	for r := range vprs {
		vprs[r] = make([]int, len(subnets))
	}
	for v, s := range subnetOf {
		vprs[roundOf[v]][s]++
	}
	slots := make([]schedule.SlotPlan, numSlots)
	for s := range slots {
		slots[s] = schedule.SlotPlan{Slot: s, Proposer: proposer}
		if slotAggs != nil {
			refs := make([][]schedule.AttesterRef, len(subnets))
			for subnet, vals := range slotAggs[s] {
				for pos, v := range vals {
					refs[subnet] = append(refs[subnet],
						schedule.AttesterRef{Node: v % n, Val: v, Subnet: subnet, Position: pos})
				}
			}
			slots[s].FinalityAggregators = refs
		}
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: len(subnetOf), AcSlotsPerFinalitySlot: k, FsSubnets: len(subnets), NumSlots: numSlots,
		},
		FinalitySubscribers:      subnets,
		FinalitySubnetOf:         subnetOf,
		ValidatorsPerSubnet:      vps,
		FinalityRoundOf:          roundOf,
		ValidatorsPerRoundSubnet: vprs,
		Slots:                    slots,
	}
}

// svExpectedReceivers is the expected receiver set of validator val's round vote in AC slot
// `slot`: the stable members of its drawn subnet ∪ THAT SLOT's aggregator host nodes for the
// subnet ∪ the NEXT slot's aggregator hosts — those pre-join (Subscribe) at beginSlot(slot),
// before the vote publishes at +fc_vote_offset, so they hear the current round's tail by
// construction (the per-slot cadence's inherent overlap; in base mode the next pre-join always
// lands after the votes). Minus the publishing host when it is in the set. With FC committees
// the hosts of every committee on the subnet count: each holds the subnet until the deadline.
func svExpectedReceivers(a *schedule.Assignment, slot, val int) map[int]bool {
	subnet := a.FinalitySubnetOf[val]
	want := map[int]bool{}
	for _, nd := range a.FinalitySubscribers[subnet] {
		want[nd] = true
	}
	for s := slot; s <= slot+1 && s < len(a.Slots); s++ {
		for c, refs := range a.Slots[s].FinalityAggregators {
			if c%len(a.FinalitySubscribers) != subnet {
				continue
			}
			for _, r := range refs {
				want[r.Node] = true
			}
		}
	}
	delete(want, val%a.Params.N)
	return want
}

// assertRoundVoteCoverage checks the segregation invariant for AC slot `slot`: ONLY validators
// whose round is slot % k have votes there, and each reaches exactly svExpectedReceivers — no
// missing, no dup, no leak, no out-of-round vote.
func assertRoundVoteCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	k := a.Params.AcSlotsPerFinalitySlot
	got := map[fvKey]map[int]bool{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityVote || ar.ID.Slot != slot {
			continue
		}
		if a.FinalityRoundOf[ar.ID.Attester] != slot%k {
			t.Fatalf("slot %d carries a vote from val %d of round %d (want only round %d)",
				slot, ar.ID.Attester, a.FinalityRoundOf[ar.ID.Attester], slot%k)
		}
		key := fvKey{ar.ID.Subnet, ar.ID.Attester}
		if got[key] == nil {
			got[key] = map[int]bool{}
		}
		if got[key][ar.Node] {
			t.Fatalf("duplicate round vote subnet %d val %d at node %d", key.subnet, key.val, ar.Node)
		}
		got[key][ar.Node] = true
	}
	for val, subnet := range a.FinalitySubnetOf {
		g := got[fvKey{subnet, val}]
		if a.FinalityRoundOf[val] != slot%k {
			if g != nil {
				t.Fatalf("val %d (round %d) voted in slot %d", val, a.FinalityRoundOf[val], slot)
			}
			continue
		}
		want := svExpectedReceivers(a, slot, val)
		for rcv := range g {
			if !want[rcv] {
				t.Fatalf("round vote subnet %d val %d leaked to %d", subnet, val, rcv)
			}
		}
		if len(g) != len(want) {
			t.Fatalf("round vote subnet %d val %d: got %d receivers %v, want %d %v",
				subnet, val, len(g), keys(g), len(want), keys(want))
		}
	}
}

// In AC slot s, ONLY the validators whose drawn round is s % k emit finality votes — each on its
// validator's drawn subnet, reaching exactly the subnet's other members — and over one full
// finality slot (k AC slots) every validator votes exactly once. Both rounds populate both
// subnets here, so each slot carries a member publish and a fan-out publish per node.
func TestSegregatedRoundVoteCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 8 nodes, member partition evens/odds. V=16, host = v%8; vals 0..7 vote subnet 0,
		// vals 8..15 subnet 1; round = val % 2 ⇒ every (round, subnet) cell holds 4 validators.
		subnetOf := make([]int, 16)
		roundOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
			roundOf[v] = v % 2
		}
		a := segregatedFCAssignment(
			8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, 2)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCVoteOffset: time.Second,
			ValidatorSegregation: true, RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 4, dc)

		s.run(t, 2) // one full finality slot = rounds 0 and 1

		assertRoundVoteCoverage(t, a, rec, 0)
		assertRoundVoteCoverage(t, a, rec, 1)

		// Over the finality slot every validator's vote shows up in EXACTLY its round's slot.
		votedIn := map[int][]int{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind != node.KindFinalityVote {
				continue
			}
			if !slices.Contains(votedIn[ar.ID.Attester], ar.ID.Slot) {
				votedIn[ar.ID.Attester] = append(votedIn[ar.ID.Attester], ar.ID.Slot)
			}
		}
		for val, round := range roundOf {
			if !slices.Equal(votedIn[val], []int{round}) {
				t.Fatalf("val %d voted in slots %v, want exactly its round slot [%d]",
					val, votedIn[val], round)
			}
		}

		// Per slot: 4 member votes reach 3, 4 fan-out votes reach 4 ⇒ 28 arrivals each.
		for slot := range 2 {
			want := 0
			for val := range a.FinalitySubnetOf {
				if roundOf[val] == slot%2 {
					want += len(svExpectedReceivers(a, slot, val))
				}
			}
			if want != 28 {
				t.Fatalf("fixture drifted: slot %d expected-receiver total = %d, want 28", slot, want)
			}
			got := 0
			for _, ar := range rec.Arrivals() {
				if ar.ID.Kind == node.KindFinalityVote && ar.ID.Slot == slot {
					got++
				}
			}
			if got != want {
				t.Fatalf("slot %d round vote arrivals = %d, want %d", slot, got, want)
			}
		}
	})
}

// pubClock is a Recorder that also keeps each publish instant (the Recorder keeps only delays).
type pubClock struct {
	*metrics.Recorder
	mu sync.Mutex
	at map[metrics.MsgID]time.Time
}

func (c *pubClock) OnPublish(id metrics.MsgID, votedBlock bool, at time.Time) {
	c.Recorder.OnPublish(id, votedBlock, at)
	c.mu.Lock()
	c.at[id] = at
	c.mu.Unlock()
}

// Staggered FC votes: each validator publishes at round start + its drawn bucket × step, not
// in one burst, under both transports — and the round coverage is unchanged.
func TestSegregatedStaggeredFCVotes(t *testing.T) {
	for _, partial := range []bool{false, true} {
		name := map[bool]string{false: "classic", true: "partial"}[partial]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// TestSegregatedRoundVoteCoverage's fixture: 4 validators per (round, subnet) cell.
				subnetOf := make([]int, 16)
				roundOf := make([]int, 16)
				for v := range subnetOf {
					subnetOf[v] = v / 8
					roundOf[v] = v % 2
				}
				a := segregatedFCAssignment(
					8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, 2)
				for s := range a.Slots {
					a.Slots[s].FinalityVoteBuckets = [][]int{{s % 3, 1, 2, 0}, {2, 0, 1, s % 3}}
				}
				// FCVoteOffset (5s) must be ignored: every vote lands on its bucket instead.
				const step = time.Second
				clock := &pubClock{Recorder: metrics.NewRecorder(),
					at: map[metrics.MsgID]time.Time{}}
				dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
					FCVoteOffset: 5 * time.Second, ValidatorSegregation: true,
					RoundAggregationFraction: 67, FCVoteStaggerStep: step}
				var s *scenario
				if partial {
					s = buildPartialDecoupledScenario(t, a, 4*time.Second, nil, clock, 4, dc)
				} else {
					s = buildDecoupledScenario(t, a, 4*time.Second, nil, clock, 4, dc)
				}
				runStart := s.run(t, 2)

				published, offsets := 0, map[time.Duration]bool{}
				for id, at := range clock.at {
					if id.Kind != node.KindFinalityVote {
						continue
					}
					published++
					pos := a.FinalityPosition(id.Attester)
					bucket := a.Slots[id.Slot].FinalityVoteBuckets[id.Subnet][pos]
					offset := at.Sub(runStart.Add(time.Duration(id.Slot) * s.slotDur))
					want := time.Duration(bucket) * step
					if offset < want || offset >= want+driver.FCVoteJitter {
						t.Fatalf("slot %d val %d published at +%v, want bucket %d in [+%v, +%v)",
							id.Slot, id.Attester, offset, bucket, want, want+driver.FCVoteJitter)
					}
					offsets[want] = true
				}
				if published != 16 || len(offsets) != 3 {
					t.Fatalf("published %d FC votes over %d offsets, want 16 over 3",
						published, len(offsets))
				}
				assertRoundVoteCoverage(t, a, clock.Recorder, 0)
				assertRoundVoteCoverage(t, a, clock.Recorder, 1)
			})
		})
	}
}

// Staggered finality attestations end to end: simctl's staggered fixture (Python-drawn buckets
// 0..2) runs through RunNode, the path both backends take. Every validator publishes once per
// fslot at its slot start + bucket × step (fc_vote_offset_ms is ignored), each round reaches its
// subnet, the votes reach the slot's aggregators before the round deadline, and the aggregates
// cover all.
func TestStaggeredFCVotesFromSchedule(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	for _, transport := range []string{"classic", "partial"} {
		t.Run(transport, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, err := schedule.Load(
					filepath.Join("..", "schedule", "testdata", "staggered_schedule.json"))
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				a.Run = testRun()
				a.Run.Attestation.Transport = transport
				a.Run.DecoupledConsensus = schedule.DecoupledConsensusConfig{Enabled: true,
					FCVoteOffsetMs: 5000, RoundAggregationFraction: 75,
					FCVoteStagger: true, FCVoteStaggerTailMs: 2000, FCVoteStaggerStepMs: 1000}
				nw := fleetNetsim(t, a, netsim.Config{N: a.Params.N, P: 6, Seed: 1,
					MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond})
				clock := &pubClock{Recorder: metrics.NewRecorder(),
					at: map[metrics.MsgID]time.Time{}}
				runStart := runFleet(t, nw, a, clock)

				const step = time.Second
				slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
				published, offsets := 0, map[time.Duration]bool{}
				for id, at := range clock.at {
					if id.Kind != node.KindFinalityVote {
						continue
					}
					published++
					pos := a.FinalityPosition(id.Attester)
					bucket := a.Slots[id.Slot].FinalityVoteBuckets[id.Subnet][pos]
					offset := at.Sub(runStart.Add(time.Duration(id.Slot) * slotDur))
					want := time.Duration(bucket) * step
					if offset < want || offset >= want+driver.FCVoteJitter {
						t.Fatalf("slot %d val %d published at +%v, want bucket %d in [+%v, +%v)",
							id.Slot, id.Attester, offset, bucket, want, want+driver.FCVoteJitter)
					}
					offsets[want] = true
				}
				fslots := a.Params.NumSlots / a.Params.AcSlotsPerFinalitySlot
				if want := a.Params.V * fslots; published != want || len(offsets) != 3 {
					t.Fatalf("published %d FC votes over %d offsets, want %d over 3",
						published, len(offsets), want)
				}

				// due − last bucket is the smallest budget any vote has before the deadline.
				last := time.Duration(a.MaxFinalityVoteBucket()) * step
				budget := 75*slotDur/100 - last
				for slot := range a.Params.NumSlots {
					assertRoundVoteCoverage(t, a, clock.Recorder, slot)
					assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
					for subnet, refs := range a.Slots[slot].FinalityAggregators {
						aggs := aggHostNodes(refs)
						got := clock.FinalityCoverageAtDeadline(slot, subnet, aggs, budget)
						if got != 1.0 {
							t.Fatalf("FinalityCoverageAtDeadline(slot %d, subnet %d) = %v, "+
								"want 1.0", slot, subnet, got)
						}
					}
				}
			})
		})
	}
}
