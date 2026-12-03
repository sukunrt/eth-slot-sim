package driver_test

import (
	"bytes"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

const pqOnlyYAML = "pq: {merge_mode: proof_aggregators, inclusion_delay_slots: 2, " +
	"proof_size: 20000, proof_aggregators: 2, merge_fan_in: 4, merge_due_ms: 11000, " +
	"prove_ms_per_signature: 50}\n"

// staggerYAML is dcYAML with staggered FC attestations (1 s buckets) in place of FC committees.
var staggerYAML = strings.Replace(dcYAML, "fc_committees_per_subnet_per_slot: 2",
	"fc_attestation_stagger: true", 1)

func slotDuration(a *schedule.Assignment) time.Duration {
	return time.Duration(a.Run.SlotDurationSeconds) * time.Second
}

func assertOnlyKinds(t *testing.T, clock *pubClock, kinds ...node.Kind) {
	t.Helper()
	for _, p := range clock.Publishes() {
		if !slices.Contains(kinds, p.ID.Kind) {
			t.Fatalf("published %+v, want only kinds %v", p.ID, kinds)
		}
	}
	for _, ar := range clock.Arrivals() {
		if !slices.Contains(kinds, ar.ID.Kind) {
			t.Fatalf("arrival %+v, want only kinds %v", ar.ID, kinds)
		}
	}
	if m, in := clock.Merges(), clock.Inclusions(); len(m) > 0 || len(in) > 0 {
		t.Fatalf("%d merges and %d inclusions, want none", len(m), len(in))
	}
}

func assertNoBlockVotes(t *testing.T, clock *pubClock, kind node.Kind) int {
	t.Helper()
	n := 0
	for _, p := range clock.Publishes() {
		if p.ID.Kind != kind {
			continue
		}
		n++
		if p.VotedOrigin != -1 {
			t.Fatalf("%+v voted %d, want -1 (no block)", p.ID, p.VotedOrigin)
		}
	}
	return n
}

// Legacy attestations alone: every seat attests at its deadline for the prior head, and each
// attestation reaches exactly its subnet's subscribers.
func TestOnlyLegacyAttestations(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	runConfig(t, legacyYAML+"only: [attestations]\n", func(t *testing.T, a *schedule.Assignment,
		clock *pubClock, runStart time.Time) {
		assertOnlyKinds(t, clock, node.KindAttestation)
		want := 0
		for _, sp := range a.Slots {
			for _, seats := range sp.Committees {
				want += len(seats)
			}
		}
		if got := assertNoBlockVotes(t, clock, node.KindAttestation); got != want {
			t.Fatalf("%d attestations published, want the plan's %d", got, want)
		}
		due := time.Duration(a.Run.Attestation.AttestationDueMs) * time.Millisecond
		for id, at := range clock.at {
			if want := runStart.Add(time.Duration(id.Slot)*slotDuration(a) + due); !at.Equal(want) {
				t.Fatalf("%+v published at %v after its deadline", id, at.Sub(want))
			}
		}
		for slot := range a.Params.NumSlots {
			assertCoverageNoLeakage(t, a, clock.Recorder, slot)
		}
	})
}

type arrival struct {
	id   metrics.MsgID
	node int
}

// Staggered FC attestations alone keep their bucket instants, vote no block, and reach the same
// receivers as in the full run of the same config and seed.
func TestOnlyStaggeredFCAttestations(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	collect := func(yaml string, check func(*testing.T, *schedule.Assignment, *pubClock,
		time.Time)) (map[metrics.MsgID]time.Duration, map[arrival]bool) {
		offsets, arrivals := map[metrics.MsgID]time.Duration{}, map[arrival]bool{}
		runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
			runStart time.Time) {
			for id, at := range clock.at {
				if id.Kind == node.KindFinalityAttestation {
					offsets[id] = at.Sub(runStart.Add(time.Duration(id.Slot) * slotDuration(a)))
				}
			}
			for _, ar := range clock.Arrivals() {
				if ar.ID.Kind == node.KindFinalityAttestation {
					arrivals[arrival{ar.ID, ar.Node}] = true
				}
			}
			if check != nil {
				check(t, a, clock, runStart)
			}
		})
		return offsets, arrivals
	}
	offsets, arrivals := collect(staggerYAML+"only: [attestations]\n", func(t *testing.T,
		a *schedule.Assignment, clock *pubClock, runStart time.Time) {
		assertOnlyKinds(t, clock, node.KindFinalityAttestation)
		k, want := a.Params.AcSlotsPerFinalitySlot, 0
		for slot := range a.Params.NumSlots {
			for _, round := range a.FinalityRoundOf {
				if round == slot%k {
					want++
				}
			}
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
		if got := assertNoBlockVotes(t, clock, node.KindFinalityAttestation); got != want {
			t.Fatalf("%d FC attestations published, want the plan's %d", got, want)
		}
		step := time.Duration(a.Run.DecoupledConsensus.FCAttestationStaggerStepMs) *
			time.Millisecond
		buckets := map[int]bool{}
		for id, at := range clock.at {
			pos := a.FinalityPosition(id.Attester)
			bucket := a.Slots[id.Slot].FinalityAttestationBuckets[id.Subnet][pos]
			start := runStart.Add(time.Duration(id.Slot)*slotDuration(a) +
				time.Duration(bucket)*step)
			if at.Before(start) || !at.Before(start.Add(driver.FCAttestationJitter)) {
				t.Fatalf("%+v published at +%v, want bucket %d's window", id, at.Sub(start),
					bucket)
			}
			buckets[bucket] = true
		}
		if len(buckets) < 2 {
			t.Fatalf("FC attestations over buckets %v, want a stagger",
				slices.Sorted(maps.Keys(buckets)))
		}
	})
	fullOffsets, fullArrivals := collect(staggerYAML, nil)

	if !maps.Equal(offsets, fullOffsets) {
		t.Fatal("FC attestation publish instants differ from the full run's")
	}
	if !maps.Equal(arrivals, fullArrivals) {
		t.Fatalf("%d FC attestation arrivals, the full run %d: the sets differ", len(arrivals),
			len(fullArrivals))
	}
}

type aggDuty struct {
	due        time.Time
	order, pop int
}

func legacyAggDuties(a *schedule.Assignment, runStart time.Time) map[metrics.MsgID]aggDuty {
	due := time.Duration(a.Run.Attestation.AggregateDueMs) * time.Millisecond
	out := map[metrics.MsgID]aggDuty{}
	for s, sp := range a.Slots {
		at := runStart.Add(time.Duration(s)*slotDuration(a) + due)
		for ci, aggs := range sp.Aggregators {
			for _, nd := range aggs {
				out[metrics.AggregateID(s, sp.SubnetOf[ci], nd)] = aggDuty{at, ci, a.Params.Sc}
			}
		}
	}
	return out
}

func finalityAggDuties(a *schedule.Assignment, runStart time.Time) map[metrics.MsgID]aggDuty {
	slotMs := int64(a.Run.SlotDurationSeconds) * 1000
	dueMs := int64(a.Run.DecoupledConsensus.RoundAggregationFraction) * slotMs / 100
	x, subnets := int64(a.FinalityCommittees()), len(a.FinalitySubscribers)
	sizes := a.Node(0).FinalityCommitteeSizes
	out := map[metrics.MsgID]aggDuty{}
	for s, sp := range a.Slots {
		for c, refs := range sp.FinalityAggregators {
			ms := dueMs
			pop := 0
			if x > 1 {
				ms, pop = int64(c/subnets+1)*dueMs/x, sizes[s][c]
			} else {
				pop = a.ValidatorsPerRoundSubnet[s%a.Params.AcSlotsPerFinalitySlot][c]
			}
			at := runStart.Add(time.Duration(s)*slotDuration(a) +
				time.Duration(ms)*time.Millisecond)
			for _, ref := range refs {
				out[metrics.FinalityAggregateID(s, c, ref.Node)] = aggDuty{at, c, pop}
			}
		}
	}
	return out
}

func assumedBits(pop int, p float64) []byte {
	out := make([]byte, (pop+7)/8)
	for bit := range int(math.Round(p * float64(pop))) {
		out[bit>>3] |= 1 << (bit & 7)
	}
	return out
}

// Aggregates alone under pq: one per drawn aggregator, each with the assumed bits, proved on its
// node's one prover from its deadline. Receivers keep the first of equal-bit aggregates (the pq
// superset rule), so each committee reaches every node that does not aggregate it.
func TestOnlyPQAggregates(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	only := "only: [aggregations]\nassumed_participation: 0.5\n"
	for _, tc := range []struct {
		name   string
		yaml   string
		kind   node.Kind
		duties func(*schedule.Assignment, time.Time) map[metrics.MsgID]aggDuty
	}{
		{"legacy", legacyYAML + pqOnlyYAML + only, node.KindAggregate, legacyAggDuties},
		{"decoupled", dcYAML + pqOnlyYAML + only, node.KindFinalityAggregate, finalityAggDuties},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runTransports(t, tc.yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
				runStart time.Time) {
				assertOnlyKinds(t, clock, tc.kind)
				duties := tc.duties(a, runStart)
				if len(clock.at) != len(duties) {
					t.Fatalf("%d aggregates published, want one per drawn aggregator: %d",
						len(clock.at), len(duties))
				}
				prove := time.Duration(a.Run.PQ.ProveMsPerSignature * float64(time.Millisecond))
				byNode := map[int][]metrics.MsgID{}
				for id, d := range duties {
					bits := clock.Bits(id)
					if want := assumedBits(d.pop, 0.5); !bytes.Equal(bits, want) {
						t.Fatalf("%+v bits %08b, want %08b (half of %d)", id, bits, want, d.pop)
					}
					byNode[id.Attester] = append(byNode[id.Attester], id)
				}
				// The node's prover takes its aggregates one after another, in emit order.
				for _, ids := range byNode {
					slices.SortFunc(ids, func(x, y metrics.MsgID) int {
						if c := duties[x].due.Compare(duties[y].due); c != 0 {
							return c
						}
						return duties[x].order - duties[y].order
					})
					var free time.Time
					for _, id := range ids {
						d := duties[id]
						free = laterOf(free, d.due).Add(time.Duration(ones(clock.Bits(id))) * prove)
						if at, ok := clock.at[id]; !ok || !at.Equal(free) {
							t.Fatalf("%+v published at %v, want %v", id, at.Sub(d.due),
								free.Sub(d.due))
						}
					}
				}
				type cell struct{ slot, committee int }
				reached, aggregators := map[cell]map[int]bool{}, map[cell]map[int]bool{}
				for id := range duties {
					k := cell{id.Slot, id.Subnet}
					if aggregators[k] == nil {
						aggregators[k], reached[k] = map[int]bool{}, map[int]bool{}
					}
					aggregators[k][id.Attester] = true
				}
				for _, ar := range clock.Arrivals() {
					reached[cell{ar.ID.Slot, ar.ID.Subnet}][ar.Node] = true
				}
				for k, aggs := range aggregators {
					for nd := range a.Params.N {
						if !aggs[nd] && !reached[k][nd] {
							t.Errorf("slot %d committee %d: no aggregate reached node %d",
								k.slot, k.committee, nd)
						}
					}
				}
			})
		})
	}
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// Attestations and aggregates together: the aggregates carry the bits their aggregators
// collected (every seat), not the assumed participation.
func TestOnlyLegacyAttestationsAndAggregates(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := legacyYAML + "only: [attestations, aggregations]\nassumed_participation: 0.1\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		runStart time.Time) {
		assertOnlyKinds(t, clock, node.KindAttestation, node.KindAggregate)
		assertNoBlockVotes(t, clock, node.KindAttestation)
		duties := legacyAggDuties(a, runStart)
		receivers := map[metrics.MsgID]int{}
		for _, ar := range clock.Arrivals() {
			if ar.ID.Kind == node.KindAggregate {
				receivers[ar.ID]++
			}
		}
		published := 0
		for _, p := range clock.Publishes() {
			if p.ID.Kind != node.KindAggregate {
				continue
			}
			published++
			d, ok := duties[p.ID]
			if !ok {
				t.Fatalf("%+v is no drawn aggregator's", p.ID)
			}
			seats := len(a.Slots[p.ID.Slot].Committees[d.order])
			if got := ones(p.Bits); got != seats || bytes.Equal(p.Bits, assumedBits(d.pop, 0.1)) {
				t.Fatalf("%+v carries %d bits, want the %d collected", p.ID, got, seats)
			}
			if !p.At.Equal(d.due) {
				t.Fatalf("%+v published %v after its deadline", p.ID, p.At.Sub(d.due))
			}
			if got := receivers[p.ID]; got != a.Params.N-1 {
				t.Fatalf("%+v reached %d nodes, want %d", p.ID, got, a.Params.N-1)
			}
		}
		if published != len(duties) {
			t.Fatalf("%d aggregates published, want %d", published, len(duties))
		}
		for slot := range a.Params.NumSlots {
			assertCoverageNoLeakage(t, a, clock.Recorder, slot)
		}
	})
}
