package driver_test

import (
	"bytes"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
)

// committeeAt is B[i] = floor(i·D/X) ms for the given deadline D.
func committeeAt(due time.Duration, x, i int) time.Duration {
	return time.Duration(int64(i)*due.Milliseconds()/int64(x)) * time.Millisecond
}

// assertFCCommitteeTiming checks every finality publish against the committee schedule: a
// attestation at B[its committee position], an aggregate of committee c at B[c/S + 1]. It returns
// the attestation and aggregate publish counts.
func assertFCCommitteeTiming(t *testing.T, a *schedule.Assignment, clock *pubClock,
	runStart time.Time, slotDur, due time.Duration) (attestations, aggs int) {
	t.Helper()
	x, s := a.FinalityCommittees(), len(a.FinalitySubscribers)
	clock.mu.Lock()
	defer clock.mu.Unlock()
	for id, at := range clock.at {
		offset := at.Sub(runStart.Add(time.Duration(id.Slot) * slotDur))
		switch id.Kind {
		case node.KindFinalityAttestation:
			attestations++
			pos := a.FinalityPosition(id.Attester)
			i := a.Slots[id.Slot].FinalityAttestationBuckets[id.Subnet][pos]
			if want := committeeAt(due, x, i); offset != want {
				t.Fatalf("slot %d val %d (committee position %d) attested at +%v, want +%v",
					id.Slot, id.Attester, i, offset, want)
			}
		case node.KindFinalityAggregate:
			aggs++
			if want := committeeAt(due, x, id.Subnet/s+1); offset != want {
				t.Fatalf("slot %d committee %d aggregate by %d at +%v, want +%v",
					id.Slot, id.Subnet, id.Attester, offset, want)
			}
		}
	}
	return attestations, aggs
}

// assertFCCommitteeCoverage: each committee's attestations reach its aggregator hosts within the
// committee's window B[i+1] − B[i]. Empty committees are skipped (no attestations to cover).
func assertFCCommitteeCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder,
	slot int, due time.Duration) {
	t.Helper()
	x, s := a.FinalityCommittees(), len(a.FinalitySubscribers)
	sp := a.Slots[slot]
	for c, refs := range sp.FinalityAggregators {
		subnet, i := c%s, c/s
		member := func(val int) bool {
			return sp.FinalityAttestationBuckets[subnet][a.FinalityPosition(val)] == i
		}
		if !slices.Contains(sp.FinalityAttestationBuckets[subnet], i) {
			continue
		}
		window := committeeAt(due, x, i+1) - committeeAt(due, x, i)
		got := rec.FinalityCommitteeCoverageAtDeadline(slot, subnet, member, aggHostNodes(refs), window)
		if got != 1.0 {
			t.Fatalf("slot %d committee %d coverage within %v = %v, want 1.0", slot, c, window, got)
		}
	}
}

// FC committees, X = 2 over 2 subnets (4 validators per (round, subnet) cell, 2 per committee):
// position-0 attestations publish at 0, position-1 attestations at 4.5s, each committee's
// aggregators at the end of its window (4.5s, then the 9s deadline).
// fc_attestation_offset_ms (5s) is ignored. The attestations still reach every member and every
// committee's aggregator host of the subnet, each committee's aggregators hold all its attestations
// in time, and each aggregate is sized to its committee, not the cell.
func TestFCCommitteesTiming(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		subnetOf := make([]int, 16)
		roundOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
			roundOf[v] = v % 2
		}
		const numSlots = 3
		a := segregatedFCAssignment(
			8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, numSlots)
		a.Params.FCCommitteesPerSubnetPerSlot = 2
		// Committee c: subnet c % 2, position c / 2. Hosts 3 and 2 are non-members.
		aggVals := []int{3, 2, 0, 5}
		for s := range a.Slots {
			a.Slots[s].FinalityAttestationBuckets = [][]int{{0, 1, 0, 1}, {1, 0, 0, 1}}
			for c, v := range aggVals {
				a.Slots[s].FinalityAggregators = append(a.Slots[s].FinalityAggregators,
					[]schedule.AttesterRef{{Node: v % 8, Val: v, Subnet: c % 2}})
			}
		}
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
			FCAttestationOffset:      5 * time.Second,
			RoundAggregationFraction: 75, FCCommittees: 2}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, clock, 4, dc)

		var mu sync.Mutex
		wireLen := map[aggKey]int{}
		orig := s.nodes[4].OnReceive
		s.nodes[4].OnReceive = func(r node.Received) {
			if fa, ok := r.Obj.(*pb.FinalityAggregate); ok && fa.Slot == 2 {
				b, err := proto.Marshal(fa)
				if err != nil {
					t.Errorf("marshal received aggregate: %v", err)
				}
				mu.Lock()
				wireLen[aggKey{int(fa.Subnet), int(fa.Origin)}] = len(b)
				mu.Unlock()
			}
			orig(r)
		}

		runStart := s.run(t, numSlots)

		const due = 9 * time.Second
		attestations, aggs := assertFCCommitteeTiming(t, a, clock, runStart, s.slotDur, due)
		if attestations != 8*numSlots || aggs != 4*numSlots {
			t.Fatalf("published %d attestations and %d aggregates, want %d and %d",
				attestations, aggs, 8*numSlots, 4*numSlots)
		}
		for slot := range numSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
			assertFCCommitteeCoverage(t, a, clock.Recorder, slot, due)
		}

		mu.Lock()
		defer mu.Unlock()
		for c, v := range aggVals {
			want := len(validator.MakeFinalityAggregate(2, c, v%8, 2, 0, []byte{0}).Payload)
			if got := wireLen[aggKey{c, v % 8}]; got != want {
				t.Fatalf("committee %d aggregate wire size = %d, want %d (2 members)",
					c, got, want)
			}
		}
	})
}

// FC committees end to end over simnet: simctl's committees fixture (X = 2, S = 3, one empty
// committee in the odd rounds) runs through RunNode, the path both backends take. Every attestation
// and aggregate lands on the committee schedule, each round reaches its subnet, each committee's
// aggregators hold its attestations by the end of its window, and the aggregates cover all.
func TestFCCommitteesFromSchedule(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a, err := schedule.Load(
			filepath.Join("..", "schedule", "testdata", "committees_schedule.json"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		a.Run = testRun()
		a.Run.DecoupledConsensus = schedule.DecoupledConsensusConfig{Enabled: true,
			FCAttestationOffsetMs: 5000, RoundAggregationFraction: 75,
			FCCommitteesPerSubnetPerSlot: 2}
		nw := fleetNetsim(t, a, netsim.Config{N: a.Params.N, P: 6, Seed: 1,
			MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond})
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		runStart := runFleet(t, nw, a, clock)

		slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
		due := 75 * slotDur / 100
		attestations, aggs := assertFCCommitteeTiming(t, a, clock, runStart, slotDur, due)
		wantAggs := 0
		for _, sp := range a.Slots {
			for _, refs := range sp.FinalityAggregators {
				wantAggs += len(aggHostNodes(refs))
			}
		}
		fslots := a.Params.NumSlots / a.Params.AcSlotsPerFinalitySlot
		if want := a.Params.V * fslots; attestations != want || aggs != wantAggs {
			t.Fatalf("published %d attestations and %d aggregates, want %d and %d",
				attestations, aggs, want, wantAggs)
		}
		for slot := range a.Params.NumSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
			assertFCCommitteeCoverage(t, a, clock.Recorder, slot, due)
		}
		assertFCVotes(t, a, clock.Recorder)
		assertFullFCAggregates(t, a, clock.Recorder)
	})
}

// assertFCVotes: every FC attestation of finality slot f votes for the block of slot f·k − 1 (its
// proposer), and finality slot 0 votes the sentinel; every block arrives in time here.
func assertFCVotes(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder) {
	t.Helper()
	k := a.Params.AcSlotsPerFinalitySlot
	n := 0
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityAttestation {
			continue
		}
		n++
		want := -1
		if f := ar.ID.Slot / k; f > 0 {
			want = a.Slots[f*k-1].Proposer
		}
		if ar.VotedOrigin != want {
			t.Fatalf("FC attestation %+v votes %d, want %d", ar.ID, ar.VotedOrigin, want)
		}
	}
	if n == 0 {
		t.Fatal("no FC attestation arrivals")
	}
}

// assertFullFCAggregates: every attestation reaches its aggregators in time here, so every FC
// aggregate sets each bit of its committee, and no bit past it.
func assertFullFCAggregates(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder) {
	t.Helper()
	sizes := a.Node(0).FinalityCommitteeSizes
	for n, sp := range a.Slots {
		for c, refs := range sp.FinalityAggregators {
			want := make([]byte, (sizes[n][c]+7)/8)
			for i := range sizes[n][c] {
				want[i/8] |= 1 << (i % 8)
			}
			for _, host := range aggHostNodes(refs) {
				got := rec.Bits(metrics.FinalityAggregateID(n, c, host))
				if !bytes.Equal(got, want) {
					t.Fatalf("round %d committee %d aggregator %d bits = %08b, want %08b",
						n, c, host, got, want)
				}
			}
		}
	}
}
