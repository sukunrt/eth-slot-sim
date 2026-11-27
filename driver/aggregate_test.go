package driver_test

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// aggAssignment builds a one-slot assignment focused on the aggregate phase: C committees
// (one nominal attester each, so the attestation phase is well-formed but not the subject),
// the given per-subnet subscribers, and the given per-committee aggregator node sets.
func aggAssignment(n int, subscribers, aggregators [][]int) *schedule.Assignment {
	c := len(subscribers)
	sp := schedule.SlotPlan{Slot: 0}
	for ci := range c {
		sp.Committees = append(sp.Committees, []schedule.AttesterRef{
			{Node: subscribers[ci][0], Val: subscribers[ci][0], Subnet: ci, Position: 0},
		})
		sp.SubnetOf = append(sp.SubnetOf, ci)
		sp.Aggregators = append(sp.Aggregators, aggregators[ci])
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: n, C: c, Sc: 1, SubnetCount: 64, SubnetsPerNode: 1,
			SubscribeFloor: 1, TargetAggregators: 16, Seed: 1, NumSlots: 1,
		},
		SubnetSubscribers: subscribers,
		Slots:             []schedule.SlotPlan{sp},
	}
}

// aggFleet sets the aggregate phase on the assignment and builds a committee-aware netsim
// for it (P=n-1 ⇒ the global aggregate topic is fully connected, so dissemination is
// one-hop and the test isolates the coverage logic from the dial path).
func aggFleet(t *testing.T, a *schedule.Assignment, aggDueMs int) *netsim.Netsim {
	t.Helper()
	a.Run = testRun()
	a.Run.Attestation.Enabled, a.Run.OffsetMs, a.Run.Attestation.BatchWindowMs = true, 200, 10
	a.Run.Attestation.AttestationDueMs, a.Run.Attestation.AggregateDueMs = 4000, aggDueMs
	n := a.Params.N
	return fleetNetsim(t, a, netsim.Config{
		N: n, P: n - 1, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
}

type aggKey struct{ subnet, aggregator int }

// assertAggregateCoverage is the headline invariant: each aggregator publishes ONE distinct
// aggregate (the aggregator carried in the Attester field) on the global topic, which reaches
// every node EXCEPT that aggregator, exactly once. The aggregates are distinct per aggregator
// (the signature), so a committee's other aggregators DO receive it — only the publisher's own
// loopback is skipped.
func assertAggregateCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	sp := a.Slots[slot]
	got := map[aggKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindAggregate || ar.ID.Slot != slot {
			continue
		}
		k := aggKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for ci, subnet := range sp.SubnetOf {
		for _, aggregator := range sp.Aggregators[ci] {
			recvd := got[aggKey{subnet, aggregator}]
			for nd := range a.Params.N {
				want := 1
				if nd == aggregator {
					want = 0 // the aggregator published it; its own loopback is skipped
				}
				if recvd[nd] != want {
					t.Fatalf("subnet %d aggregator %d node %d: got %d arrivals, want %d",
						subnet, aggregator, nd, recvd[nd], want)
				}
			}
		}
	}
}

func aggregateArrivalCount(rec *metrics.Recorder, slot int) int {
	n := 0
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind == node.KindAggregate && ar.ID.Slot == slot {
			n++
		}
	}
	return n
}

// The headline test. Schedule 0's aggregators {0,1} and committee 1's {0,3} (node 0
// aggregates both — a node in two committees). Each aggregator publishes one distinct
// aggregate per committee it aggregates (no m multiplier), all at slotStart+AggregateDue,
// each reaching every node except itself.
func TestAggregatesDistinctAndCover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 6
		a := aggAssignment(n, [][]int{{0, 1, 2}, {3, 4, 5}}, [][]int{{0, 1}, {0, 3}})
		rec, tr := metrics.NewRecorder(), &timeTracer{}
		nw := aggFleet(t, a, 8000)

		runStart := runFleet(t, nw, a, fanoutTracer{rec, tr})

		assertAggregateCoverage(t, a, rec, 0)
		// Σ_c |A_c|·(N−1) = 2·5 + 2·5 = 20 (4 distinct aggregates, each reaching N−1).
		if got, want := aggregateArrivalCount(rec, 0), (2+2)*(n-1); got != want {
			t.Fatalf("aggregate arrivals = %d, want %d", got, want)
		}

		tr.mu.Lock()
		defer tr.mu.Unlock()
		wantAt := runStart.Add(8 * time.Second)
		var aggPubs int
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindAggregate {
				continue
			}
			aggPubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("aggregate %+v published at %v, want %v (slotStart+AggregateDue)", p.id, p.at, wantAt)
			}
		}
		if want := 2 + 2; aggPubs != want { // |A_0| + |A_1|, one aggregate each
			t.Fatalf("aggregate publishes = %d, want %d", aggPubs, want)
		}
		// A committee's one seat is in its aggregate when the aggregator received it (aggregator 1
		// of committee 0) or hosts it (0 of committee 0, 3 of committee 1). Node 0 is not on
		// committee 1's subnet, so its aggregate of it is empty.
		for _, c := range []struct {
			committee, aggregator int
			want                  byte
		}{{0, 0, 1}, {0, 1, 1}, {1, 3, 1}, {1, 0, 0}} {
			got := rec.Bits(metrics.AggregateID(0, c.committee, c.aggregator))
			if !bytes.Equal(got, []byte{c.want}) {
				t.Errorf("committee %d aggregator %d bits = %08b, want %08b", c.committee,
					c.aggregator, got, c.want)
			}
		}
	})
}

// Aggregation is plan-controlled: a schedule that draws no aggregators publishes no
// aggregates (block + attestation behavior unchanged). The deadline knob only says when.
func TestAggregatesOffWithoutDuties(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := aggAssignment(6, [][]int{{0, 1, 2}, {3, 4, 5}}, [][]int{{}, {}})
		rec := metrics.NewRecorder()
		nw := aggFleet(t, a, 8000)

		runFleet(t, nw, a, rec)

		if got := aggregateArrivalCount(rec, 0); got != 0 {
			t.Fatalf("aggregate arrivals with no aggregator duties = %d, want 0", got)
		}
	})
}
