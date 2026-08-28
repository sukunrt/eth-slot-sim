package driver_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// genSyncAssignment builds a sized sync assignment the way simctl/schedule.py does: `size` member
// nodes drawn from 1..n-1, round-robin into `subnets` subnets; per slot, `targetAgg` aggregators
// per subnet drawn from its members. Node 0 (kept out of the membership) proposes the block. A
// test fixture builder with its own RNG — the test asserts against this assignment's own sets.
func genSyncAssignment(n, size, subnets, targetAgg int, seed uint64) *schedule.Assignment {
	pool := rand.New(rand.NewPCG(seed, 6)).Perm(n - 1) // draw members from 1..n-1 (0 stays proposer)
	subs := make([][]int, subnets)
	for j := range size {
		m := pool[j] + 1
		subs[j%subnets] = append(subs[j%subnets], m)
	}
	for i := range subs {
		slices.Sort(subs[i])
	}
	aggRng := rand.New(rand.NewPCG(seed, 7))
	syncAggs := make([][]int, subnets)
	for i, members := range subs {
		k := min(targetAgg, len(members))
		picked := make([]int, k)
		for j, p := range aggRng.Perm(len(members))[:k] {
			picked[j] = members[p]
		}
		slices.Sort(picked)
		syncAggs[i] = picked
	}
	return &schedule.Assignment{
		Params:          schedule.Params{N: n, V: n, SubnetCount: 64, NumSlots: 1},
		SyncSubscribers: subs,
		Slots:           []schedule.SlotPlan{{Slot: 0, Proposer: 0, SyncAggregators: syncAggs}},
	}
}

// syncFullFleet turns the full sync phase on (messages at att_due + contributions at
// agg_due, attestations off) and builds a sync-aware netsim for it, so the run exercises
// only the sync traffic on the country-realistic discv5 graph.
func syncFullFleet(t *testing.T, a *schedule.Assignment, peersP int) *netsim.Netsim {
	t.Helper()
	a.Run = testRun()
	a.Run.Sync, a.Run.OffsetMs, a.Run.AttBatchWindowMs = true, 200, 10
	a.Run.AttDueMs, a.Run.AggDueMs = 4000, 8000
	n := a.Params.N
	return fleetNetsim(t, a, netsim.Config{
		N: n, P: peersP, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
}

// A sized sync run produces the headline outputs: the per-subnet message arrival CDF +
// fraction_voted_head, and the global contribution CDF — with full coverage and no leak on both.
// Race-skipped (the flood overflows TSan's epoch, like the attestation/column runs).
func TestSyncFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := genSyncAssignment(16, 8, 2, 2, 42) // 8 members, 2 subnets (4 each), 2 aggregators/subnet
		rec := metrics.NewRecorder()
		nw := syncFullFleet(t, a, 6)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		runFleet(t, ctx, nw, a, rec)

		assertSyncCoverageNoLeakage(t, a, rec, 0)
		assertSyncContributionCoverage(t, a, rec, 0)

		// Per-subnet message arrival CDF: each member reaches its subnet's other members.
		var msgDelays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindSyncMessage && ar.ID.Slot == 0 {
				msgDelays = append(msgDelays, ar.Delay)
			}
		}
		wantMsg := 0
		for _, m := range a.SyncSubscribers {
			wantMsg += len(m) * (len(m) - 1)
		}
		mc := metrics.Summarize(msgDelays)
		if mc.Count != wantMsg {
			t.Fatalf("sync message CDF count = %d, want %d", mc.Count, wantMsg)
		}
		if mc.P50 <= 0 || mc.P50 > mc.P100 {
			t.Fatalf("sync message CDF percentiles unsorted/zero: p50=%v p100=%v", mc.P50, mc.P100)
		}

		// Every member saw the block well before the deadline ⇒ all voted head.
		if got := rec.FractionVotedHead(0); got != 1.0 {
			t.Fatalf("FractionVotedHead = %v, want 1.0", got)
		}

		// Global contribution CDF: each aggregator reaches N−1.
		var contribDelays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindSyncContribution && ar.ID.Slot == 0 {
				contribDelays = append(contribDelays, ar.Delay)
			}
		}
		wantContrib := 0
		for _, aggs := range a.Slots[0].SyncAggregators {
			wantContrib += len(aggs) * (a.Params.N - 1)
		}
		if cc := metrics.Summarize(contribDelays); cc.Count != wantContrib {
			t.Fatalf("contribution CDF count = %d, want %d", cc.Count, wantContrib)
		}
	})
}

// Determinism guard: the same seed in two separate bubbles delivers the same set of arrivals
// (the coverage is reproducible). Identities only — the per-arrival delay isn't compared, since
// gossipsub's mesh selection draws from the process-global RNG, which advances between the two
// bubbles, so relay paths (and thus timings) differ even at a fixed seed.
func TestSyncRunDeterministic(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	runOnce := func(t *testing.T) []string {
		var keys []string
		synctest.Test(t, func(t *testing.T) {
			a := genSyncAssignment(16, 8, 2, 2, 42)
			rec := metrics.NewRecorder()
			nw := syncFullFleet(t, a, 6)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			runFleet(t, ctx, nw, a, rec)
			for _, ar := range rec.Arrivals() {
				keys = append(keys, fmt.Sprintf("%d,%d,%d,%d",
					ar.Node, ar.ID.Kind, ar.ID.Subnet, ar.ID.Attester))
			}
			slices.Sort(keys)
		})
		return keys
	}
	var first, second []string
	t.Run("run1", func(t *testing.T) { first = runOnce(t) })
	t.Run("run2", func(t *testing.T) { second = runOnce(t) })
	if !slices.Equal(first, second) {
		t.Fatal("sync run not deterministic across two same-seed bubbles")
	}
}
