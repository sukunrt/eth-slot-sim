package driver_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// withPTCDraw adds the ePBS PTC draw to a sized assignment: ptcSize validators per slot,
// drawn from the whole validator set (own RNG — the tests assert against this draw).
func withPTCDraw(a *schedule.Assignment, ptcSize int, seed uint64) *schedule.Assignment {
	a.Params.PTCSize = ptcSize
	for s := range a.Slots {
		rng := rand.New(rand.NewPCG(seed, uint64(s)+400))
		for pos, val := range rng.Perm(a.Params.V)[:ptcSize] {
			a.Slots[s].PTCVoters = append(a.Slots[s].PTCVoters,
				schedule.AttesterRef{Node: val % a.Params.N, Val: val, Position: pos})
		}
	}
	return a
}

// assertNoLegacyBlock: under ePBS the legacy single block is replaced by the consensus
// block + execution payload pair; a KindBlock arrival means the split didn't happen.
func assertNoLegacyBlock(t *testing.T, rec *metrics.Recorder) {
	t.Helper()
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind == node.KindBlock {
			t.Fatalf("legacy block arrival %+v under ePBS (want consensus block + payload)", ar.ID)
		}
	}
}

func assertKindCDFs(t *testing.T, rec *metrics.Recorder, slot int, kinds map[string]node.Kind) {
	t.Helper()
	for name, kind := range kinds {
		var delays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == kind && ar.ID.Slot == slot {
				delays = append(delays, ar.Delay)
			}
		}
		cdf := metrics.Summarize(delays)
		if cdf.Count == 0 || cdf.P50 <= 0 || cdf.P50 > cdf.P100 {
			t.Fatalf("%s CDF malformed: count=%d p50=%v p100=%v", name, cdf.Count, cdf.P50, cdf.P100)
		}
	}
}

// The decoupled full run under ePBS: the M6 assignment plus a 2-member PTC draw. All floods
// run together — consensus block, payload + columns, the AC vote (gating on the consensus
// block alone), finality votes/aggregates on the finality clock, and the PTC vote (payload
// + full custody land well before the 9s deadline, so every member votes present).
// Race-skipped (the flood overflows TSan's epoch).
func TestEPBSDecoupledFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := withPTCDraw(sizedDecoupledAssignment(42), 2, 42)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{K: 2, FCVoteOffset: time.Second, FCAggFraction: 50}
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 6, false, false, dc, nil, epbsParams())

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		s.run(t, ctx, 5)

		assertNoLegacyBlock(t, rec)

		assertACVoteCoverage(t, a, rec, 1)
		if got := rec.FractionVotedACVote(1); got != 1.0 {
			t.Fatalf("FractionVotedACVote(1) = %v, want 1.0 (consensus-block-only gate)", got)
		}

		assertFinalityVoteCoverage(t, a, rec, 1)
		assertFinalityAggregateCoverage(t, a, rec, 1)

		assertPTCVoteCoverage(t, a, rec, 1)
		if got := rec.FractionVotedPTC(1); got != 1.0 {
			t.Fatalf("FractionVotedPTC(1) = %v, want 1.0 (payload + custody columns in time)", got)
		}

		assertKindCDFs(t, rec, 1, map[string]node.Kind{
			"consensus block": node.KindConsensusBlock, "payload": node.KindExecutionPayload,
			"column": node.KindColumn, "AC vote": node.KindACVote,
			"FC vote": node.KindFinalityVote, "FC aggregate": node.KindFinalityAggregate,
			"PTC vote": node.KindPTCVote,
		})
	})
}

// The coupled full run under ePBS: the M6 sparse-graph attestation assignment plus a
// 2-member PTC draw. Attestation coverage holds unchanged over the split block send, every
// attester votes block off the consensus block alone, and (no columns here) the PTC gate
// reduces to payload-seen. Race-skipped (the flood overflows TSan's epoch).
func TestEPBSCoupledFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := withPTCDraw(genAssignment(16, 32, 4, 4, 2, 5, 42), 2, 42)
		rec := metrics.NewRecorder()
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 6, true, false, nil, nil, epbsParams())

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		s.run(t, ctx, 1)

		assertNoLegacyBlock(t, rec)
		assertCoverageNoLeakage(t, a, rec, 0)
		if got := rec.FractionVotedBlock(0); got != 1.0 {
			t.Fatalf("FractionVotedBlock = %v, want 1.0 (consensus-block-only gate)", got)
		}

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (payload-seen alone: no columns)", got)
		}

		assertKindCDFs(t, rec, 0, map[string]node.Kind{
			"consensus block": node.KindConsensusBlock, "payload": node.KindExecutionPayload,
			"attestation": node.KindAttestation, "PTC vote": node.KindPTCVote,
		})
	})
}
