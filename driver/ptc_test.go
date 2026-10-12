package driver_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// epbsPTCAssignment extends oneCommitteeColumns with a PTC draw: ptcVoters (one validator
// each, val == node) vote payload timeliness on the global topic. The proposer (node 0) may
// be among them — its self-case (it never self-receives payload or columns) is part of the
// contract under test.
func epbsPTCAssignment(n int, attesters, ptcVoters []int, numColumns int) *schedule.Assignment {
	a := oneCommitteeColumns(n, attesters, numColumns)
	refs := make([]schedule.AttesterRef, len(ptcVoters))
	for i, nd := range ptcVoters {
		refs[i] = schedule.AttesterRef{Node: nd, Val: nd}
	}
	a.Params.PTCSize = len(ptcVoters)
	a.Slots[0].PTCVoters = refs
	return a
}

// dropPayloadTo installs a test-only OnReceive filter on node victim that holds back the
// execution payload (mirroring dropColumnTo) — so the victim never records payload-seen.
func dropPayloadTo(s *scenario, victim int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindExecutionPayload {
			return
		}
		orig(rec)
	}
}

// dropConsensusBlockTo holds back the ePBS consensus block from node victim — the "no block
// seen ⇒ no PTC vote" case (the ePBS twin of buildScenario's suppressBlock knob, which only
// drops the legacy Block kind).
func dropConsensusBlockTo(s *scenario, victim int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindConsensusBlock {
			return
		}
		orig(rec)
	}
}

// ptcKey identifies one published PTC vote across its arrivals (val rides Attester, the
// publisher rides Origin — the AC-vote identity shape).
type ptcKey struct{ val, origin int }

// assertPTCVoteCoverage checks the global-topic invariant: each scheduled member's PTC vote
// reaches every node except its publisher, exactly once (N−1 coverage, no leak, no dup).
func assertPTCVoteCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[ptcKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindPTCVote || ar.ID.Slot != slot {
			continue
		}
		k := ptcKey{ar.ID.Attester, ar.ID.Origin}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for _, r := range a.Slots[slot].PTCVoters {
		recvd := got[ptcKey{r.Val, r.Node}]
		for nd := range a.Params.N {
			want := 1
			if nd == r.Node {
				want = 0 // the publisher's own loopback is skipped
			}
			if recvd[nd] != want {
				t.Fatalf("PTC vote val %d origin %d at node %d: got %d arrivals, want %d",
					r.Val, r.Node, nd, recvd[nd], want)
			}
		}
	}
}

// Happy path: every PTC member (the proposer included — the self-case) votes present, and
// each vote reaches every other node exactly once.
func TestEPBSPTCVoteCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (all members saw payload + columns)", got)
		}
	})
}

// With no blob data the payload carries no columns: none are published, and every PTC member
// votes present on the payload alone (there is no custody to wait for).
func TestEPBSPTCNoBlobData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		zero := 0
		s := buildScenarioBlobs(t, a, 4*time.Second, nil, rec, 3, true, false, nil, nil,
			epbsParams(), &zero)

		s.run(t, 1)

		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindColumn {
				t.Fatalf("column arrival %+v with no blob data", ar.ID)
			}
		}
		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (payload seen, no custody)", got)
		}
	})
}

// A held-back payload flips exactly its victim's vote to present=false — the vote still
// publishes (the consensus block was seen), it just reports the payload missing.
func TestEPBSPTCPayloadHeldBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())
		dropPayloadTo(s, 1)

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got, want := rec.FractionVotedPTC(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v (one member missed the payload)", got, want)
		}
	})
}

// No consensus block seen ⇒ no PTC vote at all (spec: nothing to attest to); the other
// members still publish.
func TestEPBSPTCNoBlockNoVote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())
		dropConsensusBlockTo(s, 1)

		s.run(t, 1)

		voters := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindPTCVote {
				voters[ar.ID.Origin] = true
			}
		}
		if voters[1] {
			t.Fatal("node 1 published a PTC vote without seeing the consensus block")
		}
		if !voters[2] || !voters[3] {
			t.Fatalf("PTC votes seen from origins %v, want 2 and 3", voters)
		}
	})
}

// ptcPublishes runs one slot of the PTC fixture (members 0..3, proposer 0 included) and
// returns the publish instant of each member's PTC vote, the payload publish instant, the
// slot start and the recorder. hold is applied to the scenario before it runs.
func ptcPublishes(t *testing.T, hold func(*scenario)) (map[int]time.Time, time.Time, time.Time,
	*metrics.Recorder) {
	t.Helper()
	a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
	clock := &pubClock{Recorder: metrics.NewRecorder(), at: map[metrics.MsgID]time.Time{}}
	s := buildEPBSScenario(t, a, 4*time.Second, nil, clock, 3, epbsParams())
	if hold != nil {
		hold(s)
	}
	runStart := s.run(t, 1)
	votes := map[int]time.Time{}
	var payload time.Time
	for id, at := range clock.at {
		switch id.Kind {
		case node.KindPTCVote:
			votes[id.Origin] = at
		case node.KindExecutionPayload:
			payload = at
		}
	}
	return votes, payload, runStart, clock.Recorder
}

// A PTC member votes as soon as it holds the block, the payload and its custody columns —
// right after the payload, long before the due. The proposer votes at its own payload instant.
func TestEPBSPTCVotesOnPayloadArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, payload, runStart, rec := ptcPublishes(t, nil)
		due := runStart.Add(epbsParams().PTCDue)
		if len(votes) != 4 {
			t.Fatalf("%d PTC votes published, want 4", len(votes))
		}
		if !votes[0].Equal(payload) {
			t.Fatalf("proposer voted at %v, want its payload instant %v", votes[0], payload)
		}
		for origin, at := range votes {
			if at.Before(payload) || !at.Before(payload.Add(time.Second)) || !at.Before(due) {
				t.Fatalf("member %d voted at +%v, want within 1s after the payload (+%v)",
					origin, at.Sub(runStart), payload.Sub(runStart))
			}
		}
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0", got)
		}
	})
}

// A member that never gets the payload votes at the due, present=false; the rest vote early.
func TestEPBSPTCNoPayloadVotesAtDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, payload, runStart, rec := ptcPublishes(t, func(s *scenario) { dropPayloadTo(s, 1) })
		due := runStart.Add(epbsParams().PTCDue)
		if !votes[1].Equal(due) {
			t.Fatalf("member 1 (no payload) voted at +%v, want the due +%v",
				votes[1].Sub(runStart), due.Sub(runStart))
		}
		for _, origin := range []int{0, 2, 3} {
			if !votes[origin].Before(payload.Add(time.Second)) {
				t.Fatalf("member %d voted at +%v, want right after the payload", origin,
					votes[origin].Sub(runStart))
			}
		}
		if got, want := rec.FractionVotedPTC(0), 3.0/4.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v", got, want)
		}
	})
}

// A member missing a custody column waits for it: it votes at the due, present=false.
func TestEPBSPTCMissingColumnVotesAtDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, _, runStart, rec := ptcPublishes(t, func(s *scenario) { dropColumnTo(s, 2, 0) })
		if due := runStart.Add(epbsParams().PTCDue); !votes[2].Equal(due) {
			t.Fatalf("member 2 (missing column 0) voted at +%v, want the due +%v",
				votes[2].Sub(runStart), due.Sub(runStart))
		}
		if got, want := rec.FractionVotedPTC(0), 3.0/4.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v", got, want)
		}
	})
}

// decoupledPTCAssignment is decoupledACAssignment plus a PTC draw: PTC is an ePBS send-path
// knob, orthogonal to the phase, so AC and PTC membership coexist in one plan.
func decoupledPTCAssignment(n int, acVoters, ptcVoters []int, numColumns int) *schedule.Assignment {
	a := decoupledACAssignment(n, acVoters, numColumns)
	refs := make([]schedule.AttesterRef, len(ptcVoters))
	for i, nd := range ptcVoters {
		refs[i] = schedule.AttesterRef{Node: nd, Val: nd}
	}
	a.Params.PTCSize = len(ptcVoters)
	a.Slots[0].PTCVoters = refs
	return a
}

// PTC votes ride the decoupled phase unchanged: attestation emit is off and the AC vote
// replaces it, but the ePBS PTC deadline still fires and its votes still flood. The held-back
// custody column is the point — under ePBS the AC vote gates on the consensus block alone
// (TestEPBSDecoupledACVoteGateOff), so the DA check it dropped has to reappear here, in the
// victim's payload_present bit.
func TestEPBSDecoupledPTCVote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := decoupledPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 3,
			false, false, &driver.DecoupledParams{AcSlotsPerFinalitySlot: 1}, nil, epbsParams())
		dropColumnTo(s, 1, 0)

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedACVote(0); got != 1.0 {
			t.Fatalf("FractionVotedACVote = %v, want 1 (ePBS: consensus-block-only gate)", got)
		}
		if got, want := rec.FractionVotedPTC(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v (one member missed a custody column)", got, want)
		}
	})
}
