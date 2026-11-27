package driver_test

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// decoupledFCAssignment builds an N-node decoupled assignment focused on the finality-chain
// attestation: the given finality-subnet member partition (the stable receiver core), the
// per-VALIDATOR subnet map subnetOf (V = len(subnetOf); v's host is v % N), and k AC slots per
// finality slot. No columns/AC voters — the FC attestation is un-gated and fixed-time, so this
// isolates it. Node `proposer` publishes the (irrelevant) block.
func decoupledFCAssignment(
	n, k int, subnets [][]int, subnetOf []int, proposer, numSlots int,
) *schedule.Assignment {
	vps := make([]int, len(subnets))
	for _, s := range subnetOf {
		vps[s]++
	}
	slots := make([]schedule.SlotPlan, numSlots)
	for s := range slots {
		slots[s] = schedule.SlotPlan{Slot: s, Proposer: proposer}
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: len(subnetOf), AcSlotsPerFinalitySlot: k, FsSubnets: len(subnets), NumSlots: numSlots,
		},
		FinalitySubscribers: subnets,
		FinalitySubnetOf:    subnetOf,
		ValidatorsPerSubnet: vps,
		Slots:               slots,
	}
}

// fattKey identifies one published finality attestation across its arrivals: its subnet and the
// validator that attested (the validator rides Attester; the publishing node is its host under
// uniform v%N).
type fattKey struct{ subnet, val int }

// fattExpectedReceivers is the expected receiver set of validator val's finality attestation: the
// stable members of its drawn subnet ∪ the finality slot's aggregator host nodes for that subnet
// (they subscribe it from the pre-join slot through the aggregation deadline — collecting these
// attestations is their job), minus the publishing host when it is in the set.
func fattExpectedReceivers(a *schedule.Assignment, fslot, val int) map[int]bool {
	subnet := a.FinalitySubnetOf[val]
	host := val % a.Params.N
	want := map[int]bool{}
	for _, nd := range a.FinalitySubscribers[subnet] {
		want[nd] = true
	}
	boundary := fslot * a.Params.AcSlotsPerFinalitySlot
	if refs := a.Slots[boundary].FinalityAggregators; refs != nil {
		for _, r := range refs[subnet] {
			want[r.Node] = true
		}
	}
	delete(want, host)
	return want
}

// assertFinalityAttestationCoverage checks the per-validator invariant: each validator's finality
// attestation reaches exactly fattExpectedReceivers — no missing (aggregators included: a slot-n
// aggregator must hold slot n's attestations), no dup, no leak to a non-member non-aggregator.
func assertFinalityAttestationCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, fslot int) {
	t.Helper()
	got := map[fattKey]map[int]bool{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityAttestation || ar.ID.Slot != fslot {
			continue
		}
		k := fattKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]bool{}
		}
		if got[k][ar.Node] {
			t.Fatalf("duplicate finality attestation subnet %d val %d at node %d", k.subnet, k.val, ar.Node)
		}
		got[k][ar.Node] = true
	}
	for val, subnet := range a.FinalitySubnetOf {
		want := fattExpectedReceivers(a, fslot, val)
		g := got[fattKey{subnet, val}]
		for rcv := range g {
			if !want[rcv] {
				t.Fatalf("finality attestation subnet %d val %d leaked to %d", subnet, val, rcv)
			}
		}
		if len(g) != len(want) {
			t.Fatalf("finality subnet %d val %d: got %d receivers %v, want %d %v",
				subnet, val, len(g), keys(g), len(want), keys(want))
		}
	}
}

// fanoutTracer fans one tracer stream out to several. The scenario takes a single tracer, but a
// test can want two views at once — here a Recorder (arrivals ⇒ coverage) and a timeTracer
// (publish instants) — so it wraps both.
type fanoutTracer []metrics.Tracer

func (f fanoutTracer) OnPublish(id metrics.MsgID, voted bool, at time.Time) {
	for _, t := range f {
		t.OnPublish(id, voted, at)
	}
}

func (f fanoutTracer) OnMerge(m metrics.Merge) {
	for _, t := range f {
		t.OnMerge(m)
	}
}

func (f fanoutTracer) OnReceive(rcv int, id metrics.MsgID, at time.Time) {
	for _, t := range f {
		t.OnReceive(rcv, id, at)
	}
}

// Round 0's finality warm-up is kicked at bring-up (Prepare), coordinated with slot 0's own setup
// by round0Once — so the attestation timer is armed on time and the burst fires at exactly runStart
// + FCAttestationOffset, not shoved past it by the pre-join's dial barrier (the n4000 collapse this
// replaces). The scenario's run() calls Prepare ~2s before Run, so the warm-up races the settle;
// slot 0's setup then joins whatever state it finds through round0Once — both orders are paths
// synctest explores deterministically. Reuses the coverage helper to also pin no double emission —
// the once-guarded pre-join must not duplicate attestations, arrivals, or publishes.
func TestDecoupledFinalityAttestationRound0NotDelayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Same 8-node / V=16 fixture as the coverage test: each node attests once as a member and
		// once as a non-member fan-out, so round 0 warms up real per-node dial state.
		subnetOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
		}
		a := decoupledFCAssignment(8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, 0, 2)
		rec := metrics.NewRecorder()
		tr := &timeTracer{}
		const offset = time.Second
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: offset}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, fanoutTracer{rec, tr}, 4, dc)

		runStart := s.run(t, 2)

		// (a) Coverage + no duplicate arrivals: the pre-join (whichever once-path won) left every
		// fan-out mesh formed, so every attestation reached exactly its expected receivers.
		assertFinalityAttestationCoverage(t, a, rec, 0)

		// (b) Every round-0 attestation published at exactly runStart+offset (the timer was not
		// delayed by the pre-join) and exactly once per hosted validator (V publishes ⇒ no double
		// emission from the early goroutine vs slot-0 setup race, which would double-count here).
		wantAt := runStart.Add(offset)
		pubs := 0
		tr.mu.Lock()
		defer tr.mu.Unlock()
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindFinalityAttestation || p.id.Slot != 0 {
				continue
			}
			pubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("finality attestation %+v published at %v, want %v (runStart+offset)", p.id, p.at, wantAt)
			}
		}
		if want := len(a.FinalitySubnetOf); pubs != want {
			t.Fatalf("round-0 finality attestation publishes = %d, want %d (one per validator, no dup)", pubs, want)
		}
	})
}

// A node whose validators all drew foreign subnets is NOT a passive member anywhere it attests:
// both its attestations ride the fan-out path. Membership {0,1} vs {2,3} with all four validators
// of nodes 0,1 drawn onto the opposite subnet pins the fan-out publish end-to-end.
func TestDecoupledFinalityAttestationAllFanout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 4 nodes, V=4 (host = val): members {0,1} on subnet 0, {2,3} on subnet 1; every
		// validator attests on the subnet its host is NOT a member of.
		a := decoupledFCAssignment(4, 2, [][]int{{0, 1}, {2, 3}}, []int{1, 1, 0, 0}, 0, 2)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 3, dc)

		s.run(t, 2)

		assertFinalityAttestationCoverage(t, a, rec, 0)
		// Every attestation is a fan-out publish reaching BOTH members of the foreign subnet: 4·2 =
		// 8.
		got := 0
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == 0 {
				got++
			}
		}
		if got != 8 {
			t.Fatalf("finality attestation arrivals = %d, want 8 (all fan-out)", got)
		}
		// And nothing arrived at the non-member hosts: subnet 0's attestations live on nodes 0,1
		// only.
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == 0 {
				if !slices.Contains(a.FinalitySubscribers[ar.ID.Subnet], ar.Node) {
					t.Fatalf("attestation on subnet %d arrived at non-member %d",
						ar.ID.Subnet, ar.Node)
				}
			}
		}
	})
}
