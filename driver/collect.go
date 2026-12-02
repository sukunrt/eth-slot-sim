package driver

import (
	"math"
	"math/bits"
	"slices"
	"time"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
)

// voteKey names one aggregate's collection: the attestations of one committee in one slot. A
// legacy committee is its subnet; an FC committee is c (subnet c % S).
type voteKey struct {
	finality        bool
	slot, committee int
}

func (r *NodeRunner) recordVote(k voteKey, bit int, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if k.slot < r.votesFloor {
		return
	}
	m := r.votes[k]
	if m == nil {
		m = map[int]time.Time{}
		r.votes[k] = m
	}
	if prev, ok := m[bit]; !ok || at.Before(prev) {
		m[bit] = at
	}
}

func (r *NodeRunner) aggregationBits(k voteKey, size int, before time.Time) []byte {
	out := make([]byte, (size+7)/8)
	r.mu.Lock()
	defer r.mu.Unlock()
	for bit, at := range r.votes[k] {
		if bit >= 0 && bit < size && at.Before(before) {
			out[bit>>3] |= 1 << (bit & 7)
		}
	}
	return out
}

func (r *NodeRunner) aggregateBits(k voteKey, size int, before time.Time) []byte {
	if r.attestationsOn() {
		return r.aggregationBits(k, size, before)
	}
	out := make([]byte, (size+7)/8)
	for bit := range int(math.Round(r.only.AssumedParticipation * float64(size))) {
		out[bit>>3] |= 1 << (bit & 7)
	}
	return out
}

func (r *NodeRunner) pruneVotes(slot int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.votesFloor = max(r.votesFloor, slot+1)
	for k := range r.votes {
		if k.slot < r.votesFloor {
			delete(r.votes, k)
		}
	}
}

func (r *NodeRunner) aggregatesSubnet(slot, subnet int) bool {
	return slot >= 0 && slot < len(r.view.AggregateSubnets) &&
		slices.Contains(r.view.AggregateSubnets[slot], subnet)
}

func (r *NodeRunner) aggregatesCommittee(n, c int) bool {
	return n >= 0 && n < len(r.view.FinalityAggregations) &&
		slices.Contains(r.view.FinalityAggregations[n], c)
}

func (r *NodeRunner) onAttestation(rec node.Received) {
	att, ok := rec.Obj.(*pb.Attestation)
	if !ok || !r.aggregatesSubnet(rec.ID.Slot, rec.ID.Subnet) {
		return
	}
	r.recordVote(voteKey{slot: rec.ID.Slot, committee: rec.ID.Subnet}, int(att.Position), rec.At)
}

func (r *NodeRunner) onFinalityAttestation(rec node.Received) {
	fa, ok := rec.Obj.(*pb.FinalityAttestation)
	if !ok || !r.aggregatesCommittee(rec.ID.Slot, int(fa.Committee)) {
		return
	}
	r.recordVote(voteKey{finality: true, slot: rec.ID.Slot, committee: int(fa.Committee)},
		int(fa.Position), rec.At)
}

func (r *NodeRunner) finalityVote(n int) int {
	k := r.acSlotsPerFinalitySlot
	f := n / k
	if f == 0 {
		return -1
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if origin, ok := r.blockOrigin[f*k-1]; ok {
		return origin
	}
	return -1
}

func (r *NodeRunner) pruneBlocks(slot int) {
	keep := slot + 1 - max(1, r.acSlotsPerFinalitySlot)
	r.mu.Lock()
	defer r.mu.Unlock()
	for s := range r.blockOrigin {
		if s < keep {
			delete(r.blockOrigin, s)
		}
	}
}

func ones(b []byte) int {
	n := 0
	for _, x := range b {
		n += bits.OnesCount8(x)
	}
	return n
}

// heldAgg is one aggregate a merger or a proposer holds for a committee.
type heldAgg struct {
	aggregator int
	bits       []byte
	at         time.Time
}

func (a heldAgg) better(b heldAgg) bool {
	if na, nb := ones(a.bits), ones(b.bits); na != nb {
		return na > nb
	}
	if !a.at.Equal(b.at) {
		return a.at.Before(b.at)
	}
	return a.aggregator < b.aggregator
}
