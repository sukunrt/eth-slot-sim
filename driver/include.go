package driver

import (
	"maps"
	"slices"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/validator"
)

// inclKey names one block's candidate aggregates: the kind and the slot (round) they aggregate.
type inclKey struct {
	kind node.Kind
	slot int
}

// candidate is the best aggregate a proposer holds for one committee; a merged aggregate is one
// candidate (committee 0) whose bits are all its committees' bits.
type candidate struct {
	heldAgg
	size int // a merged aggregate's bytes
}

func (r *NodeRunner) inclusionDelay(kind node.Kind) int {
	switch kind {
	case node.KindAggregate:
		if r.chain == chainLegacy && r.pq == nil {
			return 1
		}
	case node.KindFinalityAggregate:
		if r.chain == chainFinality && r.pq == nil {
			return 1
		}
	case node.KindMergedAggregate:
		if r.pq != nil && r.pq.MergeMode == MergeProofAggregators {
			return r.pq.InclusionDelay
		}
	}
	return 0
}

func (r *NodeRunner) includes(kind node.Kind, n int) bool {
	d := r.inclusionDelay(kind)
	return d > 0 && r.blocksOn() && n >= 0 && n+d < len(r.view.Proposes) && r.view.Proposes[n+d]
}

func (r *NodeRunner) offerInclusion(kind node.Kind, n, committee int, c candidate) {
	if !r.includes(kind, n) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if n < r.inclFloor {
		return
	}
	k := inclKey{kind, n}
	m := r.candidates[k]
	if m == nil {
		m = map[int]candidate{}
		r.candidates[k] = m
	}
	if cur, ok := m[committee]; !ok || c.better(cur.heldAgg) {
		m[committee] = c
	}
}

func (r *NodeRunner) pruneInclusions(slot int) {
	d := max(1, r.inclusionDelay(node.KindMergedAggregate))
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inclFloor = max(r.inclFloor, slot-d-1)
	for k := range r.candidates {
		if k.slot < r.inclFloor {
			delete(r.candidates, k)
		}
	}
}

func (r *NodeRunner) chosen(kind node.Kind, n int, before time.Time) map[int]candidate {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[int]candidate{}
	for c, cand := range r.candidates[inclKey{kind, n}] {
		if cand.at.Before(before) {
			out[c] = cand
		}
	}
	return out
}

func (r *NodeRunner) includeInBlock(slot int, at time.Time) int {
	extra := 0
	if r.inclusionDelay(node.KindAggregate) > 0 {
		cands := r.chosen(node.KindAggregate, slot-1, at)
		pops := make([]int, 0, len(cands))
		for _, c := range slices.Sorted(maps.Keys(cands)) {
			pops = append(pops, r.view.CommitteeSize)
			r.traceInclusion(slot, metrics.AggregateID(slot-1, c, cands[c].aggregator))
		}
		if len(pops) > 0 {
			extra += validator.OnChainAttestationSize(maxCommitteesPerSlot, pops)
		}
	}
	if r.inclusionDelay(node.KindFinalityAggregate) > 0 {
		n := slot - 1
		cands := r.chosen(node.KindFinalityAggregate, n, at)
		pops := make([]int, 0, len(cands))
		for _, c := range slices.Sorted(maps.Keys(cands)) {
			pops = append(pops, r.aggregatePopulation(n, c))
			r.traceInclusion(slot, metrics.FinalityAggregateID(n, c, cands[c].aggregator))
		}
		if len(pops) > 0 {
			committees := r.fcCommittees * len(r.view.FinalitySubscribers)
			extra += validator.OnChainAttestationSize(committees, pops)
		}
	}
	if d := r.inclusionDelay(node.KindMergedAggregate); d > 0 {
		n := slot - d
		if best, ok := r.chosen(node.KindMergedAggregate, n, at)[0]; ok {
			r.traceInclusion(slot, metrics.MergedAggregateID(n, best.aggregator))
			extra += best.size
		}
	}
	return extra
}

func (r *NodeRunner) traceInclusion(slot int, id metrics.MsgID) {
	r.tracer.OnInclude(metrics.Inclusion{Node: r.num, Slot: slot, ID: id})
}

// maxCommitteesPerSlot is MAX_COMMITTEES_PER_SLOT, the length of a legacy committee_bits.
const maxCommitteesPerSlot = 64
