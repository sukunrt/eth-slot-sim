package driver

import (
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/validator"
)

// PQParams turns on the post-quantum compute (nil ⇒ off; the message sizes ride
// RunnerConfig.Sizes). A node has one prover, and its jobs run one after another (a leanVM prove
// uses every core). An aggregator proves for ProvePerSignature per attester from its
// aggregation instant, then publishes. Round n is slot n's committees, or its FC committees under
// decoupled consensus. A merger of round n merges the aggregates of the first MergeFanIn
// committees it holds (its own included), for MergePerProof per input. The block of slot n +
// InclusionDelay includes round n.
//
// MergeProofAggregators: the merger is a drawn proof aggregator. It merges at the fan-in, or at
// MergeDue into the round what it holds (holding none, the first that arrives), and gossips one
// merged aggregate. MergeProposer: the merger is the proposer of slot n + InclusionDelay
// (consensus-specs pq). Its merge must end by its block instant, so it merges at the fan-in, or
// what it holds at that instant − MergeFanIn × MergePerProof. Its block carries the proof and the
// attestations, and waits for the merge when the prover ends it late.
type PQParams struct {
	MergeMode         MergeMode
	ProvePerSignature time.Duration
	MergePerProof     time.Duration
	MergeFanIn        int
	MergeDue          time.Duration
	InclusionDelay    int
}

// MergeMode says who merges the aggregates of a round. The zero value is invalid.
type MergeMode int

const (
	MergeProofAggregators MergeMode = iota + 1
	MergeProposer
)

// mergeState is a merger's collection for one round: the best aggregate it holds for each
// committee (heldAgg.better) until the merge starts. It stays until the round is pruned, and a
// pruned round takes no aggregates, so a late aggregate cannot start a second merge.
type mergeState struct {
	held       map[int]heldAgg // committee → the best aggregate held
	want       int             // min(MergeFanIn, committees); 1 once MergeDue passes
	done       bool
	total      int       // committees in the round
	committees []int     // merged, set when the merge starts
	inputs     []heldAgg // the merged aggregates, by committee
	start, end time.Time // on the prover: start is after any earlier job
	roundStart time.Time
	due        time.Time // the proposer's block instant (proposer merge only)
	size       int       // the merged aggregate's bytes, or what the merge adds to a block
}

// reserveProver queues a job of d on the node's prover and returns when it finishes.
func (r *NodeRunner) reserveProver(d time.Duration) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, end := r.reserveProverLocked(d)
	return end
}

// reserveProverLocked queues a job of d and returns when it starts and ends. Caller holds r.mu.
func (r *NodeRunner) reserveProverLocked(d time.Duration) (start, end time.Time) {
	start = laterOf(time.Now(), r.proverFree)
	r.proverFree = start.Add(d)
	return start, r.proverFree
}

// proveAggregate queues the proof of committee c's aggregate for round n on the prover, then
// publishes it and offers it to this node's own merge.
func (r *NodeRunner) proveAggregate(n, c int, bits []byte, publish func(at time.Time)) {
	done := r.reserveProver(time.Duration(ones(bits)) * r.pq.ProvePerSignature)
	time.AfterFunc(time.Until(done), func() {
		now := time.Now()
		publish(now)
		r.collectAggregate(n, c, heldAgg{aggregator: r.num, bits: bits, at: now})
	})
}

// roundCommittees is the number of committees in a round: the attestation committees of a slot,
// or the FC committees of a round under decoupled.
func (r *NodeRunner) roundCommittees() int {
	if r.chain == chainFinality {
		return r.fcCommittees * len(r.view.FinalitySubscribers)
	}
	return r.view.Committees
}

func (r *NodeRunner) aggregateID(n, c, aggregator int) metrics.MsgID {
	if r.chain == chainFinality {
		return metrics.FinalityAggregateID(n, c, aggregator)
	}
	return metrics.AggregateID(n, c, aggregator)
}

// mergesRound reports whether this node merges round n: as a drawn proof aggregator, or as the
// proposer of slot n + InclusionDelay.
func (r *NodeRunner) mergesRound(n int) bool {
	if r.pq == nil || n < 0 || !r.blocksOn() {
		return false
	}
	switch r.pq.MergeMode {
	case MergeProposer:
		d := r.pq.InclusionDelay
		return n+d < len(r.view.Proposes) && r.view.Proposes[n+d]
	case MergeProofAggregators:
		return n < len(r.view.ProofAggregator) && r.view.ProofAggregator[n]
	}
	return false
}

// mergeFor returns round n's collection, creating it on first use; nil once n is pruned. Caller
// holds r.mu.
func (r *NodeRunner) mergeFor(n int) *mergeState {
	if n < r.mergesFloor {
		return nil
	}
	m := r.merges[n]
	if m == nil {
		committees := r.roundCommittees()
		m = &mergeState{held: map[int]heldAgg{}, want: min(r.pq.MergeFanIn, committees),
			total: committees}
		r.merges[n] = m
	}
	return m
}

func (r *NodeRunner) pruneMerges(slot int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mergesFloor = max(r.mergesFloor, slot-r.pq.InclusionDelay-1)
	for n := range r.merges {
		if n < r.mergesFloor {
			delete(r.merges, n)
		}
	}
}

func (r *NodeRunner) armMerge(n int, roundStart time.Time) {
	if !r.mergesRound(n) {
		return
	}
	r.mu.Lock()
	m := r.mergeFor(n)
	if m == nil {
		r.mu.Unlock()
		return
	}
	m.roundStart = roundStart
	r.mu.Unlock()
	if r.pq.MergeMode == MergeProposer {
		d := r.pq.InclusionDelay
		due := roundStart.Add(time.Duration(d)*r.slotDuration + r.blockPublishAt(n+d))
		r.mu.Lock()
		m.due = due
		r.mu.Unlock()
		cutoff := due.Add(-time.Duration(r.pq.MergeFanIn) * r.pq.MergePerProof)
		time.AfterFunc(time.Until(cutoff), func() {
			r.mu.Lock()
			started := r.startMergeLocked(n, m)
			r.mu.Unlock()
			if started {
				r.traceMerge(n, m)
			}
		})
		return
	}
	time.AfterFunc(time.Until(roundStart.Add(r.pq.MergeDue)), func() {
		r.mu.Lock()
		m.want = 1
		started := len(m.held) > 0 && r.startMergeLocked(n, m)
		r.mu.Unlock()
		if started {
			r.traceMerge(n, m)
			r.gossipMerged(n, m)
		}
	})
}

// collectAggregate offers committee c's aggregate h for round n: the merger keeps the best per
// committee (heldAgg.better) until the merge starts, and merges once it holds its fan-in.
func (r *NodeRunner) collectAggregate(n, c int, h heldAgg) {
	if !r.mergesRound(n) {
		return
	}
	r.mu.Lock()
	m := r.mergeFor(n)
	if m == nil || m.done {
		r.mu.Unlock()
		return
	}
	if cur, ok := m.held[c]; !ok || h.better(cur) {
		m.held[c] = h
	}
	started := len(m.held) >= m.want && r.startMergeLocked(n, m)
	r.mu.Unlock()
	if !started {
		return
	}
	r.traceMerge(n, m)
	if r.pq.MergeMode == MergeProofAggregators {
		r.gossipMerged(n, m)
	}
}

// startMergeLocked closes round n's collection and queues its merge on the prover. It reports
// whether a merge started: not once closed, nor for none held. Caller holds r.mu.
func (r *NodeRunner) startMergeLocked(n int, m *mergeState) bool {
	if m.done {
		return false
	}
	m.done = true
	m.committees = slices.Sorted(maps.Keys(m.held))
	if len(m.committees) == 0 {
		return false
	}
	pops := make([]int, len(m.committees))
	m.inputs = make([]heldAgg, len(m.committees))
	for i, c := range m.committees {
		pops[i] = r.aggregatePopulation(n, c)
		m.inputs[i] = m.held[c]
	}
	m.start, m.end = r.reserveProverLocked(time.Duration(len(m.committees)) * r.pq.MergePerProof)
	switch r.pq.MergeMode {
	case MergeProposer:
		m.size = validator.BlockAttestationsSize(r.sizes.Proof, pops)
	case MergeProofAggregators:
		m.size = validator.MergedAggregateSize(r.sizes.Proof, pops)
	}
	return true
}

// traceMerge records a started merge; its fields are set once, at the start.
func (r *NodeRunner) traceMerge(n int, m *mergeState) {
	inputs := make([]metrics.MergeInput, len(m.committees))
	for i, c := range m.committees {
		inputs[i] = metrics.MergeInput{Committee: c, Aggregator: m.inputs[i].aggregator}
	}
	r.tracer.OnMerge(metrics.Merge{Node: r.num, Round: n, Committees: len(m.committees),
		Total: m.total, RoundStart: m.roundStart, Start: m.start, End: m.end, Due: m.due,
		Inputs: inputs})
}

func (r *NodeRunner) gossipMerged(n int, m *mergeState) {
	bits := make([][]byte, len(m.inputs))
	for i, in := range m.inputs {
		bits[i] = in.bits
	}
	time.AfterFunc(time.Until(m.end), func() {
		msg := validator.MakeMergedAggregate(n, r.num, m.committees, bits, m.size)
		now := time.Now()
		r.tracer.OnPublish(metrics.Pub(metrics.MergedAggregateID(n, r.num), now))
		r.offerInclusion(node.KindMergedAggregate, n, 0, candidate{heldAgg: heldAgg{
			aggregator: r.num, bits: slices.Concat(bits...), at: now}, size: len(msg.Payload)})
		if err := r.nd.Publish(r.runCtx, validator.MergedAggregateTopic, msg.Payload); err != nil {
			slog.Error("publish merged aggregate failed", "node", r.num, "slot", n, "err", err)
		}
	})
}

// awaitBlockMerge is the proposer merge seen from the block of slot: it waits for the merge of
// round slot − InclusionDelay to end and returns the bytes it adds to the block. A merge still
// open (its cutoff timer not yet run) starts now. 0 without the proposer merge.
func (r *NodeRunner) awaitBlockMerge(slot int) int {
	if r.pq == nil || r.pq.MergeMode != MergeProposer ||
		!r.mergesRound(slot-r.pq.InclusionDelay) {
		return 0
	}
	n := slot - r.pq.InclusionDelay
	r.mu.Lock()
	m := r.mergeFor(n)
	if m == nil {
		r.mu.Unlock()
		return 0
	}
	started := r.startMergeLocked(n, m)
	end, size := m.end, m.size
	r.mu.Unlock()
	if started {
		r.traceMerge(n, m)
	}
	time.Sleep(time.Until(end))
	for i, c := range m.committees {
		r.traceInclusion(slot, r.aggregateID(n, c, m.inputs[i].aggregator))
	}
	return size
}
