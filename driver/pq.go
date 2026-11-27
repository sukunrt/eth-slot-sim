package driver

import (
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/validator"
)

// PQParams turns on the post-quantum compute (nil ⇒ off; the message sizes ride
// RunnerConfig.Sizes). A node has one prover, and its jobs run one after another (a leanVM prove
// uses every core). An FC aggregator proves for ProvePerSignature per attester from its
// aggregation instant, then publishes. A merger of round n merges the FC aggregates of the first
// MergeFanIn committees it holds (its own included), for MergePerProof per input.
//
// InclusionDelay 0: the merger is a drawn proof aggregator. It merges at the fan-in, or at
// MergeDue into the round what it holds (holding none, the first that arrives), and gossips one
// merged aggregate. InclusionDelay d > 0: the merger is the proposer of slot n + d (consensus-specs
// pq). Its merge must end by its block instant, so it merges at the fan-in, or what it holds at
// that instant − MergeFanIn × MergePerProof. Its block carries the proof and the attestations,
// and waits for the merge when the prover ends it late.
type PQParams struct {
	ProvePerSignature time.Duration
	MergePerProof     time.Duration
	MergeFanIn        int
	MergeDue          time.Duration
	InclusionDelay    int
}

// mergeState is a merger's collection for one round. It stays for the whole run, so a late
// aggregate cannot start a second merge.
type mergeState struct {
	populations map[int]int // committee → its attesting population
	want        int         // min(MergeFanIn, committees); 1 once MergeDue passes
	done        bool
	total       int       // committees in the round
	committees  []int     // merged, set when the merge starts
	start, end  time.Time // on the prover: start is after any earlier job
	roundStart  time.Time
	due         time.Time // the proposer's block instant (proposer merge only)
	size        int       // the merged aggregate's bytes, or what the merge adds to a block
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

func (r *NodeRunner) proveFinalityAggregates(n int, committees []int) {
	for _, c := range committees {
		pop := r.aggregatePopulation(n, c)
		done := r.reserveProver(time.Duration(pop) * r.pq.ProvePerSignature)
		time.AfterFunc(time.Until(done), func() {
			r.publishFinalityAggregate(n, c, pop, time.Now())
			r.collectAggregate(n, c)
		})
	}
}

// mergesRound reports whether this node merges round n: as a drawn proof aggregator, or as the
// proposer of slot n + InclusionDelay.
func (r *NodeRunner) mergesRound(n int) bool {
	if r.pq == nil || n < 0 {
		return false
	}
	if d := r.pq.InclusionDelay; d > 0 {
		return n+d < len(r.view.Proposes) && r.view.Proposes[n+d]
	}
	return n < len(r.view.ProofAggregator) && r.view.ProofAggregator[n]
}

// mergeFor returns round n's collection, creating it on first use. Caller holds r.mu.
func (r *NodeRunner) mergeFor(n int) *mergeState {
	m := r.merges[n]
	if m == nil {
		committees := r.fcCommittees * len(r.view.FinalitySubscribers)
		m = &mergeState{populations: map[int]int{}, want: min(r.pq.MergeFanIn, committees),
			total: committees}
		r.merges[n] = m
	}
	return m
}

func (r *NodeRunner) armMerge(n int, roundStart time.Time) {
	if !r.mergesRound(n) {
		return
	}
	r.mu.Lock()
	r.mergeFor(n).roundStart = roundStart
	r.mu.Unlock()
	if d := r.pq.InclusionDelay; d > 0 {
		due := roundStart.Add(time.Duration(d)*r.slotDuration + r.blockPublishAt(n+d))
		r.mu.Lock()
		r.mergeFor(n).due = due
		r.mu.Unlock()
		cutoff := due.Add(-time.Duration(r.pq.MergeFanIn) * r.pq.MergePerProof)
		time.AfterFunc(time.Until(cutoff), func() {
			r.mu.Lock()
			m := r.mergeFor(n)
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
		m := r.mergeFor(n)
		m.want = 1
		started := len(m.populations) > 0 && r.startMergeLocked(n, m)
		r.mu.Unlock()
		if started {
			r.traceMerge(n, m)
			r.gossipMerged(n, m)
		}
	})
}

// collectAggregate records committee c's FC aggregate for round n, and merges once the round
// holds its fan-in.
func (r *NodeRunner) collectAggregate(n, c int) {
	if !r.mergesRound(n) {
		return
	}
	r.mu.Lock()
	m := r.mergeFor(n)
	if _, held := m.populations[c]; !held && !m.done {
		m.populations[c] = r.aggregatePopulation(n, c)
	}
	started := len(m.populations) >= m.want && r.startMergeLocked(n, m)
	r.mu.Unlock()
	if !started {
		return
	}
	r.traceMerge(n, m)
	if r.pq.InclusionDelay == 0 {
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
	m.committees = slices.Sorted(maps.Keys(m.populations))
	if len(m.committees) == 0 {
		return false
	}
	pops := make([]int, len(m.committees))
	for i, c := range m.committees {
		pops[i] = m.populations[c]
	}
	m.start, m.end = r.reserveProverLocked(time.Duration(len(m.committees)) * r.pq.MergePerProof)
	if r.pq.InclusionDelay > 0 {
		m.size = validator.BlockAttestationsSize(r.sizes.Proof, pops)
	} else {
		m.size = validator.MergedAggregateSize(r.sizes.Proof, pops)
	}
	return true
}

// traceMerge records a started merge; its fields are set once, at the start.
func (r *NodeRunner) traceMerge(n int, m *mergeState) {
	r.tracer.OnMerge(metrics.Merge{Node: r.num, Round: n, Committees: len(m.committees),
		Total: m.total, RoundStart: m.roundStart, Start: m.start, End: m.end, Due: m.due})
}

func (r *NodeRunner) gossipMerged(n int, m *mergeState) {
	time.AfterFunc(time.Until(m.end), func() {
		msg := validator.MakeMergedAggregate(n, r.num, m.committees, m.size)
		r.tracer.OnPublish(metrics.MergedAggregateID(n, r.num), false, time.Now())
		if err := r.nd.Publish(r.runCtx, validator.MergedAggregateTopic, msg.Payload); err != nil {
			slog.Error("publish merged aggregate failed", "node", r.num, "slot", n, "err", err)
		}
	})
}

// awaitBlockMerge is the proposer merge seen from the block of slot: it waits for the merge of
// round slot − InclusionDelay to end and returns the bytes it adds to the block. A merge still
// open (its cutoff timer not yet run) starts now. 0 without the proposer merge.
func (r *NodeRunner) awaitBlockMerge(slot int) int {
	if r.pq == nil || r.pq.InclusionDelay == 0 || !r.mergesRound(slot-r.pq.InclusionDelay) {
		return 0
	}
	n := slot - r.pq.InclusionDelay
	r.mu.Lock()
	m := r.mergeFor(n)
	started := r.startMergeLocked(n, m)
	end, size := m.end, m.size
	r.mu.Unlock()
	if started {
		r.traceMerge(n, m)
	}
	time.Sleep(time.Until(end))
	return size
}
