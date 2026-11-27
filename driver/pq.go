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
// aggregation instant, then publishes. A proof aggregator of round n merges the FC aggregates of
// the first MergeFanIn committees it holds (its own included), or what it holds at MergeDue into
// the round (holding none, the first that arrives), for MergePerProof per input, then publishes
// one merged aggregate.
type PQParams struct {
	ProvePerSignature time.Duration
	MergePerProof     time.Duration
	MergeFanIn        int
	MergeDue          time.Duration
}

// mergeState is a proof aggregator's collection for one round. It stays for the whole run, so
// a late aggregate cannot start a second merge.
type mergeState struct {
	populations map[int]int // committee → its attesting population
	want        int         // min(MergeFanIn, committees); 1 once MergeDue passes
	done        bool
}

// reserveProver queues a job of d on the node's prover and returns when it finishes.
func (r *NodeRunner) reserveProver(d time.Duration) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.proverFree = laterOf(time.Now(), r.proverFree).Add(d)
	return r.proverFree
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

func (r *NodeRunner) proofAggregates(n int) bool {
	return n >= 0 && n < len(r.view.ProofAggregator) && r.view.ProofAggregator[n]
}

// mergeFor returns round n's collection, creating it on first use. Caller holds r.mu.
func (r *NodeRunner) mergeFor(n int) *mergeState {
	m := r.merges[n]
	if m == nil {
		committees := r.fcCommittees * len(r.view.FinalitySubscribers)
		m = &mergeState{populations: map[int]int{}, want: min(r.pq.MergeFanIn, committees)}
		r.merges[n] = m
	}
	return m
}

func (r *NodeRunner) armMerge(n int, roundStart time.Time) {
	if r.pq == nil || !r.proofAggregates(n) {
		return
	}
	time.AfterFunc(time.Until(roundStart.Add(r.pq.MergeDue)), func() {
		r.mu.Lock()
		m := r.mergeFor(n)
		m.want = 1
		var committees, pops []int
		if len(m.populations) > 0 {
			committees, pops = m.close()
		}
		r.mu.Unlock()
		r.publishMerged(n, committees, pops)
	})
}

// collectAggregate records committee c's FC aggregate for round n, and merges once the round
// holds its fan-in.
func (r *NodeRunner) collectAggregate(n, c int) {
	if r.pq == nil || !r.proofAggregates(n) {
		return
	}
	r.mu.Lock()
	m := r.mergeFor(n)
	if _, held := m.populations[c]; !held && !m.done {
		m.populations[c] = r.aggregatePopulation(n, c)
	}
	var committees, pops []int
	if len(m.populations) >= m.want {
		committees, pops = m.close()
	}
	r.mu.Unlock()
	r.publishMerged(n, committees, pops)
}

// close ends the collection and returns the committees it holds, with their populations; nil
// once closed. Caller holds r.mu.
func (m *mergeState) close() (committees, pops []int) {
	if m.done {
		return nil, nil
	}
	m.done = true
	committees = slices.Sorted(maps.Keys(m.populations))
	for _, c := range committees {
		pops = append(pops, m.populations[c])
	}
	return committees, pops
}

// publishMerged merges committees on the prover, then publishes the merged aggregate. A no-op
// for none.
func (r *NodeRunner) publishMerged(n int, committees, pops []int) {
	if len(committees) == 0 {
		return
	}
	size := validator.MergedAggregateSize(r.sizes.Proof, pops)
	done := r.reserveProver(time.Duration(len(committees)) * r.pq.MergePerProof)
	time.AfterFunc(time.Until(done), func() {
		msg := validator.MakeMergedAggregate(n, r.num, committees, size)
		r.tracer.OnPublish(metrics.MergedAggregateID(n, r.num), false, time.Now())
		if err := r.nd.Publish(r.runCtx, validator.MergedAggregateTopic, msg.Payload); err != nil {
			slog.Error("publish merged aggregate failed", "node", r.num, "slot", n, "err", err)
		}
	})
}
