package driver

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
)

func TestAggregationBitsCutoff(t *testing.T) {
	r := &NodeRunner{votes: map[voteKey]map[int]time.Time{}}
	t0 := time.Unix(100, 0)
	k := voteKey{finality: true, slot: 3, committee: 1}
	r.recordVote(k, 0, t0)
	r.recordVote(k, 9, t0.Add(time.Second))
	r.recordVote(k, 9, t0) // an earlier arrival of the same bit wins
	r.recordVote(k, 4, t0.Add(2*time.Second))
	r.recordVote(voteKey{slot: 3, committee: 1}, 1, t0) // another collection

	got := r.aggregationBits(k, 10, t0.Add(2*time.Second))
	if want := []byte{0b0000_0001, 0b10}; !bytes.Equal(got, want) {
		t.Fatalf("bits = %08b, want %08b (bit 4 arrived at the cutoff: excluded)", got, want)
	}
	if got := r.aggregationBits(k, 4, t0.Add(time.Hour)); !bytes.Equal(got, []byte{1}) {
		t.Fatalf("bits = %08b, want only bit 0 below size 4", got)
	}

	r.pruneVotes(3)
	r.recordVote(k, 2, t0)
	if got := r.aggregationBits(k, 10, t0.Add(time.Hour)); !bytes.Equal(got, []byte{0, 0}) {
		t.Fatalf("bits after prune = %08b, want none: a pruned slot takes no votes", got)
	}
}

func TestHeldAggBetter(t *testing.T) {
	t0 := time.Unix(100, 0)
	more := heldAgg{aggregator: 9, bits: []byte{0b111}, at: t0.Add(time.Second)}
	early := heldAgg{aggregator: 9, bits: []byte{0b011}, at: t0}
	low := heldAgg{aggregator: 2, bits: []byte{0b101}, at: t0}
	for _, c := range []struct {
		name string
		a, b heldAgg
	}{
		{"more bits", more, early},
		{"same bits, earlier", early, heldAgg{aggregator: 1, bits: []byte{0b110}, at: more.at}},
		{"same bits and time, lower aggregator", low, early},
	} {
		if !c.a.better(c.b) || c.b.better(c.a) {
			t.Errorf("%s: want a better than b only", c.name)
		}
	}
}

func TestFinalityVote(t *testing.T) {
	r := &NodeRunner{acSlotsPerFinalitySlot: 4, blockOrigin: map[int]int{3: 7, 6: 2}}
	for _, c := range []struct{ n, want int }{
		{0, -1}, {3, -1}, // finality slot 0: no boundary block
		{4, 7}, {7, 7}, // finality slot 1 votes slot 3's block
		{8, -1}, // slot 7's block not received
	} {
		if got := r.finalityVote(c.n); got != c.want {
			t.Errorf("finalityVote(%d) = %d, want %d", c.n, got, c.want)
		}
	}
	r.pruneBlocks(7)
	if _, ok := r.blockOrigin[3]; ok {
		t.Error("slot 3's block kept after slot 7: no round after it reads it")
	}
	if _, ok := r.blockOrigin[6]; !ok {
		t.Error("slot 6's block pruned after slot 7, want kept: it is within k slots")
	}
}

func TestIncludeInBlock(t *testing.T) {
	rec := metrics.NewRecorder()
	r := &NodeRunner{num: 3, chain: chainLegacy, tracer: rec,
		view:       schedule.View{Proposes: []bool{false, true}, CommitteeSize: 6},
		candidates: map[inclKey]map[int]candidate{}}
	t0 := time.Unix(100, 0)
	offer := func(committee, aggregator int, bits byte, at time.Time) {
		r.offerInclusion(node.KindAggregate, 0, committee, candidate{heldAgg: heldAgg{
			aggregator: aggregator, bits: []byte{bits}, at: at}})
	}
	offer(0, 5, 0b0011, t0)
	offer(0, 3, 0b0111, t0.Add(time.Second)) // the proposer's own, with more bits
	offer(1, 7, 0b0001, t0)
	offer(2, 8, 0b1111, t0.Add(2*time.Second)) // arrives at the block instant: excluded

	got := r.includeInBlock(1, t0.Add(2*time.Second))
	if want := validator.OnChainAttestationSize(64, []int{6, 6}); got != want {
		t.Fatalf("block bytes = %d, want %d (committees 0 and 1)", got, want)
	}
	want := []metrics.Inclusion{
		{Node: 3, Slot: 1, ID: metrics.AggregateID(0, 0, 3)},
		{Node: 3, Slot: 1, ID: metrics.AggregateID(0, 1, 7)},
	}
	if incs := rec.Inclusions(); !slices.Equal(incs, want) {
		t.Fatalf("inclusions = %+v, want %+v", incs, want)
	}

	r.offerInclusion(node.KindAggregate, 1, 0, candidate{}) // slot 2 is not this node's block
	if len(r.candidates) != 1 {
		t.Fatalf("candidates %v, want only slot 0's", r.candidates)
	}
}
