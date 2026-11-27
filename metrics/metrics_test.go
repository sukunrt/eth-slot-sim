package metrics

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/node"
)

func TestPercentile(t *testing.T) {
	delays := make([]time.Duration, 100)
	for i := range delays {
		delays[i] = time.Duration(i+1) * time.Millisecond // 1ms .. 100ms
	}
	s := Summarize(delays)
	cases := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"p50", s.P50, 50 * time.Millisecond},
		{"p90", s.P90, 90 * time.Millisecond},
		{"p99", s.P99, 99 * time.Millisecond},
		{"p100", s.P100, 100 * time.Millisecond},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if s.Count != 100 {
		t.Errorf("count = %d, want 100", s.Count)
	}
}

// The Recorder's core: arrivals join their publish on MsgID, carrying identity, per-node
// delay, and the publisher's vote. AggregateID's literal shape pins the aggregator-in-
// Attester, Origin: -1 convention.
func TestRecorderJoinsPublishAndReceive(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	aggID := AggregateID(2, 5, 7) // slot2 subnet5 aggregator-node7
	if want := (MsgID{node.KindAggregate, node.Identity{Slot: 2, Subnet: 5, Attester: 7, Origin: -1}}); aggID != want {
		t.Fatalf("AggregateID = %+v, want %+v", aggID, want)
	}
	r.OnPublish(Pub(BlockID(1, 0), t0))
	r.OnPublish(Vote(AttestID(1, 3, 7, 5), t0, 0)) // slot1 subnet3 attester7 origin5, voted block
	r.OnPublish(Pub(aggID, t0))
	r.OnReceive(1, BlockID(1, 0), t0.Add(5*time.Millisecond))
	r.OnReceive(2, BlockID(1, 0), t0.Add(12*time.Millisecond))
	r.OnReceive(9, AttestID(1, 3, 7, 5), t0.Add(2*time.Millisecond))
	r.OnReceive(9, aggID, t0.Add(4*time.Millisecond))

	arr := r.Arrivals()
	if len(arr) != 4 {
		t.Fatalf("got %d arrivals, want 4", len(arr))
	}
	blockDelay := map[int]time.Duration{}
	for _, a := range arr {
		switch a.ID.Kind {
		case node.KindBlock:
			if a.ID.Slot != 1 || a.ID.Origin != 0 {
				t.Fatalf("arrival id = %+v, want block slot1 origin0", a.ID)
			}
			blockDelay[a.Node] = a.Delay
		case node.KindAttestation:
			if a.ID.Subnet != 3 || a.ID.Attester != 7 || a.ID.Origin != 5 {
				t.Fatalf("arrival id = %+v, want attestation subnet3 attester7 origin5", a.ID)
			}
			if !a.VotedBlock() {
				t.Fatal("VotedBlock = false, want true (joined from publish)")
			}
		case node.KindAggregate:
			if a.ID != aggID || a.Delay != 4*time.Millisecond {
				t.Fatalf("arrival = %+v, want aggregate subnet5 aggregator7 delay4ms", a)
			}
		}
	}
	if blockDelay[1] != 5*time.Millisecond || blockDelay[2] != 12*time.Millisecond {
		t.Fatalf("delays = %v, want node1=5ms node2=12ms", blockDelay)
	}
	if r.Orphans() != 0 {
		t.Fatalf("orphans = %d, want 0", r.Orphans())
	}
}

// A receive with no recorded publish is counted as an orphan, not silently dropped —
// under drops or late publishes this can happen and would otherwise hide data.
func TestRecorderOrphanCounted(t *testing.T) {
	r := NewRecorder()
	r.OnReceive(1, BlockID(7, 0), time.Unix(1000, 0))
	if got := len(r.Arrivals()); got != 0 {
		t.Fatalf("got %d arrivals, want 0", got)
	}
	if got := r.Orphans(); got != 1 {
		t.Fatalf("orphans = %d, want 1", got)
	}
}

// FractionVotedBlock is the headline metric: over a slot's published attestations, the
// share that voted for the block.
func TestRecorderFractionVotedBlock(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	// 3 of 4 attesters in slot 1 voted block; a block publish must not count.
	r.OnPublish(Vote(AttestID(1, 0, 0, 0), t0, 0))
	r.OnPublish(Vote(AttestID(1, 0, 1, 1), t0, 0))
	r.OnPublish(Vote(AttestID(1, 0, 2, 2), t0, 0))
	r.OnPublish(Pub(AttestID(1, 0, 3, 3), t0))
	r.OnPublish(Pub(BlockID(1, 0), t0))
	if got := r.FractionVotedBlock(1); got != 0.75 {
		t.Fatalf("FractionVotedBlock(1) = %v, want 0.75", got)
	}
}

// CustodyCompleteRate is the gate's companion to FractionVotedBlock: the share of custodiers
// that had all their custody columns by the deadline. The proposer (block origin) holds every
// column it made, so it counts complete without arrivals; a missing or late column drops a
// custodier.
func TestRecorderCustodyCompleteRate(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	r.OnPublish(Pub(BlockID(1, 0), t0)) // node 0 is the proposer (full custody)
	r.OnPublish(Pub(ColumnID(1, 0, 0), t0))
	r.OnPublish(Pub(ColumnID(1, 1, 0), t0))
	// node 1 gets both custody columns in time; node 2 misses column 1; node 3 gets column 1
	// only after the 4 s deadline.
	r.OnReceive(1, ColumnID(1, 0, 0), t0.Add(10*time.Millisecond))
	r.OnReceive(1, ColumnID(1, 1, 0), t0.Add(20*time.Millisecond))
	r.OnReceive(2, ColumnID(1, 0, 0), t0.Add(10*time.Millisecond))
	r.OnReceive(3, ColumnID(1, 0, 0), t0.Add(10*time.Millisecond))
	r.OnReceive(3, ColumnID(1, 1, 0), t0.Add(5*time.Second)) // late: after the deadline

	custody := map[int][]int{0: {0, 1}, 1: {0, 1}, 2: {0, 1}, 3: {0, 1}}
	if got, want := r.CustodyCompleteRate(1, custody, 4*time.Second), 0.5; got != want {
		t.Fatalf("CustodyCompleteRate = %v, want %v (proposer + node1 complete of 4)", got, want)
	}
}

// FinalityCoverageAtDeadline: over a subnet's attestations × its aggregators (excluding each
// attestation's own publisher), the share that reached the aggregator by the deadline. Two
// attestations (val 10 by node 0, val 11 by node 1), two aggregators (0, 1) ⇒ each attestation
// expected at the OTHER aggregator: 2 pairs.
func TestRecorderFinalityCoverageAtDeadline(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	r.OnPublish(Pub(FinalityAttestationID(1, 0, 10, 0), t0)) // val 10, published by node 0
	r.OnPublish(Pub(FinalityAttestationID(1, 0, 11, 1), t0)) // val 11, published by node 1
	// Aggregators 0 and 1. Attestation 11 reaches aggregator 0 in time; attestation 10 reaches
	// aggregator 1 late.
	r.OnReceive(0, FinalityAttestationID(1, 0, 11, 1), t0.Add(20*time.Millisecond))
	// After the 4 s deadline.
	r.OnReceive(1, FinalityAttestationID(1, 0, 10, 0), t0.Add(5*time.Second))
	if got, want := r.FinalityCoverageAtDeadline(1, 0, []int{0, 1}, 4*time.Second), 0.5; got != want {
		t.Fatalf("FinalityCoverageAtDeadline = %v, want %v "+
			"(1 of 2 attestation→aggregator pairs in time)", got, want)
	}
}

// Committee coverage counts only the member attestations: val 11's in-time arrival alone ⇒ 1.0.
func TestRecorderFinalityCommitteeCoverageAtDeadline(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	r.OnPublish(Pub(FinalityAttestationID(1, 0, 10, 0), t0))
	r.OnPublish(Pub(FinalityAttestationID(1, 0, 11, 1), t0))
	r.OnReceive(0, FinalityAttestationID(1, 0, 11, 1), t0.Add(20*time.Millisecond))
	r.OnReceive(1, FinalityAttestationID(1, 0, 10, 0), t0.Add(5*time.Second))
	member := func(val int) bool { return val == 11 }
	got := r.FinalityCommitteeCoverageAtDeadline(1, 0, member, []int{0, 1}, 4*time.Second)
	if got != 1 {
		t.Fatalf("FinalityCommitteeCoverageAtDeadline = %v, want 1 (val 11 only)", got)
	}
}

func TestRecorderConcurrent(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	for slot := range 10 {
		r.OnPublish(Pub(BlockID(slot, 0), t0))
	}
	var wg sync.WaitGroup
	for nd := 1; nd <= 50; nd++ {
		wg.Go(func() {
			for slot := range 10 {
				r.OnReceive(nd, BlockID(slot, 0), t0.Add(time.Millisecond))
			}
		})
	}
	wg.Wait()
	if got := len(r.Arrivals()); got != 500 {
		t.Fatalf("got %d arrivals, want 500", got)
	}
}

func TestWriteCSV(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	r.OnPublish(Vote(AttestID(1, 3, 7, 0), t0, 4))
	r.OnReceive(2, AttestID(1, 3, 7, 0), t0.Add(3*time.Millisecond))

	var b strings.Builder
	if err := r.WriteCSV(&b); err != nil {
		t.Fatalf("WriteCSV: %v", err)
	}
	out := b.String()
	if !strings.HasPrefix(out, "node,slot,kind,subnet,attester,delay_ms,voted_origin\n") {
		t.Fatalf("missing/!wrong header, got:\n%s", out)
	}
	// node2 slot1 kind2(attestation) subnet3 attester7 delay3 voted_origin 4
	if !strings.Contains(out, "2,1,2,3,7,3,4\n") {
		t.Fatalf("missing data row, got:\n%s", out)
	}
}

func TestWritePublishAndInclusionCSV(t *testing.T) {
	r := NewRecorder()
	t0 := time.Unix(1000, 0)
	r.OnPublish(Vote(AttestID(1, 3, 7, 0), t0, 4))
	r.OnPublish(Pub(BlockID(1, 2), t0))
	r.OnPublish(Agg(AggregateID(1, 3, 5), t0, []byte{0b101}))
	r.OnInclude(Inclusion{Node: 2, Slot: 2, ID: AggregateID(1, 3, 5)})

	var b strings.Builder
	if err := r.WritePublishCSV(&b); err != nil {
		t.Fatalf("WritePublishCSV: %v", err)
	}
	want := "kind,slot,subnet,attester,origin,voted_origin,t_ns,bits\n" +
		"1,1,-1,-1,2,-1,1000000000000,\n" +
		"2,1,3,7,0,4,1000000000000,\n" +
		"3,1,3,5,-1,-1,1000000000000,BQ==\n"
	if b.String() != want {
		t.Fatalf("publishes =\n%s\nwant\n%s", b.String(), want)
	}
	b.Reset()
	if err := r.WriteInclusionCSV(&b); err != nil {
		t.Fatalf("WriteInclusionCSV: %v", err)
	}
	want = "node,slot,kind,agg_slot,subnet,attester,origin\n2,2,3,1,3,5,-1\n"
	if b.String() != want {
		t.Fatalf("inclusions =\n%s\nwant\n%s", b.String(), want)
	}
}
