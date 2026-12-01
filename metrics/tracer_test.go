package metrics

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/validator"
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

// Every kind's receive-side identity (the node registry's extractor) must equal its
// publish-side metrics constructor: the Recorder joins arrivals to publishes on MsgID, so
// any skew silently orphans a whole message class. Received.Origin must carry the publisher
// even for the kinds whose identity drops it (the aggregate-likes: ID.Origin -1, publisher
// in Attester) — that asymmetry is what the loopback skip relies on.
func TestPublishReceiveIdentityRoundTrip(t *testing.T) {
	at := time.Unix(1, 0)
	blockMsg := validator.MakeBlock(3, 0, 64)

	cases := []struct {
		name   string
		msg    validator.Message
		want   MsgID
		origin int
	}{
		{"block", blockMsg, BlockID(3, 0), 0},
		{"attestation", validator.MakeAttestation(3, 7, 42, 5, 1, 9, validator.AttestationSize),
			AttestID(3, 7, 42, 5), 5},
		{"aggregate", validator.MakeAggregate(3, 7, 5, []byte{1}, validator.AggregateSize),
			AggregateID(3, 7, 5), 5},
		{"column", validator.MakeColumn(3, 11, 5, validator.DefaultBlobs), ColumnID(3, 11, 5), 5},
		{"sync message", validator.MakeSyncMessage(3, 7, 5, 9, validator.SyncMessageSize),
			SyncMessageID(3, 7, 5), 5},
		{"sync contribution", validator.MakeSyncContribution(3, 7, 5), SyncContributionID(3, 7, 5), 5},
		{"ac vote", validator.MakeACVote(3, 42, 5, 9, validator.ACVoteSize), ACVoteID(3, 42, 5), 5},
		{"finality attestation",
			validator.MakeFinalityAttestation(2, 7, 42, 5, 7, 3, 9,
				validator.FinalityAttestationSize),
			FinalityAttestationID(2, 7, 42, 5), 5},
		{"finality aggregate", validator.MakeFinalityAggregate(2, 7, 5, 25000, 0, nil),
			FinalityAggregateID(2, 7, 5), 5},
		{"consensus block", validator.MakeConsensusBlock(3, 5, 64), ConsensusBlockID(3, 5), 5},
		{"execution payload", validator.MakeExecutionPayload(3, 5, 64), ExecutionPayloadID(3, 5), 5},
		{"ptc vote", validator.MakePTCVote(3, 42, 5, true, validator.PTCVoteSize),
			PTCVoteID(3, 42, 5), 5},
		{"merged aggregate",
			validator.MakeMergedAggregate(3, 5, []int{0, 2}, [][]byte{{1}, {3}}, 4096),
			MergedAggregateID(3, 5), 5},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec, err := node.Decode(c.msg.Topic, c.msg.Payload, at)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got := (MsgID{Kind: rec.Kind, Identity: rec.ID}); got != c.want {
				t.Errorf("receive identity %+v, want %+v", got, c.want)
			}
			if rec.Origin != c.origin {
				t.Errorf("receive origin %d, want publisher %d", rec.Origin, c.origin)
			}
		})
	}
}

var _ Tracer = (*SlogTracer)(nil)

// rec mirrors a SlogTracer JSON line. t_ns is int64 (UnixNano exceeds float64's
// exact-integer range, so it must not be decoded through interface{}/float64).
type rec struct {
	Msg         string `json:"msg"`
	Kind        int    `json:"kind"`
	Slot        int    `json:"slot"`
	Subnet      int    `json:"subnet"`
	Attester    int    `json:"attester"`
	Origin      int    `json:"origin"`
	Node        int    `json:"node"`
	VotedOrigin int    `json:"voted_origin"`
	AggSlot     int    `json:"agg_slot"`
	TNs         int64  `json:"t_ns"`
}

// SlogTracer emits one JSON object per publish/receive event, with absolute
// nanosecond timestamps (comparable across Shadow hosts, which share one clock). A
// block is the subnet/attester = -1 special case; the publish carries the vote so a
// Shadow run reassembles by (slot, subnet, attester, origin).
func TestSlogTracerEmitsJSONLines(t *testing.T) {
	var buf bytes.Buffer
	tr := NewSlogTracer(slog.NewJSONHandler(&buf, nil))

	pub := time.Unix(1_700_000_000, 111)
	arr := time.Unix(1_700_000_000, 222)
	tr.OnPublish(Vote(AttestID(3, 9, 4, 7), pub, 2))
	tr.OnReceive(5, AttestID(3, 9, 4, 7), arr)

	dec := json.NewDecoder(&buf)
	var got []rec
	for dec.More() {
		var r rec
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 {
		t.Fatalf("got %d lines, want 2", len(got))
	}

	wantPub := rec{
		Msg: "publish", Kind: int(node.KindAttestation), Slot: 3, Subnet: 9, Attester: 4,
		Origin: 7, VotedOrigin: 2, TNs: pub.UnixNano(),
	}
	if got[0] != wantPub {
		t.Errorf("publish line = %+v, want %+v", got[0], wantPub)
	}
	wantArr := rec{
		Msg: "arrival", Kind: int(node.KindAttestation), Slot: 3, Subnet: 9, Attester: 4,
		Origin: 7, Node: 5, TNs: arr.UnixNano(),
	}
	if got[1] != wantArr {
		t.Errorf("arrival line = %+v, want %+v", got[1], wantArr)
	}
}

// An include line carries the block's slot and proposer, and the included aggregate's identity
// with its slot in agg_slot.
func TestSlogTracerIncludeLine(t *testing.T) {
	var buf bytes.Buffer
	tr := NewSlogTracer(slog.NewJSONHandler(&buf, nil))
	tr.OnInclude(Inclusion{Node: 3, Slot: 5, ID: FinalityAggregateID(4, 2, 9)})
	var got rec
	if err := json.NewDecoder(&buf).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := rec{Msg: "include", Kind: int(node.KindFinalityAggregate), Slot: 5, Subnet: 2,
		Attester: 9, Origin: -1, Node: 3, AggSlot: 4}
	if got != want {
		t.Errorf("include line = %+v, want %+v", got, want)
	}
}

// A merge line carries the round in slot and the prover's start/end, with due 0 for a proof
// aggregator.
func TestSlogTracerMergeLine(t *testing.T) {
	var buf bytes.Buffer
	tr := NewSlogTracer(slog.NewJSONHandler(&buf, nil))
	start, end := time.Unix(1_700_000_000, 1), time.Unix(1_700_000_001, 2)
	round := time.Unix(1_699_999_999, 0)
	tr.OnMerge(Merge{Node: 4, Round: 7, Committees: 3, Total: 16, RoundStart: round,
		Start: start, End: end, Inputs: []MergeInput{{0, 9}, {2, 1}, {5, 9}}})
	tr.OnMerge(Merge{Node: 5, Round: 7, Committees: 16, Total: 16, RoundStart: round,
		Start: start, End: end, Due: end})
	type mergeRec struct {
		Msg        string   `json:"msg"`
		Node       int      `json:"node"`
		Slot       int      `json:"slot"`
		Committees int      `json:"committees"`
		Total      int      `json:"total"`
		RoundNs    int64    `json:"round_start_ns"`
		StartNs    int64    `json:"start_ns"`
		EndNs      int64    `json:"end_ns"`
		DueNs      int64    `json:"due_ns"`
		Inputs     [][2]int `json:"inputs"`
	}
	var got []mergeRec
	dec := json.NewDecoder(&buf)
	for dec.More() {
		var r mergeRec
		if err := dec.Decode(&r); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	want := []mergeRec{
		{"merge", 4, 7, 3, 16, round.UnixNano(), start.UnixNano(), end.UnixNano(), 0,
			[][2]int{{0, 9}, {2, 1}, {5, 9}}},
		{"merge", 5, 7, 16, 16, round.UnixNano(), start.UnixNano(), end.UnixNano(), end.UnixNano(),
			[][2]int{}},
	}
	if len(got) != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("merge lines %+v, want %+v", got, want)
	}
}
