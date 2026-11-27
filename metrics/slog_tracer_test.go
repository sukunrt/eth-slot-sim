package metrics

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/ethp2p/slot-sim/node"
)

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
