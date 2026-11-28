package validator

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

func TestPQSizes(t *testing.T) {
	want := Sizes{Attestation: 2509, SyncMessage: 2452, ACVote: 2453, FinalityAttestation: 2509,
		PTCVote: 2454, Proof: 300_000}
	got := PQSizes(2404, 300_000)
	if got != want {
		t.Fatalf("PQSizes = %+v, want %+v", got, want)
	}
	if n := got.Aggregate(512); n != FinalityAggregateBase+300_000+64 {
		t.Fatalf("PQ Aggregate(512) = %d", n)
	}
	if n := BLSSizes.Aggregate(512); n != AggregateSize {
		t.Fatalf("BLS Aggregate(512) = %d, want %d", n, AggregateSize)
	}
}

// The filler lands on the target, or 1 B short where the length varint grows, at any size: the
// PQ messages are far past the 2-byte varint (16 KiB).
func TestSizedFillerAnySize(t *testing.T) {
	for _, target := range []int{100, 127, 128, 129, 130, 2509, 16383, 16384, 16385, 16386,
		300_000, 2_097_152, 2_097_155} {
		if n := len(MakeFinalityAttestation(1, 0, 1, 1, 0, 0, -1, target).Payload); n < target-1 ||
			n > target {
			t.Errorf("target %d: marshaled %d bytes", target, n)
		}
	}
	want := FinalityAggregateSize(1300, 300_000)
	if want != FinalityAggregateBase+300_000+163 {
		t.Fatalf("FinalityAggregateSize(1300, 300000) = %d", want)
	}
	agg := MakeFinalityAggregate(2, 3, 5, 1300, 300_000, make([]byte, 163))
	if n := len(agg.Payload); n < want-1 || n > want {
		t.Fatalf("PQ aggregate = %d bytes, want %d", n, want)
	}
}

func TestMakeMergedAggregate(t *testing.T) {
	want := MergedAggregateSize(300_000, []int{1300, 7})
	if want != 300_000+81+163+81+1 {
		t.Fatalf("MergedAggregateSize = %d", want)
	}
	msg := MakeMergedAggregate(4, 9, []int{2, 17}, [][]byte{{1}, {2, 3}}, want)
	if msg.Topic != MergedAggregateTopic || msg.Slot != 4 {
		t.Fatalf("topic %q slot %d", msg.Topic, msg.Slot)
	}
	if n := len(msg.Payload); n < want-1 || n > want {
		t.Fatalf("merged aggregate = %d bytes, want %d", n, want)
	}
	var m pb.MergedAggregate
	if err := proto.Unmarshal(msg.Payload, &m); err != nil {
		t.Fatal(err)
	}
	if m.Slot != 4 || m.Origin != 9 || !slices.Equal(m.Committees, []uint32{2, 17}) {
		t.Fatalf("decoded %+v", &m)
	}
}

// One on-chain attestation per merge: the proof, its data (81 B), committee bits (2 B) and the
// bits of each merged committee.
func TestBlockAttestationsSize(t *testing.T) {
	got, want := BlockAttestationsSize(300_000, []int{7800, 7801}), 300_000+81+2+(15601+1+7)/8
	if got != want {
		t.Fatalf("BlockAttestationsSize = %d, want %d", got, want)
	}
}

// One Electra Attestation: offset 4, data 128, signature 96, committee_bits ceil(64/8) and one
// Bitlist over both committees' 5000 seats plus its delimiter bit.
func TestOnChainAttestationSize(t *testing.T) {
	if got, want := OnChainAttestationSize(64, []int{2500, 2500}), 4+128+96+8+626; got != want {
		t.Fatalf("OnChainAttestationSize = %d, want %d", got, want)
	}
}
