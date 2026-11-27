package validator

import "testing"

func TestPQSizes(t *testing.T) {
	want := Sizes{ACVote: 2453, FinalityAttestation: 2509, PTCVote: 2454, Proof: 300_000}
	if got := PQSizes(2404, 300_000); got != want {
		t.Fatalf("PQSizes = %+v, want %+v", got, want)
	}
}

// The filler lands on the target, or 1 B short where the length varint grows, at any size: the
// PQ messages are far past the 2-byte varint (16 KiB).
func TestSizedFillerAnySize(t *testing.T) {
	for _, target := range []int{100, 127, 128, 129, 130, 2509, 16383, 16384, 16385, 16386,
		300_000, 2_097_152, 2_097_155} {
		if n := len(MakeFinalityAttestation(1, 0, 1, 1, target).Payload); n < target-1 ||
			n > target {
			t.Errorf("target %d: marshaled %d bytes", target, n)
		}
	}
	want := FinalityAggregateSize(1300, 300_000)
	if want != FinalityAggregateBase+300_000+163 {
		t.Fatalf("FinalityAggregateSize(1300, 300000) = %d", want)
	}
	if n := len(MakeFinalityAggregate(2, 3, 5, 1300, 300_000).Payload); n < want-1 || n > want {
		t.Fatalf("PQ aggregate = %d bytes, want %d", n, want)
	}
}
