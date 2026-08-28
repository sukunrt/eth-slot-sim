package validator

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

func TestMakeAggregateSizeAndFiller(t *testing.T) {
	msg := MakeAggregate(1, 0, 0)
	// SignedAggregateAndProof ~505 B; size the filler to land close (exact wire total
	// isn't load-bearing, only that the flood carries a realistic per-message size).
	if n := len(msg.Payload); n < 490 || n > 520 {
		t.Fatalf("marshaled aggregate = %d bytes, want ~505", n)
	}
	var agg pb.Aggregate
	if err := proto.Unmarshal(msg.Payload, &agg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(agg.Payload) == 0 || bytes.Equal(agg.Payload, make([]byte, len(agg.Payload))) {
		t.Fatal("payload empty or all-zero; proto3 would drop it")
	}
}

// Each aggregator's aggregate is distinct because origin (its key) differs — so gossipsub
// does NOT dedup them (16 aggregators ⇒ 16 distinct messages). Same (slot, subnet, origin) is
// deterministic; a different aggregator, subnet, or slot yields different bytes.
func TestMakeAggregateDistinctPerAggregator(t *testing.T) {
	a := MakeAggregate(5, 3, 1)
	if b := MakeAggregate(5, 3, 1); !bytes.Equal(a.Payload, b.Payload) {
		t.Fatal("same (slot,subnet,origin) must be deterministic")
	}
	for _, other := range []Message{
		MakeAggregate(5, 3, 2), // different aggregator
		MakeAggregate(5, 4, 1), // different subnet
		MakeAggregate(6, 3, 1), // different slot
	} {
		if bytes.Equal(a.Payload, other.Payload) {
			t.Fatalf("aggregate collided with %+v (each aggregator's must be distinct)", other)
		}
	}
}
