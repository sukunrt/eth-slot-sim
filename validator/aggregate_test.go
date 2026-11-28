package validator

import (
	"bytes"
	"testing"
)

// Each aggregator's aggregate is distinct because origin (its key) differs — so gossipsub
// does NOT dedup them (16 aggregators ⇒ 16 distinct messages). Same (slot, subnet, origin) is
// deterministic; a different aggregator, subnet, or slot yields different bytes.
func TestMakeAggregateDistinctPerAggregator(t *testing.T) {
	a := MakeAggregate(5, 3, 1, nil, AggregateSize)
	if b := MakeAggregate(5, 3, 1, nil, AggregateSize); !bytes.Equal(a.Payload, b.Payload) {
		t.Fatal("same (slot,subnet,origin) must be deterministic")
	}
	for _, other := range []Message{
		MakeAggregate(5, 3, 2, nil, AggregateSize), // different aggregator
		MakeAggregate(5, 4, 1, nil, AggregateSize), // different subnet
		MakeAggregate(6, 3, 1, nil, AggregateSize), // different slot
	} {
		if bytes.Equal(a.Payload, other.Payload) {
			t.Fatalf("aggregate collided with %+v (each aggregator's must be distinct)", other)
		}
	}
}
