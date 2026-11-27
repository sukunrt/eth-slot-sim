package validator

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

func TestFinalityAggregateSizeScales(t *testing.T) {
	// base + ceil(vps/8) bitfield, exact arithmetic on the size function.
	cases := []struct{ vps, want int }{
		{0, FinalityAggregateBase}, {1, FinalityAggregateBase + 1}, {8, FinalityAggregateBase + 1},
		{9, FinalityAggregateBase + 2}, {25000, FinalityAggregateBase + 3125},
	}
	for _, c := range cases {
		if got := FinalityAggregateSize(c.vps, 0); got != c.want {
			t.Fatalf("FinalityAggregateSize(%d, 0) = %d, want %d", c.vps, got, c.want)
		}
	}
}

func TestMakeFinalityAggregateFieldsAndSize(t *testing.T) {
	const vps = 25000
	msg := MakeFinalityAggregate(2, 3, 5, vps, 0) // finalitySlot, subnet, origin, vps
	if msg.Topic != FinalityAggregateTopic {
		t.Fatalf("topic = %q, want %q", msg.Topic, FinalityAggregateTopic)
	}
	if msg.Slot != 2 {
		t.Fatalf("msg.Slot = %d, want 2", msg.Slot)
	}
	var a pb.FinalityAggregate
	if err := proto.Unmarshal(msg.Payload, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.FinalitySlot != 2 || a.Subnet != 3 || a.Origin != 5 {
		t.Fatalf("decoded %+v, want fslot2 subnet3 origin5", &a)
	}
	want := FinalityAggregateSize(vps, 0)
	if n := len(msg.Payload); n < want-12 || n > want+12 {
		t.Fatalf("marshaled aggregate = %d bytes, want ~%d (328 + ceil(vps/8))", n, want)
	}
	// Size grows with the subnet's attesting population (the scaled bitfield).
	small := len(MakeFinalityAggregate(2, 3, 5, 16, 0).Payload)
	big := len(MakeFinalityAggregate(2, 3, 5, 100000, 0).Payload)
	if big <= small {
		t.Fatalf("aggregate size did not scale with vps: small=%d big=%d", small, big)
	}
}
