package node

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/validator"
)

// aggregateKey is the cache key of the superset rule: the aggregate's slot (round) and
// committee. Every aggregate of a committee carries the same data in the sim, so the key needs
// no data root.
type aggregateKey struct {
	topic        string
	slot, subnet uint32
}

func isAggregateTopic(topic string) bool {
	return topic == validator.AggregateTopic || topic == validator.FinalityAggregateTopic
}

func decodeAggregateBits(topic string, data []byte) (aggregateKey, []byte, error) {
	var m interface {
		proto.Message
		GetSlot() uint32
		GetSubnet() uint32
		GetBits() []byte
	}
	switch topic {
	case validator.AggregateTopic:
		m = &pb.Aggregate{}
	case validator.FinalityAggregateTopic:
		m = &pb.FinalityAggregate{}
	default:
		return aggregateKey{}, nil, fmt.Errorf("no aggregate on topic %q", topic)
	}
	if err := proto.Unmarshal(data, m); err != nil {
		return aggregateKey{}, nil, err
	}
	return aggregateKey{topic, m.GetSlot(), m.GetSubnet()}, m.GetBits(), nil
}

// aggregateSeen is is_non_strict_superset: whether an aggregate seen for key holds every bit
// of bits.
func (n *Node) aggregateSeen(key aggregateKey, bits []byte) bool {
	n.amu.Lock()
	defer n.amu.Unlock()
	for _, seen := range n.seenAggs[key] {
		if contains(seen, bits) {
			return true
		}
	}
	return false
}

func (n *Node) markAggregate(key aggregateKey, bits []byte) {
	n.amu.Lock()
	defer n.amu.Unlock()
	if n.seenAggs == nil {
		n.seenAggs = map[aggregateKey][][]byte{}
	}
	n.seenAggs[key] = append(n.seenAggs[key], bits)
}

func contains(super, sub []byte) bool {
	for i, b := range sub {
		var s byte
		if i < len(super) {
			s = super[i]
		}
		if b&^s != 0 {
			return false
		}
	}
	return true
}
