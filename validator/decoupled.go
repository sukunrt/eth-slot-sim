package validator

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

// AvailabilityVoteTopic is the single global gossipsub topic for availability-chain votes: every
// node subscribes it and downloads all AC votes (no subnets, no committees, no aggregation), like
// the block and aggregate global topics.
const AvailabilityVoteTopic = "/eth2/00000000/availability_vote/ssz_snappy"

// FinalityAttestationTopicPrefix is the per-subnet finality-attestation topic stem; the subnet id
// and the ssz_snappy suffix complete it. It does NOT share a prefix with FinalityAggregateTopic
// (finality_attestation_ vs finality_aggregate_), so topic dispatch needs no ordering care.
const FinalityAttestationTopicPrefix = "/eth2/00000000/finality_attestation_"

// FinalityAggregateTopic is the single global topic for finality-chain aggregates: every node
// subscribes it and downloads all aggregates, like sync contributions.
const FinalityAggregateTopic = "/eth2/00000000/finality_aggregate_and_proof/ssz_snappy"

// ACVoteSize is the target marshaled size of one AC vote (block_hash 32 + BLS sig 96 + selection
// proof 96 + ids ≈ 240 B). Only that the flood carries a realistic per-message size is
// load-bearing, so the filler lands close, not exact.
const ACVoteSize = 240

// FinalityAttestationSize is the target marshaled size of one finality attestation (att data 128 +
// sig 96 + validator id 2 = 226 B).
const FinalityAttestationSize = 226

// FinalityAggregateBase is the fixed envelope of a finality aggregate (the SignedAggregateAndProof
// analogue minus the aggregation bitfield); FinalityAggregateSize adds the scaled bitfield.
const FinalityAggregateBase = 328

// MergedAggregateTopic is the single global topic for merged aggregates (PQ): every node
// subscribes it and downloads all of them.
const MergedAggregateTopic = "/eth2/00000000/merged_aggregate/ssz_snappy"

// FinalityAttestationTopic is the gossipsub topic for finality subnet i's attestations.
func FinalityAttestationTopic(i int) string {
	return fmt.Sprintf("%s%d/ssz_snappy", FinalityAttestationTopicPrefix, i)
}

// FinalityAggregateSize is the target marshaled size of one finality aggregate: the fixed
// envelope, a proof-byte STARK proof (0 under BLS) and a ceil(vps/8) aggregation bitfield over the
// subnet's attesting population vps. At vps=25 000 (mainnet BLS) it is 3 453 B.
func FinalityAggregateSize(vps, proof int) int {
	return FinalityAggregateBase + proof + (vps+7)/8
}

// MakeACVote builds one ACVote as a publish-ready Message on the global availability-vote topic.
// origin is the publishing node (gossip origin for the loopback skip). votedOrigin is the voted
// block's origin (proposer node) when >= 0, or the prior-head sentinel when < 0 (the AC vote is
// data-availability gated, like an attestation). payload is non-zero filler sized to ≈ size B.
func MakeACVote(slot, val, origin, votedOrigin, size int) Message {
	voted := wireOrigin(votedOrigin)
	v := &pb.ACVote{
		Slot:        uint32(slot),
		Val:         uint32(val),
		Origin:      uint32(origin),
		VotedOrigin: voted,
	}
	v.Payload = sizedFiller(v, size)
	buf, err := proto.Marshal(v)
	if err != nil {
		panic("MakeACVote: marshal: " + err.Error())
	}
	return Message{Topic: AvailabilityVoteTopic, Payload: buf, Slot: slot}
}

// MakeFinalityAttestation builds one FinalityAttestation as a publish-ready Message on its subnet.
// origin is the publishing node (gossip origin for the loopback skip). committee and position place
// it in its committee's aggregate. votedOrigin is the voted block's origin when >= 0, or the
// sentinel when < 0. payload is non-zero filler sized to ≈ size B. slot (the AC slot) rides
// Message.Slot for metrics correlation.
func MakeFinalityAttestation(slot, subnet, val, origin, committee, position, votedOrigin,
	size int) Message {
	fatt := &pb.FinalityAttestation{
		Slot:        uint32(slot),
		Subnet:      uint32(subnet),
		Val:         uint32(val),
		Origin:      uint32(origin),
		Committee:   uint32(committee),
		Position:    uint32(position),
		VotedOrigin: wireOrigin(votedOrigin),
	}
	fatt.Payload = sizedFiller(fatt, size)
	buf, err := proto.Marshal(fatt)
	if err != nil {
		panic("MakeFinalityAttestation: marshal: " + err.Error())
	}
	return Message{Topic: FinalityAttestationTopic(subnet), Payload: buf, Slot: slot}
}

// MakeFinalityAggregate builds one aggregator's aggregate as a publish-ready Message on the global
// finality-aggregate topic. origin is the aggregator node — it stands in for the aggregator's
// signature, making each aggregator's aggregate distinct (so gossipsub does not dedup them) and
// serving as the gossip origin for the loopback skip. The payload is sized to scale with the
// committee's attesting population vps and to carry a proof-byte proof (FinalityAggregateSize);
// bits, the ceil(vps/8) aggregation bits, take their share of it from the filler. slot (the AC
// slot) rides Message.Slot.
func MakeFinalityAggregate(slot, subnet, origin, vps, proof int, bits []byte) Message {
	fa := &pb.FinalityAggregate{
		Slot:   uint32(slot),
		Subnet: uint32(subnet),
		Origin: uint32(origin),
		Bits:   bits,
	}
	fa.Payload = sizedFiller(fa, FinalityAggregateSize(vps, proof))
	buf, err := proto.Marshal(fa)
	if err != nil {
		panic("MakeFinalityAggregate: marshal: " + err.Error())
	}
	return Message{Topic: FinalityAggregateTopic, Payload: buf, Slot: slot}
}

// MergedAggregateSize is the target marshaled size of one merged aggregate: the proof-byte STARK
// proof plus one claim per merged aggregate, its committee's ceil(n/8) bitfield and its
// attestation data. populations holds n for each merged committee.
func MergedAggregateSize(proof int, populations []int) int {
	size := proof
	for _, n := range populations {
		size += pqAttestationDataSize + (n+7)/8
	}
	return size
}

// MakeMergedAggregate builds one proof aggregator's merged aggregate of committees as a
// publish-ready Message on the global merged-aggregate topic, its payload sized to size bytes.
// origin is the proof aggregator node: the identity and the gossip origin. bits[i] is the
// aggregation bits of committees[i].
func MakeMergedAggregate(slot, origin int, committees []int, bits [][]byte, size int) Message {
	ma := &pb.MergedAggregate{Slot: uint32(slot), Origin: uint32(origin), Bits: bits}
	for _, c := range committees {
		ma.Committees = append(ma.Committees, uint32(c))
	}
	ma.Payload = sizedFiller(ma, size)
	buf, err := proto.Marshal(ma)
	if err != nil {
		panic("MakeMergedAggregate: marshal: " + err.Error())
	}
	return Message{Topic: MergedAggregateTopic, Payload: buf, Slot: slot}
}
