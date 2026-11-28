package validator

import (
	"bytes"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

// AttestationTopicPrefix is the per-subnet attestation topic stem; the subnet id and
// the ssz_snappy suffix complete it (ssz_snappy is in the name only — raw bytes).
const AttestationTopicPrefix = "/eth2/00000000/beacon_attestation_"

// AttestationSize is the target marshaled size of one attestation (SingleAttestation,
// 240 B). The exact wire total isn't load-bearing — only that the flood carries a
// realistic per-message size — so the filler lands close, not exact.
const AttestationSize = 240

// PriorHead is the voted_origin sentinel meaning "voted for the prior head", recorded
// when a node hadn't processed the block by the attestation deadline.
const PriorHead uint32 = math.MaxUint32

// AttestationTopic is the gossipsub topic for committee subnet's attestations.
func AttestationTopic(subnet int) string {
	return fmt.Sprintf("%s%d/ssz_snappy", AttestationTopicPrefix, subnet)
}

// VotedBlock reports whether an attestation voted for the slot's block (vs. the prior
// head sentinel).
func VotedBlock(att *pb.Attestation) bool { return att.VotedOrigin != PriorHead }

// MakeAttestation builds one SingleAttestation as a publish-ready Message. position is the
// validator's committee seat. votedOrigin is the voted block's origin (proposer node) when >= 0,
// or the prior-head sentinel when < 0. payload is non-zero filler sized so the marshaled message
// ≈ size B (Sizes.Attestation).
func MakeAttestation(slot, subnet, val, origin, position, votedOrigin, size int) Message {
	att := &pb.Attestation{
		Slot:        uint32(slot),
		Subnet:      uint32(subnet),
		Val:         uint32(val),
		Origin:      uint32(origin),
		Position:    uint32(position),
		VotedOrigin: wireOrigin(votedOrigin),
	}
	att.Payload = sizedFiller(att, size)
	buf, err := proto.Marshal(att)
	if err != nil {
		panic("MakeAttestation: marshal: " + err.Error())
	}
	return Message{Topic: AttestationTopic(subnet), Payload: buf, Slot: slot}
}

// wireOrigin maps a voted origin to the wire: the origin when >= 0, else PriorHead.
func wireOrigin(votedOrigin int) uint32 {
	if votedOrigin < 0 {
		return PriorHead
	}
	return uint32(votedOrigin)
}

// TraceOrigin maps a wire voted origin back: PriorHead to -1.
func TraceOrigin(voted uint32) int {
	if voted == PriorHead {
		return -1
	}
	return int(voted)
}

// sizedFiller returns all-ones filler so proto.Marshal(msg) lands near target bytes. msg
// must have its (last) bytes payload field unset; sizedFiller measures the other fields and
// accounts for the payload field's wire framing (tag + length varint), so it lands exact, or 1 B
// short where the varint grows. The filler is deterministic (all-ones), so a message built from
// the same scalars marshals reproducibly across runs and backends.
func sizedFiller(msg proto.Message, target int) []byte {
	room := target - proto.Size(msg) - 1 // minus the payload field's tag byte
	n := room - 1
	for n > 1 && n+protowire.SizeVarint(uint64(n)) > room {
		n--
	}
	return bytes.Repeat([]byte{1}, max(n, 1))
}
