package validator

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
)

// Every flood message lands near its real-world wire size (only a realistic per-message
// size is load-bearing, not the exact total) with a non-empty, non-zero filler (proto3
// would drop an empty or absent bytes field).
func TestMessageSizesAndFiller(t *testing.T) {
	cases := []struct {
		name   string
		msg    Message
		lo, hi int
		filler func([]byte) ([]byte, error)
	}{
		// SingleAttestation ~240 B
		{"attestation", MakeAttestation(1, 0, 1, 1, 0, 1, AttestationSize), 230, 250,
			func(b []byte) ([]byte, error) {
				var m pb.Attestation
				err := proto.Unmarshal(b, &m)
				return m.Payload, err
			}},
		// SignedAggregateAndProof ~505 B
		{"aggregate", MakeAggregate(1, 0, 0, make([]byte, 64), AggregateSize), 490, 520,
			func(b []byte) ([]byte, error) {
				var m pb.Aggregate
				err := proto.Unmarshal(b, &m)
				return m.Payload, err
			}},
		// SyncCommitteeMessage ~144 B
		{"sync message", MakeSyncMessage(1, 0, 1, 1, SyncMessageSize), 134, 154,
			func(b []byte) ([]byte, error) {
				var m pb.SyncMessage
				err := proto.Unmarshal(b, &m)
				return m.Payload, err
			}},
		{"sync contribution", MakeSyncContribution(1, 0, 1), 350, 370, // SignedContributionAndProof ~360 B
			func(b []byte) ([]byte, error) {
				var m pb.SyncContribution
				err := proto.Unmarshal(b, &m)
				return m.Payload, err
			}},
		{"ac vote", MakeACVote(1, 1, 1, 1, ACVoteSize), ACVoteSize - 10, ACVoteSize + 10,
			func(b []byte) ([]byte, error) { var m pb.ACVote; err := proto.Unmarshal(b, &m); return m.Payload, err }},
		{"finality attestation",
			MakeFinalityAttestation(1, 0, 1, 1, 0, 0, 1, FinalityAttestationSize),
			FinalityAttestationSize - 10, FinalityAttestationSize + 10,
			func(b []byte) ([]byte, error) {
				var m pb.FinalityAttestation
				err := proto.Unmarshal(b, &m)
				return m.Payload, err
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if n := len(c.msg.Payload); n < c.lo || n > c.hi {
				t.Fatalf("marshaled %s = %d bytes, want in [%d, %d]", c.name, n, c.lo, c.hi)
			}
			filler, err := c.filler(c.msg.Payload)
			if err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if len(filler) == 0 || bytes.Equal(filler, make([]byte, len(filler))) {
				t.Fatal("payload empty or all-zero; proto3 would drop it")
			}
		})
	}
}

// The vote branch each builder re-implements: votedOrigin >= 0 is stored verbatim,
// < 0 stores the shared PriorHead sentinel.
func TestVoteOriginSentinel(t *testing.T) {
	cases := []struct {
		name         string
		block, prior Message
		origin       func(t *testing.T, b []byte) uint32
	}{
		{"attestation", MakeAttestation(1, 0, 1, 2, 0, 4, AttestationSize),
			MakeAttestation(1, 0, 1, 2, 0, -1, AttestationSize),
			func(t *testing.T, b []byte) uint32 {
				var m pb.Attestation
				if err := proto.Unmarshal(b, &m); err != nil {
					t.Fatalf("unmarshal: %v", err)
				}
				return m.VotedOrigin
			}},
		{"sync message", MakeSyncMessage(1, 0, 2, 4, SyncMessageSize),
			MakeSyncMessage(1, 0, 2, -1, SyncMessageSize),
			func(t *testing.T, b []byte) uint32 {
				var m pb.SyncMessage
				if err := proto.Unmarshal(b, &m); err != nil {
					t.Fatalf("unmarshal: %v", err)
				}
				return m.VotedOrigin
			}},
		{"ac vote", MakeACVote(1, 1, 2, 4, ACVoteSize), MakeACVote(1, 1, 2, -1, ACVoteSize),
			func(t *testing.T, b []byte) uint32 {
				var m pb.ACVote
				if err := proto.Unmarshal(b, &m); err != nil {
					t.Fatalf("unmarshal: %v", err)
				}
				return m.VotedOrigin
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.origin(t, c.block.Payload); got != 4 {
				t.Fatalf("block vote: voted_origin = %d, want 4", got)
			}
			if got := c.origin(t, c.prior.Payload); got != PriorHead {
				t.Fatalf("prior vote: voted_origin = %d, want %d", got, PriorHead)
			}
		})
	}
	// The predicate the runner branches on.
	var att pb.Attestation
	msg := MakeAttestation(1, 0, 1, 2, 0, 4, AttestationSize)
	if err := proto.Unmarshal(msg.Payload, &att); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !VotedBlock(&att) {
		t.Fatal("VotedBlock = false for a block vote")
	}
	att.VotedOrigin = PriorHead
	if VotedBlock(&att) {
		t.Fatal("VotedBlock = true for the PriorHead sentinel")
	}
}
