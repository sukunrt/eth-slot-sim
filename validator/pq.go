package validator

// Sizes are the signed-message wire sizes, the part of the send path that PQ changes. Proof is
// the STARK proof in each finality aggregate; 0 under BLS, whose signature is in the base.
type Sizes struct {
	ACVote, FinalityAttestation, PTCVote, Proof int
}

// BLSSizes is the send path without PQ.
var BLSSizes = Sizes{ACVote: ACVoteSize, FinalityAttestation: FinalityAttestationSize,
	PTCVote: PTCVoteSize}

// The consensus-specs pq containers without their XMSS signature: HeadVoteMessage (index 8 +
// HeadVoteData 41), SingleAttestation (2 indices 16 + AttestationData + round 8) and
// PayloadAttestationMessage (index 8 + PayloadAttestationData 42). AttestationData is two
// HeightCheckpoints (40 each) and a bool.
const (
	pqAttestationDataSize    = 81
	pqHeadVoteBase           = 49
	pqSingleAttestationBase  = 24 + pqAttestationDataSize
	pqPayloadAttestationBase = 50
)

// pqCommitteeBitsSize is an on-chain attestation's committee_bits: a Bitvector of
// MAX_COMMITTEES_PER_SLOT_PQ (16) bits.
const pqCommitteeBitsSize = 2

// BlockAttestationsSize is what a proposer merge adds to its block (consensus-specs pq): the
// proof-byte merged proof and one on-chain attestation, its data, committee bits and the
// aggregation bits of the merged committees, concatenated into one Bitlist (aggregationBitsSize).
// populations holds each committee's n.
func BlockAttestationsSize(proof int, populations []int) int {
	return proof + pqAttestationDataSize + pqCommitteeBitsSize + aggregationBitsSize(populations)
}

// The Electra on-chain Attestation: the aggregation_bits offset, AttestationData and the BLS
// signature. Its committee_bits is a Bitvector of the committees in a slot.
const (
	attestationOffsetSize = 4
	attestationDataSize   = 128
	blsSignatureSize      = 96
)

// OnChainAttestationSize is the bytes of one Electra on-chain Attestation (EIP-7549) over the
// given committees: offset, data, signature, a committees-bit committee_bits and the aggregation
// bits of the included committees, concatenated into one Bitlist. populations holds each included
// committee's n. Real blocks hold one Attestation per distinct AttestationData; the sim holds one.
func OnChainAttestationSize(committees int, populations []int) int {
	return attestationOffsetSize + attestationDataSize + blsSignatureSize + (committees+7)/8 +
		aggregationBitsSize(populations)
}

func aggregationBitsSize(populations []int) int {
	total := 0
	for _, n := range populations {
		total += n
	}
	return (total + 1 + 7) / 8
}

// PQSizes is the send path with signature-byte XMSS signatures and proof-byte STARK proofs.
func PQSizes(signature, proof int) Sizes {
	return Sizes{ACVote: pqHeadVoteBase + signature,
		FinalityAttestation: pqSingleAttestationBase + signature,
		PTCVote:             pqPayloadAttestationBase + signature, Proof: proof}
}
