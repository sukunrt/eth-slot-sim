package schedule

import (
	"path/filepath"
	"slices"
	"testing"
)

// The Python→Go run-section contract: a schedule.json build_schedule_doc actually produced
// unmarshals into Run with every field carrying its non-default value. A renamed or dropped
// key leaves a field zero and fails here. tests/test_runner.py asserts the fixture is current.
func TestLoadRunFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "run_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Run{
		SlotDurationSeconds: 10, BlockSize: 65536, VerifyDelayMs: 12, OffsetMs: 100, JitterMs: 1500,
		StartupSeconds: 45, DialStaggerSeconds: 2, MeshJoinStaggerSeconds: 20, DrainSeconds: 25,
		RPCLogNode: -1, GossipsubBandwidthLog: true,
		Gossipsub: GossipsubConfig{D: 7, DLow: 5, DHigh: 11},
		Attestation: AttestationConfig{
			Enabled: false, AttestationDueMs: 3500, AggregateDueMs: 7500, PrepMs: 25,
			VerifyDelayMs: 11, PerItemMs: 0.02, BatchWindowMs: 9, BatchMaxItems: 250,
			Transport: "classic",
			Partial: PartialConfig{PublishIntervalMs: 30, MaxPeersPerAttestation: 4,
				MaxIWantPerPosition: 7, AttestationDataSize: 160, SignatureSize: 112,
				DisableMetadataGossip: true},
		},
		DataColumns: DataColumnsConfig{Blobs: 7, VerifyServiceMs: 5,
			VerifyParallelismSuper: 12, VerifyParallelismRegular: 3},
		Sync: SyncConfig{Enabled: false},
		DecoupledConsensus: DecoupledConsensusConfig{Enabled: true, FCAttestationOffsetMs: 1500,
			FinalitySlotAggregationFraction: 40, RoundAggregationFraction: 70,
			FCAttestationStagger: true, FCAttestationStaggerTailMs: 1500,
			FCAttestationStaggerStepMs: 500, FCCommitteesPerSubnetPerSlot: 1},
		EPBS: EPBSConfig{Enabled: true, ConsensusBlockSize: 3072, PayloadOffsetMs: 400,
			PayloadJitterMs: 600, PTCDueMs: 8500},
		PQ: PQConfig{Enabled: true, SignatureSize: 2000, ProofSize: 250000,
			MergeMode: "proof_aggregators", InclusionDelaySlots: 2, MergeFanIn: 8,
			MergeDueMs: 9500, ProveMsPerSignature: 0.7, MergeMsPerProof: 80, XMSSVerifyMs: 0.02,
			AggregateVerifyMs: 5, MergedVerifyMs: 8},
	}
	if a.Run != want {
		t.Fatalf("run = %+v, want %+v", a.Run, want)
	}

	// The peers section replaces the old -peer-nums flag: one sorted, in-range, symmetric
	// neighbour list per node.
	if len(a.Peers) != a.Params.N {
		t.Fatalf("peers len %d, want %d", len(a.Peers), a.Params.N)
	}
	for i, ps := range a.Peers {
		if !slices.IsSorted(ps) {
			t.Fatalf("peers[%d] = %v not sorted", i, ps)
		}
		for _, p := range ps {
			if p < 0 || p >= a.Params.N || p == i {
				t.Fatalf("peers[%d] = %v out of range", i, ps)
			}
			if !slices.Contains(a.Peers[p], i) {
				t.Fatalf("peers[%d] has %d but peers[%d] lacks %d", i, p, p, i)
			}
		}
		if !slices.Equal(ps, a.PeersOf(i)) {
			t.Fatalf("PeersOf(%d) = %v, want %v", i, a.PeersOf(i), ps)
		}
	}
	// A node outside the table dials nothing rather than panicking (hand-built test
	// assignments leave Peers nil).
	if got := a.PeersOf(a.Params.N); got != nil {
		t.Fatalf("PeersOf(out of range) = %v, want nil", got)
	}
}
