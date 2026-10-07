package schedule

import (
	"path/filepath"
	"slices"
	"testing"
)

// The Python→Go run-section contract: a schedule.json build_schedule_doc actually produced
// unmarshals into Run with every field carrying its non-default value. This replaces the
// old flag-mirror convention — a renamed or dropped key now leaves a field zero and fails
// here. tests/test_runner.py regenerates this fixture and asserts it is current.
func TestLoadRunFixtureContract(t *testing.T) {
	a, err := Load(filepath.Join("testdata", "run_schedule.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Run{
		SlotMs: 10000, BlockSize: 65536, Blobs: 7, VerifyMs: 12, OffsetMs: 100, JitterMs: 1500,
		D: 7, Dlo: 5, Dhi: 11,
		StartupMs: 45000, DialStaggerMs: 2000, MeshJoinStaggerMs: 20000, DrainMs: 25000,
		RPCLogNode: -1, GossipsubBandwidthLog: true,
		EPBS: true, ConsensusBlockSize: 3072, PayloadOffsetMs: 400,
		PayloadJitterMs: 600, PTCDueMs: 8500,
		Attest: false, AttDueMs: 3500, AggDueMs: 7500, PrepMs: 25, AttVerifyMs: 11,
		AttPerItemMs: 0.02, AttBatchWindowMs: 9, AttBatchMax: 250,
		Sync:      false,
		Decoupled: true, K: 2, FCVoteOffsetMs: 1500, FCAggFraction: 40,
		FCSegregated: true, FCRoundAggFraction: 70,
		ColVerifyServiceMs: 5, ColVerifySuper: 12, ColVerifyRegular: 3,
		Transport: "partial", PartialPublishIntervalMs: 30,
		PartialMaxPeersPerAttestation: 4, PartialMaxIWantPerPosition: 7,
		PartialAttestationDataSize: 160, PartialSignatureSize: 112,
		PartialDisableMetadataGossip: true,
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
