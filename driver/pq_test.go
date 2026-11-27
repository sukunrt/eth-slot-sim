package driver_test

import (
	"bytes"
	"math/bits"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
)

// PQ over simnet, on TestFCCommitteesTiming's fixture (X = 2 over 2 subnets: 4 committees of 2
// attesters; position 0 aggregates at 4.5 s, position 1 at 9 s). Host 3 aggregates committees 0
// and 1, so its one prover runs them one after the other; nodes 1 and 6 merge. With fan-in 3
// a merge waits for a position-1 aggregate; with MergeDue at 6 s it takes the two it holds, and
// with MergeDue at 3 s it takes the first that arrives.
func TestPQProveAndMerge(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	const prove, mergeEach = 100 * time.Millisecond, 50 * time.Millisecond
	cases := []struct {
		name       string
		mergeDue   time.Duration
		committees []int
		at         [2]time.Duration // merged publish window, into the round
	}{
		// The third aggregate publishes at 9 s + prove; the merge adds 3 × mergeEach.
		{"fan-in", 11 * time.Second, nil, [2]time.Duration{
			9*time.Second + prove + 3*mergeEach, 9500 * time.Millisecond}},
		{"merge due", 6 * time.Second, []int{0, 1}, [2]time.Duration{
			6*time.Second + 2*mergeEach, 6*time.Second + 2*mergeEach}},
		// Nothing held at 3 s: the first aggregate (4.6 s) is merged on arrival.
		{"merge due, none held", 3 * time.Second, []int{0}, [2]time.Duration{
			4500*time.Millisecond + prove + mergeEach, 4900 * time.Millisecond}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				subnetOf := make([]int, 16)
				roundOf := make([]int, 16)
				for v := range subnetOf {
					subnetOf[v] = v / 8
					roundOf[v] = v % 2
				}
				const numSlots = 2
				a := segregatedFCAssignment(
					8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, numSlots)
				a.Params.FCCommitteesPerSubnetPerSlot = 2
				a.Params.ProofAggregators = 2
				aggVals := []int{3, 11, 0, 5} // hosts 3, 3, 0, 5
				for s := range a.Slots {
					a.Slots[s].FinalityAttestationBuckets = [][]int{{0, 1, 0, 1}, {1, 0, 0, 1}}
					for c, v := range aggVals {
						a.Slots[s].FinalityAggregators = append(a.Slots[s].FinalityAggregators,
							[]schedule.AttesterRef{{Node: v % 8, Val: v, Subnet: c % 2}})
					}
					a.Slots[s].ProofAggregators = []int{1, 6}
				}
				clock := &pubClock{Recorder: metrics.NewRecorder(),
					at: map[metrics.MsgID]time.Time{}}
				dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
					RoundAggregationFraction: 75, FCCommittees: 2}
				sizes := validator.PQSizes(2404, 20_000)
				s := buildScenarioCfg(t, a, 4*time.Second, nil, clock, 4, false, false, dc, nil,
					nil, func(c *driver.RunnerConfig) {
						c.Sizes = &sizes
						c.PQ = &driver.PQParams{MergeMode: driver.MergeProofAggregators,
							ProvePerSignature: prove / 2, MergePerProof: mergeEach, MergeFanIn: 3,
							MergeDue: tc.mergeDue, InclusionDelay: 2}
					})

				var mu sync.Mutex
				merged := map[[2]int][]uint32{} // (slot, aggregator) → committees
				mergedBits := map[[2]int][][]byte{}
				wire := map[node.Kind]int{}
				orig := s.nodes[4].OnReceive
				s.nodes[4].OnReceive = func(r node.Received) {
					mu.Lock()
					if m, ok := r.Obj.(*pb.MergedAggregate); ok {
						merged[[2]int{int(m.Slot), int(m.Origin)}] = m.Committees
						mergedBits[[2]int{int(m.Slot), int(m.Origin)}] = m.Bits
					}
					if b, err := proto.Marshal(r.Obj.(proto.Message)); err == nil {
						wire[r.Kind] = len(b)
					}
					mu.Unlock()
					orig(r)
				}

				runStart := s.run(t, numSlots)

				// Prove: 2 attesters × 50 ms = prove, host 3's second job after its first.
				aggAt := []time.Duration{4500*time.Millisecond + prove,
					4500*time.Millisecond + 2*prove, 9*time.Second + prove, 9*time.Second + prove}
				for slot := range numSlots {
					start := runStart.Add(time.Duration(slot) * s.slotDur)
					for c, v := range aggVals {
						id := metrics.FinalityAggregateID(slot, c, v%8)
						if got := clock.at[id].Sub(start); got != aggAt[c] {
							t.Errorf("slot %d committee %d aggregate at +%v, want +%v",
								slot, c, got, aggAt[c])
						}
					}
					for _, agg := range []int{1, 6} {
						got := clock.at[metrics.MergedAggregateID(slot, agg)].Sub(start)
						if got < tc.at[0] || got > tc.at[1] {
							t.Errorf("slot %d node %d merged at +%v, want in [+%v, +%v]",
								slot, agg, got, tc.at[0], tc.at[1])
						}
					}
				}

				merges := clock.Merges()
				if len(merges) != 2*numSlots {
					t.Fatalf("%d merge events, want %d", len(merges), 2*numSlots)
				}
				for _, m := range merges {
					wantN := 3
					if tc.committees != nil {
						wantN = len(tc.committees)
					}
					published := clock.at[metrics.MergedAggregateID(m.Round, m.Node)]
					roundStart := runStart.Add(time.Duration(m.Round) * s.slotDur)
					if m.Committees != wantN || m.Total != 4 || !m.End.Equal(published) ||
						!m.RoundStart.Equal(roundStart) ||
						m.End.Sub(m.Start) != time.Duration(wantN)*mergeEach || !m.Due.IsZero() {
						t.Errorf("merge %+v: want %d of 4 committees, ending at the publish %v",
							m, wantN, published)
					}
					// The merged aggregate carries each input's committee and bits, both on
					// the wire and in the merge trace.
					mu.Lock()
					wireCommittees := merged[[2]int{m.Round, m.Node}]
					wireBits := mergedBits[[2]int{m.Round, m.Node}]
					mu.Unlock()
					if len(m.Inputs) != m.Committees || len(wireBits) != len(m.Inputs) ||
						len(wireCommittees) != len(m.Inputs) {
						t.Fatalf("merge %+v: %d inputs, %d wire committees, %d wire bits",
							m, len(m.Inputs), len(wireCommittees), len(wireBits))
					}
					for i, in := range m.Inputs {
						want := clock.Bits(metrics.FinalityAggregateID(m.Round, in.Committee,
							in.Aggregator))
						if int(wireCommittees[i]) != in.Committee ||
							!bytes.Equal(wireBits[i], want) || ones(want) == 0 {
							t.Errorf("merge %+v input %+v: wire committee %d bits %08b, want "+
								"%08b", m, in, wireCommittees[i], wireBits[i], want)
						}
					}
				}

				receivers := map[metrics.MsgID]map[int]bool{}
				for _, ar := range clock.Arrivals() {
					if ar.ID.Kind == node.KindMergedAggregate {
						if receivers[ar.ID] == nil {
							receivers[ar.ID] = map[int]bool{}
						}
						receivers[ar.ID][ar.Node] = true
					}
				}
				if len(receivers) != 2*numSlots {
					t.Fatalf("%d merged aggregates arrived, want %d", len(receivers), 2*numSlots)
				}
				for id, got := range receivers {
					if len(got) != 7 {
						t.Errorf("merged aggregate %+v reached %d nodes, want 7", id, len(got))
					}
				}

				mu.Lock()
				defer mu.Unlock()
				for key, got := range merged {
					if want := tc.committees; want != nil {
						if !slices.Equal(got, toUint32(want)) {
							t.Errorf("%v merged committees %v, want %v", key, got, want)
						}
					} else if len(got) != 3 {
						t.Errorf("%v merged committees %v, want 3", key, got)
					}
				}
				n := 3
				if tc.committees != nil {
					n = len(tc.committees)
				}
				pops := slices.Repeat([]int{2}, n)
				if got, want := wire[node.KindMergedAggregate],
					validator.MergedAggregateSize(20_000, pops); got < want-1 || got > want {
					t.Errorf("merged aggregate wire size %d, want %d", got, want)
				}
				fatt := wire[node.KindFinalityAttestation]
				if want := sizes.FinalityAttestation; fatt < want-1 || fatt > want {
					t.Errorf("FC attestation wire size %d, want %d", fatt, want)
				}
			})
		})
	}
}

func toUint32(xs []int) []uint32 {
	out := make([]uint32, len(xs))
	for i, x := range xs {
		out[i] = uint32(x)
	}
	return out
}

// The proposer merge (consensus-specs pq) on the same fixture: node 3 proposes slot 2 and merges
// round 0 into its block (inclusion delay 2). In time, it merges all 4 committees at the fan-in
// and the block keeps its instant (24.2 s into round 0). With 10 s proves, node 3 proves its own
// committees 0 and 1 until 24.5 s: at the cutoff (24.2 s − 4 × 50 ms) it holds committees 0, 2
// and 3, the merge waits for the prover, and the block waits for the merge (24.65 s).
func TestPQProposerMerge(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	const mergeEach = 50 * time.Millisecond
	cases := []struct {
		name    string
		prove   time.Duration // per attester; 2 attesters per committee
		later   []int         // aggregator validators of rounds 1+, by committee
		pops    []int
		blockAt time.Duration // into round 0
		start   time.Duration // the merge on node 3's prover; 0 ⇒ not checked
	}{
		{"in time", 50 * time.Millisecond, []int{3, 11, 0, 5}, []int{2, 2, 2, 2},
			24200 * time.Millisecond, 0},
		{"late prover", 5 * time.Second, []int{0, 5, 0, 5}, []int{2, 2, 2},
			24500*time.Millisecond + 3*mergeEach, 24500 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				subnetOf := make([]int, 16)
				roundOf := make([]int, 16)
				for v := range subnetOf {
					subnetOf[v] = v / 8
					roundOf[v] = v % 2
				}
				const numSlots = 3
				a := segregatedFCAssignment(
					8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 6, numSlots)
				a.Params.FCCommitteesPerSubnetPerSlot = 2
				a.Slots[2].Proposer = 3
				for s := range a.Slots {
					a.Slots[s].FinalityAttestationBuckets = [][]int{{0, 1, 0, 1}, {1, 0, 0, 1}}
					aggVals := tc.later
					if s == 0 {
						aggVals = []int{3, 11, 0, 5} // hosts 3, 3, 0, 5
					}
					for c, v := range aggVals {
						a.Slots[s].FinalityAggregators = append(a.Slots[s].FinalityAggregators,
							[]schedule.AttesterRef{{Node: v % 8, Val: v, Subnet: c % 2}})
					}
				}
				clock := &pubClock{Recorder: metrics.NewRecorder(),
					at: map[metrics.MsgID]time.Time{}}
				dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
					RoundAggregationFraction: 75, FCCommittees: 2}
				sizes := validator.PQSizes(2404, 20_000)
				s := buildScenarioCfg(t, a, 4*time.Second, nil, clock, 4, false, false, dc, nil,
					nil, func(c *driver.RunnerConfig) {
						c.Sizes = &sizes
						c.PQ = &driver.PQParams{MergeMode: driver.MergeProposer,
							ProvePerSignature: tc.prove, MergePerProof: mergeEach, MergeFanIn: 4,
							InclusionDelay: 2}
					})

				var mu sync.Mutex
				blockLen := map[int]int{}
				orig := s.nodes[4].OnReceive
				s.nodes[4].OnReceive = func(r node.Received) {
					if b, ok := r.Obj.(*pb.Block); ok {
						if raw, err := proto.Marshal(b); err == nil {
							mu.Lock()
							blockLen[int(b.Slot)] = len(raw)
							mu.Unlock()
						}
					}
					orig(r)
				}

				runStart := s.run(t, numSlots)

				if got := clock.at[metrics.BlockID(2, 3)].Sub(runStart); got != tc.blockAt {
					t.Errorf("slot 2 block at +%v, want +%v", got, tc.blockAt)
				}
				merges := clock.Merges()
				if len(merges) != 1 {
					t.Fatalf("merge events %+v, want only node 3's of round 0", merges)
				}
				m := merges[0]
				n := len(tc.pops)
				due := runStart.Add(24200 * time.Millisecond)
				if m.Node != 3 || m.Round != 0 || m.Committees != n || m.Total != 4 ||
					!m.RoundStart.Equal(runStart) ||
					!m.Due.Equal(due) || m.End.Sub(m.Start) != time.Duration(n)*mergeEach ||
					(tc.start > 0 && !m.Start.Equal(runStart.Add(tc.start))) ||
					m.End.After(runStart.Add(tc.blockAt)) {
					t.Errorf("merge %+v: want node 3, round 0, %d of 4, due %v", m, n, due)
				}
				for _, ar := range clock.Arrivals() {
					if ar.ID.Kind == node.KindMergedAggregate {
						t.Fatalf("merged aggregate gossiped under the proposer merge: %+v", ar)
					}
				}
				mu.Lock()
				defer mu.Unlock()
				extra := validator.BlockAttestationsSize(20_000, tc.pops)
				for slot, want := range map[int]int{
					1: len(validator.MakeBlock(1, 6, 1024).Payload),
					2: len(validator.MakeBlock(2, 3, 1024+extra).Payload),
				} {
					if blockLen[slot] != want {
						t.Errorf("slot %d block = %d bytes, want %d", slot, blockLen[slot], want)
					}
				}
			})
		})
	}
}

func ones(b []byte) int {
	n := 0
	for _, x := range b {
		n += bits.OnesCount8(x)
	}
	return n
}
