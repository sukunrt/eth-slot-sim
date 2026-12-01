package driver_test

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"
)

// netsim is the in-process Backend RunNode runs over.
var _ driver.Backend = (*netsim.Netsim)(nil)

// testRun is the run section the ported fleet tests share. The cadence constraint is
// startup − mesh_join_stagger > a few gossipsub heartbeats (700 ms each), else a
// worst-case-staggered joiner has no settle before slot 0. rpc_log_node must be set
// explicitly: 0 names node 0.
func testRun() config.Config {
	return config.Config{
		SlotDurationSeconds: 12, BlockSize: 1024,
		StartupSeconds: 3, DialStaggerSeconds: 1, MeshJoinStaggerSeconds: 1, DrainSeconds: 12,
		RPCLogNode: -1,
		Gossipsub:  config.Gossipsub{D: 8, DLow: 6, DHigh: 12},
	}
}

// fleetNetsim builds the in-process network for an assignment and copies its graph into
// a.Peers — the peers section simctl writes for a real run, which is what RunNode dials.
func fleetNetsim(t *testing.T, a *schedule.Assignment, cfg netsim.Config) *netsim.Netsim {
	t.Helper()
	nw, err := netsim.NewWithSchedule(a, cfg)
	if err != nil {
		t.Fatalf("netsim: %v", err)
	}
	t.Cleanup(nw.Close)
	attachPeers(a, nw)
	return nw
}

func attachPeers(a *schedule.Assignment, nw *netsim.Netsim) {
	a.Peers = make([][]int, a.Params.N)
	for i := range a.Params.N {
		a.Peers[i] = nw.Peers(i)
	}
}

// runFleet runs one driver.RunNode goroutine per node and waits for them all, returning
// the runStart they shared (programStart + startup) — the origin every publish-instant
// assertion is relative to.
func runFleet(t *testing.T, be driver.Backend,
	a *schedule.Assignment, tracer metrics.Tracer) time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	programStart := time.Now()
	var wg sync.WaitGroup
	for i := range a.Params.N {
		wg.Go(func() {
			if err := driver.RunNode(ctx, be, tracer, a, i, programStart); err != nil {
				t.Errorf("RunNode %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	return programStart.Add(time.Duration(a.Run.StartupSeconds) * time.Second)
}

// scenario builds N nodes + NodeRunners over a committee assignment by hand (not via the
// Driver), so a test can override individual nodes — in particular suppress block delivery
// to chosen nodes (the test-only OnReceive filter the coupling tests need). peersP is the
// base-graph degree; set it below a subnet's subscriber count to force the per-slot dial +
// relay path (with P=n-1 a publisher reaches everyone directly and the dial is bypassed).
type scenario struct {
	a       *schedule.Assignment
	nw      *netsim.Netsim
	nodes   []*node.Node
	runners []*driver.NodeRunner
	slotDur time.Duration
}

func buildScenario(t *testing.T, a *schedule.Assignment, due time.Duration, suppressBlock map[int]bool, tracer metrics.Tracer, peersP int) *scenario {
	return buildScenarioWith(t, a, due, suppressBlock, tracer, peersP, true, a.SyncSubscribers != nil, nil, nil)
}

// buildEPBSScenario is buildScenario with the ePBS two-phase block send on: the proposer
// publishes the consensus block then the payload (+ columns), and votes gate on the
// consensus block alone.
func buildEPBSScenario(t *testing.T, a *schedule.Assignment, due time.Duration, suppressBlock map[int]bool, tracer metrics.Tracer, peersP int, ep *driver.EPBSParams) *scenario {
	return buildScenarioWith(t, a, due, suppressBlock, tracer, peersP, true, false, nil, ep)
}

// buildDecoupledScenario is buildScenario's decoupled twin: attestation/sync emit off, the
// decoupled phase on (via dc). The AC vote rides the same block/column trigger, so the column-gate
// and block-suppression filters (suppressBlock, dropColumnTo) work unchanged.
func buildDecoupledScenario(t *testing.T, a *schedule.Assignment, due time.Duration, suppressBlock map[int]bool, tracer metrics.Tracer, peersP int, dc *driver.DecoupledParams) *scenario {
	return buildScenarioWith(t, a, due, suppressBlock, tracer, peersP, false, false, dc, nil)
}

func buildScenarioWith(t *testing.T, a *schedule.Assignment, due time.Duration, suppressBlock map[int]bool, tracer metrics.Tracer, peersP int, attest, sync bool, dc *driver.DecoupledParams, ep *driver.EPBSParams) *scenario {
	return buildScenarioBlobs(t, a, due, suppressBlock, tracer, peersP, attest, sync, dc, ep, nil)
}

// buildScenarioBlobs is buildScenarioWith with the run's blob count (nil ⇒ the default).
func buildScenarioBlobs(t *testing.T, a *schedule.Assignment, due time.Duration, suppressBlock map[int]bool, tracer metrics.Tracer, peersP int, attest, sync bool, dc *driver.DecoupledParams, ep *driver.EPBSParams, blobs *int) *scenario {
	return buildScenarioCfg(t, a, due, suppressBlock, tracer, peersP, attest, sync, dc, ep, blobs,
		nil)
}

// buildScenarioCfg is buildScenarioBlobs with a last edit of each runner's config (nil ⇒ none).
func buildScenarioCfg(t *testing.T, a *schedule.Assignment, due time.Duration,
	suppressBlock map[int]bool, tracer metrics.Tracer, peersP int, attest, sync bool,
	dc *driver.DecoupledParams, ep *driver.EPBSParams, blobs *int,
	edit func(*driver.RunnerConfig)) *scenario {
	t.Helper()
	n := a.Params.N
	const slotDur = 12 * time.Second
	nw, err := netsim.NewWithSchedule(a, netsim.Config{
		N: n, P: peersP, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("netsim: %v", err)
	}
	t.Cleanup(nw.Close)

	s := &scenario{a: a, nw: nw, slotDur: slotDur}
	for i := range n {
		nd := &node.Node{
			Num: i, Host: nw.Host(i), Network: nw,
			VerifyDelay:            func() time.Duration { return 0 },
			AttestationVerifyDelay: func() time.Duration { return 0 },
			AttestationBatchWindow: 10 * time.Millisecond,
			D:                      8, DLow: 6, DHigh: 12,
		}
		if a.NumColumns > 0 { // size the column verifier from the node's full-custody role
			nd.DataColumnsVerifyParallelism = 4
			if a.Node(i).FullCustody {
				nd.DataColumnsVerifyParallelism = 16
			}
		}
		// A small publish offset keeps the proposer off the exact instant the settle
		// unparks every goroutine (which drops the first flood).
		cfg := driver.RunnerConfig{
			Attest: attest, Sync: sync,
			NumNodes: n, BlockSize: 1024, Blobs: blobs, Offset: 200 * time.Millisecond,
			SlotDuration: slotDur, AttestationDue: due, Seed: 1,
			Decoupled: dc, EPBS: ep,
		}
		if edit != nil {
			edit(&cfg)
		}
		r := driver.NewRunner(nd, a.Node(i), nw.Peers(i), tracer, cfg)
		r.Attach()
		if suppressBlock[i] {
			orig := nd.OnReceive
			nd.OnReceive = func(rec node.Received) {
				if rec.Kind == node.KindBlock {
					return // hold the block from this node past the deadline
				}
				orig(rec)
			}
		}
		s.nodes = append(s.nodes, nd)
		s.runners = append(s.runners, r)
	}
	return s
}

// run brings the fleet up and runs numSlots, returning the runStart it used (captured
// AFTER bring-up so slot 0 starts in the future).
func (s *scenario) run(t *testing.T, numSlots int) time.Time {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, nd := range s.nodes {
		if err := nd.Start(ctx); err != nil {
			t.Fatalf("start %d: %v", nd.Num, err)
		}
	}
	time.Sleep(time.Second)
	for _, nd := range s.nodes {
		nd.ConnectToPeers(s.nw.Peers(nd.Num))
	}
	for _, nd := range s.nodes {
		if err := nd.JoinTopics(ctx); err != nil {
			t.Fatalf("join %d: %v", nd.Num, err)
		}
	}
	for _, r := range s.runners {
		r.Prepare()
	}
	time.Sleep(2 * time.Second) // settle block + subnet meshes

	runStart := time.Now()
	var wg sync.WaitGroup
	for _, r := range s.runners {
		wg.Go(func() { r.Run(ctx, runStart, numSlots) })
	}
	wg.Wait()
	time.Sleep(s.slotDur) // drain
	for _, nd := range s.nodes {
		nd.Close()
	}
	return runStart
}

// genAssignment builds a sized assignment the way schedule.Generate does: each node
// subscribes `spn` random subnets, any subnet under `floor` is topped up, and each slot
// independently draws C committees of s_c. A test fixture builder — it need not match
// Generate's draw, since the test asserts against this assignment's own subscriber sets.
func genAssignment(n, v, c, sc, spn, floor int, seed uint64) *schedule.Assignment {
	subsSets := make([]map[int]bool, c)
	for i := range subsSets {
		subsSets[i] = map[int]bool{}
	}
	srng := rand.New(rand.NewPCG(seed, 1))
	per := min(spn, c)
	for node := range n {
		for _, s := range srng.Perm(c)[:per] {
			subsSets[s][node] = true
		}
	}
	f := min(floor, n)
	frng := rand.New(rand.NewPCG(seed, 11))
	for s := range c {
		for _, node := range frng.Perm(n) {
			if len(subsSets[s]) >= f {
				break
			}
			subsSets[s][node] = true
		}
	}
	subnetSubscribers := make([][]int, c)
	for s := range c {
		subnetSubscribers[s] = sortedKeys(subsSets[s])
	}
	sp := schedule.SlotPlan{Slot: 0}
	vals := rand.New(rand.NewPCG(seed, 2)).Perm(v)[:c*sc]
	for ci := range c {
		com := make([]schedule.AttesterRef, sc)
		for pos := range sc {
			val := vals[ci*sc+pos]
			com[pos] = schedule.AttesterRef{Node: val % n, Val: val, Subnet: ci, Position: pos}
		}
		sp.Committees = append(sp.Committees, com)
		sp.SubnetOf = append(sp.SubnetOf, ci)
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: v, C: c, Sc: sc, SubnetCount: 64,
			SubnetsPerNode: spn, SubscribeFloor: floor, Seed: seed, NumSlots: 1,
		},
		SubnetSubscribers: subnetSubscribers,
		Slots:             []schedule.SlotPlan{sp},
	}
}

func sortedKeys(m map[int]bool) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// attestKey identifies one published attestation across its arrivals.
type attestKey struct{ subnet, attester int }

// assertCoverageNoLeakage checks the strongest invariant: every published attestation
// reaches exactly Subscribers(subnet) \ {publisher} — no missing, leaked (arrival at a
// non-subscriber), or duplicate.
func assertCoverageNoLeakage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[attestKey]map[int]bool{}
	refKeys := map[attestKey]bool{}
	for _, com := range a.Slots[slot].Committees {
		for _, ref := range com {
			refKeys[attestKey{ref.Subnet, ref.Val}] = true
		}
	}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindAttestation || ar.ID.Slot != slot {
			continue
		}
		k := attestKey{ar.ID.Subnet, ar.ID.Attester}
		if !refKeys[k] {
			t.Fatalf("phantom attestation arrival %+v (no such committee seat)", ar.ID)
		}
		if got[k] == nil {
			got[k] = map[int]bool{}
		}
		if got[k][ar.Node] {
			t.Fatalf("duplicate arrival: subnet %d attester %d at node %d", k.subnet, k.attester, ar.Node)
		}
		got[k][ar.Node] = true
	}
	for _, com := range a.Slots[slot].Committees {
		for _, ref := range com {
			want := map[int]bool{}
			for _, nd := range a.SubnetSubscribers[ref.Subnet] {
				if nd != ref.Node {
					want[nd] = true
				}
			}
			g := got[attestKey{ref.Subnet, ref.Val}]
			if len(g) != len(want) {
				t.Fatalf("subnet %d attester %d: got %d receivers %v, want %d %v",
					ref.Subnet, ref.Val, len(g), keys(g), len(want), keys(want))
			}
			for nd := range want {
				if !g[nd] {
					t.Fatalf("subnet %d attester %d: missing receiver %d", ref.Subnet, ref.Val, nd)
				}
			}
		}
	}
}

func keys(m map[int]bool) []int {
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// oneCommittee builds an N-node assignment with a single committee of the given attester
// nodes on subnet 0, where those same nodes are subnet 0's subscribers (so they mesh and
// receive each other's attestations). One slot.
func oneCommittee(n int, attesters []int) *schedule.Assignment {
	com := make([]schedule.AttesterRef, len(attesters))
	for pos, node := range attesters {
		com[pos] = schedule.AttesterRef{Node: node, Val: node, Subnet: 0, Position: pos}
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: n, C: 1, Sc: len(attesters), SubnetCount: 64,
			SubnetsPerNode: 1, SubscribeFloor: len(attesters), Seed: 1, NumSlots: 1,
		},
		SubnetSubscribers: [][]int{slices.Sorted(slices.Values(attesters))},
		Slots: []schedule.SlotPlan{{
			Slot: 0, Committees: [][]schedule.AttesterRef{com}, SubnetOf: []int{0},
		}},
	}
}

// oneCommitteeColumns extends oneCommittee with a full-custody proposer (node 0, outside the
// committee) that originates every column, and makes the committee's attesters custody all
// numColumns columns — so the gate (vote block iff block AND all custody columns) can be
// exercised against the attestation vote.
func oneCommitteeColumns(n int, attesters []int, numColumns int) *schedule.Assignment {
	a := oneCommittee(n, attesters)
	a.NumColumns = numColumns
	a.FullCustody = []int{0} // node 0: the full-custody proposer / relay backbone
	custodiers := append([]int{0}, attesters...)
	slices.Sort(custodiers)
	cols := make([][]int, numColumns)
	for i := range cols {
		cols[i] = slices.Clone(custodiers)
	}
	a.ColumnSubscribers = cols
	a.Slots[0].Proposer = 0
	return a
}

// dropColumnTo installs a test-only OnReceive filter on node victim that holds back column
// col (mirroring buildScenario's suppressBlock) — so the victim never completes custody.
func dropColumnTo(s *scenario, victim, col int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindColumn && int(rec.Obj.(*pb.Column).Column) == col {
			return
		}
		orig(rec)
	}
}

// A block larger than gossipsub's default 1 MiB max message size must still
// disseminate. A 1 MiB block plus its pubsub envelope exceeds the default, so
// without node.go's WithMaxMessageSize every receiver silently drops it. This is
// a message-size limit, not a scale effect, so it reproduces at N=5: pre-fix this
// gets 0 of 4 arrivals.
func TestLargeBlockDisseminates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			n         = 5
			slotDur   = 12 * time.Second
			numSlots  = 1
			blockSize = 1024 * 1024 // 1 MiB — over the pubsub 1 MiB default once enveloped
		)
		a := &schedule.Assignment{
			Params: schedule.Params{N: n, Seed: 99, NumSlots: numSlots},
			Run:    testRun(),
		}
		a.Run.BlockSize, a.Run.SlotDurationSeconds, a.Run.JitterMs =
			blockSize, int(slotDur/time.Second), 1000
		nw, err := netsim.New(netsim.Config{
			N: n, P: 4, SuperFrac: 0.0, Seed: 1,
			MinLatency: 10 * time.Millisecond, MaxLatency: 50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("netsim: %v", err)
		}
		t.Cleanup(nw.Close)
		attachPeers(a, nw)

		rec := metrics.NewRecorder()
		runFleet(t, nw, a, rec)

		if want := numSlots * (n - 1); len(rec.Arrivals()) != want {
			t.Fatalf("1 MiB block: got %d arrivals, want %d — large block not disseminating "+
				"(gossipsub WithMaxMessageSize)", len(rec.Arrivals()), want)
		}
	})
}

// N nodes, cyclic proposer, multi-slot run driven by the RunNode fleet. Every
// non-proposer receives each block exactly once, and the arrival spread is
// multi-hop.
func TestNNodesCyclicDissemination(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this N-node synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		const (
			n        = 32
			slotDur  = 12 * time.Second
			numSlots = 5
		)
		a := &schedule.Assignment{
			Params: schedule.Params{N: n, Seed: 99, NumSlots: numSlots},
			Run:    testRun(),
		}
		a.Run.BlockSize, a.Run.SlotDurationSeconds = 16*1024, int(slotDur/time.Second)
		a.Run.JitterMs, a.Run.VerifyDelayMs = 1000, 10
		nw, err := netsim.New(netsim.Config{
			N: n, P: 20, SuperFrac: 0.20, Seed: 1,
			MinLatency: 10 * time.Millisecond, MaxLatency: 150 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("netsim: %v", err)
		}
		t.Cleanup(nw.Close)
		attachPeers(a, nw)

		rec := metrics.NewRecorder()
		runFleet(t, nw, a, rec)

		arr := rec.Arrivals()

		// (a) Every non-proposer receives each block exactly once: full coverage
		// (numSlots*(n-1) arrivals) with no duplicate (node,slot,origin).
		type key struct{ node, slot, origin int }
		seen := make(map[key]bool, len(arr))
		for _, a := range arr {
			k := key{a.Node, a.ID.Slot, a.ID.Origin}
			if seen[k] {
				t.Fatalf("duplicate arrival %+v", a)
			}
			seen[k] = true
			if a.ID.Origin != a.ID.Slot%n {
				t.Fatalf("arrival %+v: origin != slot%%n", a)
			}
		}
		if want := numSlots * (n - 1); len(arr) != want {
			t.Fatalf("got %d arrivals, want %d (every non-proposer once per block)", len(arr), want)
		}

		// (b) Multi-hop: for a block from a regular (non-super) proposer, the
		// slowest arrival is >= 2x the fastest (a 1-hop world clusters tightly).
		slot := -1
		for s := range numSlots {
			if !nw.IsSupernode(s % n) {
				slot = s
				break
			}
		}
		if slot < 0 {
			t.Fatal("no regular proposer found")
		}
		var lo, hi time.Duration
		for _, a := range arr {
			if a.ID.Slot != slot {
				continue
			}
			if lo == 0 || a.Delay < lo {
				lo = a.Delay
			}
			if a.Delay > hi {
				hi = a.Delay
			}
		}
		if hi < 2*lo {
			t.Fatalf("slot %d not multi-hop: max=%v < 2*min=%v", slot, hi, 2*lo)
		}
		t.Logf("slot %d spread: min=%v max=%v; total arrivals=%d", slot, lo, hi, len(arr))
	})
}

// aggAssignment builds a one-slot assignment focused on the aggregate phase: C committees
// (one nominal attester each, so the attestation phase is well-formed but not the subject),
// the given per-subnet subscribers, and the given per-committee aggregator node sets.
func aggAssignment(n int, subscribers, aggregators [][]int) *schedule.Assignment {
	c := len(subscribers)
	sp := schedule.SlotPlan{Slot: 0}
	for ci := range c {
		sp.Committees = append(sp.Committees, []schedule.AttesterRef{
			{Node: subscribers[ci][0], Val: subscribers[ci][0], Subnet: ci, Position: 0},
		})
		sp.SubnetOf = append(sp.SubnetOf, ci)
		sp.Aggregators = append(sp.Aggregators, aggregators[ci])
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: n, C: c, Sc: 1, SubnetCount: 64, SubnetsPerNode: 1,
			SubscribeFloor: 1, TargetAggregators: 16, Seed: 1, NumSlots: 1,
		},
		SubnetSubscribers: subscribers,
		Slots:             []schedule.SlotPlan{sp},
	}
}

// aggFleet sets the aggregate phase on the assignment and builds a committee-aware netsim
// for it (P=n-1 ⇒ the global aggregate topic is fully connected, so dissemination is
// one-hop and the test isolates the coverage logic from the dial path).
func aggFleet(t *testing.T, a *schedule.Assignment, aggDueMs int) *netsim.Netsim {
	t.Helper()
	a.Run = testRun()
	a.Run.Attestation.Enabled, a.Run.OffsetMs, a.Run.Attestation.BatchWindowMs = true, 200, 10
	a.Run.Attestation.AttestationDueMs, a.Run.Attestation.AggregateDueMs = 4000, aggDueMs
	n := a.Params.N
	return fleetNetsim(t, a, netsim.Config{
		N: n, P: n - 1, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
}

type aggKey struct{ subnet, aggregator int }

// assertAggregateCoverage is the headline invariant: each aggregator publishes ONE distinct
// aggregate (the aggregator carried in the Attester field) on the global topic, which reaches
// every node EXCEPT that aggregator, exactly once. The aggregates are distinct per aggregator
// (the signature), so a committee's other aggregators DO receive it — only the publisher's own
// loopback is skipped.
func assertAggregateCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	sp := a.Slots[slot]
	got := map[aggKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindAggregate || ar.ID.Slot != slot {
			continue
		}
		k := aggKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for ci, subnet := range sp.SubnetOf {
		for _, aggregator := range sp.Aggregators[ci] {
			recvd := got[aggKey{subnet, aggregator}]
			for nd := range a.Params.N {
				want := 1
				if nd == aggregator {
					want = 0 // the aggregator published it; its own loopback is skipped
				}
				if recvd[nd] != want {
					t.Fatalf("subnet %d aggregator %d node %d: got %d arrivals, want %d",
						subnet, aggregator, nd, recvd[nd], want)
				}
			}
		}
	}
}

func aggregateArrivalCount(rec *metrics.Recorder, slot int) int {
	n := 0
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind == node.KindAggregate && ar.ID.Slot == slot {
			n++
		}
	}
	return n
}

// The headline test. Schedule 0's aggregators {0,1} and committee 1's {0,3} (node 0
// aggregates both — a node in two committees). Each aggregator publishes one distinct
// aggregate per committee it aggregates (no m multiplier), all at slotStart+AggregateDue,
// each reaching every node except itself.
func TestAggregatesDistinctAndCover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 6
		a := aggAssignment(n, [][]int{{0, 1, 2}, {3, 4, 5}}, [][]int{{0, 1}, {0, 3}})
		rec, tr := metrics.NewRecorder(), &timeTracer{}
		nw := aggFleet(t, a, 8000)

		runStart := runFleet(t, nw, a, fanoutTracer{rec, tr})

		assertAggregateCoverage(t, a, rec, 0)
		// Σ_c |A_c|·(N−1) = 2·5 + 2·5 = 20 (4 distinct aggregates, each reaching N−1).
		if got, want := aggregateArrivalCount(rec, 0), (2+2)*(n-1); got != want {
			t.Fatalf("aggregate arrivals = %d, want %d", got, want)
		}

		tr.mu.Lock()
		defer tr.mu.Unlock()
		wantAt := runStart.Add(8 * time.Second)
		var aggPubs int
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindAggregate {
				continue
			}
			aggPubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("aggregate %+v published at %v, want %v (slotStart+AggregateDue)", p.id, p.at, wantAt)
			}
		}
		if want := 2 + 2; aggPubs != want { // |A_0| + |A_1|, one aggregate each
			t.Fatalf("aggregate publishes = %d, want %d", aggPubs, want)
		}
		// A committee's one seat is in its aggregate when the aggregator received it (aggregator 1
		// of committee 0) or hosts it (0 of committee 0, 3 of committee 1). Node 0 is not on
		// committee 1's subnet, so its aggregate of it is empty.
		for _, c := range []struct {
			committee, aggregator int
			want                  byte
		}{{0, 0, 1}, {0, 1, 1}, {1, 3, 1}, {1, 0, 0}} {
			got := rec.Bits(metrics.AggregateID(0, c.committee, c.aggregator))
			if !bytes.Equal(got, []byte{c.want}) {
				t.Errorf("committee %d aggregator %d bits = %08b, want %08b", c.committee,
					c.aggregator, got, c.want)
			}
		}
	})
}

// Aggregation is plan-controlled: a schedule that draws no aggregators publishes no
// aggregates (block + attestation behavior unchanged). The deadline knob only says when.
func TestAggregatesOffWithoutDuties(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := aggAssignment(6, [][]int{{0, 1, 2}, {3, 4, 5}}, [][]int{{}, {}})
		rec := metrics.NewRecorder()
		nw := aggFleet(t, a, 8000)

		runFleet(t, nw, a, rec)

		if got := aggregateArrivalCount(rec, 0); got != 0 {
			t.Fatalf("aggregate arrivals with no aggregator duties = %d, want 0", got)
		}
	})
}

type pubEntry struct {
	id    metrics.MsgID
	voted bool
	at    time.Time
}

// timeTracer records publish identities/times and arrival identities, for asserting
// both the count and the exact emit instant. Concurrency-safe.
type timeTracer struct {
	mu   sync.Mutex
	pubs []pubEntry
	arrs []metrics.MsgID
}

func (t *timeTracer) OnPublish(p metrics.Publish) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pubs = append(t.pubs, pubEntry{p.ID, p.VotedOrigin >= 0, p.At})
}

func (t *timeTracer) OnMerge(metrics.Merge) {}

func (t *timeTracer) OnInclude(metrics.Inclusion) {}

func (t *timeTracer) OnReceive(_ int, id metrics.MsgID, _ time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.arrs = append(t.arrs, id)
}

// A committee of s_c attesters, all subscribed, with NO block processed (the block
// is held from every attester) — isolating firing from the coupling. Each attester
// emits at the deadline voting prior; every other member receives ⇒ s_c·(s_c−1)
// arrivals, all published exactly at slotStart + ATTESTATION_DUE.
func TestAttestationsFireAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const sc, due = 3, 4 * time.Second
		a := oneCommittee(4, []int{1, 2, 3}) // node 0 is the (excluded) proposer
		tr := &timeTracer{}
		s := buildScenario(t, a, due, map[int]bool{1: true, 2: true, 3: true}, tr, 3)

		runStart := s.run(t, 1)

		tr.mu.Lock()
		defer tr.mu.Unlock()
		var attArrivals int
		for _, id := range tr.arrs {
			if id.Kind == node.KindAttestation {
				attArrivals++
			}
		}
		if want := sc * (sc - 1); attArrivals != want {
			t.Fatalf("attestation arrivals = %d, want %d", attArrivals, want)
		}

		var attPubs int
		wantAt := runStart.Add(due)
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindAttestation {
				continue
			}
			attPubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("attestation publish at %v, want %v (slotStart+due)", p.at, wantAt)
			}
			if p.voted {
				t.Fatalf("attestation %+v voted block, want prior (block held)", p.id)
			}
		}
		if attPubs != sc {
			t.Fatalf("attestation publishes = %d, want %d", attPubs, sc)
		}
	})
}

// With a committee but attest off the run is block-only: the block still follows the
// committee's proposer schedule (so dissemination is measured on the same network), but no
// attestations are emitted — not even by a proposer who is also an attester this slot.
func TestBlockOnlyKeepsScheduleDropsAttestations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := oneCommittee(4, []int{1, 2, 3}) // subnet-0 committee {1,2,3}
		a.Slots[0].Proposer = 1              // proposer is also an attester — must still stay silent

		a.Run = testRun()
		a.Run.Attestation.Enabled, a.Run.Attestation.AttestationDueMs = false, 4000
		nw := fleetNetsim(t, a, netsim.Config{
			N: 4, P: 3, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
		})

		tr := &timeTracer{}
		runFleet(t, nw, a, tr)

		tr.mu.Lock()
		defer tr.mu.Unlock()
		var blocks int
		for _, p := range tr.pubs {
			if p.id.Kind == node.KindAttestation {
				t.Fatalf("attestation published with attest off: %+v", p.id)
			}
			if p.id.Kind == node.KindBlock {
				blocks++
				if p.id.Origin != 1 {
					t.Fatalf("block origin = %d, want 1 (scheduled proposer)", p.id.Origin)
				}
			}
		}
		if blocks != 1 {
			t.Fatalf("block publishes = %d, want 1", blocks)
		}
	})
}

// genColumnAssignment builds a data-column assignment by hand (the way schedule.Generate
// does): the full-custody nodes hold every column (the relay backbone; the proposer is drawn
// from them), and each ordinary node draws custodyFloor random columns. No attestation
// committees — a focused column-coverage fixture. V=N so every node validates.
func genColumnAssignment(n, numColumns, custodyFloor int, fullCustody []int, seed uint64) *schedule.Assignment {
	full := map[int]bool{}
	for _, f := range fullCustody {
		full[f] = true
	}
	colSets := make([]map[int]bool, numColumns)
	for i := range colSets {
		colSets[i] = map[int]bool{}
		for _, f := range fullCustody {
			colSets[i][f] = true
		}
	}
	rng := rand.New(rand.NewPCG(seed, 7))
	custody := min(custodyFloor, numColumns)
	for nd := range n {
		if full[nd] {
			continue
		}
		for _, c := range rng.Perm(numColumns)[:custody] {
			colSets[c][nd] = true
		}
	}
	colSubs := make([][]int, numColumns)
	for i := range colSubs {
		colSubs[i] = sortedKeys(colSets[i])
	}
	return &schedule.Assignment{
		Params:            schedule.Params{N: n, V: n, SubnetCount: 64, NumSlots: 1},
		NumColumns:        numColumns,
		ColumnSubscribers: colSubs,
		FullCustody:       slices.Sorted(slices.Values(fullCustody)),
		Slots:             []schedule.SlotPlan{{Slot: 0, Proposer: fullCustody[0]}},
	}
}

// assertColumnCoverageNoLeakage checks the column invariant: each column reaches exactly its
// custodiers \ {proposer} — no missing, no duplicate, no leak to a non-custodier.
func assertColumnCoverageNoLeakage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	proposer := a.Slots[slot].Proposer
	got := map[int]map[int]bool{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindColumn || ar.ID.Slot != slot {
			continue
		}
		col := ar.ID.Subnet
		if got[col] == nil {
			got[col] = map[int]bool{}
		}
		if got[col][ar.Node] {
			t.Fatalf("duplicate column %d arrival at node %d", col, ar.Node)
		}
		got[col][ar.Node] = true
	}
	for col := range a.NumColumns {
		want := map[int]bool{}
		for _, nd := range a.ColumnSubscribers[col] {
			if nd != proposer {
				want[nd] = true
			}
		}
		g := got[col]
		for rcv := range g {
			if !want[rcv] {
				t.Fatalf("column %d leaked to non-custodier %d", col, rcv)
			}
		}
		if len(g) != len(want) {
			t.Fatalf("column %d: got %d receivers %v, want %d %v", col, len(g), keys(g), len(want), keys(want))
		}
		for nd := range want {
			if !g[nd] {
				t.Fatalf("column %d: missing custodier %d", col, nd)
			}
		}
	}
}

// A sized column run produces the two headline outputs: the per-column arrival CDF (over the
// recorded column arrivals) and the gate-outcome summary (custody-complete rate). With a
// sparse base graph the columns relay through the backbone; every custodier completes in time,
// so the rate is 1. Race-skipped (the burst overflows TSan's epoch, like the attestation run).
func TestColumnFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := genColumnAssignment(16, 16, 4, []int{0, 1, 2}, 42)
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, nil, rec, 5) // peersP=5 forces relay
		s.run(t, 1)

		assertColumnCoverageNoLeakage(t, a, rec, 0)

		// Per-column arrival CDF: every custodier minus the proposer (the origin), per column.
		var colDelays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindColumn && ar.ID.Slot == 0 {
				colDelays = append(colDelays, ar.Delay)
			}
		}
		want := 0
		for col := range a.NumColumns {
			want += len(a.ColumnSubscribers[col]) - 1 // proposer (node 0) is in every column
		}
		cdf := metrics.Summarize(colDelays)
		if cdf.Count != want {
			t.Fatalf("column CDF count = %d, want %d", cdf.Count, want)
		}
		if cdf.P50 <= 0 || cdf.P50 > cdf.P100 {
			t.Fatalf("column CDF percentiles unsorted/zero: p50=%v p100=%v", cdf.P50, cdf.P100)
		}

		// Gate outcome: every custodier had all its columns by the deadline ⇒ rate 1.
		custody := map[int][]int{}
		for nd := range a.Params.N {
			custody[nd] = a.Node(nd).CustodyColumns
		}
		if got := rec.CustodyCompleteRate(0, custody, 4*time.Second); got != 1.0 {
			t.Fatalf("CustodyCompleteRate = %v, want 1 (all columns delivered in time)", got)
		}
	})
}

// The gate-outcome headline: holding one custody column from one attester drops the
// custody-complete rate AND the fraction-voted-block in lockstep — the rate (1 of 4 custodiers
// incomplete) attributes the prior-head vote (1 of 3 attesters) to a missing column.
func TestColumnGateOutcomeSummary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := oneCommitteeColumns(4, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, nil, rec, 3)
		dropColumnTo(s, 1, 0)

		s.run(t, 1)

		custody := map[int][]int{}
		for nd := range a.Params.N {
			custody[nd] = a.Node(nd).CustodyColumns
		}
		if got, want := rec.CustodyCompleteRate(0, custody, 4*time.Second), 3.0/4.0; got != want {
			t.Fatalf("CustodyCompleteRate = %v, want %v (node 1 missing a custody column)", got, want)
		}
		if got, want := rec.FractionVotedBlock(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedBlock = %v, want %v", got, want)
		}
		voted := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindAttestation {
				voted[ar.ID.Attester] = ar.VotedBlock()
			}
		}
		if voted[1] {
			t.Fatal("attester 1 (custody column held back) voted block, want prior head")
		}
		if !voted[2] || !voted[3] {
			t.Fatalf("attesters 2,3 voted prior, want block (voted=%v)", voted)
		}
	})
}

// Hold the block from exactly one attester and the crossing is forced by
// construction — that node votes prior, the others vote block, and the fraction is
// exactly (s_c−1)/s_c. The proposer (node 0) is outside the committee, so nodes 2,3
// see its block in time while node 1 never processes it.
func TestCouplingForcedFlip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := oneCommittee(4, []int{1, 2, 3})
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, map[int]bool{1: true}, rec, 3)

		s.run(t, 1)

		if got, want := rec.FractionVotedBlock(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedBlock = %v, want %v ((s_c-1)/s_c)", got, want)
		}

		// Per attester (val == node): node 1 voted prior, nodes 2,3 voted block.
		voted := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindAttestation {
				voted[ar.ID.Attester] = ar.VotedBlock()
			}
		}
		if voted[1] {
			t.Fatal("attester 1 (block held) voted block, want prior")
		}
		if !voted[2] || !voted[3] {
			t.Fatalf("attesters 2,3 voted prior, want block (voted=%v)", voted)
		}
	})
}

// Metric/monotonicity: move the deadline across the block-arrival time over the real
// receive path (no suppression). Earlier than the block can arrive ⇒ everyone votes
// prior (0); well past it ⇒ everyone votes block (1). With the forced-flip's (s_c−1)/s_c
// in between, the fraction is non-decreasing in the deadline.
func TestCouplingDeadlineSweep(t *testing.T) {
	cases := []struct {
		name string
		due  time.Duration
		want float64
	}{
		{"deadline before block arrives", time.Millisecond, 0.0}, // block (≈5ms) is always late
		{"deadline well after block", 4 * time.Second, 1.0},      // block always in time
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := oneCommittee(4, []int{1, 2, 3})
				rec := metrics.NewRecorder()
				s := buildScenario(t, a, c.due, nil, rec, 3)

				s.run(t, 1)

				if got := rec.FractionVotedBlock(0); got != c.want {
					t.Fatalf("due=%v: FractionVotedBlock = %v, want %v", c.due, got, c.want)
				}
			})
		})
	}
}

// decoupledACAssignment builds an N-node decoupled assignment focused on the availability-chain
// vote: a full-custody proposer (node 0, outside the voter set) originating every column, the given
// AC voters (one validator each, val == node, for clean flip arithmetic), all custodying every
// column so the DA gate is exercised. Finality membership is omitted — this fixture tests only the
// AC vote.
func decoupledACAssignment(n int, voters []int, numColumns int) *schedule.Assignment {
	acVoters := make([]schedule.AttesterRef, len(voters))
	for i, nd := range voters {
		acVoters[i] = schedule.AttesterRef{Node: nd, Val: nd} // val == node: one voter per node
	}
	custodiers := append([]int{0}, voters...)
	slices.Sort(custodiers)
	cols := make([][]int, numColumns)
	for i := range cols {
		cols[i] = slices.Clone(custodiers)
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: n, AcVoteSize: len(voters), AcSlotsPerFinalitySlot: 1, NumSlots: 1,
		},
		NumColumns:        numColumns,
		FullCustody:       []int{0},
		ColumnSubscribers: cols,
		Slots:             []schedule.SlotPlan{{Slot: 0, Proposer: 0, ACVoters: acVoters}},
	}
}

// acKey identifies one published AC vote across its arrivals: the validator that voted and the node
// that published it (val rides Attester, the publisher rides Origin).
type acKey struct{ val, origin int }

// assertACVoteCoverage checks the global-topic invariant: each voter's AC vote reaches every node
// except its publisher, exactly once (N−1 coverage, no leak, no dup) — like an aggregate.
func assertACVoteCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[acKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindACVote || ar.ID.Slot != slot {
			continue
		}
		k := acKey{ar.ID.Attester, ar.ID.Origin}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for _, r := range a.Slots[slot].ACVoters {
		recvd := got[acKey{r.Val, r.Node}]
		for nd := range a.Params.N {
			want := 1
			if nd == r.Node {
				want = 0 // the publisher's own loopback is skipped
			}
			if recvd[nd] != want {
				t.Fatalf("AC vote val %d origin %d at node %d: got %d arrivals, want %d",
					r.Val, r.Node, nd, recvd[nd], want)
			}
		}
	}
}

// The DA gate, over the global AC voters: hold back one custody column from exactly one voter past
// the deadline ⇒ it votes prior head while the others vote block, so the fraction is exactly
// (voters−1)/voters — the column gate reused verbatim, now on the availability chain.
func TestDecoupledACVoteColumnGateFlip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := decoupledACAssignment(4, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 3,
			&driver.DecoupledParams{AcSlotsPerFinalitySlot: 1})
		dropColumnTo(s, 1, 0) // voter 1 never completes custody (missing column 0)

		s.run(t, 1)

		if got, want := rec.FractionVotedACVote(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedACVote = %v, want %v (voter 1 missing a custody column)", got, want)
		}
		voted := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindACVote {
				voted[ar.ID.Attester] = ar.VotedBlock()
			}
		}
		if voted[1] {
			t.Fatal("voter 1 (custody column held back) voted block, want prior head")
		}
		if !voted[2] || !voted[3] {
			t.Fatalf("voters 2,3 voted prior, want block (voted=%v)", voted)
		}
	})
}

// dialRecorder wraps a node's Network to record which peers it resolves (i.e. dials) and when, so a
// test can isolate the per-finality-slot pre-join dials (those at time ≥ runStart) from the base
// dials at bring-up.
type dialRecorder struct {
	inner node.Network
	mu    sync.Mutex
	dials []struct {
		peer int
		at   time.Time
	}
}

func (d *dialRecorder) PeerAddr(nodeNum int) ma.Multiaddr {
	d.mu.Lock()
	d.dials = append(d.dials, struct {
		peer int
		at   time.Time
	}{nodeNum, time.Now()})
	d.mu.Unlock()
	return d.inner.PeerAddr(nodeNum)
}

func (d *dialRecorder) after(runStart time.Time) []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []int
	for _, pd := range d.dials {
		if !pd.at.Before(runStart) {
			out = append(out, pd.peer)
		}
	}
	return out
}

// aggHostNodes returns the distinct host nodes of an aggregator ref list, in order.
func aggHostNodes(refs []schedule.AttesterRef) []int {
	var out []int
	for _, r := range refs {
		if !slices.Contains(out, r.Node) {
			out = append(out, r.Node)
		}
	}
	return out
}

// A plan that draws finality aggregators with no valid aggregation fraction would publish at
// slot start and tear the pre-join down before the attestation burst — the runner refuses to build.
func TestFinalityAggregatorsWithoutFractionPanic(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("want panic: finality aggregators drawn but the aggregation fraction unset")
		}
	}()
	a := segregatedAggAssignment(8, 8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}},
		[][][]int{{{0, 3}, {1, 2}}, {{0, 3}, {1, 2}}}, 2)
	dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
		FCAttestationOffset: time.Second} // RoundAggregationFraction unset
	buildDecoupledScenario(t, a, 4*time.Second, nil, metrics.NewRecorder(), 4, dc)
}

// fattKey identifies one published finality attestation across its arrivals: its subnet and the
// validator that attested (the validator rides Attester; the publishing node is its host under
// uniform v%N).
type fattKey struct{ subnet, val int }

// fanoutTracer fans one tracer stream out to several. The scenario takes a single tracer, but a
// test can want two views at once — here a Recorder (arrivals ⇒ coverage) and a timeTracer
// (publish instants) — so it wraps both.
type fanoutTracer []metrics.Tracer

func (f fanoutTracer) OnPublish(p metrics.Publish) {
	for _, t := range f {
		t.OnPublish(p)
	}
}

func (f fanoutTracer) OnInclude(in metrics.Inclusion) {
	for _, t := range f {
		t.OnInclude(in)
	}
}

func (f fanoutTracer) OnMerge(m metrics.Merge) {
	for _, t := range f {
		t.OnMerge(m)
	}
}

func (f fanoutTracer) OnReceive(rcv int, id metrics.MsgID, at time.Time) {
	for _, t := range f {
		t.OnReceive(rcv, id, at)
	}
}

// Round 0's finality warm-up is kicked at bring-up (Prepare), coordinated with slot 0's own setup
// by round0Once — so the attestation timer is armed on time and the burst fires at exactly runStart
// + FCAttestationOffset, not shoved past it by the pre-join's dial barrier (the n4000 collapse this
// replaces). The scenario's run() calls Prepare ~2s before Run, so the warm-up races the settle;
// slot 0's setup then joins whatever state it finds through round0Once — both orders are paths
// synctest explores deterministically. Reuses the coverage helper to also pin no double emission —
// the once-guarded pre-join must not duplicate attestations, arrivals, or publishes.
func TestDecoupledFinalityAttestationRound0NotDelayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 8 nodes, V=16, every validator in round 0: each node attests once as a member and once
		// as a non-member fan-out, so round 0 warms up real per-node dial state.
		subnetOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
		}
		a := segregatedFCAssignment(8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf,
			make([]int, 16), nil, 0, 2)
		rec := metrics.NewRecorder()
		tr := &timeTracer{}
		const offset = time.Second
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: offset,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, fanoutTracer{rec, tr}, 4, dc)

		runStart := s.run(t, 2)

		// (a) Coverage + no duplicate arrivals: the pre-join (whichever once-path won) left every
		// fan-out mesh formed, so every attestation reached exactly its expected receivers.
		assertRoundAttestationCoverage(t, a, rec, 0)

		// (b) Every round-0 attestation published at exactly runStart+offset (the timer was not
		// delayed by the pre-join) and exactly once per hosted validator (V publishes ⇒ no double
		// emission from the early goroutine vs slot-0 setup race, which would double-count here).
		wantAt := runStart.Add(offset)
		pubs := 0
		tr.mu.Lock()
		defer tr.mu.Unlock()
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindFinalityAttestation || p.id.Slot != 0 {
				continue
			}
			pubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("finality attestation %+v published at %v, want %v (runStart+offset)", p.id, p.at, wantAt)
			}
		}
		if want := len(a.FinalitySubnetOf); pubs != want {
			t.Fatalf("round-0 finality attestation publishes = %d, want %d (one per validator, no dup)", pubs, want)
		}
	})
}

// A node whose validators all drew foreign subnets is NOT a passive member anywhere it attests:
// both its attestations ride the fan-out path. Membership {0,1} vs {2,3} with all four validators
// of nodes 0,1 drawn onto the opposite subnet pins the fan-out publish end-to-end.
func TestDecoupledFinalityAttestationAllFanout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 4 nodes, V=4 (host = val), all in round 0: members {0,1} on subnet 0, {2,3} on subnet
		// 1; every validator attests on the subnet its host is NOT a member of.
		a := segregatedFCAssignment(4, 2, [][]int{{0, 1}, {2, 3}}, []int{1, 1, 0, 0},
			make([]int, 4), nil, 0, 2)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 3, dc)

		s.run(t, 2)

		assertRoundAttestationCoverage(t, a, rec, 0)
		// Every attestation is a fan-out publish reaching BOTH members of the foreign subnet: 4·2 =
		// 8.
		got := 0
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == 0 {
				got++
			}
		}
		if got != 8 {
			t.Fatalf("finality attestation arrivals = %d, want 8 (all fan-out)", got)
		}
		// And nothing arrived at the non-member hosts: subnet 0's attestations live on nodes 0,1
		// only.
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == 0 {
				if !slices.Contains(a.FinalitySubscribers[ar.ID.Subnet], ar.Node) {
					t.Fatalf("attestation on subnet %d arrived at non-member %d",
						ar.ID.Subnet, ar.Node)
				}
			}
		}
	})
}

// Sync runs beside decoupled consensus: every member's message reaches its subnet, every
// contribution reaches every node, and the finality chain is unchanged.
func TestDecoupledSyncFromConfig(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	yaml := dcYAML + "sync: {size: 6, subnets: 2, target_aggregators: 2}\n"
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		if len(a.SyncSubscribers) != 2 {
			t.Fatalf("sync subscribers %v, want 2 subnets", a.SyncSubscribers)
		}
		for slot := range a.Params.NumSlots {
			assertSyncCoverageNoLeakage(t, a, clock.Recorder, slot)
			assertSyncContributionCoverage(t, a, clock.Recorder, slot)
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
	})
}

// withPTCDraw adds the ePBS PTC draw to a sized assignment: ptcSize validators per slot,
// drawn from the whole validator set (own RNG — the tests assert against this draw).
func withPTCDraw(a *schedule.Assignment, ptcSize int, seed uint64) *schedule.Assignment {
	a.Params.PTCSize = ptcSize
	for s := range a.Slots {
		rng := rand.New(rand.NewPCG(seed, uint64(s)+400))
		for pos, val := range rng.Perm(a.Params.V)[:ptcSize] {
			a.Slots[s].PTCVoters = append(a.Slots[s].PTCVoters,
				schedule.AttesterRef{Node: val % a.Params.N, Val: val, Position: pos})
		}
	}
	return a
}

// assertNoLegacyBlock: under ePBS the legacy single block is replaced by the consensus
// block + execution payload pair; a KindBlock arrival means the split didn't happen.
func assertNoLegacyBlock(t *testing.T, rec *metrics.Recorder) {
	t.Helper()
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind == node.KindBlock {
			t.Fatalf("legacy block arrival %+v under ePBS (want consensus block + payload)", ar.ID)
		}
	}
}

func assertKindCDFs(t *testing.T, rec *metrics.Recorder, slot int, kinds map[string]node.Kind) {
	t.Helper()
	for name, kind := range kinds {
		var delays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == kind && ar.ID.Slot == slot {
				delays = append(delays, ar.Delay)
			}
		}
		cdf := metrics.Summarize(delays)
		if cdf.Count == 0 || cdf.P50 <= 0 || cdf.P50 > cdf.P100 {
			t.Fatalf("%s CDF malformed: count=%d p50=%v p100=%v", name, cdf.Count, cdf.P50, cdf.P100)
		}
	}
}

// The decoupled full run under ePBS: the sized assignment plus a 2-member PTC draw. All floods
// run together — consensus block, payload + columns, the AC vote (gating on the consensus
// block alone), finality attestations/aggregates on the finality clock, and the PTC vote (payload
// + full custody land well before the 9s deadline, so every member votes present).
// Race-skipped (the flood overflows TSan's epoch).
func TestEPBSDecoupledFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := withPTCDraw(sizedSegregatedAssignment(42), 2, 42)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 6, false, false, dc, epbsParams())

		s.run(t, 5)

		assertNoLegacyBlock(t, rec)

		assertACVoteCoverage(t, a, rec, 1)
		if got := rec.FractionVotedACVote(1); got != 1.0 {
			t.Fatalf("FractionVotedACVote(1) = %v, want 1.0 (consensus-block-only gate)", got)
		}

		assertRoundAttestationCoverage(t, a, rec, 1)
		assertRoundAggregateCoverage(t, a, rec, 1)

		assertPTCVoteCoverage(t, a, rec, 1)
		if got := rec.FractionVotedPTC(1); got != 1.0 {
			t.Fatalf("FractionVotedPTC(1) = %v, want 1.0 (payload + custody columns in time)", got)
		}

		assertKindCDFs(t, rec, 1, map[string]node.Kind{
			"consensus block": node.KindConsensusBlock, "payload": node.KindExecutionPayload,
			"column": node.KindColumn, "AC vote": node.KindACVote,
			"FC attestation": node.KindFinalityAttestation,
			"FC aggregate":   node.KindFinalityAggregate,
			"PTC vote":       node.KindPTCVote,
		})
	})
}

// The coupled full run under ePBS: the sparse-graph attestation assignment plus a
// 2-member PTC draw. Attestation coverage holds unchanged over the split block send, every
// attester votes block off the consensus block alone, and (no columns here) the PTC gate
// reduces to payload-seen. Race-skipped (the flood overflows TSan's epoch).
func TestEPBSCoupledFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := withPTCDraw(genAssignment(16, 32, 4, 4, 2, 5, 42), 2, 42)
		rec := metrics.NewRecorder()
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 6, true, false, nil, epbsParams())

		s.run(t, 1)

		assertNoLegacyBlock(t, rec)
		assertCoverageNoLeakage(t, a, rec, 0)
		if got := rec.FractionVotedBlock(0); got != 1.0 {
			t.Fatalf("FractionVotedBlock = %v, want 1.0 (consensus-block-only gate)", got)
		}

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (payload-seen alone: no columns)", got)
		}

		assertKindCDFs(t, rec, 0, map[string]node.Kind{
			"consensus block": node.KindConsensusBlock, "payload": node.KindExecutionPayload,
			"attestation": node.KindAttestation, "PTC vote": node.KindPTCVote,
		})
	})
}

func epbsParams() *driver.EPBSParams {
	return &driver.EPBSParams{
		ConsensusBlockSize: 2048,
		PayloadOffset:      500 * time.Millisecond,
		PayloadJitter:      500 * time.Millisecond,
		PTCDue:             9 * time.Second, // 75% of the 12s scenario slot
	}
}

// Under ePBS the column gate is off: the vote gates on the consensus block alone, so an
// attester with a held-back custody column still votes block (the exact scenario that flips
// the vote in the coupled column gate). The proposer publishes the consensus block at the
// block instant and the payload (with the column burst at the same instant) 0.5-1s later —
// the builder's reveal delay.
func TestEPBSSplitBlockSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ep := epbsParams()
		a := oneCommitteeColumns(4, []int{1, 2, 3}, 2)
		rec, tr := metrics.NewRecorder(), &timeTracer{}
		s := buildEPBSScenario(t, a, 4*time.Second, nil, fanoutTracer{rec, tr}, 3, ep)
		dropColumnTo(s, 1, 0) // attester 1 never completes custody — must not matter now

		s.run(t, 1)

		if got := rec.FractionVotedBlock(0); got != 1.0 {
			t.Fatalf("FractionVotedBlock = %v, want 1 (ePBS: consensus-block-only gate)", got)
		}
		seen := map[node.Kind]int{}
		for _, ar := range rec.Arrivals() {
			seen[ar.ID.Kind]++
		}
		if seen[node.KindBlock] != 0 {
			t.Fatalf("legacy Block arrivals = %d, want 0 under ePBS", seen[node.KindBlock])
		}
		// The proposer never self-receives: 3 receivers each for block-family messages.
		if seen[node.KindConsensusBlock] != 3 || seen[node.KindExecutionPayload] != 3 {
			t.Fatalf("consensus block / payload arrivals = %d/%d, want 3/3",
				seen[node.KindConsensusBlock], seen[node.KindExecutionPayload])
		}
		if seen[node.KindColumn] == 0 {
			t.Fatal("no column arrivals — the burst must ride the payload instant")
		}

		tr.mu.Lock()
		defer tr.mu.Unlock()
		var consensusAt, payloadAt time.Time
		var attVoted, columnsAtPayload, columns int
		for _, p := range tr.pubs {
			switch p.id.Kind {
			case node.KindBlock:
				t.Fatalf("legacy Block published under ePBS: %+v", p.id)
			case node.KindConsensusBlock:
				consensusAt = p.at
			case node.KindExecutionPayload:
				payloadAt = p.at
			case node.KindColumn:
				columns++
				if p.at.Equal(payloadAt) {
					columnsAtPayload++
				}
			case node.KindAttestation:
				if p.voted {
					attVoted++
				}
			}
		}
		if consensusAt.IsZero() || payloadAt.IsZero() {
			t.Fatal("missing consensus block or payload publish")
		}
		lag := payloadAt.Sub(consensusAt)
		if lag < ep.PayloadOffset || lag >= ep.PayloadOffset+ep.PayloadJitter {
			t.Fatalf("payload lag = %v, want in [%v, %v)",
				lag, ep.PayloadOffset, ep.PayloadOffset+ep.PayloadJitter)
		}
		if columns != 2 || columnsAtPayload != 2 {
			t.Fatalf("columns published = %d (%d at the payload instant), want 2 (2)",
				columns, columnsAtPayload)
		}
		if attVoted != 3 {
			t.Fatalf("attestations voting block = %d, want 3", attVoted)
		}
	})
}

// committeeAt is B[i] = floor(i·D/X) ms for the given deadline D.
func committeeAt(due time.Duration, x, i int) time.Duration {
	return time.Duration(int64(i)*due.Milliseconds()/int64(x)) * time.Millisecond
}

// assertFCCommitteeTiming checks every finality publish against the committee schedule: a
// attestation at B[its committee position], an aggregate of committee c at B[c/S + 1]. It returns
// the attestation and aggregate publish counts.
func assertFCCommitteeTiming(t *testing.T, a *schedule.Assignment, clock *pubClock,
	runStart time.Time, slotDur, due time.Duration) (attestations, aggs int) {
	t.Helper()
	x, s := a.FinalityCommittees(), len(a.FinalitySubscribers)
	clock.mu.Lock()
	defer clock.mu.Unlock()
	for id, at := range clock.at {
		offset := at.Sub(runStart.Add(time.Duration(id.Slot) * slotDur))
		switch id.Kind {
		case node.KindFinalityAttestation:
			attestations++
			pos := a.FinalityPosition(id.Attester)
			i := a.Slots[id.Slot].FinalityAttestationBuckets[id.Subnet][pos]
			if want := committeeAt(due, x, i); offset != want {
				t.Fatalf("slot %d val %d (committee position %d) attested at +%v, want +%v",
					id.Slot, id.Attester, i, offset, want)
			}
		case node.KindFinalityAggregate:
			aggs++
			if want := committeeAt(due, x, id.Subnet/s+1); offset != want {
				t.Fatalf("slot %d committee %d aggregate by %d at +%v, want +%v",
					id.Slot, id.Subnet, id.Attester, offset, want)
			}
		}
	}
	return attestations, aggs
}

// assertFCCommitteeCoverage: each committee's attestations reach its aggregator hosts within the
// committee's window B[i+1] − B[i]. Empty committees are skipped (no attestations to cover).
func assertFCCommitteeCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder,
	slot int, due time.Duration) {
	t.Helper()
	x, s := a.FinalityCommittees(), len(a.FinalitySubscribers)
	sp := a.Slots[slot]
	for c, refs := range sp.FinalityAggregators {
		subnet, i := c%s, c/s
		member := func(val int) bool {
			return sp.FinalityAttestationBuckets[subnet][a.FinalityPosition(val)] == i
		}
		if !slices.Contains(sp.FinalityAttestationBuckets[subnet], i) {
			continue
		}
		window := committeeAt(due, x, i+1) - committeeAt(due, x, i)
		got := rec.FinalityCommitteeCoverageAtDeadline(slot, subnet, member, aggHostNodes(refs), window)
		if got != 1.0 {
			t.Fatalf("slot %d committee %d coverage within %v = %v, want 1.0", slot, c, window, got)
		}
	}
}

// FC committees, X = 2 over 2 subnets (4 validators per (round, subnet) cell, 2 per committee):
// position-0 attestations publish at 0, position-1 attestations at 4.5s, each committee's
// aggregators at the end of its window (4.5s, then the 9s deadline).
// fc_attestation_offset_ms (5s) is ignored. The attestations still reach every member and every
// committee's aggregator host of the subnet, each committee's aggregators hold all its attestations
// in time, and each aggregate is sized to its committee, not the cell.
func TestFCCommitteesTiming(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		subnetOf := make([]int, 16)
		roundOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
			roundOf[v] = v % 2
		}
		const numSlots = 3
		a := segregatedFCAssignment(
			8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, numSlots)
		a.Params.FCCommitteesPerSubnetPerSlot = 2
		// Committee c: subnet c % 2, position c / 2. Hosts 3 and 2 are non-members.
		aggVals := []int{3, 2, 0, 5}
		for s := range a.Slots {
			a.Slots[s].FinalityAttestationBuckets = [][]int{{0, 1, 0, 1}, {1, 0, 0, 1}}
			for c, v := range aggVals {
				a.Slots[s].FinalityAggregators = append(a.Slots[s].FinalityAggregators,
					[]schedule.AttesterRef{{Node: v % 8, Val: v, Subnet: c % 2}})
			}
		}
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
			FCAttestationOffset:      5 * time.Second,
			RoundAggregationFraction: 75, FCCommittees: 2}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, clock, 4, dc)

		var mu sync.Mutex
		wireLen := map[aggKey]int{}
		orig := s.nodes[4].OnReceive
		s.nodes[4].OnReceive = func(r node.Received) {
			if fa, ok := r.Obj.(*pb.FinalityAggregate); ok && fa.Slot == 2 {
				b, err := proto.Marshal(fa)
				if err != nil {
					t.Errorf("marshal received aggregate: %v", err)
				}
				mu.Lock()
				wireLen[aggKey{int(fa.Subnet), int(fa.Origin)}] = len(b)
				mu.Unlock()
			}
			orig(r)
		}

		runStart := s.run(t, numSlots)

		const due = 9 * time.Second
		attestations, aggs := assertFCCommitteeTiming(t, a, clock, runStart, s.slotDur, due)
		if attestations != 8*numSlots || aggs != 4*numSlots {
			t.Fatalf("published %d attestations and %d aggregates, want %d and %d",
				attestations, aggs, 8*numSlots, 4*numSlots)
		}
		for slot := range numSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
			assertFCCommitteeCoverage(t, a, clock.Recorder, slot, due)
		}

		mu.Lock()
		defer mu.Unlock()
		for c, v := range aggVals {
			want := len(validator.MakeFinalityAggregate(2, c, v%8, 2, 0, []byte{0}).Payload)
			if got := wireLen[aggKey{c, v % 8}]; got != want {
				t.Fatalf("committee %d aggregate wire size = %d, want %d (2 members)",
					c, got, want)
			}
		}
	})
}

// FC committees end to end over simnet: simctl's committees fixture (X = 2, S = 3, one empty
// committee in the odd rounds) runs through RunNode, the path both backends take. Every attestation
// and aggregate lands on the committee schedule, each round reaches its subnet, each committee's
// aggregators hold its attestations by the end of its window, and the aggregates cover all.
func TestFCCommitteesFromSchedule(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a, err := schedule.Load(
			filepath.Join("..", "schedule", "testdata", "committees_schedule.json"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		a.Run = testRun()
		a.Run.DecoupledConsensus = config.DecoupledConsensus{Enabled: true,
			FCAttestationOffsetMs: 5000, RoundAggregationFraction: 75,
			FCCommitteesPerSubnetPerSlot: 2}
		nw := fleetNetsim(t, a, netsim.Config{N: a.Params.N, P: 6, Seed: 1,
			MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond})
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		runStart := runFleet(t, nw, a, clock)

		slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
		due := 75 * slotDur / 100
		attestations, aggs := assertFCCommitteeTiming(t, a, clock, runStart, slotDur, due)
		wantAggs := 0
		for _, sp := range a.Slots {
			for _, refs := range sp.FinalityAggregators {
				wantAggs += len(aggHostNodes(refs))
			}
		}
		fslots := a.Params.NumSlots / a.Params.AcSlotsPerFinalitySlot
		if want := a.Params.V * fslots; attestations != want || aggs != wantAggs {
			t.Fatalf("published %d attestations and %d aggregates, want %d and %d",
				attestations, aggs, want, wantAggs)
		}
		for slot := range a.Params.NumSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
			assertFCCommitteeCoverage(t, a, clock.Recorder, slot, due)
		}
		assertFCVotes(t, a, clock.Recorder)
		assertFullFCAggregates(t, a, clock.Recorder)
	})
}

// assertFCVotes: every FC attestation of finality slot f votes for the block of slot f·k − 1 (its
// proposer), and finality slot 0 votes the sentinel; every block arrives in time here.
func assertFCVotes(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder) {
	t.Helper()
	k := a.Params.AcSlotsPerFinalitySlot
	n := 0
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityAttestation {
			continue
		}
		n++
		want := -1
		if f := ar.ID.Slot / k; f > 0 {
			want = a.Slots[f*k-1].Proposer
		}
		if ar.VotedOrigin != want {
			t.Fatalf("FC attestation %+v votes %d, want %d", ar.ID, ar.VotedOrigin, want)
		}
	}
	if n == 0 {
		t.Fatal("no FC attestation arrivals")
	}
}

// assertFullFCAggregates: every attestation reaches its aggregators in time here, so every FC
// aggregate sets each bit of its committee, and no bit past it.
func assertFullFCAggregates(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder) {
	t.Helper()
	sizes := a.Node(0).FinalityCommitteeSizes
	for n, sp := range a.Slots {
		for c, refs := range sp.FinalityAggregators {
			want := make([]byte, (sizes[n][c]+7)/8)
			for i := range sizes[n][c] {
				want[i/8] |= 1 << (i % 8)
			}
			for _, host := range aggHostNodes(refs) {
				got := rec.Bits(metrics.FinalityAggregateID(n, c, host))
				if !bytes.Equal(got, want) {
					t.Fatalf("round %d committee %d aggregator %d bits = %08b, want %08b",
						n, c, host, got, want)
				}
			}
		}
	}
}

// A sized full run with a SPARSE base graph (peersP well below a subnet's subscriber
// count), so a publisher is not directly connected to all of its subnet's subscribers and
// genuinely depends on dialing a couple and letting the subnet mesh relay. Every published
// attestation must still reach exactly its subnet's subscribers (minus the publisher) and
// nobody else. Race-skipped (the flood overflows TSan's epoch, like the block N-node run).
func TestFullRunCoverageNoLeakage(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		// C=4 subnets, ~2 per node, so many attesters are NOT subscribers of the subnet
		// they attest and must dial in. peersP=6 ≪ ~8 subscribers/subnet ⇒ no direct
		// publisher→all-subscribers edge; coverage must come from the relay.
		a := genAssignment(16, 32, 4, 4, 2, 5, 42)
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, nil, rec, 6)

		s.run(t, 1)

		assertCoverageNoLeakage(t, a, rec, 0)
	})
}

// k>1: a node holding two of the slot's attesters on one subnet emits two distinct
// attestations, each fully disseminated to that subnet's subscribers.
func TestFullRunKGreaterThanOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// vals 0 and 4 both live on node 0 (val % 4) ⇒ k=2; node 0 is not a subscriber of
		// subnet 0, so it dials in.
		a := &schedule.Assignment{
			Params:            schedule.Params{N: 4, V: 8, C: 1, Sc: 2, SubnetCount: 64, SubnetsPerNode: 1, SubscribeFloor: 3, NumSlots: 1},
			SubnetSubscribers: [][]int{{1, 2, 3}},
			Slots: []schedule.SlotPlan{{
				Slot: 0,
				Committees: [][]schedule.AttesterRef{{
					{Node: 0, Val: 0, Subnet: 0, Position: 0},
					{Node: 0, Val: 4, Subnet: 0, Position: 1},
				}},
				SubnetOf: []int{0},
			}},
		}
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, nil, rec, 3)

		s.run(t, 1)

		assertCoverageNoLeakage(t, a, rec, 0)

		from0 := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindAttestation && ar.ID.Origin == 0 {
				from0[ar.ID.Attester] = true
			}
		}
		if len(from0) != 2 || !from0[0] || !from0[4] {
			t.Fatalf("node 0 attesters = %v, want {0,4} (k=2)", keys(from0))
		}
	})
}

// Determinism: the same seed in two fresh bubbles yields the same arrival identity set
// (who received which attestation, with which vote). Delays vary with gossipsub's
// non-seeded mesh selection, so only identities are compared.
func TestFullRunDeterministic(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	capture := func(t *testing.T) []metrics.Arrival {
		var got []metrics.Arrival
		synctest.Test(t, func(t *testing.T) {
			a := genAssignment(16, 24, 2, 6, 2, 5, 99)
			rec := metrics.NewRecorder()
			s := buildScenario(t, a, 4*time.Second, nil, rec, 6)
			s.run(t, 1)
			got = rec.Arrivals()
		})
		return got
	}
	var a1, a2 []metrics.Arrival
	t.Run("bubble1", func(t *testing.T) { a1 = capture(t) })
	t.Run("bubble2", func(t *testing.T) { a2 = capture(t) })
	if !equalArrivals(a1, a2) {
		t.Fatalf("non-deterministic: %d vs %d arrivals (or differing identities)", len(a1), len(a2))
	}
}

// equalArrivals compares the arrival identity sets (who received which attestation, with
// which vote). Absolute delays are not compared: gossipsub's mesh peer selection uses
// non-seeded randomness, so relay paths vary run to run; the set of arrivals does not.
func equalArrivals(a, b []metrics.Arrival) bool {
	key := func(x metrics.Arrival) [6]int {
		v := 0
		if x.VotedBlock() {
			v = 1
		}
		return [6]int{x.Node, x.ID.Slot, x.ID.Subnet, x.ID.Attester, x.ID.Origin, v}
	}
	ka := make([][6]int, len(a))
	kb := make([][6]int, len(b))
	for i, x := range a {
		ka[i] = key(x)
	}
	for i, x := range b {
		kb[i] = key(x)
	}
	cmp := func(x, y [6]int) int { return slices.Compare(x[:], y[:]) }
	slices.SortFunc(ka, cmp)
	slices.SortFunc(kb, cmp)
	return slices.Equal(ka, kb)
}

// Decoupled consensus without supernodes: no full-custody backbone, every node custodies 2 of 8
// columns and proposes in turn. Each proposer publishes the columns it does not custody by
// fanout; every column still reaches exactly its custodians, and every round's FC attestations
// their subnet.
func TestDecoupledWithoutSupernodesFromConfig(t *testing.T) {
	yaml := strings.NewReplacer(
		"super_node_fraction: 0.5", "super_node_fraction: 0",
		"data_columns: {num_columns: 8}", "data_columns: {num_columns: 8, custody_floor: 2}",
	).Replace(dcYAML)
	runConfig(t, yaml, func(t *testing.T, a *schedule.Assignment, clock *pubClock,
		_ time.Time) {
		if len(a.FullCustody) != 0 {
			t.Fatalf("full_custody = %v, want none", a.FullCustody)
		}
		fanout := false
		for slot := range a.Params.NumSlots {
			p := a.Slots[slot].Proposer
			fanout = fanout || len(a.Node(p).CustodyColumns) < a.NumColumns
			assertColumnCoverageNoLeakage(t, a, clock.Recorder, slot)
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
		}
		if !fanout {
			t.Fatal("every proposer custodies every column: the fanout path is not exercised")
		}
		if !slices.ContainsFunc(a.Slots, func(s schedule.SlotPlan) bool { return s.Proposer != 0 }) {
			t.Fatal("proposers do not rotate over the nodes")
		}
	})
}

// The block proposer follows schedule.json's per-slot schedule (supernodes in a real run),
// not slot%n: over a multi-slot run every block is published by exactly that slot's scheduled
// proposer and by no other node. This drives the same validator/driver code the Shadow binary
// runs, so the two backends propose identically.
func TestBlockProposerFollowsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		com := [][]schedule.AttesterRef{{
			{Node: 0, Val: 0, Subnet: 0, Position: 0},
			{Node: 1, Val: 1, Subnet: 0, Position: 1},
		}}
		// proposers 2 and 3 are neither attesters nor subscribers of subnet 0 — they only
		// publish the global block, so a pure cyclic rule (slot0->0, slot1->1) would differ.
		a := &schedule.Assignment{
			Params: schedule.Params{
				N: 4, V: 4, C: 1, Sc: 2, SubnetCount: 64,
				SubnetsPerNode: 1, SubscribeFloor: 2, NumSlots: 2,
			},
			SubnetSubscribers: [][]int{{0, 1}},
			Slots: []schedule.SlotPlan{
				{Slot: 0, Committees: com, SubnetOf: []int{0}, Proposer: 2},
				{Slot: 1, Committees: com, SubnetOf: []int{0}, Proposer: 3},
			},
		}
		tr := &timeTracer{}
		s := buildScenario(t, a, 4*time.Second, nil, tr, 3)

		runStart := s.run(t, 2)

		tr.mu.Lock()
		defer tr.mu.Unlock()
		got := map[int]int{} // slot -> origin
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindBlock {
				continue
			}
			if prev, ok := got[p.id.Slot]; ok {
				t.Fatalf("slot %d published twice (origins %d and %d)", p.id.Slot, prev, p.id.Origin)
			}
			got[p.id.Slot] = p.id.Origin
			// The scenario's runners publish at offset 200ms with no jitter — exactly there.
			wantAt := runStart.Add(time.Duration(p.id.Slot)*s.slotDur + 200*time.Millisecond)
			if !p.at.Equal(wantAt) {
				t.Fatalf("slot %d block published at %v, want %v (slotStart+offset)", p.id.Slot, p.at, wantAt)
			}
		}
		if want := map[int]int{0: 2, 1: 3}; got[0] != want[0] || got[1] != want[1] || len(got) != 2 {
			t.Fatalf("block proposers = %v, want %v (schedule, not slot%%n)", got, want)
		}
	})
}

// With jitter on, every block publish lands in [slotStart+offset, slotStart+offset+jitter),
// and the draw is a pure function of (seed, node, slot): two identical fleets publish at
// identical instants (the per-slot setup goroutines must not affect it).
func TestBlockPublishJitterWindow(t *testing.T) {
	const offset, jitter = time.Second, 2 * time.Second
	run := func(t *testing.T) map[int]time.Duration { // slot -> publish offset into the slot
		t.Helper()
		var pubs map[int]time.Duration
		synctest.Test(t, func(t *testing.T) {
			a := &schedule.Assignment{
				Params: schedule.Params{N: 2, Seed: 1, NumSlots: 4},
				Run:    testRun(),
			}
			a.Run.OffsetMs, a.Run.JitterMs = int(offset/time.Millisecond), int(jitter/time.Millisecond)
			nw, err := netsim.New(netsim.Config{
				N: 2, P: 1, Seed: 1,
				MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("netsim: %v", err)
			}
			t.Cleanup(nw.Close)
			attachPeers(a, nw)

			tr := &timeTracer{}
			runStart := runFleet(t, nw, a, tr)

			tr.mu.Lock()
			defer tr.mu.Unlock()
			pubs = map[int]time.Duration{}
			for _, p := range tr.pubs {
				if p.id.Kind != node.KindBlock {
					continue
				}
				slotStart := runStart.Add(time.Duration(p.id.Slot) * 12 * time.Second)
				pubs[p.id.Slot] = p.at.Sub(slotStart)
			}
			if len(pubs) != 4 {
				t.Fatalf("got %d block publishes, want 4", len(pubs))
			}
			for slot, at := range pubs {
				if at < offset || at >= offset+jitter {
					t.Fatalf("slot %d published %v into the slot, want [%v, %v)", slot, at, offset, offset+jitter)
				}
			}
		})
		return pubs
	}
	if first, second := run(t), run(t); !maps.Equal(first, second) {
		t.Fatalf("same seed drew different jitter: %v vs %v", first, second)
	}
}

// epbsPTCAssignment extends oneCommitteeColumns with a PTC draw: ptcVoters (one validator
// each, val == node) vote payload timeliness on the global topic. The proposer (node 0) may
// be among them — its self-case (it never self-receives payload or columns) is part of the
// contract under test.
func epbsPTCAssignment(n int, attesters, ptcVoters []int, numColumns int) *schedule.Assignment {
	a := oneCommitteeColumns(n, attesters, numColumns)
	refs := make([]schedule.AttesterRef, len(ptcVoters))
	for i, nd := range ptcVoters {
		refs[i] = schedule.AttesterRef{Node: nd, Val: nd}
	}
	a.Params.PTCSize = len(ptcVoters)
	a.Slots[0].PTCVoters = refs
	return a
}

// dropPayloadTo installs a test-only OnReceive filter on node victim that holds back the
// execution payload (mirroring dropColumnTo) — so the victim never records payload-seen.
func dropPayloadTo(s *scenario, victim int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindExecutionPayload {
			return
		}
		orig(rec)
	}
}

// dropConsensusBlockTo holds back the ePBS consensus block from node victim — the "no block
// seen ⇒ no PTC vote" case (the ePBS twin of buildScenario's suppressBlock knob, which only
// drops the legacy Block kind).
func dropConsensusBlockTo(s *scenario, victim int) {
	nd := s.nodes[victim]
	orig := nd.OnReceive
	nd.OnReceive = func(rec node.Received) {
		if rec.Kind == node.KindConsensusBlock {
			return
		}
		orig(rec)
	}
}

// ptcKey identifies one published PTC vote across its arrivals (val rides Attester, the
// publisher rides Origin — the AC-vote identity shape).
type ptcKey struct{ val, origin int }

// assertPTCVoteCoverage checks the global-topic invariant: each scheduled member's PTC vote
// reaches every node except its publisher, exactly once (N−1 coverage, no leak, no dup).
func assertPTCVoteCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[ptcKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindPTCVote || ar.ID.Slot != slot {
			continue
		}
		k := ptcKey{ar.ID.Attester, ar.ID.Origin}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for _, r := range a.Slots[slot].PTCVoters {
		recvd := got[ptcKey{r.Val, r.Node}]
		for nd := range a.Params.N {
			want := 1
			if nd == r.Node {
				want = 0 // the publisher's own loopback is skipped
			}
			if recvd[nd] != want {
				t.Fatalf("PTC vote val %d origin %d at node %d: got %d arrivals, want %d",
					r.Val, r.Node, nd, recvd[nd], want)
			}
		}
	}
}

// Happy path: every PTC member (the proposer included — the self-case) votes present, and
// each vote reaches every other node exactly once.
func TestEPBSPTCVoteCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (all members saw payload + columns)", got)
		}
	})
}

// With no blob data the payload carries no columns: none are published, and every PTC member
// votes present on the payload alone (there is no custody to wait for).
func TestEPBSPTCNoBlobData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		zero := 0
		s := buildScenarioBlobs(t, a, 4*time.Second, nil, rec, 3, true, false, nil,
			epbsParams(), &zero)

		s.run(t, 1)

		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindColumn {
				t.Fatalf("column arrival %+v with no blob data", ar.ID)
			}
		}
		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0 (payload seen, no custody)", got)
		}
	})
}

// A held-back payload flips exactly its victim's vote to present=false — the vote still
// publishes (the consensus block was seen), it just reports the payload missing.
func TestEPBSPTCPayloadHeldBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())
		dropPayloadTo(s, 1)

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got, want := rec.FractionVotedPTC(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v (one member missed the payload)", got, want)
		}
	})
}

// No consensus block seen ⇒ no PTC vote at all (spec: nothing to attest to); the other
// members still publish.
func TestEPBSPTCNoBlockNoVote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildEPBSScenario(t, a, 4*time.Second, nil, rec, 3, epbsParams())
		dropConsensusBlockTo(s, 1)

		s.run(t, 1)

		voters := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindPTCVote {
				voters[ar.ID.Origin] = true
			}
		}
		if voters[1] {
			t.Fatal("node 1 published a PTC vote without seeing the consensus block")
		}
		if !voters[2] || !voters[3] {
			t.Fatalf("PTC votes seen from origins %v, want 2 and 3", voters)
		}
	})
}

// ptcPublishes runs one slot of the PTC fixture (members 0..3, proposer 0 included) and
// returns the publish instant of each member's PTC vote, the payload publish instant, the
// slot start and the recorder. hold is applied to the scenario before it runs.
func ptcPublishes(t *testing.T, hold func(*scenario)) (map[int]time.Time, time.Time, time.Time,
	*metrics.Recorder) {
	t.Helper()
	a := epbsPTCAssignment(4, []int{1, 2, 3}, []int{0, 1, 2, 3}, 2)
	clock := &pubClock{Recorder: metrics.NewRecorder(), at: map[metrics.MsgID]time.Time{}}
	s := buildEPBSScenario(t, a, 4*time.Second, nil, clock, 3, epbsParams())
	if hold != nil {
		hold(s)
	}
	runStart := s.run(t, 1)
	votes := map[int]time.Time{}
	var payload time.Time
	for id, at := range clock.at {
		switch id.Kind {
		case node.KindPTCVote:
			votes[id.Origin] = at
		case node.KindExecutionPayload:
			payload = at
		}
	}
	return votes, payload, runStart, clock.Recorder
}

// A PTC member votes as soon as it holds the block, the payload and its custody columns —
// right after the payload, long before the due. The proposer votes at its own payload instant.
func TestEPBSPTCVotesOnPayloadArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, payload, runStart, rec := ptcPublishes(t, nil)
		due := runStart.Add(epbsParams().PTCDue)
		if len(votes) != 4 {
			t.Fatalf("%d PTC votes published, want 4", len(votes))
		}
		if !votes[0].Equal(payload) {
			t.Fatalf("proposer voted at %v, want its payload instant %v", votes[0], payload)
		}
		for origin, at := range votes {
			if at.Before(payload) || !at.Before(payload.Add(time.Second)) || !at.Before(due) {
				t.Fatalf("member %d voted at +%v, want within 1s after the payload (+%v)",
					origin, at.Sub(runStart), payload.Sub(runStart))
			}
		}
		if got := rec.FractionVotedPTC(0); got != 1.0 {
			t.Fatalf("FractionVotedPTC = %v, want 1.0", got)
		}
	})
}

// A member that never gets the payload votes at the due, present=false; the rest vote early.
func TestEPBSPTCNoPayloadVotesAtDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, payload, runStart, rec := ptcPublishes(t, func(s *scenario) { dropPayloadTo(s, 1) })
		due := runStart.Add(epbsParams().PTCDue)
		if !votes[1].Equal(due) {
			t.Fatalf("member 1 (no payload) voted at +%v, want the due +%v",
				votes[1].Sub(runStart), due.Sub(runStart))
		}
		for _, origin := range []int{0, 2, 3} {
			if !votes[origin].Before(payload.Add(time.Second)) {
				t.Fatalf("member %d voted at +%v, want right after the payload", origin,
					votes[origin].Sub(runStart))
			}
		}
		if got, want := rec.FractionVotedPTC(0), 3.0/4.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v", got, want)
		}
	})
}

// A member missing a custody column waits for it: it votes at the due, present=false.
func TestEPBSPTCMissingColumnVotesAtDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		votes, _, runStart, rec := ptcPublishes(t, func(s *scenario) { dropColumnTo(s, 2, 0) })
		if due := runStart.Add(epbsParams().PTCDue); !votes[2].Equal(due) {
			t.Fatalf("member 2 (missing column 0) voted at +%v, want the due +%v",
				votes[2].Sub(runStart), due.Sub(runStart))
		}
		if got, want := rec.FractionVotedPTC(0), 3.0/4.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v", got, want)
		}
	})
}

// decoupledPTCAssignment is decoupledACAssignment plus a PTC draw: PTC is an ePBS send-path
// knob, orthogonal to the phase, so AC and PTC membership coexist in one plan.
func decoupledPTCAssignment(n int, acVoters, ptcVoters []int, numColumns int) *schedule.Assignment {
	a := decoupledACAssignment(n, acVoters, numColumns)
	refs := make([]schedule.AttesterRef, len(ptcVoters))
	for i, nd := range ptcVoters {
		refs[i] = schedule.AttesterRef{Node: nd, Val: nd}
	}
	a.Params.PTCSize = len(ptcVoters)
	a.Slots[0].PTCVoters = refs
	return a
}

// PTC votes ride the decoupled phase unchanged: attestation emit is off and the AC vote
// replaces it, but the ePBS PTC deadline still fires and its votes still flood. The held-back
// custody column is the point — under ePBS the AC vote gates on the consensus block alone
// (TestEPBSDecoupledACVoteGateOff), so the DA check it dropped has to reappear here, in the
// victim's payload_present bit.
func TestEPBSDecoupledPTCVote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := decoupledPTCAssignment(4, []int{1, 2, 3}, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildScenarioWith(t, a, 4*time.Second, nil, rec, 3,
			false, false, &driver.DecoupledParams{AcSlotsPerFinalitySlot: 1}, epbsParams())
		dropColumnTo(s, 1, 0)

		s.run(t, 1)

		assertPTCVoteCoverage(t, a, rec, 0)
		if got := rec.FractionVotedACVote(0); got != 1.0 {
			t.Fatalf("FractionVotedACVote = %v, want 1 (ePBS: consensus-block-only gate)", got)
		}
		if got, want := rec.FractionVotedPTC(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedPTC = %v, want %v (one member missed a custody column)", got, want)
		}
	})
}

// segregatedAggAssignment builds a segregated assignment focused on the round aggregate: V
// validators with subnetOf = val % fs (host = val % N — every attestation stays on its host's own
// subnet under the evens/odds partitions used here, so the only dials are aggregator pre-joins)
// and roundOf = (val / fs) % k (every (round, subnet) cell populated). slotAggs[slot][subnet]
// lists the aggregator VALIDATOR ids per slot (empty slots carry empty per-subnet lists).
func segregatedAggAssignment(n, v, k int, subnets [][]int, slotAggs [][][]int, numSlots int) *schedule.Assignment {
	fs := len(subnets)
	subnetOf := make([]int, v)
	roundOf := make([]int, v)
	for val := range subnetOf {
		subnetOf[val] = val % fs
		roundOf[val] = (val / fs) % k
	}
	aggs := make([][][]int, numSlots)
	for s := range aggs {
		if s < len(slotAggs) && slotAggs[s] != nil {
			aggs[s] = slotAggs[s]
		} else {
			aggs[s] = make([][]int, fs)
		}
	}
	return segregatedFCAssignment(n, k, subnets, subnetOf, roundOf, aggs, 0, numSlots)
}

// assertRoundAggregateCoverage: each of AC slot `slot`'s aggregator HOSTS publishes ONE distinct
// aggregate on the global topic, reaching every node except itself exactly once — the base
// assertion re-keyed to the per-slot draw.
func assertRoundAggregateCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[aggKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityAggregate || ar.ID.Slot != slot {
			continue
		}
		k := aggKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for subnet, refs := range a.Slots[slot].FinalityAggregators {
		for _, agg := range aggHostNodes(refs) {
			recvd := got[aggKey{subnet, agg}]
			for nd := range a.Params.N {
				want := 1
				if nd == agg {
					want = 0 // the aggregator published it; its own loopback is skipped
				}
				if recvd[nd] != want {
					t.Fatalf("round aggregate slot %d subnet %d agg %d node %d: got %d, want %d",
						slot, subnet, agg, nd, recvd[nd], want)
				}
			}
		}
	}
}

// Round aggregates publish on the global topic every AC slot, each reaching N−1, and each is
// sized to its (round, subnet) CELL population — validators_per_round_subnet[s%k][subnet], not
// the subnet's whole draw count (here cell = 2 vs subnet total 4: a wrong source doubles the
// bitfield). One aggregator per subnet is a NON-member (vals 3 and 2 — hosts on the opposite
// partition), exercising the per-slot pre-join Subscribe. Measured on a settled slot (2).
// Publishes land at exactly slotStart(2) + roundAggFraction%·slotDur = runStart + 24s + 8.04s —
// the per-AC-slot deadline arithmetic (a per-fslot deadline would land at 67%·k·12s instead).
func TestSegregatedRoundAggregateCoverageAndCellSize(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		aggs := [][]int{{0, 3}, {1, 2}} // per subnet, drawn fresh-but-identical each slot
		a := segregatedAggAssignment(8, 8, 2,
			[][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, [][][]int{aggs, aggs, aggs, aggs, aggs}, 5)
		rec, tr := metrics.NewRecorder(), &timeTracer{}
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, fanoutTracer{rec, tr}, 4, dc)

		// Capture the wire size of each slot-2 aggregate at node 4 (a non-aggregator member that
		// receives all of them on the global topic); proto3 re-marshal is canonical.
		var mu sync.Mutex
		wireLen := map[aggKey]int{} // (subnet, aggregator origin) → marshaled bytes
		orig := s.nodes[4].OnReceive
		s.nodes[4].OnReceive = func(r node.Received) {
			if fa, ok := r.Obj.(*pb.FinalityAggregate); ok && fa.Slot == 2 {
				b, err := proto.Marshal(fa)
				if err != nil {
					t.Errorf("marshal received aggregate: %v", err)
				}
				mu.Lock()
				wireLen[aggKey{int(fa.Subnet), int(fa.Origin)}] = len(b)
				mu.Unlock()
			}
			orig(r)
		}

		runStart := s.run(t, 5)

		assertRoundAggregateCoverage(t, a, rec, 2)
		assertRoundAggregateCoverage(t, a, rec, 3) // the next round floods independently

		// 4 aggregators per slot, each reaching N−1 = 7 ⇒ 28 arrivals for slot 2.
		got := 0
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAggregate && ar.ID.Slot == 2 {
				got++
			}
		}
		if want := 4 * (a.Params.N - 1); got != want {
			t.Fatalf("round aggregate arrivals (slot 2) = %d, want %d", got, want)
		}

		// Cell-scaled size: slot 2 is round 0, so the bitfield covers the (0, subnet) cell only.
		mu.Lock()
		defer mu.Unlock()
		for subnet, refs := range a.Slots[2].FinalityAggregators {
			cell := a.ValidatorsPerRoundSubnet[0][subnet] // slot 2 % k=2 ⇒ round 0
			if cell == a.ValidatorsPerSubnet[subnet] {
				t.Fatalf("fixture drifted: cell %d == subnet total — size source indistinguishable", cell)
			}
			for _, agg := range aggHostNodes(refs) {
				want := len(validator.MakeFinalityAggregate(2, subnet, agg, cell, 0,
					make([]byte, (cell+7)/8)).Payload)
				if got := wireLen[aggKey{subnet, agg}]; got != want {
					t.Fatalf("round aggregate subnet %d agg %d wire size = %d bytes, want %d (cell=%d)",
						subnet, agg, got, want, cell)
				}
			}
		}

		wantAt := runStart.Add(24*time.Second + 67*12*time.Second/100)
		aggsSeen := 0
		tr.mu.Lock()
		defer tr.mu.Unlock()
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindFinalityAggregate || p.id.Slot != 2 {
				continue
			}
			aggsSeen++
			if !p.at.Equal(wantAt) {
				t.Fatalf("round aggregate %+v published at %v, want %v", p.id, p.at, wantAt)
			}
		}
		if want := 4; aggsSeen != want { // 2 subnets × 2 aggregator hosts, one aggregate each
			t.Fatalf("round aggregate publishes (slot 2) = %d, want %d", aggsSeen, want)
		}
	})
}

// A NON-member aggregator for AC slot s pre-joins the subnet during slot s−1 (dial + Subscribe) and
// holds ALL of the round's attestations by its deadline; a member node that neither aggregates nor
// fans out dials nothing during the run. Only slot 2 carries aggregators here, isolating the
// per-slot pre-join window.
func TestSegregatedRoundAggregatePreJoin(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		// 12 nodes, 2 member subnets of 6; slot 2's aggregator vals {1} and {2} — val 1 (host 1,
		// odd) aggregates subnet 0, val 2 (host 2, even) aggregates subnet 1: both foreign.
		subnets := [][]int{{0, 2, 4, 6, 8, 10}, {1, 3, 5, 7, 9, 11}}
		a := segregatedAggAssignment(12, 12, 2, subnets,
			[][][]int{nil, nil, {{1}, {2}}, nil, nil}, 5)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 4, dc)
		recorders := make([]*dialRecorder, len(s.nodes))
		for i, nd := range s.nodes {
			recorders[i] = &dialRecorder{inner: nd.Network}
			nd.Network = recorders[i]
		}

		runStart := s.run(t, 5)

		// Aggregator host 1 pre-joined extra subnet-0 members during slot 1 (the slot before its
		// round); node 4 (a member, never an aggregator, attests only on its own subnet) dialed
		// nothing during the run.
		aggDials := recorders[1].after(runStart)
		if len(aggDials) == 0 {
			t.Fatal("aggregator 1 dialed no extra peers during the run — pre-join missing")
		}
		for _, peer := range aggDials {
			if !slices.Contains(subnets[0], peer) {
				t.Fatalf("aggregator 1 pre-join dialed %d, want a subnet-0 member", peer)
			}
		}
		if d := recorders[4].after(runStart); len(d) != 0 {
			t.Fatalf("non-aggregator 4 dialed %v during the run, want none", d)
		}

		// The pre-join Subscribe collected the round's attestations: host 1 (NOT a member of subnet
		// 0) received every subnet-0 attestation of slot 2 — round 0's cell, the aggregator's whole
		// job.
		got := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == 2 && ar.ID.Subnet == 0 && ar.Node == 1 {
				got[ar.ID.Attester] = true
			}
		}
		for val, subnet := range a.FinalitySubnetOf {
			if subnet == 0 && a.FinalityRoundOf[val] == 0 && !got[val] {
				t.Fatalf("aggregator host 1 missing slot-2 subnet-0 attestation of val %d "+
					"(got %v)", val, keys(got))
			}
		}
	})
}

// A host aggregating the SAME subnet in consecutive rounds keeps the subscription across the
// boundary: round s's teardown (its aggregation deadline) overlaps round s+1's live pre-join,
// and dropFinality's sparing must not drop what the next round still lists — under segregation
// this overlap happens every slot, so it is pinned explicitly.
func TestSegregatedConsecutiveRoundsSameSubnetKeepsSubscription(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		subnets := [][]int{{0, 2, 4, 6, 8, 10}, {1, 3, 5, 7, 9, 11}}
		// Host 1 (foreign to subnet 0) aggregates subnet 0 in BOTH slots 2 and 3.
		a := segregatedAggAssignment(12, 12, 2, subnets,
			[][][]int{nil, nil, {{1}, {2}}, {{1}, {4}}, nil}, 5)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 4, dc)

		s.run(t, 5)

		// Host 1 holds EVERY subnet-0 attestation of both rounds: slot 2 (round 0) and slot 3
		// (round 1). Slot 3's attestations arrive AFTER slot 2's teardown fired — only the sparing
		// keeps them coming.
		for _, slot := range []int{2, 3} {
			got := map[int]bool{}
			for _, ar := range rec.Arrivals() {
				if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == slot && ar.ID.Subnet == 0 && ar.Node == 1 {
					got[ar.ID.Attester] = true
				}
			}
			for val, subnet := range a.FinalitySubnetOf {
				if subnet == 0 && a.FinalityRoundOf[val] == slot%2 && !got[val] {
					t.Fatalf("host 1 missing slot-%d subnet-0 attestation of val %d (got %v)",
						slot, val, keys(got))
				}
			}
		}
		// And it published both rounds' aggregates.
		assertRoundAggregateCoverage(t, a, rec, 2)
		assertRoundAggregateCoverage(t, a, rec, 3)
	})
}

// segregatedFCAssignment builds an N-node decoupled assignment focused on the finality chain:
// the given finality-subnet member partition, and the per-validator draws: roundOf joins subnetOf
// (V = len(subnetOf); v's host is v % N), the (round, subnet) cell counts are accumulated from the
// two, and aggregators — slotAggs[slot][subnet] = validator ids — ride EVERY slot (each AC slot is
// a round). slotAggs may be nil (no aggregation phase: isolates the attestation).
func segregatedFCAssignment(
	n, k int, subnets [][]int, subnetOf, roundOf []int, slotAggs [][][]int, proposer, numSlots int,
) *schedule.Assignment {
	vps := make([]int, len(subnets))
	for _, s := range subnetOf {
		vps[s]++
	}
	vprs := make([][]int, k)
	for r := range vprs {
		vprs[r] = make([]int, len(subnets))
	}
	for v, s := range subnetOf {
		vprs[roundOf[v]][s]++
	}
	slots := make([]schedule.SlotPlan, numSlots)
	for s := range slots {
		slots[s] = schedule.SlotPlan{Slot: s, Proposer: proposer}
		if slotAggs != nil {
			refs := make([][]schedule.AttesterRef, len(subnets))
			for subnet, vals := range slotAggs[s] {
				for pos, v := range vals {
					refs[subnet] = append(refs[subnet],
						schedule.AttesterRef{Node: v % n, Val: v, Subnet: subnet, Position: pos})
				}
			}
			slots[s].FinalityAggregators = refs
		}
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: len(subnetOf), AcSlotsPerFinalitySlot: k, FsSubnets: len(subnets), NumSlots: numSlots,
		},
		FinalitySubscribers:      subnets,
		FinalitySubnetOf:         subnetOf,
		ValidatorsPerSubnet:      vps,
		FinalityRoundOf:          roundOf,
		ValidatorsPerRoundSubnet: vprs,
		Slots:                    slots,
	}
}

// segFattExpectedReceivers is the expected receiver set of validator val's round attestation in AC
// slot `slot`: the stable members of its drawn subnet ∪ THAT SLOT's aggregator host nodes for the
// subnet ∪ the NEXT slot's aggregator hosts — those pre-join (Subscribe) at beginSlot(slot), before
// the attestation publishes at +fc_attestation_offset, so they hear the current round's tail by
// construction (the per-slot cadence's inherent overlap). Minus the publishing host when it is in
// the set. With FC committees the hosts of every committee on the subnet count: each holds the
// subnet until the deadline.
func segFattExpectedReceivers(a *schedule.Assignment, slot, val int) map[int]bool {
	subnet := a.FinalitySubnetOf[val]
	want := map[int]bool{}
	for _, nd := range a.FinalitySubscribers[subnet] {
		want[nd] = true
	}
	for s := slot; s <= slot+1 && s < len(a.Slots); s++ {
		for c, refs := range a.Slots[s].FinalityAggregators {
			if c%len(a.FinalitySubscribers) != subnet {
				continue
			}
			for _, r := range refs {
				want[r.Node] = true
			}
		}
	}
	delete(want, val%a.Params.N)
	return want
}

// assertRoundAttestationCoverage checks the segregation invariant for AC slot `slot`: ONLY
// validators whose round is slot % k have attestations there, and each reaches exactly
// segFattExpectedReceivers — no missing, no dup, no leak, no out-of-round attestation.
func assertRoundAttestationCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder,
	slot int) {
	t.Helper()
	k := a.Params.AcSlotsPerFinalitySlot
	got := map[fattKey]map[int]bool{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindFinalityAttestation || ar.ID.Slot != slot {
			continue
		}
		if a.FinalityRoundOf[ar.ID.Attester] != slot%k {
			t.Fatalf("slot %d carries an attestation from val %d of round %d (want only round %d)",
				slot, ar.ID.Attester, a.FinalityRoundOf[ar.ID.Attester], slot%k)
		}
		key := fattKey{ar.ID.Subnet, ar.ID.Attester}
		if got[key] == nil {
			got[key] = map[int]bool{}
		}
		if got[key][ar.Node] {
			t.Fatalf("duplicate round attestation subnet %d val %d at node %d",
				key.subnet, key.val, ar.Node)
		}
		got[key][ar.Node] = true
	}
	for val, subnet := range a.FinalitySubnetOf {
		g := got[fattKey{subnet, val}]
		if a.FinalityRoundOf[val] != slot%k {
			if g != nil {
				t.Fatalf("val %d (round %d) attested in slot %d", val, a.FinalityRoundOf[val], slot)
			}
			continue
		}
		want := segFattExpectedReceivers(a, slot, val)
		for rcv := range g {
			if !want[rcv] {
				t.Fatalf("round attestation subnet %d val %d leaked to %d", subnet, val, rcv)
			}
		}
		if len(g) != len(want) {
			t.Fatalf("round attestation subnet %d val %d: got %d receivers %v, want %d %v",
				subnet, val, len(g), keys(g), len(want), keys(want))
		}
	}
}

// In AC slot s, ONLY the validators whose drawn round is s % k emit finality attestations — each on
// its validator's drawn subnet, reaching exactly the subnet's other members — and over one full
// finality slot (k AC slots) every validator attests exactly once. Both rounds populate both
// subnets here, so each slot carries a member publish and a fan-out publish per node.
func TestSegregatedRoundAttestationCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 8 nodes, member partition evens/odds. V=16, host = v%8; vals 0..7 attest on subnet 0,
		// vals 8..15 subnet 1; round = val % 2 ⇒ every (round, subnet) cell holds 4 validators.
		subnetOf := make([]int, 16)
		roundOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
			roundOf[v] = v % 2
		}
		a := segregatedFCAssignment(
			8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, 2)
		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 4, dc)

		s.run(t, 2) // one full finality slot = rounds 0 and 1

		assertRoundAttestationCoverage(t, a, rec, 0)
		assertRoundAttestationCoverage(t, a, rec, 1)

		// Over the finality slot every validator's attestation shows up in EXACTLY its round's
		// slot.
		attestedIn := map[int][]int{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind != node.KindFinalityAttestation {
				continue
			}
			if !slices.Contains(attestedIn[ar.ID.Attester], ar.ID.Slot) {
				attestedIn[ar.ID.Attester] = append(attestedIn[ar.ID.Attester], ar.ID.Slot)
			}
		}
		for val, round := range roundOf {
			if !slices.Equal(attestedIn[val], []int{round}) {
				t.Fatalf("val %d attested in slots %v, want exactly its round slot [%d]",
					val, attestedIn[val], round)
			}
		}

		// Per slot: 4 member attestations reach 3, 4 fan-out attestations reach 4 ⇒ 28 arrivals
		// each.
		for slot := range 2 {
			want := 0
			for val := range a.FinalitySubnetOf {
				if roundOf[val] == slot%2 {
					want += len(segFattExpectedReceivers(a, slot, val))
				}
			}
			if want != 28 {
				t.Fatalf("fixture drifted: slot %d expected-receiver total = %d, want 28", slot, want)
			}
			got := 0
			for _, ar := range rec.Arrivals() {
				if ar.ID.Kind == node.KindFinalityAttestation && ar.ID.Slot == slot {
					got++
				}
			}
			if got != want {
				t.Fatalf("slot %d round attestation arrivals = %d, want %d", slot, got, want)
			}
		}
	})
}

// pubClock is a Recorder that also keeps each publish instant (the Recorder keeps only delays).
type pubClock struct {
	*metrics.Recorder
	mu sync.Mutex
	at map[metrics.MsgID]time.Time
}

func (c *pubClock) OnPublish(p metrics.Publish) {
	c.Recorder.OnPublish(p)
	c.mu.Lock()
	c.at[p.ID] = p.At
	c.mu.Unlock()
}

// Staggered FC attestations: each validator publishes at round start + its drawn bucket × step, not
// in one burst — and the round coverage is unchanged.
func TestSegregatedStaggeredFCAttestations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// TestSegregatedRoundAttestationCoverage's fixture: 4 validators per (round,
		// subnet) cell.
		subnetOf := make([]int, 16)
		roundOf := make([]int, 16)
		for v := range subnetOf {
			subnetOf[v] = v / 8
			roundOf[v] = v % 2
		}
		a := segregatedFCAssignment(
			8, 2, [][]int{{0, 2, 4, 6}, {1, 3, 5, 7}}, subnetOf, roundOf, nil, 0, 2)
		for s := range a.Slots {
			buckets := [][]int{{s % 3, 1, 2, 0}, {2, 0, 1, s % 3}}
			a.Slots[s].FinalityAttestationBuckets = buckets
		}
		// FCAttestationOffset (5s) must be ignored: every attestation lands on its bucket
		// instead.
		const step = time.Second
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
			FCAttestationOffset:      5 * time.Second,
			RoundAggregationFraction: 67, FCAttestationStaggerStep: step}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, clock, 4, dc)
		runStart := s.run(t, 2)

		published, offsets := 0, map[time.Duration]bool{}
		for id, at := range clock.at {
			if id.Kind != node.KindFinalityAttestation {
				continue
			}
			published++
			pos := a.FinalityPosition(id.Attester)
			bucket := a.Slots[id.Slot].FinalityAttestationBuckets[id.Subnet][pos]
			offset := at.Sub(runStart.Add(time.Duration(id.Slot) * s.slotDur))
			want := time.Duration(bucket) * step
			if offset < want || offset >= want+driver.FCAttestationJitter {
				t.Fatalf("slot %d val %d published at +%v, want bucket %d in [+%v, +%v)",
					id.Slot, id.Attester, offset, bucket, want,
					want+driver.FCAttestationJitter)
			}
			offsets[want] = true
		}
		if published != 16 || len(offsets) != 3 {
			t.Fatalf("published %d FC attestations over %d offsets, want 16 over 3",
				published, len(offsets))
		}
		assertRoundAttestationCoverage(t, a, clock.Recorder, 0)
		assertRoundAttestationCoverage(t, a, clock.Recorder, 1)
	})
}

// Staggered finality attestations end to end: simctl's staggered fixture (drawn buckets
// 0..2) runs through RunNode, the path both backends take. Every validator publishes once per fslot
// at its slot start + bucket × step (fc_attestation_offset_ms is ignored), each round reaches its
// subnet, the attestations reach the slot's aggregators before the round deadline, and the
// aggregates cover all.
func TestStaggeredFCAttestationsFromSchedule(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a, err := schedule.Load(
			filepath.Join("..", "schedule", "testdata", "staggered_schedule.json"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		a.Run = testRun()
		a.Run.DecoupledConsensus = config.DecoupledConsensus{Enabled: true,
			FCAttestationOffsetMs: 5000, RoundAggregationFraction: 75,
			FCAttestationStagger: true, FCAttestationStaggerTailMs: 2000,
			FCAttestationStaggerStepMs: 1000}
		nw := fleetNetsim(t, a, netsim.Config{N: a.Params.N, P: 6, Seed: 1,
			MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond})
		clock := &pubClock{Recorder: metrics.NewRecorder(),
			at: map[metrics.MsgID]time.Time{}}
		runStart := runFleet(t, nw, a, clock)

		const step = time.Second
		slotDur := time.Duration(a.Run.SlotDurationSeconds) * time.Second
		published, offsets := 0, map[time.Duration]bool{}
		for id, at := range clock.at {
			if id.Kind != node.KindFinalityAttestation {
				continue
			}
			published++
			pos := a.FinalityPosition(id.Attester)
			bucket := a.Slots[id.Slot].FinalityAttestationBuckets[id.Subnet][pos]
			offset := at.Sub(runStart.Add(time.Duration(id.Slot) * slotDur))
			want := time.Duration(bucket) * step
			if offset < want || offset >= want+driver.FCAttestationJitter {
				t.Fatalf("slot %d val %d published at +%v, want bucket %d in [+%v, +%v)",
					id.Slot, id.Attester, offset, bucket, want,
					want+driver.FCAttestationJitter)
			}
			offsets[want] = true
		}
		fslots := a.Params.NumSlots / a.Params.AcSlotsPerFinalitySlot
		if want := a.Params.V * fslots; published != want || len(offsets) != 3 {
			t.Fatalf("published %d FC attestations over %d offsets, want %d over 3",
				published, len(offsets), want)
		}

		// due − last bucket is the smallest budget any attestation has before the deadline.
		last := time.Duration(a.MaxFinalityAttestationBucket()) * step
		budget := 75*slotDur/100 - last
		for slot := range a.Params.NumSlots {
			assertRoundAttestationCoverage(t, a, clock.Recorder, slot)
			assertRoundAggregateCoverage(t, a, clock.Recorder, slot)
			for subnet, refs := range a.Slots[slot].FinalityAggregators {
				aggs := aggHostNodes(refs)
				got := clock.FinalityCoverageAtDeadline(slot, subnet, aggs, budget)
				if got != 1.0 {
					t.Fatalf("FinalityCoverageAtDeadline(slot %d, subnet %d) = %v, "+
						"want 1.0", slot, subnet, got)
				}
			}
		}
	})
}

// sizedSegregatedAssignment is the sized decoupled box (N=16, V=32, ac_vote_size=8, k=2,
// fs_subnets=2, finality_attestation_aggregators=2, num_columns=8, 5 slots) with the per-validator
// round draw (so AC slot s carries only round-(s%k) attestations) and an aggregator draw on EVERY
// slot. The test asserts the seed avoids the degenerate shapes
// (empty cells, no foreign aggregator).
func sizedSegregatedAssignment(seed uint64) *schedule.Assignment {
	const n, v, acVoteSize, k, fsSubnets, attAggs, numColumns, numSlots = 16, 32, 8, 2, 2, 2, 8, 5
	full := []int{0, 1, 2, 3}
	allNodes := make([]int, n)
	for i := range allNodes {
		allNodes[i] = i
	}
	cols := make([][]int, numColumns)
	for c := range cols {
		cols[c] = allNodes
	}
	subnets := make([][]int, fsSubnets)
	for i := range n {
		subnets[i%fsSubnets] = append(subnets[i%fsSubnets], i)
	}
	// The two independent validator draws: attesting subnet and round; vprs counts their cells.
	subnetOf := make([]int, v)
	roundOf := make([]int, v)
	vps := make([]int, fsSubnets)
	vprs := make([][]int, k)
	for r := range vprs {
		vprs[r] = make([]int, fsSubnets)
	}
	attestationRng := rand.New(rand.NewPCG(seed, 300))
	roundRng := rand.New(rand.NewPCG(seed, 400))
	for val := range subnetOf {
		subnetOf[val] = attestationRng.IntN(fsSubnets)
		roundOf[val] = roundRng.IntN(k)
		vps[subnetOf[val]]++
		vprs[roundOf[val]][subnetOf[val]]++
	}

	slots := make([]schedule.SlotPlan, numSlots)
	for s := range slots {
		sp := schedule.SlotPlan{Slot: s, Proposer: full[s%len(full)]}
		voters := rand.New(rand.NewPCG(seed, uint64(s)+100)).Perm(v)[:acVoteSize]
		for pos, val := range voters {
			sp.ACVoters = append(sp.ACVoters, schedule.AttesterRef{Node: val % n, Val: val, Position: pos})
		}
		// EVERY slot is a round: draw attAggs aggregator VALIDATORS per subnet, whole set.
		aggRng := rand.New(rand.NewPCG(seed, uint64(s)+200))
		sp.FinalityAggregators = make([][]schedule.AttesterRef, fsSubnets)
		for i := range fsSubnets {
			for pos, val := range aggRng.Perm(v)[:attAggs] {
				sp.FinalityAggregators[i] = append(sp.FinalityAggregators[i],
					schedule.AttesterRef{Node: val % n, Val: val, Subnet: i, Position: pos})
			}
		}
		slots[s] = sp
	}
	return &schedule.Assignment{
		Params: schedule.Params{
			N: n, V: v, AcVoteSize: acVoteSize, AcSlotsPerFinalitySlot: k,
			FsSubnets: fsSubnets, FinalityAttestationAggregators: attAggs, NumSlots: numSlots,
			Seed: seed,
		},
		NumColumns:               numColumns,
		FullCustody:              full,
		ColumnSubscribers:        cols,
		FinalitySubscribers:      subnets,
		FinalitySubnetOf:         subnetOf,
		ValidatorsPerSubnet:      vps,
		FinalityRoundOf:          roundOf,
		ValidatorsPerRoundSubnet: vprs,
		Slots:                    slots,
	}
}

// A sized segregated run exercises the steady per-slot hum: the column-gated AC vote plus, EVERY AC
// slot, a round's worth of finality attestations and cell-scaled aggregates. Measured on fslot 1's
// two rounds (AC slots 2 and 3, settled): full coverage per round, every validator attests exactly
// once across the fslot, the round's attestations reach its aggregators by the per-slot deadline,
// and the aggregate flood closes within the slot's last third — the variant's headline question.
func TestSegregatedFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := sizedSegregatedAssignment(42)
		// Guard the seed against the degenerate shapes the assertions rely on.
		for r, row := range a.ValidatorsPerRoundSubnet {
			for s, cell := range row {
				if cell == 0 {
					t.Fatalf("fixture degenerated: empty (round %d, subnet %d) cell", r, s)
				}
			}
		}
		foreign := false
		for _, slot := range []int{2, 3} {
			for subnet, refs := range a.Slots[slot].FinalityAggregators {
				for _, r := range refs {
					if !slices.Contains(a.FinalitySubscribers[subnet], r.Node) {
						foreign = true
					}
				}
			}
		}
		if !foreign {
			t.Fatal("fixture degenerated: every fslot-1 aggregator host is a member of its subnet")
		}

		rec := metrics.NewRecorder()
		dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2, FCAttestationOffset: time.Second,
			RoundAggregationFraction: 67}
		s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 6, dc)

		s.run(t, 5)

		// AC: unchanged under segregation — each slot's votes flood the global topic, all vote block.
		assertACVoteCoverage(t, a, rec, 1)
		if got := rec.FractionVotedACVote(1); got != 1.0 {
			t.Fatalf("FractionVotedACVote(1) = %v, want 1.0 (block + columns in time)", got)
		}

		// FC: both rounds of finality slot 1 (AC slots 2 and 3, settled), full coverage each.
		for _, slot := range []int{2, 3} {
			assertRoundAttestationCoverage(t, a, rec, slot)
			assertRoundAggregateCoverage(t, a, rec, slot)
		}

		// Across the fslot every validator's attestation shows up in exactly its round's AC slot.
		attestedIn := map[int][]int{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind != node.KindFinalityAttestation || (ar.ID.Slot != 2 && ar.ID.Slot != 3) {
				continue
			}
			if !slices.Contains(attestedIn[ar.ID.Attester], ar.ID.Slot) {
				attestedIn[ar.ID.Attester] = append(attestedIn[ar.ID.Attester], ar.ID.Slot)
			}
		}
		for val, round := range a.FinalityRoundOf {
			if want := []int{2 + round}; !slices.Equal(attestedIn[val], want) {
				t.Fatalf("val %d attested in slots %v over fslot 1, want exactly %v",
					val, attestedIn[val], want)
			}
		}

		// Coverage at the per-slot deadline: each round's attestations reach ITS aggregator hosts
		// within (round_aggregation_fraction − fc_attestation_offset) = 8.04s − 1s of the
		// attestation.
		due := 67*12*time.Second/100 - time.Second
		for _, slot := range []int{2, 3} {
			for subnet, refs := range a.Slots[slot].FinalityAggregators {
				aggs := aggHostNodes(refs)
				if got := rec.FinalityCoverageAtDeadline(slot, subnet, aggs, due); got != 1.0 {
					t.Fatalf("FinalityCoverageAtDeadline(slot %d, subnet %d) = %v, want 1.0", slot, subnet, got)
				}
			}
		}

		// The headline question: the round aggregate flood closes within the slot's LAST THIRD —
		// every arrival within 100%−67% = 33% of the slot (3.96s) of its publish instant.
		window := 12*time.Second - 67*12*time.Second/100
		for _, slot := range []int{2, 3} {
			var delays []time.Duration
			for _, ar := range rec.Arrivals() {
				if ar.ID.Kind == node.KindFinalityAggregate && ar.ID.Slot == slot {
					delays = append(delays, ar.Delay)
				}
			}
			cdf := metrics.Summarize(delays)
			if cdf.Count == 0 || cdf.P100 >= window {
				t.Fatalf("slot %d aggregate CDF p100 = %v (count %d), want < %v (the slot's last third)",
					slot, cdf.P100, cdf.Count, window)
			}
		}

		// Every headline CDF is populated and well-formed.
		for _, c := range []struct {
			name string
			kind node.Kind
			slot int
		}{
			{"AC block", node.KindBlock, 2}, {"AC vote", node.KindACVote, 2},
			{"round attestation", node.KindFinalityAttestation, 2},
			{"round aggregate", node.KindFinalityAggregate, 2},
		} {
			var delays []time.Duration
			for _, ar := range rec.Arrivals() {
				if ar.ID.Kind == c.kind && ar.ID.Slot == c.slot {
					delays = append(delays, ar.Delay)
				}
			}
			cdf := metrics.Summarize(delays)
			if cdf.Count == 0 || cdf.P50 <= 0 || cdf.P50 > cdf.P100 {
				t.Fatalf("%s CDF malformed: count=%d p50=%v p100=%v", c.name, cdf.Count, cdf.P50, cdf.P100)
			}
		}
	})
}

// Determinism: the same seed in two separate bubbles delivers the same set of arrivals
// (identities only — relay paths draw from the process-global RNG; see the base twin).
func TestSegregatedRunDeterministic(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	runOnce := func(t *testing.T) []string {
		var keys []string
		synctest.Test(t, func(t *testing.T) {
			a := sizedSegregatedAssignment(42)
			rec := metrics.NewRecorder()
			dc := &driver.DecoupledParams{AcSlotsPerFinalitySlot: 2,
				FCAttestationOffset:      time.Second,
				RoundAggregationFraction: 67}
			s := buildDecoupledScenario(t, a, 4*time.Second, nil, rec, 6, dc)
			s.run(t, 5)
			for _, ar := range rec.Arrivals() {
				keys = append(keys, fmt.Sprintf("%d,%d,%d,%d,%d",
					ar.Node, ar.ID.Kind, ar.ID.Slot, ar.ID.Subnet, ar.ID.Attester))
			}
			slices.Sort(keys)
		})
		return keys
	}
	var first, second []string
	t.Run("run1", func(t *testing.T) { first = runOnce(t) })
	t.Run("run2", func(t *testing.T) { second = runOnce(t) })
	if !slices.Equal(first, second) {
		t.Fatal("segregated run not deterministic across two same-seed bubbles")
	}
}

// syncContribAssignment builds a one-slot assignment focused on the contribution phase: the given
// per-subnet sync members and per-subnet aggregator sets (a member is on one subnet, so each
// aggregator aggregates exactly its subnet — unlike attestation aggregators). No attestation
// committees; node 0 proposes the slot's block (contributions are fixed-deadline, not coupled).
func syncContribAssignment(n int, members, aggregators [][]int) *schedule.Assignment {
	return &schedule.Assignment{
		Params:          schedule.Params{N: n, V: n, SubnetCount: 64, NumSlots: 1},
		SyncSubscribers: members,
		Slots:           []schedule.SlotPlan{{Slot: 0, Proposer: 0, SyncAggregators: aggregators}},
	}
}

// syncContribFleet turns the contribution phase on (attestations off) and builds a sync-aware
// netsim for it (P=n-1 ⇒ the global contribution topic is one-hop, isolating coverage from
// the dial path).
func syncContribFleet(t *testing.T, a *schedule.Assignment, aggDueMs int) *netsim.Netsim {
	t.Helper()
	a.Run = testRun()
	a.Run.Sync.Enabled, a.Run.OffsetMs, a.Run.Attestation.BatchWindowMs = true, 200, 10
	a.Run.Attestation.AggregateDueMs = aggDueMs
	n := a.Params.N
	return fleetNetsim(t, a, netsim.Config{
		N: n, P: n - 1, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
}

type syncContribKey struct{ subnet, aggregator int }

// assertSyncContributionCoverage: each aggregator publishes ONE distinct contribution (the
// aggregator in the Attester field) on the global topic, which reaches every node EXCEPT that
// aggregator, exactly once. The contributions are distinct per aggregator, so a subnet's other
// aggregators DO receive it — only the publisher's own loopback is skipped.
func assertSyncContributionCoverage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[syncContribKey]map[int]int{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindSyncContribution || ar.ID.Slot != slot {
			continue
		}
		k := syncContribKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]int{}
		}
		got[k][ar.Node]++
	}
	for subnet, aggs := range a.Slots[slot].SyncAggregators { // SyncAggregators is indexed by subnet
		for _, aggregator := range aggs {
			recvd := got[syncContribKey{subnet, aggregator}]
			for nd := range a.Params.N {
				want := 1
				if nd == aggregator {
					want = 0 // the aggregator published it; its own loopback is skipped
				}
				if recvd[nd] != want {
					t.Fatalf("subnet %d aggregator %d node %d: got %d arrivals, want %d",
						subnet, aggregator, nd, recvd[nd], want)
				}
			}
		}
	}
}

// Each aggregator publishes exactly one contribution, all at slotStart+AggregateDue.
func TestSyncContributionsPublishAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 6
		a := syncContribAssignment(n, [][]int{{0, 1, 2}, {3, 4, 5}}, [][]int{{0, 1}, {3, 4}})
		tr := &timeTracer{}
		nw := syncContribFleet(t, a, 8000)

		runStart := runFleet(t, nw, a, tr)

		tr.mu.Lock()
		defer tr.mu.Unlock()
		wantAt := runStart.Add(8 * time.Second)
		var pubs int
		for _, p := range tr.pubs {
			if p.id.Kind != node.KindSyncContribution {
				continue
			}
			pubs++
			if !p.at.Equal(wantAt) {
				t.Fatalf("contribution %+v published at %v, want %v (slotStart+AggregateDue)", p.id, p.at, wantAt)
			}
		}
		if want := 2 + 2; pubs != want { // |A_0| + |A_1|, one contribution each
			t.Fatalf("contribution publishes = %d, want %d", pubs, want)
		}
	})
}

// Hold the block from exactly one member past the deadline: it votes prior head, the others vote
// head, and the fraction is exactly (members−1)/members — the sync analogue of the attestation
// forced flip, but on the un-gated block-seen rule (min(block_seen, deadline)).
func TestSyncCouplingForcedFlip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := syncAssignment(4, [][]int{{1, 2, 3}}, 0) // members 1,2,3 on subnet 0; proposer 0 (outside)
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, map[int]bool{1: true}, rec, 3) // block held from member 1

		s.run(t, 1)

		if got, want := rec.FractionVotedHead(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedHead = %v, want %v ((members-1)/members)", got, want)
		}

		// Per member (member == publishing node): member 1 voted prior, 2,3 voted head.
		voted := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindSyncMessage {
				voted[ar.ID.Attester] = ar.VotedBlock()
			}
		}
		if voted[1] {
			t.Fatal("member 1 (block held) voted head, want prior")
		}
	})
}

// oneCommitteeColumnsSync extends oneCommitteeColumns with sync membership: the committee's nodes
// also form a single sync subnet, so each is both an attester-with-custody and a sync member —
// letting a dropped column flip a node's attestation (DA-gated) while its sync vote (un-gated)
// stays head.
func oneCommitteeColumnsSync(n int, attesters []int, numColumns int) *schedule.Assignment {
	a := oneCommitteeColumns(n, attesters, numColumns)
	a.SyncSubscribers = [][]int{slices.Sorted(slices.Values(attesters))}
	return a
}

// The headline contrast: sync is un-gated by data availability. Drop one custody column from a
// node that HAS the block and is both an attester and a sync member — its attestation votes prior
// (the column gate), but its sync message votes head (block-seen alone). The two metrics diverge
// for exactly that node, which is what isolates the DA gate's effect on the head vote.
func TestSyncUngatedByColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := oneCommitteeColumnsSync(4, []int{1, 2, 3}, 2)
		rec := metrics.NewRecorder()
		s := buildScenario(t, a, 4*time.Second, nil, rec, 3)
		dropColumnTo(s, 1, 0) // node 1 has the block but never completes custody column 0

		s.run(t, 1)

		// Attestation: node 1 is missing a column ⇒ prior; 2,3 ⇒ block. Sync: all have the block ⇒ head.
		if got, want := rec.FractionVotedBlock(0), 2.0/3.0; got != want {
			t.Fatalf("FractionVotedBlock = %v, want %v (node 1 missing a custody column)", got, want)
		}
		if got := rec.FractionVotedHead(0); got != 1.0 {
			t.Fatalf("FractionVotedHead = %v, want 1.0 (sync un-gated by the missing column)", got)
		}

		// The same node 1: attestation prior, sync head — the divergence the metric reports.
		att := map[int]bool{}
		sync := map[int]bool{}
		for _, ar := range rec.Arrivals() {
			switch ar.ID.Kind {
			case node.KindAttestation:
				att[ar.ID.Attester] = ar.VotedBlock()
			case node.KindSyncMessage:
				sync[ar.ID.Attester] = ar.VotedBlock()
			}
		}
		if att[1] {
			t.Fatal("node 1 attestation voted block, want prior (missing custody column)")
		}
		if !sync[1] {
			t.Fatal("node 1 sync voted prior, want head (un-gated by the missing column)")
		}
	})
}

// syncAssignment builds an N-node assignment with sync-committee membership only (no attestation
// committees): the given per-subnet member sets, and node `proposer` (outside the membership) as
// the block proposer, so members see the block and vote head. One slot.
func syncAssignment(n int, subnets [][]int, proposer int) *schedule.Assignment {
	return &schedule.Assignment{
		Params:          schedule.Params{N: n, V: n, SubnetCount: 64, NumSlots: 1},
		SyncSubscribers: subnets,
		Slots:           []schedule.SlotPlan{{Slot: 0, Proposer: proposer}},
	}
}

// syncKey identifies one published sync message across its arrivals: its subnet and the member
// who published it (the member rides the Attester field, like an aggregate's aggregator).
type syncKey struct{ subnet, member int }

// assertSyncCoverageNoLeakage checks the sync-message invariant: each member's message reaches
// exactly the other members of its subnet (SyncSubscribersOf(subnet) \ {member}) — no missing, no
// duplicate, and no leak to a non-member (a node on another subnet or no subnet at all).
func assertSyncCoverageNoLeakage(t *testing.T, a *schedule.Assignment, rec *metrics.Recorder, slot int) {
	t.Helper()
	got := map[syncKey]map[int]bool{}
	for _, ar := range rec.Arrivals() {
		if ar.ID.Kind != node.KindSyncMessage || ar.ID.Slot != slot {
			continue
		}
		k := syncKey{ar.ID.Subnet, ar.ID.Attester}
		if got[k] == nil {
			got[k] = map[int]bool{}
		}
		if got[k][ar.Node] {
			t.Fatalf("duplicate sync message subnet %d member %d at node %d", k.subnet, k.member, ar.Node)
		}
		got[k][ar.Node] = true
	}
	for subnet, members := range a.SyncSubscribers {
		for _, member := range members {
			want := map[int]bool{}
			for _, nd := range members {
				if nd != member {
					want[nd] = true
				}
			}
			g := got[syncKey{subnet, member}]
			for rcv := range g {
				if !want[rcv] {
					t.Fatalf("sync message subnet %d member %d leaked to non-member %d", subnet, member, rcv)
				}
			}
			if len(g) != len(want) {
				t.Fatalf("sync subnet %d member %d: got %d receivers %v, want %d %v",
					subnet, member, len(g), keys(g), len(want), keys(want))
			}
			for nd := range want {
				if !g[nd] {
					t.Fatalf("sync subnet %d member %d: missing receiver %d", subnet, member, nd)
				}
			}
		}
	}
}

// genSyncAssignment builds a sized sync assignment the way schedule.Generate does: `size` member
// nodes drawn from 1..n-1, round-robin into `subnets` subnets; per slot, `targetAgg` aggregators
// per subnet drawn from its members. Node 0 (kept out of the membership) proposes the block. A
// test fixture builder with its own RNG — the test asserts against this assignment's own sets.
func genSyncAssignment(n, size, subnets, targetAgg int, seed uint64) *schedule.Assignment {
	pool := rand.New(rand.NewPCG(seed, 6)).Perm(n - 1) // draw members from 1..n-1 (0 stays proposer)
	subs := make([][]int, subnets)
	for j := range size {
		m := pool[j] + 1
		subs[j%subnets] = append(subs[j%subnets], m)
	}
	for i := range subs {
		slices.Sort(subs[i])
	}
	aggRng := rand.New(rand.NewPCG(seed, 7))
	syncAggs := make([][]int, subnets)
	for i, members := range subs {
		k := min(targetAgg, len(members))
		picked := make([]int, k)
		for j, p := range aggRng.Perm(len(members))[:k] {
			picked[j] = members[p]
		}
		slices.Sort(picked)
		syncAggs[i] = picked
	}
	return &schedule.Assignment{
		Params:          schedule.Params{N: n, V: n, SubnetCount: 64, NumSlots: 1},
		SyncSubscribers: subs,
		Slots:           []schedule.SlotPlan{{Slot: 0, Proposer: 0, SyncAggregators: syncAggs}},
	}
}

// syncFullFleet turns the full sync phase on (messages at att_due + contributions at
// agg_due, attestations off) and builds a sync-aware netsim for it, so the run exercises
// only the sync traffic on the country-realistic discv5 graph.
func syncFullFleet(t *testing.T, a *schedule.Assignment, peersP int) *netsim.Netsim {
	t.Helper()
	a.Run = testRun()
	a.Run.Sync.Enabled, a.Run.OffsetMs, a.Run.Attestation.BatchWindowMs = true, 200, 10
	a.Run.Attestation.AttestationDueMs, a.Run.Attestation.AggregateDueMs = 4000, 8000
	n := a.Params.N
	return fleetNetsim(t, a, netsim.Config{
		N: n, P: peersP, Seed: 1, MinLatency: 5 * time.Millisecond, MaxLatency: 5 * time.Millisecond,
	})
}

// A sized sync run produces the headline outputs: the per-subnet message arrival CDF +
// fraction_voted_head, and the global contribution CDF — with full coverage and no leak on both.
// Race-skipped (the flood overflows TSan's epoch, like the attestation/column runs).
func TestSyncFullRunOutputs(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	synctest.Test(t, func(t *testing.T) {
		a := genSyncAssignment(16, 8, 2, 2, 42) // 8 members, 2 subnets (4 each), 2 aggregators/subnet
		rec := metrics.NewRecorder()
		nw := syncFullFleet(t, a, 6)
		runFleet(t, nw, a, rec)

		assertSyncCoverageNoLeakage(t, a, rec, 0)
		assertSyncContributionCoverage(t, a, rec, 0)

		// Per-subnet message arrival CDF: each member reaches its subnet's other members.
		var msgDelays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindSyncMessage && ar.ID.Slot == 0 {
				msgDelays = append(msgDelays, ar.Delay)
			}
		}
		wantMsg := 0
		for _, m := range a.SyncSubscribers {
			wantMsg += len(m) * (len(m) - 1)
		}
		mc := metrics.Summarize(msgDelays)
		if mc.Count != wantMsg {
			t.Fatalf("sync message CDF count = %d, want %d", mc.Count, wantMsg)
		}
		if mc.P50 <= 0 || mc.P50 > mc.P100 {
			t.Fatalf("sync message CDF percentiles unsorted/zero: p50=%v p100=%v", mc.P50, mc.P100)
		}

		// Every member saw the block well before the deadline ⇒ all voted head.
		if got := rec.FractionVotedHead(0); got != 1.0 {
			t.Fatalf("FractionVotedHead = %v, want 1.0", got)
		}

		// Global contribution CDF: each aggregator reaches N−1.
		var contribDelays []time.Duration
		for _, ar := range rec.Arrivals() {
			if ar.ID.Kind == node.KindSyncContribution && ar.ID.Slot == 0 {
				contribDelays = append(contribDelays, ar.Delay)
			}
		}
		wantContrib := 0
		for _, aggs := range a.Slots[0].SyncAggregators {
			wantContrib += len(aggs) * (a.Params.N - 1)
		}
		if cc := metrics.Summarize(contribDelays); cc.Count != wantContrib {
			t.Fatalf("contribution CDF count = %d, want %d", cc.Count, wantContrib)
		}
	})
}

// Determinism guard: the same seed in two separate bubbles delivers the same set of arrivals
// (the coverage is reproducible). Identities only — the per-arrival delay isn't compared, since
// gossipsub's mesh selection draws from the process-global RNG, which advances between the two
// bubbles, so relay paths (and thus timings) differ even at a fixed seed.
func TestSyncRunDeterministic(t *testing.T) {
	if raceEnabled {
		t.Skip("race detector overflows TSan's epoch on this sized synctest run")
	}
	runOnce := func(t *testing.T) []string {
		var keys []string
		synctest.Test(t, func(t *testing.T) {
			a := genSyncAssignment(16, 8, 2, 2, 42)
			rec := metrics.NewRecorder()
			nw := syncFullFleet(t, a, 6)
			runFleet(t, nw, a, rec)
			for _, ar := range rec.Arrivals() {
				keys = append(keys, fmt.Sprintf("%d,%d,%d,%d",
					ar.Node, ar.ID.Kind, ar.ID.Subnet, ar.ID.Attester))
			}
			slices.Sort(keys)
		})
		return keys
	}
	var first, second []string
	t.Run("run1", func(t *testing.T) { first = runOnce(t) })
	t.Run("run2", func(t *testing.T) { second = runOnce(t) })
	if !slices.Equal(first, second) {
		t.Fatal("sync run not deterministic across two same-seed bubbles")
	}
}
