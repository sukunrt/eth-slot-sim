package topology

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ethp2p/slot-sim/schedule"
)

// drawParams has the Python planner's Params(n, v, c, sc) defaults: DrawParams has none.
func drawParams(n, v, c, sc int) schedule.DrawParams {
	return schedule.DrawParams{
		N: n, V: v, C: c, Sc: sc,
		SubnetCount: 64, SubnetsPerNode: 2, SubscribeFloor: 10, TargetAggregators: 16,
		Seed: 1, NumSlots: 1,
		CustodyFloor: 8, FullCustodyFraction: 0.5, ColumnBackboneFloor: 3,
		SyncTargetAggregators: 16, FCCommitteesPerSubnetPerSlot: 1,
		Dist: "uniform", RegularWeights: []float64{0.65, 0.25, 0.10},
		SuperMin: 1, SuperMax: 1000, SuperMean: 200, DistSeed: 7,
	}
}

// params mirrors the Python generators' keyword defaults (latency_multiple=1.0).
func params(n, k int, seed int64) Params {
	return Params{NumNodes: n, Degree: k, Seed: seed, LatencyMultiple: 1,
		Bandwidth: DefaultBandwidth}
}

func adjacency(topo *Topology) map[int]map[int]bool {
	adj := map[int]map[int]bool{}
	for _, n := range topo.Nodes {
		adj[n.Num] = map[int]bool{}
	}
	for _, e := range topo.Edges {
		adj[e.Source][e.Target] = true
		adj[e.Target][e.Source] = true
	}
	return adj
}

// connected reports whether members form one piece over edges internal to the set.
func connected(adj map[int]map[int]bool, members []int) bool {
	if len(members) < 2 {
		return true
	}
	in := map[int]bool{}
	for _, m := range members {
		in[m] = true
	}
	seen, stack := map[int]bool{members[0]: true}, []int{members[0]}
	for len(stack) > 0 {
		u := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for nb := range adj[u] {
			if in[nb] && !seen[nb] {
				seen[nb] = true
				stack = append(stack, nb)
			}
		}
	}
	return len(seen) == len(in)
}

func nodeRange(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func checkNodesAndEdges(t *testing.T, topo *Topology, n int) {
	t.Helper()
	if len(topo.Nodes) != n {
		t.Fatalf("%d nodes, want %d", len(topo.Nodes), n)
	}
	for i, node := range topo.Nodes {
		if node.Num != i {
			t.Fatalf("node %d has num %d", i, node.Num)
		}
	}
	if len(topo.Edges) == 0 {
		t.Fatal("no edges")
	}
	type link struct{ u, v int }
	links := map[link]bool{}
	for _, e := range topo.Edges {
		if e.LatencyMs <= 0 {
			t.Fatalf("edge %+v needs a positive latency", e)
		}
		links[link{e.Source, e.Target}] = true
	}
	for l := range links {
		if !links[link{l.v, l.u}] {
			t.Fatalf("edge %d→%d has no reverse", l.u, l.v)
		}
	}
}

func TestRandomConnectedWithLatencies(t *testing.T) {
	topo := Random(params(20, 6, 42))
	checkNodesAndEdges(t, topo, 20)
	if !connected(adjacency(topo), nodeRange(20)) {
		t.Fatal("graph not connected")
	}
}

func TestSupernodeIDsMatchBandwidth(t *testing.T) {
	a := SupernodeIDs(20, 0.5, 7)
	if !slices.Equal(a, SupernodeIDs(20, 0.5, 7)) {
		t.Fatal("SupernodeIDs not deterministic")
	}
	if !slices.Contains(a, 0) {
		t.Fatal("node 0 must be a supernode when the fraction is on")
	}
	if len(a) == 0 || len(a) >= 20 || a[0] < 0 || a[len(a)-1] >= 20 {
		t.Fatalf("supernodes %v, want a proper subset of 0..19", a)
	}
	p := params(20, 4, 7)
	p.SuperNodeFraction = 0.5
	var bw []int
	for _, n := range Random(p).Nodes {
		if n.Supernode && n.UploadMbps == DefaultBandwidth.SuperUp {
			bw = append(bw, n.Num)
		}
	}
	if !slices.Equal(bw, a) {
		t.Fatalf("1024-Mbps nodes %v, want SupernodeIDs %v", bw, a)
	}
}

func TestPlaceSetsCountryBandwidthAndLatency(t *testing.T) {
	p := params(4, 3, 7)
	p.SuperNodeFraction = 0.5
	topo := Random(p)
	placement := []Placement{{"ireland", true}, {"japan", false}, {"ireland", false},
		{"japan", true}}
	bw := Bandwidth{HomeUp: 50, HomeDown: 50, SuperUp: 500, SuperDown: 500}
	got := topo.Place(Params{LatencyMultiple: 2, Bandwidth: bw}, placement)
	for i, n := range got.Nodes {
		up, down := bw.of(placement[i].Supernode)
		if n.Country != placement[i].Country || n.UploadMbps != up || n.DownloadMbps != down ||
			n.Supernode != placement[i].Supernode {
			t.Fatalf("node %d = %+v, want %s %d/%d", i, n, placement[i].Country, up, down)
		}
	}
	if len(got.Edges) != len(topo.Edges) {
		t.Fatalf("%d edges, want %d", len(got.Edges), len(topo.Edges))
	}
	for i, e := range got.Edges {
		if e.Source != topo.Edges[i].Source || e.Target != topo.Edges[i].Target {
			t.Fatalf("edge %d = %d→%d, want %d→%d",
				i, e.Source, e.Target, topo.Edges[i].Source, topo.Edges[i].Target)
		}
		lat, ok := latencies()[placement[e.Source].Country][placement[e.Target].Country]
		if !ok {
			lat = 100
		}
		if want := int(math.RoundToEven(float64(lat) * 2)); e.LatencyMs != want {
			t.Fatalf("edge %d→%d latency %d, want %d", e.Source, e.Target, e.LatencyMs, want)
		}
	}
}

func TestSupernodeIDsEmptyWhenFractionOff(t *testing.T) {
	if s := SupernodeIDs(20, 0, 7); len(s) != 0 {
		t.Fatalf("supernodes %v at fraction 0", s)
	}
	for _, n := range Random(params(20, 4, 7)).Nodes {
		if n.UploadMbps >= 1024 {
			t.Fatalf("node %d has supernode bandwidth at fraction 0", n.Num)
		}
	}
}

const testK = 12

func finalityDrawParams() schedule.DrawParams {
	p := drawParams(30, 60, 2, 4)
	p.NumColumns, p.CustodyFloor, p.Decoupled, p.NumSlots = 8, 4, true, 2
	p.AcVoteSize, p.AcSlotsPerFinalitySlot = 8, 2
	p.FsSubnets, p.FinalityAttestationAggregators = 4, 2
	return p
}

func build(t *testing.T, p schedule.DrawParams, supers []int) (*schedule.Assignment, *Topology) {
	t.Helper()
	a, err := schedule.Generate(p, supers)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return a, Subnet(params(30, testK, 42), a)
}

// Each phase's groups form one connected piece each, over in-group edges only, so each
// group's messages flood.
func TestSubnetConnectsEveryGroup(t *testing.T) {
	columns := drawParams(30, 60, 2, 4)
	columns.NumColumns, columns.CustodyFloor = 16, 4
	sync := drawParams(30, 60, 2, 4)
	sync.SyncSize, sync.SyncSubnets = 20, 4
	cases := []struct {
		name   string
		p      schedule.DrawParams
		supers []int
		groups func(*schedule.Assignment) map[string][][]int
	}{
		{"subnet", drawParams(30, 60, 4, 4), nil,
			func(a *schedule.Assignment) map[string][][]int {
				return map[string][][]int{"subnet": a.SubnetSubscribers}
			}},
		{"column", columns, nodeRange(6),
			func(a *schedule.Assignment) map[string][][]int {
				return map[string][][]int{
					"subnet": a.SubnetSubscribers, "column": a.ColumnSubscribers,
				}
			}},
		{"sync", sync, nil,
			func(a *schedule.Assignment) map[string][][]int {
				return map[string][][]int{
					"subnet": a.SubnetSubscribers, "sync subnet": a.SyncSubscribers,
				}
			}},
		{"finality", finalityDrawParams(), nodeRange(6),
			func(a *schedule.Assignment) map[string][][]int {
				return map[string][][]int{"finality subnet": a.FinalitySubscribers}
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, topo := build(t, tc.p, tc.supers)
			checkNodesAndEdges(t, topo, 30)
			adj := adjacency(topo)
			if !connected(adj, nodeRange(30)) {
				t.Fatal("block topic would partition")
			}
			for kind, lists := range tc.groups(a) {
				if len(lists) == 0 {
					t.Fatalf("schedule carries no %s membership", kind)
				}
				for i, subs := range lists {
					if !connected(adj, subs) {
						t.Fatalf("%s %d members not connected: %v", kind, i, subs)
					}
				}
			}
		})
	}
}

// Without a backbone a proposer publishes the columns it does not custody by fanout, so it
// needs a neighbour in every column group.
func TestSubnetLinksProposersToColumnGroups(t *testing.T) {
	p := drawParams(30, 60, 2, 4)
	p.NumColumns, p.CustodyFloor, p.NumSlots = 16, 1, 8
	a, topo := build(t, p, nil)
	adj := adjacency(topo)
	for _, s := range a.Slots {
		for col, subs := range a.ColumnSubscribers {
			if len(subs) > 0 && !slices.ContainsFunc(subs, func(m int) bool {
				return m == s.Proposer || adj[s.Proposer][m]
			}) {
				t.Fatalf("proposer %d has no neighbour in column %d: %v", s.Proposer, col, subs)
			}
		}
	}
}

// K is a soft target: the fill ran (mean near K, well above the tree-only ~2) and no node
// exceeds N-1.
func TestSubnetFillReachesSoftTargetK(t *testing.T) {
	_, topo := build(t, drawParams(30, 60, 4, 4), nil)
	adj := adjacency(topo)
	sum := 0
	for i := range 30 {
		if len(adj[i]) > 29 {
			t.Fatalf("node %d degree %d > N-1", i, len(adj[i]))
		}
		sum += len(adj[i])
	}
	if mean := float64(sum) / 30; mean < testK-1 {
		t.Fatalf("mean degree %v, want ≥ %d", mean, testK-1)
	}
}

func TestSubnetFinalityCoMemberDegree(t *testing.T) {
	a, topo := build(t, finalityDrawParams(), nodeRange(6))
	adj := adjacency(topo)
	for i, subs := range a.FinalitySubscribers {
		target := min(FinalityGroupDegree, len(subs)-1)
		for _, m := range subs {
			got := 0
			for _, o := range subs {
				if adj[m][o] {
					got++
				}
			}
			if got < target {
				t.Fatalf("finality subnet %d member %d: %d co-links < %d", i, m, got, target)
			}
		}
	}
}

// K far above N-1, plus a singleton and an empty subnet: no spin, degree capped at N-1,
// still connected.
func TestSubnetSmallN(t *testing.T) {
	a := &schedule.Assignment{SubnetSubscribers: [][]int{{0, 1, 2}, {0}, {}}}
	adj := adjacency(Subnet(params(3, 10, 1), a))
	for i := range 3 {
		if len(adj[i]) > 2 {
			t.Fatalf("node %d degree %d > N-1", i, len(adj[i]))
		}
	}
	if !connected(adj, nodeRange(3)) {
		t.Fatal("graph not connected")
	}
}

func TestLoadIgnoresUnknownKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.json")
	const doc = `{
	  "nodes": [
	    {"num": 0, "upload_bw_mbps": 1024, "download_bw_mbps": 1024, "country": "germany"},
	    {"num": 1, "upload_bw_mbps": 25, "download_bw_mbps": 50, "country": "france"}
	  ],
	  "edges": [
	    {"source": 0, "target": 1, "latency_ms": 14},
	    {"source": 1, "target": 0, "latency_ms": 13}
	  ],
	  "fanout_nodes": []
	}`
	if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	topo, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(topo.Nodes) != 2 || len(topo.Edges) != 2 {
		t.Fatalf("got %d nodes / %d edges, want 2 / 2", len(topo.Nodes), len(topo.Edges))
	}
	if n := topo.Nodes[0]; n.Country != "germany" || n.UploadMbps != 1024 || n.DownloadMbps != 1024 {
		t.Fatalf("node0 = %+v", n)
	}
	if topo.Edges[0].LatencyMs != 14 || topo.Edges[1].LatencyMs != 13 {
		t.Fatalf("edge latencies = %d/%d, want 14/13", topo.Edges[0].LatencyMs, topo.Edges[1].LatencyMs)
	}
}
