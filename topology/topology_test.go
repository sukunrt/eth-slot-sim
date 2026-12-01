package topology

import (
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const (
	testN = 30
	testK = 12
)

var testBandwidth = Bandwidth{HomeUp: 25, HomeDown: 50, SuperUp: 1024, SuperDown: 1024}

func params(n, k int) Params {
	return Params{NumNodes: n, Degree: k, LatencyMultiple: 1, Bandwidth: testBandwidth}
}

func newRand(seed, key uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, key)) }

func randomGroups(stream, count, size int) [][]int {
	r := newRand(1, uint64(stream))
	out := make([][]int, count)
	for i := range out {
		out[i] = r.Perm(testN)[:size]
		slices.Sort(out[i])
	}
	return out
}

func columnGroups() Groups {
	cols := randomGroups(2, 16, 2)
	pubs := newRand(1, 3).Perm(testN)[:8]
	return Groups{Connected: cols, Publishers: append(pubs, pubs[0]),
		PublishInto: append(cols, nil)}
}

func denseGroups() Groups {
	return Groups{Dense: append(randomGroups(4, 3, 8), randomGroups(5, 1, 20)...),
		DenseDegree: 12}
}

func draw(g Groups) *Topology {
	return Draw(params(testN, testK), g, newRand(42, 0))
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

func TestSupernodeIDsMatchBandwidth(t *testing.T) {
	a := SupernodeIDs(20, 0.5, newRand(7, 1))
	if !slices.Equal(a, SupernodeIDs(20, 0.5, newRand(7, 1))) {
		t.Fatal("SupernodeIDs not deterministic")
	}
	if !slices.Contains(a, 0) {
		t.Fatal("node 0 must be a supernode when the fraction is on")
	}
	if len(a) == 0 || len(a) >= 20 || a[0] < 0 || a[len(a)-1] >= 20 {
		t.Fatalf("supernodes %v, want a proper subset of 0..19", a)
	}
	p := params(20, 4)
	p.Supers = a
	var bw []int
	for _, n := range Draw(p, Groups{}, newRand(7, 0)).Nodes {
		if n.Supernode && n.UploadMbps == testBandwidth.SuperUp {
			bw = append(bw, n.Num)
		}
	}
	if !slices.Equal(bw, a) {
		t.Fatalf("1024-Mbps nodes %v, want SupernodeIDs %v", bw, a)
	}
}

func TestSupernodeIDsEmptyWhenFractionOff(t *testing.T) {
	if s := SupernodeIDs(20, 0, newRand(7, 1)); len(s) != 0 {
		t.Fatalf("supernodes %v at fraction 0", s)
	}
	for _, n := range Draw(params(20, 4), Groups{}, newRand(7, 0)).Nodes {
		if n.Supernode || n.UploadMbps >= 1024 {
			t.Fatalf("node %d has supernode bandwidth without Supers", n.Num)
		}
	}
}

// Countries and Supers set the country, bandwidth and latencies only: the edge set is the one
// drawn without them.
func TestDrawCountriesAndSupers(t *testing.T) {
	g := Groups{Connected: [][]int{{0, 2, 4}, {1, 3, 5}}}
	base := Draw(Params{NumNodes: 6, Degree: 3, LatencyMultiple: 2,
		Supers: SupernodeIDs(6, 0.5, newRand(7, 1)), Bandwidth: testBandwidth}, g, newRand(7, 0))
	bw := Bandwidth{HomeUp: 50, HomeDown: 50, SuperUp: 500, SuperDown: 500}
	countries := []string{"ireland", "japan", "ireland", "japan", "germany", "nowhere"}
	supers := []int{0, 3}
	got := Draw(Params{NumNodes: 6, Degree: 3, LatencyMultiple: 2, Supers: supers,
		Countries: countries, Bandwidth: bw}, g, newRand(7, 0))
	for i, n := range got.Nodes {
		super := slices.Contains(supers, i)
		up, down := bw.of(super)
		if n.Country != countries[i] || n.UploadMbps != up || n.DownloadMbps != down ||
			n.Supernode != super {
			t.Fatalf("node %d = %+v, want %s %d/%d", i, n, countries[i], up, down)
		}
	}
	if len(got.Edges) != len(base.Edges) {
		t.Fatalf("%d edges, want %d", len(got.Edges), len(base.Edges))
	}
	for i, e := range got.Edges {
		if e.Source != base.Edges[i].Source || e.Target != base.Edges[i].Target {
			t.Fatalf("edge %d = %d→%d, want %d→%d",
				i, e.Source, e.Target, base.Edges[i].Source, base.Edges[i].Target)
		}
		lat, ok := latencies()[countries[e.Source]][countries[e.Target]]
		if !ok {
			lat = 100
		}
		if want := int(math.RoundToEven(float64(lat) * 2)); e.LatencyMs != want {
			t.Fatalf("edge %d→%d latency %d, want %d", e.Source, e.Target, e.LatencyMs, want)
		}
	}
}

// Every Connected and Dense group forms one connected piece over in-group edges only, so each
// group's messages flood.
func TestDrawConnectsEveryGroup(t *testing.T) {
	cases := []struct {
		name string
		g    Groups
	}{
		{"none", Groups{}},
		{"connected", Groups{Connected: append(randomGroups(1, 4, 10), randomGroups(6, 4, 5)...)}},
		{"publish", columnGroups()},
		{"dense", denseGroups()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			topo := draw(tc.g)
			checkNodesAndEdges(t, topo, testN)
			adj := adjacency(topo)
			if !connected(adj, nodeRange(testN)) {
				t.Fatal("block topic would partition")
			}
			for i, ids := range append(slices.Clone(tc.g.Connected), tc.g.Dense...) {
				if !connected(adj, ids) {
					t.Fatalf("group %d members not connected: %v", i, ids)
				}
			}
		})
	}
}

// A publisher sends into the groups it is not in by fanout, so it needs a neighbour in every
// one.
func TestDrawLinksPublishers(t *testing.T) {
	g := columnGroups()
	adj := adjacency(draw(g))
	for _, pub := range g.Publishers {
		for i, ids := range g.PublishInto {
			if len(ids) > 0 && !slices.ContainsFunc(ids, func(m int) bool {
				return m == pub || adj[pub][m]
			}) {
				t.Fatalf("publisher %d has no neighbour in group %d: %v", pub, i, ids)
			}
		}
	}
}

// K is a soft target: the fill ran (mean near K, well above the tree-only ~2) and no node
// exceeds N-1.
func TestDrawFillReachesSoftTargetK(t *testing.T) {
	adj := adjacency(draw(Groups{Connected: randomGroups(1, 4, 10)}))
	sum := 0
	for i := range testN {
		if len(adj[i]) > testN-1 {
			t.Fatalf("node %d degree %d > N-1", i, len(adj[i]))
		}
		sum += len(adj[i])
	}
	if mean := float64(sum) / testN; mean < testK-1 {
		t.Fatalf("mean degree %v, want ≥ %d", mean, testK-1)
	}
}

func TestDrawDenseCoMemberDegree(t *testing.T) {
	g := denseGroups()
	adj := adjacency(draw(g))
	for i, ids := range g.Dense {
		target := min(g.DenseDegree, len(ids)-1)
		for _, m := range ids {
			got := 0
			for _, o := range ids {
				if adj[m][o] {
					got++
				}
			}
			if got < target {
				t.Fatalf("dense group %d member %d: %d co-links < %d", i, m, got, target)
			}
		}
	}
}

// K far above N-1, plus singleton and empty groups: no spin, degree capped at N-1, still
// connected.
func TestDrawSmallN(t *testing.T) {
	g := Groups{Connected: [][]int{{0, 1, 2}, {0}, {}}, Publishers: []int{1},
		PublishInto: [][]int{{}, {2}}, Dense: [][]int{{0, 1}, {2}, {}}, DenseDegree: 12}
	adj := adjacency(Draw(params(3, 10), g, newRand(1, 0)))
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
	if n := topo.Nodes[0]; n.Country != "germany" || n.UploadMbps != 1024 ||
		n.DownloadMbps != 1024 {
		t.Fatalf("node0 = %+v", n)
	}
	if topo.Edges[0].LatencyMs != 14 || topo.Edges[1].LatencyMs != 13 {
		t.Fatalf("edge latencies = %d/%d, want 14/13",
			topo.Edges[0].LatencyMs, topo.Edges[1].LatencyMs)
	}
}
