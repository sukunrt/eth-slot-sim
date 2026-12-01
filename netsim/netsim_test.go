package netsim

import (
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/topology"
	"github.com/marcopolo/simnet"
)

const (
	testLo = 10 * time.Millisecond
	testHi = 150 * time.Millisecond
)

func pkt(i, j int) *simnet.Packet {
	return &simnet.Packet{
		From: &net.UDPAddr{IP: simnet.IntToPublicIPv4(i)},
		To:   &net.UDPAddr{IP: simnet.IntToPublicIPv4(j)},
	}
}

func TestLatencyFuncStableSymmetricInRange(t *testing.T) {
	const n = 50
	f := latencyFunc(n, 42, testLo, testHi)
	seen := map[time.Duration]int{}
	for i := range n {
		for j := i + 1; j < n; j++ {
			d := f(pkt(i, j))
			if d < testLo || d >= testHi {
				t.Fatalf("(%d,%d): latency %v out of [%v,%v)", i, j, d, testLo, testHi)
			}
			if rev := f(pkt(j, i)); rev != d {
				t.Fatalf("(%d,%d): asymmetric %v vs %v", i, j, d, rev)
			}
			if again := f(pkt(i, j)); again != d {
				t.Fatalf("(%d,%d): unstable %v vs %v", i, j, d, again)
			}
			seen[d]++
		}
	}
	if len(seen) < 50 { // expect a spread of distinct values, not a constant
		t.Fatalf("latency not varied: only %d distinct values", len(seen))
	}

	// lo == hi yields a fixed latency.
	if d := latencyFunc(4, 1, testLo, testLo)(pkt(0, 1)); d != testLo {
		t.Fatalf("static latency = %v, want %v", d, testLo)
	}
}

func TestPickSupernodesExactShareDeterministic(t *testing.T) {
	const n = 100
	set := pickSupernodes(n, 0.20, 7)
	if len(set) != 20 {
		t.Fatalf("got %d supernodes, want 20", len(set))
	}
	for id := range set {
		if id < 0 || id >= n {
			t.Fatalf("supernode id %d out of range", id)
		}
	}
}

func TestPeerGraphConnectedSymmetric(t *testing.T) {
	const n, p = 100, 20
	adj := peerGraph(n, p, 3)
	if len(adj) != n {
		t.Fatalf("got %d adjacency lists, want %d", len(adj), n)
	}
	// Symmetric: j in adj[i] <=> i in adj[j].
	for i := range adj {
		for _, j := range adj[i] {
			if !slices.Contains(adj[j], i) {
				t.Fatalf("edge %d-%d not symmetric", i, j)
			}
		}
	}
	// Connected: BFS from 0 reaches every node.
	seen := make([]bool, n)
	queue := []int{0}
	seen[0] = true
	count := 1
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, j := range adj[cur] {
			if !seen[j] {
				seen[j] = true
				count++
				queue = append(queue, j)
			}
		}
	}
	if count != n {
		t.Fatalf("graph not connected: reached %d of %d", count, n)
	}
}

// latencyFromEdges keeps each direction's latency (country latencies are
// asymmetric); a pair with no edge falls back to the default.
func TestLatencyFromEdgesDirected(t *testing.T) {
	edges := []topology.Edge{
		{Source: 0, Target: 1, LatencyMs: 10},
		{Source: 1, Target: 0, LatencyMs: 25}, // asymmetric reverse
		{Source: 1, Target: 2, LatencyMs: 40},
	}
	f := latencyFromEdges(edges)
	cases := []struct {
		from, to int
		want     time.Duration
	}{
		{0, 1, 10 * time.Millisecond},
		{1, 0, 25 * time.Millisecond},
		{1, 2, 40 * time.Millisecond},
		{2, 1, defaultLatency}, // no edge 2->1
	}
	for _, c := range cases {
		if got := f(pkt(c.from, c.to)); got != c.want {
			t.Fatalf("%d->%d = %v, want %v", c.from, c.to, got, c.want)
		}
	}
}

// adjacencyFromEdges yields a symmetric, deduped peer graph regardless of edge
// direction or repeats.
func TestAdjacencyFromEdges(t *testing.T) {
	edges := []topology.Edge{
		edge(0, 1, 10), edge(1, 0, 10), // both directions
		edge(1, 2, 20),                                 // one direction
		edge(2, 0, 30), edge(0, 2, 30), edge(0, 2, 30), // with a duplicate
	}
	adj := adjacencyFromEdges(3, edges)
	want := map[int][]int{0: {1, 2}, 1: {0, 2}, 2: {0, 1}}
	for i := range 3 {
		got := slices.Sorted(slices.Values(adj[i]))
		if !slices.Equal(got, want[i]) {
			t.Fatalf("adj[%d] = %v, want %v", i, got, want[i])
		}
	}
}

// NewFromTopology builds hosts with the topology's bandwidth, peer set, and
// supernode classification.
func TestNewFromTopology(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topo := &topology.Topology{
			Nodes: []topology.Node{
				{Num: 0, UploadMbps: 1024, DownloadMbps: 1024, Country: "germany",
					Supernode: true},
				{Num: 1, UploadMbps: 25, DownloadMbps: 50, Country: "france"},
				{Num: 2, UploadMbps: 25, DownloadMbps: 50, Country: "japan"},
			},
			Edges: []topology.Edge{
				edge(0, 1, 14), edge(1, 0, 14),
				edge(1, 2, 220), edge(2, 1, 210),
				edge(2, 0, 230), edge(0, 2, 240),
			},
		}
		nw, err := NewFromTopology(topo)
		if err != nil {
			t.Fatalf("NewFromTopology: %v", err)
		}
		t.Cleanup(nw.Close)

		if nw.Len() != 3 {
			t.Fatalf("Len()=%d, want 3", nw.Len())
		}
		for i := range 3 {
			if nw.PeerAddr(i) == nil || nw.Host(i) == nil {
				t.Fatalf("node %d: PeerAddr/Host nil", i)
			}
			if len(nw.Peers(i)) != 2 {
				t.Fatalf("Peers(%d)=%v, want 2 (triangle)", i, nw.Peers(i))
			}
		}
		if !nw.IsSupernode(0) {
			t.Fatal("node 0 should be a supernode")
		}
		if nw.IsSupernode(1) || nw.IsSupernode(2) {
			t.Fatal("nodes 1,2 should not be supernodes")
		}
	})
}

func TestNewFromTopologyRejectsBadNodeNum(t *testing.T) {
	topo := &topology.Topology{Nodes: []topology.Node{{Num: 5, UploadMbps: 25, DownloadMbps: 50}}}
	if _, err := NewFromTopology(topo); err == nil {
		t.Fatal("expected error for out-of-range node num")
	}
}

func edge(src, dst, latencyMs int) topology.Edge {
	return topology.Edge{Source: src, Target: dst, LatencyMs: latencyMs}
}
