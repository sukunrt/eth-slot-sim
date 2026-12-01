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

func pkt(i, j int) *simnet.Packet {
	return &simnet.Packet{
		From: &net.UDPAddr{IP: simnet.IntToPublicIPv4(i)},
		To:   &net.UDPAddr{IP: simnet.IntToPublicIPv4(j)},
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

// New builds hosts with the topology's bandwidth, peer set, and supernode classification.
func TestNew(t *testing.T) {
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
		nw, err := New(topo)
		if err != nil {
			t.Fatalf("New: %v", err)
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

func TestNewRejectsBadNodeNum(t *testing.T) {
	topo := &topology.Topology{Nodes: []topology.Node{{Num: 5, UploadMbps: 25, DownloadMbps: 50}}}
	if _, err := New(topo); err == nil {
		t.Fatal("expected error for out-of-range node num")
	}
}

func edge(src, dst, latencyMs int) topology.Edge {
	return topology.Edge{Source: src, Target: dst, LatencyMs: latencyMs}
}
