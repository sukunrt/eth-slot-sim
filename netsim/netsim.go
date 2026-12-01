// Package netsim builds a simnet-backed network of libp2p hosts and is the in-process side
// of the Network seam (PeerAddr by node number). The network comes from a topology.Topology,
// the same value Shadow's GML is built from: bandwidths, per-edge latencies and the peer
// graph. So the two backends compare like for like, and netsim draws nothing itself.
package netsim

import (
	"encoding/binary"
	"fmt"
	"net"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/connmgr"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
	ma "github.com/multiformats/go-multiaddr"

	"github.com/libp2p/go-libp2p/core/host"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/topology"
)

const listenPort = 8000

// Netsim is a built network: hosts on one shared simnet, plus the peer graph.
type Netsim struct {
	sim    *simnet.Simnet
	hosts  []host.Host
	peers  [][]int
	supers map[int]bool
}

// New builds a network from a topology: per-node bandwidth, directed per-edge latency, and
// the topology's edges as the peer graph. Node numbers must form the contiguous range
// [0, len(Nodes)).
func New(topo *topology.Topology) (*Netsim, error) {
	n := len(topo.Nodes)
	links := make([]simnet.NodeBiDiLinkSettings, n)
	placed := make([]bool, n)
	supers := make(map[int]bool, n)
	for _, nd := range topo.Nodes {
		if nd.Num < 0 || nd.Num >= n {
			return nil, fmt.Errorf("node num %d out of range [0,%d)", nd.Num, n)
		}
		if placed[nd.Num] {
			return nil, fmt.Errorf("duplicate node num %d", nd.Num)
		}
		placed[nd.Num] = true
		links[nd.Num] = bwLinkSettings(nd.UploadMbps, nd.DownloadMbps)
		if nd.Supernode {
			supers[nd.Num] = true
		}
	}
	sim := &simnet.Simnet{LatencyFunc: latencyFromEdges(topo.Edges)}
	hosts, err := buildHosts(sim, n, func(i int) simnet.NodeBiDiLinkSettings { return links[i] })
	if err != nil {
		return nil, err
	}
	sim.Start()
	return &Netsim{sim: sim, hosts: hosts, peers: adjacencyFromEdges(n, topo.Edges), supers: supers}, nil
}

// buildHosts creates n libp2p/QUIC hosts on sim, each with the link settings
// linkOf returns for it; on failure it closes the hosts already built. Host
// identity i comes from node.NodePrivateKey(i) so node.ConnectToPeers can
// resolve each peer's ID by number — the one node-package touch point, shared
// with the Shadow host. Nothing here depends on the validator or message types.
func buildHosts(sim *simnet.Simnet, n int, linkOf func(int) simnet.NodeBiDiLinkSettings) ([]host.Host, error) {
	hosts := make([]host.Host, n)
	for i := range n {
		addr := fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", simnet.IntToPublicIPv4(i), listenPort)
		h, err := libp2p.New(
			libp2p.Identity(node.NodePrivateKey(i)),
			libp2p.ListenAddrStrings(addr),
			simlibp2p.QUICSimnet(sim, linkOf(i)),
			libp2p.DisableIdentifyAddressDiscovery(),
			libp2p.ResourceManager(&libp2pnet.NullResourceManager{}),
			// NullConnMgr like the Shadow host: without it libp2p.New falls back to a
			// BasicConnMgr(160,192) that trims peers above the high-water mark, which
			// would silently prune the bounded-K subnet graph (hub nodes can exceed it).
			libp2p.ConnectionManager(&connmgr.NullConnMgr{}),
		)
		if err != nil {
			for _, h := range hosts[:i] {
				_ = h.Close()
			}
			return nil, fmt.Errorf("build host %d: %w", i, err)
		}
		hosts[i] = h
	}
	return hosts, nil
}

// PeerAddr implements node.Network.
func (nw *Netsim) PeerAddr(n int) ma.Multiaddr { return nw.hosts[n].Addrs()[0] }

// Peers returns node n's undirected neighbor list (both endpoints hold the edge;
// node.ConnectToPeers dedups the dial direction).
func (nw *Netsim) Peers(n int) []int { return nw.peers[n] }

// Host returns node n's libp2p host.
func (nw *Netsim) Host(n int) host.Host { return nw.hosts[n] }

// IsSupernode reports whether node n is a supernode.
func (nw *Netsim) IsSupernode(n int) bool { return nw.supers[n] }

// Len is the node count.
func (nw *Netsim) Len() int { return len(nw.hosts) }

// Close tears down hosts and the sim.
func (nw *Netsim) Close() {
	for _, h := range nw.hosts {
		_ = h.Close()
	}
	nw.sim.Close()
}

// bwLinkSettings builds a bidirectional link from upload/download bandwidths in
// Mbps (simnet wants bits/sec).
func bwLinkSettings(upMbps, downMbps int) simnet.NodeBiDiLinkSettings {
	return simnet.NodeBiDiLinkSettings{
		Downlink: simnet.LinkSettings{BitsPerSecond: downMbps * 1_000_000},
		Uplink:   simnet.LinkSettings{BitsPerSecond: upMbps * 1_000_000},
	}
}

// defaultLatency is used only if a packet ever flows on a pair with no topology
// edge — which shouldn't happen, since connections form only along edges.
const defaultLatency = 100 * time.Millisecond

// latencyFromEdges builds a directed per-link latency table from topology edges
// (country latencies are asymmetric, so the source→target direction is kept as
// is) and returns a lock-free per-packet lookup — no rand or allocation on the
// routing hot path. topology.json carries both directions of every link, so the
// fallback is a safety net, not an expected path.
func latencyFromEdges(edges []topology.Edge) func(*simnet.Packet) time.Duration {
	lat := make(map[uint64]time.Duration, len(edges))
	for _, e := range edges {
		k := ipDirKey(simnet.IntToPublicIPv4(e.Source), simnet.IntToPublicIPv4(e.Target))
		lat[k] = time.Duration(e.LatencyMs) * time.Millisecond
	}
	return func(p *simnet.Packet) time.Duration {
		if d, ok := lat[ipDirKey(ipOf(p.From), ipOf(p.To))]; ok {
			return d
		}
		return defaultLatency
	}
}

func ipOf(a net.Addr) net.IP {
	if u, ok := a.(*net.UDPAddr); ok {
		return u.IP
	}
	return nil
}

// ipDirKey packs an ordered (from, to) IPv4 pair into a directed map key, so a
// link's two directions can hold different latencies.
func ipDirKey(from, to net.IP) uint64 {
	return uint64(binary.BigEndian.Uint32(from.To4()))<<32 | uint64(binary.BigEndian.Uint32(to.To4()))
}

// adjacencyFromEdges builds the undirected peer graph from topology edges: two
// nodes are peers if an edge joins them in either direction. Returns symmetric
// adjacency (each edge on both endpoints), as Peers requires.
func adjacencyFromEdges(n int, edges []topology.Edge) [][]int {
	seen := make([]map[int]bool, n)
	for i := range seen {
		seen[i] = make(map[int]bool)
	}
	adj := make([][]int, n)
	add := func(i, j int) {
		if i == j || seen[i][j] {
			return
		}
		seen[i][j] = true
		adj[i] = append(adj[i], j)
	}
	for _, e := range edges {
		add(e.Source, e.Target)
		add(e.Target, e.Source)
	}
	return adj
}
