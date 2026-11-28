// Package topology draws the long-lived network: each node's country and bandwidth, and the
// peer graph with per-direction country-pair latencies. topology.json is its file; Shadow's GML
// and the simnet fabric are both built from it, so both backends see one graph.
package topology

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"os"
	"slices"
	"sync"

	"github.com/ethp2p/slot-sim/pyrand"
	"github.com/ethp2p/slot-sim/schedule"
)

// Topology is topology.json. Edges carry both directions of every link (country latencies
// are asymmetric).
type Topology struct {
	Nodes []Node `json:"nodes"`
	Edges []Edge `json:"edges"`
}

type Node struct {
	Num          int    `json:"num"`
	UploadMbps   int    `json:"upload_bw_mbps"`
	DownloadMbps int    `json:"download_bw_mbps"`
	Country      string `json:"country"`
	Supernode    bool   `json:"supernode"`
}

type Edge struct {
	Source    int `json:"source"`
	Target    int `json:"target"`
	LatencyMs int `json:"latency_ms"`
}

func Load(path string) (*Topology, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var t Topology
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &t, nil
}

func (t *Topology) Save(path string) error {
	data, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// PeerLists returns each node's sorted neighbours, indexed by node number.
func (t *Topology) PeerLists() [][]int {
	peers := make([][]int, len(t.Nodes))
	for i := range peers {
		peers[i] = []int{}
	}
	for _, e := range t.Edges {
		peers[e.Source] = append(peers[e.Source], e.Target)
		peers[e.Target] = append(peers[e.Target], e.Source)
	}
	for i, p := range peers {
		slices.Sort(p)
		peers[i] = slices.Compact(p)
	}
	return peers
}

//go:embed data/country_weights.json
var weightsJSON []byte

//go:embed data/country_latencies.json
var latenciesJSON []byte

type country struct {
	name   string
	weight int
}

// countries keeps the file's order: the weighted draw walks it.
var countries = sync.OnceValue(func() []country {
	dec := json.NewDecoder(bytes.NewReader(weightsJSON))
	if _, err := dec.Token(); err != nil {
		panic(err)
	}
	var out []country
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			panic(err)
		}
		var w int
		if err := dec.Decode(&w); err != nil {
			panic(err)
		}
		out = append(out, country{tok.(string), w})
	}
	return out
})

var latencies = sync.OnceValue(func() map[string]map[string]int {
	var l map[string]map[string]int
	if err := json.Unmarshal(latenciesJSON, &l); err != nil {
		panic(err)
	}
	return l
})

// Known reports whether the country has a draw weight.
func Known(name string) bool {
	return slices.ContainsFunc(countries(), func(c country) bool { return c.name == name })
}

type countrySelector struct {
	cumulative []int
	rng        *pyrand.Rand
}

func newCountrySelector(rng *pyrand.Rand) *countrySelector {
	s := &countrySelector{rng: rng}
	total := 0
	for _, c := range countries() {
		total += c.weight
		s.cumulative = append(s.cumulative, total)
	}
	return s
}

func (s *countrySelector) next() string {
	cs := countries()
	r := s.rng.Below(s.cumulative[len(s.cumulative)-1])
	for i, cum := range s.cumulative {
		if r < cum {
			return cs[i].name
		}
	}
	return cs[len(cs)-1].name
}

// superStream gives the supernode draw its own generator, so it does not move the country
// draw.
const superStream = 7

// FinalityGroupDegree is the same-subnet neighbour floor for finality-subnet members: the
// attestation flood needs every member able to form a full D=8 mesh, which the connectivity tree
// alone (leaves at degree 1) cannot give. Mirrored by netsim's finalityGroupDegree.
const FinalityGroupDegree = 12

// SupernodeIDs is the sorted set of nodes with supernode bandwidth: node 0, plus an
// independent draw per other node. Empty when the fraction is ~0. The proposer schedule and
// the bandwidths both read it, so they agree.
func SupernodeIDs(numNodes int, fraction float64, seed int64) []int {
	if fraction <= 0.0001 {
		return nil
	}
	s := new(big.Int).Mul(big.NewInt(seed), big.NewInt(1_000_003))
	rng := pyrand.New(s.Add(s, big.NewInt(superStream)))
	supers := []int{0}
	for i := 1; i < numNodes; i++ {
		if rng.Random() < fraction {
			supers = append(supers, i)
		}
	}
	return supers
}

// Bandwidth is the link of each node class, in Mbit/s.
type Bandwidth struct {
	HomeUp, HomeDown, SuperUp, SuperDown int
}

var DefaultBandwidth = Bandwidth{HomeUp: 25, HomeDown: 50, SuperUp: 1024, SuperDown: 1024}

func (b Bandwidth) of(supernode bool) (up, down int) {
	if supernode {
		return b.SuperUp, b.SuperDown
	}
	return b.HomeUp, b.HomeDown
}

// Params are the draw knobs. LatencyMultiple scales every country-pair latency before the
// MinLatencyMs floor; the result is written to topology.json, so both backends read it.
type Params struct {
	NumNodes          int
	Degree            int // K: target peers per node
	Seed              int64
	SuperNodeFraction float64
	MinLatencyMs      int
	LatencyMultiple   float64
	Bandwidth         Bandwidth
}

func (p Params) latency(src, dst string) int {
	lat, ok := latencies()[src][dst]
	if !ok {
		lat = 100
	}
	return max(pyrand.Round(float64(lat)*p.LatencyMultiple), p.MinLatencyMs)
}

func (p Params) nodes(sel *countrySelector) []Node {
	supers := SupernodeIDs(p.NumNodes, p.SuperNodeFraction, p.Seed)
	nodes := make([]Node, p.NumNodes)
	for i := range nodes {
		super := slices.Contains(supers, i)
		up, down := p.Bandwidth.of(super)
		nodes[i] = Node{Num: i, UploadMbps: up, DownloadMbps: down, Country: sel.next(),
			Supernode: super}
	}
	return nodes
}

func (p Params) edges(nodes []Node, adj []map[int]bool) []Edge {
	var edges []Edge
	for u := range adj {
		for _, v := range slices.Sorted(maps.Keys(adj[u])) {
			edges = append(edges, Edge{u, v, p.latency(nodes[u].Country, nodes[v].Country)})
		}
	}
	return edges
}

// Random is the block-only graph: a random spanning tree, then random fill toward degree K
// where both ends are below K.
func Random(p Params) *Topology {
	rng := pyrand.NewInt(p.Seed)
	nodes := p.nodes(newCountrySelector(rng))
	g := newGraph(p.NumNodes)
	for i := 1; i < p.NumNodes; i++ {
		g.add(i, rng.Below(i))
	}
	maxAttempts := p.NumNodes * 10
	for u := range p.NumNodes {
		for attempts := 0; len(g.adj[u]) < p.Degree && attempts < maxAttempts; attempts++ {
			v := rng.Below(p.NumNodes)
			if v != u && !g.adj[u][v] && len(g.adj[v]) < p.Degree {
				g.add(u, v)
			}
		}
	}
	return &Topology{Nodes: nodes, Edges: p.edges(nodes, g.adj)}
}

// Subnet is the discv5-biased graph for every scheduled run: a global random spanning tree
// (the block topic), one random spanning tree per membership group the plan carries
// (attestation subnets, column custodians, sync subnets, finality subnets — each floods
// within its group), a link from each proposer into each column group it does not custody
// (its fanout publish; only without a full-custody backbone), a co-member fill for finality
// subnets, then random fill toward K. Group edges count toward K, so the real degree can
// exceed it. Mirrors netsim's discv5Graph.
func Subnet(p Params, a *schedule.Assignment) *Topology {
	rng := pyrand.NewInt(p.Seed)
	nodes := p.nodes(newCountrySelector(rng))
	g := newGraph(p.NumNodes)
	all := make([]int, p.NumNodes)
	for i := range all {
		all[i] = i
	}
	g.randomTree(all, rng)
	for _, groups := range [][][]int{a.SubnetSubscribers, a.ColumnSubscribers, a.SyncSubscribers} {
		for _, ids := range groups {
			g.randomTree(ids, rng)
		}
	}
	g.linkProposers(a, rng)
	for _, ids := range a.FinalitySubscribers {
		g.randomTree(ids, rng)
		g.groupFill(ids, FinalityGroupDegree, rng)
	}
	g.fill(min(p.Degree, p.NumNodes-1), rng)
	return &Topology{Nodes: nodes, Edges: p.edges(nodes, g.adj)}
}

type Placement struct {
	Country   string
	Supernode bool
}

// Place gives node i the country and bandwidth of placement[i] and recomputes every edge
// latency. The graph does not change.
func (t *Topology) Place(p Params, placement []Placement) *Topology {
	out := &Topology{Nodes: make([]Node, len(t.Nodes)), Edges: make([]Edge, len(t.Edges))}
	for i, n := range t.Nodes {
		pl := placement[n.Num]
		up, down := p.Bandwidth.of(pl.Supernode)
		out.Nodes[i] = Node{Num: n.Num, UploadMbps: up, DownloadMbps: down, Country: pl.Country,
			Supernode: pl.Supernode}
	}
	for i, e := range t.Edges {
		lat := p.latency(placement[e.Source].Country, placement[e.Target].Country)
		out.Edges[i] = Edge{e.Source, e.Target, lat}
	}
	return out
}

type graph struct {
	adj []map[int]bool
}

func newGraph(n int) *graph {
	g := &graph{adj: make([]map[int]bool, n)}
	for i := range g.adj {
		g.adj[i] = map[int]bool{}
	}
	return g
}

func (g *graph) add(i, j int) {
	if i == j || i < 0 || j < 0 || i >= len(g.adj) || j >= len(g.adj) {
		return
	}
	g.adj[i][j] = true
	g.adj[j][i] = true
}

func (g *graph) randomTree(ids []int, rng *pyrand.Rand) {
	for i := 1; i < len(ids); i++ {
		g.add(ids[i], ids[rng.Below(i)])
	}
}

func (g *graph) groupFill(ids []int, k int, rng *pyrand.Rand) {
	members := make(map[int]bool, len(ids))
	for _, id := range ids {
		members[id] = true
	}
	target := min(k, len(ids)-1)
	for _, i := range ids {
		inGroup := 0
		for p := range g.adj[i] {
			if members[p] {
				inGroup++
			}
		}
		for tries := 0; inGroup < target && tries < k*4; {
			peer := ids[rng.Below(len(ids))]
			tries++
			if peer == i || g.adj[i][peer] {
				continue
			}
			g.add(i, peer)
			inGroup++
		}
	}
}

func (g *graph) linkProposers(a *schedule.Assignment, rng *pyrand.Rand) {
	for _, s := range a.Slots {
		for _, ids := range a.ColumnSubscribers {
			if len(ids) == 0 || slices.ContainsFunc(ids, func(m int) bool {
				return m == s.Proposer || g.adj[s.Proposer][m]
			}) {
				continue
			}
			g.add(s.Proposer, ids[rng.Below(len(ids))])
		}
	}
}

func (g *graph) fill(k int, rng *pyrand.Rand) {
	for i := range g.adj {
		for tries := 0; len(g.adj[i]) < k && tries < k*4; tries++ {
			g.add(i, rng.Below(len(g.adj)))
		}
	}
}
