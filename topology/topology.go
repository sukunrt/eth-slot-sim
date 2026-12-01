// Package topology draws the long-lived network: each node's country and bandwidth, and the
// peer graph with per-direction country-pair latencies. topology.json is its file; Shadow's GML
// and the simnet fabric are both built from it, so both backends see one graph. It knows no
// schedule or config: the caller gives the node groups and the supernode set as plain ids.
package topology

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sync"

	"github.com/ethp2p/slot-sim/rng"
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
	rng        *rand.Rand
}

func newCountrySelector(rng *rand.Rand) *countrySelector {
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
	r := s.rng.IntN(s.cumulative[len(s.cumulative)-1])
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

// SupernodeIDs is the sorted set of nodes with supernode bandwidth: node 0, plus an
// independent draw per other node. Empty when the fraction is ~0. The proposer schedule and
// the bandwidths both read it, so they agree.
func SupernodeIDs(numNodes int, fraction float64, seed int64) []int {
	if fraction <= 0.0001 {
		return nil
	}
	r := rng.New(seed, superStream)
	supers := []int{0}
	for i := 1; i < numNodes; i++ {
		if r.Float64() < fraction {
			supers = append(supers, i)
		}
	}
	return supers
}

// Bandwidth is the link of each node class, in Mbit/s.
type Bandwidth struct {
	HomeUp, HomeDown, SuperUp, SuperDown int
}

func (b Bandwidth) of(supernode bool) (up, down int) {
	if supernode {
		return b.SuperUp, b.SuperDown
	}
	return b.HomeUp, b.HomeDown
}

// Params are the draw knobs. LatencyMultiple scales every country-pair latency before the
// MinLatencyMs floor; the result is written to topology.json, so both backends read it.
// Countries does not change the graph: the weighted country draw runs for every node anyway.
type Params struct {
	NumNodes        int
	Degree          int // K: target peers per node
	Seed            int64
	Supers          []int    // sorted ids of the nodes with supernode bandwidth
	Countries       []string // optional, one per node: its country, in place of the weighted draw
	MinLatencyMs    int
	LatencyMultiple float64
	Bandwidth       Bandwidth
}

// Groups are the node sets the peer graph must serve, besides the global tree and degree K. A
// group floods within itself, so it needs a connected piece over in-group edges. A publisher
// sends into a PublishInto group it is not in by fanout, so it needs a neighbour there. A Dense
// member needs DenseDegree co-member links: a flood mesh of D peers needs more than the tree
// gives (its leaves have degree 1).
type Groups struct {
	Connected   [][]int // each gets one random spanning tree
	Publishers  []int   // each gets a link into every PublishInto group it is not in or next to
	PublishInto [][]int
	Dense       [][]int // each gets a spanning tree, then a co-member fill to DenseDegree
	DenseDegree int
}

func (p Params) latency(src, dst string) int {
	lat, ok := latencies()[src][dst]
	if !ok {
		lat = 100
	}
	return max(int(math.RoundToEven(float64(lat)*p.LatencyMultiple)), p.MinLatencyMs)
}

func (p Params) nodes(sel *countrySelector) []Node {
	nodes := make([]Node, p.NumNodes)
	for i := range nodes {
		country := sel.next()
		if p.Countries != nil {
			country = p.Countries[i]
		}
		super := slices.Contains(p.Supers, i)
		up, down := p.Bandwidth.of(super)
		nodes[i] = Node{Num: i, UploadMbps: up, DownloadMbps: down, Country: country,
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

// Draw is the discv5-biased peer graph: a global random spanning tree (the block topic), one
// random spanning tree per Connected group, a link from each publisher into each PublishInto
// group it does not reach, a spanning tree and a co-member fill per Dense group, then random
// fill toward K. Group edges count toward K, so the real degree can exceed it. The draw order
// is fixed, so one input gives one topology.json. Mirrors netsim's discv5Graph.
func Draw(p Params, g Groups) *Topology {
	r := rng.New(p.Seed)
	nodes := p.nodes(newCountrySelector(r))
	gr := newGraph(p.NumNodes)
	all := make([]int, p.NumNodes)
	for i := range all {
		all[i] = i
	}
	gr.randomTree(all, r)
	for _, ids := range g.Connected {
		gr.randomTree(ids, r)
	}
	gr.linkPublishers(g.Publishers, g.PublishInto, r)
	for _, ids := range g.Dense {
		gr.randomTree(ids, r)
		gr.groupFill(ids, g.DenseDegree, r)
	}
	gr.fill(min(p.Degree, p.NumNodes-1), r)
	return &Topology{Nodes: nodes, Edges: p.edges(nodes, gr.adj)}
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

func (g *graph) randomTree(ids []int, rng *rand.Rand) {
	for i := 1; i < len(ids); i++ {
		g.add(ids[i], ids[rng.IntN(i)])
	}
}

func (g *graph) groupFill(ids []int, k int, rng *rand.Rand) {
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
			peer := ids[rng.IntN(len(ids))]
			tries++
			if peer == i || g.adj[i][peer] {
				continue
			}
			g.add(i, peer)
			inGroup++
		}
	}
}

func (g *graph) linkPublishers(publishers []int, groups [][]int, rng *rand.Rand) {
	for _, pub := range publishers {
		for _, ids := range groups {
			if len(ids) == 0 || slices.ContainsFunc(ids, func(m int) bool {
				return m == pub || g.adj[pub][m]
			}) {
				continue
			}
			g.add(pub, ids[rng.IntN(len(ids))])
		}
	}
}

func (g *graph) fill(k int, rng *rand.Rand) {
	for i := range g.adj {
		for tries := 0; len(g.adj[i]) < k && tries < k*4; tries++ {
			g.add(i, rng.IntN(len(g.adj)))
		}
	}
}
