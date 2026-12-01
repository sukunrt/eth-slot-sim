package shadow

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

func toyTopology() *topology.Topology {
	nodes := make([]topology.Node, 3)
	for i := range nodes {
		nodes[i] = topology.Node{Num: i, UploadMbps: 25, DownloadMbps: 50, Country: "US"}
	}
	return &topology.Topology{Nodes: nodes, Edges: []topology.Edge{
		{Source: 0, Target: 1, LatencyMs: 10}, {Source: 1, Target: 0, LatencyMs: 10},
		{Source: 1, Target: 2, LatencyMs: 20}, {Source: 2, Target: 1, LatencyMs: 20},
		{Source: 2, Target: 0, LatencyMs: 30}, {Source: 0, Target: 2, LatencyMs: 30},
	}}
}

func toyConfig() *config.Config {
	c := config.Default()
	c.Topology.NumNodes, c.Topology.Degree = 3, 2
	return &c
}

func writeYAML(t *testing.T, c *config.Config) map[string]any {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shadow.yaml")
	err := Write(path, c, toyTopology(), "/run/schedule.json", "./slot-sim-node")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func at(v any, path ...string) any {
	for _, k := range path {
		m, _ := v.(map[string]any)
		v = m[k]
	}
	return v
}

func TestGML(t *testing.T) {
	topo := toyTopology()
	gml := GML(topo)
	for _, want := range []string{
		"graph [", `host_bandwidth_up "25 Mbit"`, `host_bandwidth_down "50 Mbit"`,
		`latency "10 ms"`,
	} {
		if !strings.Contains(gml, want) {
			t.Errorf("GML lacks %q", want)
		}
	}
	// One self-loop per node, one edge per topology edge.
	if got, want := strings.Count(gml, "edge ["), len(topo.Nodes)+len(topo.Edges); got != want {
		t.Errorf("%d edges, want %d", got, want)
	}
}

// The graph Shadow reads from shadow.yaml is the topology: each node's bandwidth, a 1 ms
// self-loop per node, then each topology edge with its latency.
func TestGMLRoundTrip(t *testing.T) {
	bw := topology.Bandwidth{HomeUp: 25, HomeDown: 50, SuperUp: 1024, SuperDown: 1024}
	topo := topology.Draw(topology.Params{
		NumNodes: 30, Degree: 6, Supers: topology.SupernodeIDs(30, 0.3, rand.New(rand.NewPCG(3, 1))),
		LatencyMultiple: 1, Bandwidth: bw,
	}, topology.Groups{}, rand.New(rand.NewPCG(3, 0)))
	c := toyConfig()
	c.Topology.NumNodes = len(topo.Nodes)
	path := filepath.Join(t.TempDir(), "shadow.yaml")
	if err := Write(path, c, topo, "/run/schedule.json", "./slot-sim-node"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	inline, _ := at(doc, "network", "graph", "inline").(string)
	g, err := ParseGMLGraph(inline)
	if err != nil {
		t.Fatal(err)
	}
	if g.Directed || len(g.Attrs) != 0 {
		t.Errorf("directed %v, attrs %v; want undirected, none", g.Directed, g.Attrs)
	}
	str := func(f string, a ...any) GMLValue {
		return GMLValue{Kind: GMLString, Str: fmt.Sprintf(f, a...)}
	}
	var wantNodes []GMLNode
	var wantEdges []GMLEdge
	link := func(src, dst, latencyMs int) GMLEdge {
		return GMLEdge{Source: int64(src), Target: int64(dst), Attrs: map[string]GMLValue{
			"latency":     str("%d ms", latencyMs),
			"packet_loss": {Kind: GMLFloat},
		}}
	}
	for _, n := range topo.Nodes {
		wantNodes = append(wantNodes, GMLNode{ID: int64(n.Num), Attrs: map[string]GMLValue{
			"host_bandwidth_up":   str("%d Mbit", n.UploadMbps),
			"host_bandwidth_down": str("%d Mbit", n.DownloadMbps),
		}})
		wantEdges = append(wantEdges, link(n.Num, n.Num, 1))
	}
	for _, e := range topo.Edges {
		wantEdges = append(wantEdges, link(e.Source, e.Target, e.LatencyMs))
	}
	if !reflect.DeepEqual(g.Nodes, wantNodes) {
		t.Errorf("nodes differ from the topology:\n%+v\nwant\n%+v", g.Nodes, wantNodes)
	}
	if !reflect.DeepEqual(g.Edges, wantEdges) {
		t.Errorf("edges differ from the topology:\n%+v\nwant\n%+v", g.Edges, wantEdges)
	}
}

func TestWriteStructure(t *testing.T) {
	doc := writeYAML(t, toyConfig())
	hosts, _ := at(doc, "hosts").(map[string]any)
	if len(hosts) != 3 || hosts["node0"] == nil || hosts["node1"] == nil || hosts["node2"] == nil {
		t.Fatalf("hosts = %v, want node0..node2", hosts)
	}
	if got := at(hosts, "node0", "network_node_id"); got != 0 {
		t.Errorf("node0 network_node_id = %v, want 0", got)
	}
	procs, _ := at(hosts, "node0", "processes").([]any)
	if len(procs) != 1 {
		t.Fatalf("node0 processes = %v, want one", procs)
	}
	want := map[string]any{
		"path":       "./slot-sim-node",
		"start_time": "0 sec",
		"args":       "-node-num=0 -schedule=/run/schedule.json",
	}
	if !reflect.DeepEqual(procs[0], want) {
		t.Errorf("node0 process = %v, want %v", procs[0], want)
	}
	if got := at(doc, "network", "use_shortest_path"); got != true {
		t.Errorf("use_shortest_path = %v, want true", got)
	}
	if got := at(doc, "network", "graph", "type"); got != "gml" {
		t.Errorf("graph type = %v, want gml", got)
	}
	if got, _ := at(doc, "general", "stop_time").(string); !strings.HasSuffix(got, " min") {
		t.Errorf("stop_time = %q, want whole minutes", got)
	}
	if _, ok := doc["host_option_defaults"]; ok {
		t.Error("host_option_defaults set without pcap")
	}
}

func TestWritePcap(t *testing.T) {
	c := toyConfig()
	c.Pcap = true
	want := map[string]any{"pcap_enabled": true, "pcap_capture_size": "96 B"}
	if got := writeYAML(t, c)["host_option_defaults"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("host_option_defaults = %v, want %v", got, want)
	}
}

// The run's own drain, not the config's floor, sets the stop time here.
func TestStopTimeCoversStartupSlotsDrain(t *testing.T) {
	c := config.Default()
	c.NumSlots, c.SlotDurationSeconds, c.StartupSeconds, c.DrainSeconds = 10, 12, 120, 40
	c.StopTimeMinutes = 1
	if got := StopTimeMinutes(&c); got*60 < 120+10*12+40 {
		t.Fatalf("stop time %d min < startup + slots + drain", got)
	}
}
