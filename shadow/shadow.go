// Package shadow writes Shadow's config: one host per node, each running slot-sim-node with
// its node number and the run's schedule.json, on a GML network built from the topology.
package shadow

import (
	"fmt"
	"math"
	"os"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

// GML is the network graph: per-node bandwidth, a 1 ms self-loop per node, and one edge per
// topology edge with its latency.
func GML(t *topology.Topology) string {
	var b strings.Builder
	b.WriteString("graph [\n  directed 0\n")
	for _, n := range t.Nodes {
		fmt.Fprintf(&b, "  node [\n    id %d\n    host_bandwidth_up \"%d Mbit\"\n"+
			"    host_bandwidth_down \"%d Mbit\"\n  ]\n", n.Num, n.UploadMbps, n.DownloadMbps)
	}
	edge := func(src, dst, latencyMs int) {
		fmt.Fprintf(&b, "  edge [\n    source %d\n    target %d\n    latency \"%d ms\"\n"+
			"    packet_loss 0.0\n  ]\n", src, dst, latencyMs)
	}
	for _, n := range t.Nodes {
		edge(n.Num, n.Num, 1)
	}
	for _, e := range t.Edges {
		edge(e.Source, e.Target, e.LatencyMs)
	}
	b.WriteString("]")
	return b.String()
}

// StopTimeMinutes is the stop time in whole minutes (Shadow rejects fractions): startup, the
// slots, the drain and a margin, never below the config's floor.
func StopTimeMinutes(c *config.Config) int {
	needed := c.StartupSeconds + c.NumSlots*c.SlotDurationSeconds + c.DrainSeconds + 30
	return max(int(math.Ceil(c.StopTimeMinutes)), (needed+59)/60)
}

type process struct {
	Path      string `yaml:"path"`
	Args      string `yaml:"args"`
	StartTime string `yaml:"start_time"`
}

type host struct {
	NetworkNodeID int       `yaml:"network_node_id"`
	Processes     []process `yaml:"processes"`
}

type doc struct {
	General struct {
		StopTime          string `yaml:"stop_time"`
		LogLevel          string `yaml:"log_level"`
		Progress          bool   `yaml:"progress"`
		HeartbeatInterval string `yaml:"heartbeat_interval"`
	} `yaml:"general"`
	Network struct {
		Graph struct {
			Type   string `yaml:"type"`
			Inline string `yaml:"inline"`
		} `yaml:"graph"`
		UseShortestPath bool `yaml:"use_shortest_path"`
	} `yaml:"network"`
	Hosts              map[string]host `yaml:"hosts"`
	HostOptionDefaults *hostOptions    `yaml:"host_option_defaults,omitempty"`
}

type hostOptions struct {
	PcapEnabled     bool   `yaml:"pcap_enabled"`
	PcapCaptureSize string `yaml:"pcap_capture_size"`
}

// Write writes shadow.yaml. schedulePath must be absolute: a host's cwd is its own data dir.
func Write(path string, c *config.Config, t *topology.Topology, schedulePath, binary string) error {
	var d doc
	d.General.StopTime = fmt.Sprintf("%d min", StopTimeMinutes(c))
	d.General.LogLevel = c.LogLevel
	d.General.Progress = true
	d.General.HeartbeatInterval = "10s"
	d.Network.Graph.Type = "gml"
	d.Network.Graph.Inline = GML(t)
	d.Network.UseShortestPath = true
	d.Hosts = make(map[string]host, len(t.Nodes))
	for _, n := range t.Nodes {
		d.Hosts[fmt.Sprintf("node%d", n.Num)] = host{
			NetworkNodeID: n.Num,
			Processes: []process{{
				Path:      binary,
				Args:      fmt.Sprintf("-node-num=%d -schedule=%s", n.Num, schedulePath),
				StartTime: "0 sec",
			}},
		}
	}
	if c.Pcap { // <interface>.pcap per host; a record keeps the full packet length
		d.HostOptionDefaults = &hostOptions{PcapEnabled: true, PcapCaptureSize: "96 B"}
	}
	data, err := yaml.Marshal(&d)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
