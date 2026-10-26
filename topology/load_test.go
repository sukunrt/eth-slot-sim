package topology

import (
	"os"
	"path/filepath"
	"testing"
)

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
