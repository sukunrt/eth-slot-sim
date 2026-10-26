package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ethp2p/slot-sim/config"
)

var update = flag.Bool("update", false, "rewrite testdata/golden.json")

// testdata/golden.json pins the draw (schedule.json without its run section) and the topology
// of each testdata config. The hashes were recorded when the Go planner was checked equal to
// the Python one it replaced. Rewrite with -update only for a deliberate draw change.
func TestGoldenPlans(t *testing.T) {
	paths, err := filepath.Glob("testdata/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]map[string]string{}
	for _, path := range paths {
		c, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		p, err := Build(c)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		name := strings.TrimSuffix(filepath.Base(path), ".yaml")
		got[name] = map[string]string{
			"schedule": hash(t, drawnDoc(t, p)),
			"topology": hash(t, p.Topology),
		}
	}
	golden := filepath.Join("testdata", "golden.json")
	if *update {
		data, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(golden, append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	data, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]map[string]string
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != len(got) {
		t.Errorf("golden has %d configs, testdata %d", len(want), len(got))
	}
	for name, hashes := range got {
		for file, h := range hashes {
			if want[name][file] != h {
				t.Errorf("%s: %s.json changed", name, file)
			}
		}
	}
}

func drawnDoc(t *testing.T, p *Plan) map[string]json.RawMessage {
	data, err := json.Marshal(p.Doc())
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	delete(doc, "run")
	return doc
}

func hash(t *testing.T, v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
