package shadow

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseGML(t *testing.T) {
	src := `# a comment
Creator "test"
version 2
graph [
  # an indented comment
  label "a b"
  weight -1.5e2
  inner [ x 1 y [ z +3 ] ]
]
`
	got, err := ParseGML(src)
	if err != nil {
		t.Fatal(err)
	}
	want := []GMLPair{
		{"Creator", GMLValue{Kind: GMLString, Str: "test"}},
		{"version", GMLValue{Kind: GMLInt, Int: 2}},
		{"graph", GMLValue{Kind: GMLList, List: []GMLPair{
			{"label", GMLValue{Kind: GMLString, Str: "a b"}},
			{"weight", GMLValue{Kind: GMLFloat, Float: -150}},
			{"inner", GMLValue{Kind: GMLList, List: []GMLPair{
				{"x", GMLValue{Kind: GMLInt, Int: 1}},
				{"y", GMLValue{Kind: GMLList, List: []GMLPair{{"z", GMLValue{Kind: GMLInt, Int: 3}}}}},
			}}},
		}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ParseGML =\n%+v\nwant\n%+v", got, want)
	}
}

func TestParseGMLErrors(t *testing.T) {
	for name, c := range map[string]struct{ src, want string }{
		"unclosed list":   {"graph [ node [ id 1 ]", "line 1: unclosed '['"},
		"stray bracket":   {"a 1 ]", "unexpected ']'"},
		"no value":        {"a", `key "a" has no value`},
		"bad value":       {"a ]", `key "a": want a value`},
		"bad key":         {"1 2", "want a key"},
		"open string":     {"a \"x\n y", `key "a": unterminated string`},
		"bad integer":     {"a 1-2", `bad integer "1-2"`},
		"bad real":        {"a 1.2.3", `bad real "1.2.3"`},
		"error line":      {"a 1\nb 2\nc ]", "line 3:"},
		"string newlines": {"a \"x\ny\"\nb ]", "line 3:"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseGML(c.src)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want it to contain %q", err, c.want)
			}
		})
	}
}

func TestParseGMLGraph(t *testing.T) {
	src := `graph [
  directed 1
  name "g"
  node [ id 0 label "a" ]
  node [ id 1 ]
  edge [ source 0 target 1 latency "5 ms" ]
  edge [ source 1 target 1 ]
]`
	g, err := ParseGMLGraph(src)
	if err != nil {
		t.Fatal(err)
	}
	if !g.Directed {
		t.Error("directed = false")
	}
	wantAttrs := map[string]GMLValue{"name": {Kind: GMLString, Str: "g"}}
	if !reflect.DeepEqual(g.Attrs, wantAttrs) {
		t.Errorf("graph attrs = %+v, want %+v", g.Attrs, wantAttrs)
	}
	wantNodes := []GMLNode{
		{ID: 0, Attrs: map[string]GMLValue{"label": {Kind: GMLString, Str: "a"}}},
		{ID: 1, Attrs: map[string]GMLValue{}},
	}
	if !reflect.DeepEqual(g.Nodes, wantNodes) {
		t.Errorf("nodes = %+v, want %+v", g.Nodes, wantNodes)
	}
	wantEdges := []GMLEdge{
		{Source: 0, Target: 1, Attrs: map[string]GMLValue{"latency": {Kind: GMLString, Str: "5 ms"}}},
		{Source: 1, Target: 1, Attrs: map[string]GMLValue{}},
	}
	if !reflect.DeepEqual(g.Edges, wantEdges) {
		t.Errorf("edges = %+v, want %+v", g.Edges, wantEdges)
	}
}

func TestParseGMLGraphErrors(t *testing.T) {
	for name, c := range map[string]struct{ src, want string }{
		"no graph":       {"a 1", "no graph"},
		"two graphs":     {"graph [ ] graph [ ]", "more than one graph"},
		"graph scalar":   {"graph 1", "graph is not a list"},
		"node no id":     {"graph [ node [ label 1 ] ]", "node without an integer id"},
		"string id":      {`graph [ node [ id "1" ] ]`, "node without an integer id"},
		"edge no target": {"graph [ edge [ source 0 ] ]", "edge without an integer target"},
		"repeated attr":  {"graph [ node [ id 0 id 1 ] ]", `node repeats "id"`},
		"repeated graph": {"graph [ label 1 label 2 ]", `graph repeats "label"`},
		"bad directed":   {`graph [ directed "yes" ]`, "directed is not an integer"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseGMLGraph(c.src)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want it to contain %q", err, c.want)
			}
		})
	}
}
