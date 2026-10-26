package shadow

import (
	"errors"
	"fmt"
	"strconv"
)

type GMLKind int

const (
	GMLInt GMLKind = iota
	GMLFloat
	GMLString
	GMLList
)

// GMLValue is one GML value; Kind says which field holds it.
type GMLValue struct {
	Kind  GMLKind
	Int   int64
	Float float64
	Str   string
	List  []GMLPair
}

// GMLPair is one key-value pair. A list keeps its pairs in order and may repeat a key (a graph
// has one node pair per node).
type GMLPair struct {
	Key   string
	Value GMLValue
}

// ParseGML reads a GML (Graph Modelling Language) document, the format of Shadow's network
// graph: a list of key-value pairs, a value being an integer, a real, a quoted string or a
// bracketed list. A '#' between pairs starts a comment to the line end.
func ParseGML(src string) ([]GMLPair, error) {
	p := &gmlParser{src: src, line: 1}
	pairs, err := p.list(false)
	if err != nil {
		return nil, fmt.Errorf("gml: line %d: %w", p.line, err)
	}
	return pairs, nil
}

type gmlParser struct {
	src  string
	pos  int
	line int
}

func (p *gmlParser) skipSpace() {
	for p.pos < len(p.src) {
		switch c := p.src[p.pos]; {
		case c == '\n':
			p.line++
			p.pos++
		case c == ' ' || c == '\t' || c == '\r':
			p.pos++
		case c == '#':
			for p.pos < len(p.src) && p.src[p.pos] != '\n' {
				p.pos++
			}
		default:
			return
		}
	}
}

func (p *gmlParser) list(nested bool) ([]GMLPair, error) {
	var pairs []GMLPair
	for {
		p.skipSpace()
		if p.pos == len(p.src) {
			if nested {
				return nil, errors.New("unclosed '['")
			}
			return pairs, nil
		}
		if p.src[p.pos] == ']' {
			if !nested {
				return nil, errors.New("unexpected ']'")
			}
			p.pos++
			return pairs, nil
		}
		key, err := p.key()
		if err != nil {
			return nil, err
		}
		v, err := p.value(key)
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, GMLPair{key, v})
	}
}

func (p *gmlParser) key() (string, error) {
	start := p.pos
	for p.pos < len(p.src) && isGMLKeyChar(p.src[p.pos], p.pos == start) {
		p.pos++
	}
	if p.pos == start {
		return "", fmt.Errorf("want a key, got %q", p.src[p.pos])
	}
	return p.src[start:p.pos], nil
}

func isGMLKeyChar(c byte, first bool) bool {
	letter := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
	return letter || !first && c >= '0' && c <= '9'
}

func (p *gmlParser) value(key string) (GMLValue, error) {
	p.skipSpace()
	if p.pos == len(p.src) {
		return GMLValue{}, fmt.Errorf("key %q has no value", key)
	}
	switch c := p.src[p.pos]; {
	case c == '[':
		p.pos++
		pairs, err := p.list(true)
		return GMLValue{Kind: GMLList, List: pairs}, err
	case c == '"':
		end := p.pos + 1
		for end < len(p.src) && p.src[end] != '"' {
			if p.src[end] == '\n' {
				p.line++
			}
			end++
		}
		if end == len(p.src) {
			return GMLValue{}, fmt.Errorf("key %q: unterminated string", key)
		}
		s := p.src[p.pos+1 : end]
		p.pos = end + 1
		return GMLValue{Kind: GMLString, Str: s}, nil
	case c == '+' || c == '-' || c == '.' || c >= '0' && c <= '9':
		return p.number(key)
	}
	return GMLValue{}, fmt.Errorf("key %q: want a value, got %q", key, p.src[p.pos])
}

func (p *gmlParser) number(key string) (GMLValue, error) {
	start := p.pos
	isReal := false
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == '.' || c == 'e' || c == 'E' {
			isReal = true
		} else if !(c >= '0' && c <= '9' || c == '+' || c == '-') {
			break
		}
		p.pos++
	}
	text := p.src[start:p.pos]
	if !isReal {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return GMLValue{}, fmt.Errorf("key %q: bad integer %q", key, text)
		}
		return GMLValue{Kind: GMLInt, Int: n}, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return GMLValue{}, fmt.Errorf("key %q: bad real %q", key, text)
	}
	return GMLValue{Kind: GMLFloat, Float: f}, nil
}

type GMLGraph struct {
	Directed bool
	Nodes    []GMLNode
	Edges    []GMLEdge
	Attrs    map[string]GMLValue // the graph's other pairs
}

type GMLNode struct {
	ID    int64
	Attrs map[string]GMLValue // all pairs but id
}

type GMLEdge struct {
	Source int64
	Target int64
	Attrs  map[string]GMLValue // all pairs but source and target
}

// ParseGMLGraph reads a document with one top-level graph. Nodes and edges keep the file's
// order. A node needs an integer id, an edge an integer source and target; a repeated
// attribute is an error.
func ParseGMLGraph(src string) (*GMLGraph, error) {
	pairs, err := ParseGML(src)
	if err != nil {
		return nil, err
	}
	var body []GMLPair
	found := false
	for _, p := range pairs {
		if p.Key != "graph" {
			continue
		}
		if found {
			return nil, errors.New("gml: more than one graph")
		}
		if p.Value.Kind != GMLList {
			return nil, errors.New("gml: graph is not a list")
		}
		body, found = p.Value.List, true
	}
	if !found {
		return nil, errors.New("gml: no graph")
	}
	g := &GMLGraph{Attrs: map[string]GMLValue{}}
	for _, p := range body {
		switch p.Key {
		case "node":
			attrs, ids, err := gmlAttributes(p, "id")
			if err != nil {
				return nil, err
			}
			g.Nodes = append(g.Nodes, GMLNode{ID: ids[0], Attrs: attrs})
		case "edge":
			attrs, ends, err := gmlAttributes(p, "source", "target")
			if err != nil {
				return nil, err
			}
			g.Edges = append(g.Edges, GMLEdge{Source: ends[0], Target: ends[1], Attrs: attrs})
		default:
			if _, dup := g.Attrs[p.Key]; dup {
				return nil, fmt.Errorf("gml: graph repeats %q", p.Key)
			}
			g.Attrs[p.Key] = p.Value
		}
	}
	if d, ok := g.Attrs["directed"]; ok {
		if d.Kind != GMLInt {
			return nil, errors.New("gml: directed is not an integer")
		}
		g.Directed = d.Int != 0
		delete(g.Attrs, "directed")
	}
	return g, nil
}

func gmlAttributes(p GMLPair, required ...string) (map[string]GMLValue, []int64, error) {
	if p.Value.Kind != GMLList {
		return nil, nil, fmt.Errorf("gml: %s is not a list", p.Key)
	}
	attrs := map[string]GMLValue{}
	for _, a := range p.Value.List {
		if _, dup := attrs[a.Key]; dup {
			return nil, nil, fmt.Errorf("gml: %s repeats %q", p.Key, a.Key)
		}
		attrs[a.Key] = a.Value
	}
	ints := make([]int64, len(required))
	for i, k := range required {
		v, ok := attrs[k]
		if !ok || v.Kind != GMLInt {
			return nil, nil, fmt.Errorf("gml: %s without an integer %s", p.Key, k)
		}
		ints[i] = v.Int
		delete(attrs, k)
	}
	return attrs, ints, nil
}
