package rng

import (
	"slices"
	"testing"
)

func draw(seed int64, stream ...int) []uint64 {
	r := New(seed, stream...)
	out := make([]uint64, 8)
	for i := range out {
		out[i] = r.Uint64()
	}
	return out
}

func TestNewDeterministic(t *testing.T) {
	if !slices.Equal(draw(1, 4), draw(1, 4)) {
		t.Fatal("one key gave two streams")
	}
}

func TestNewKeysDiffer(t *testing.T) {
	keys := []struct {
		seed   int64
		stream []int
	}{{1, nil}, {2, nil}, {1, []int{0}}, {1, []int{4}}, {1, []int{4, 0}}, {1, []int{0, 4}}}
	for i, a := range keys {
		for _, b := range keys[i+1:] {
			if slices.Equal(draw(a.seed, a.stream...), draw(b.seed, b.stream...)) {
				t.Fatalf("keys %v and %v gave one stream", a, b)
			}
		}
	}
}

// Every schedule.json and topology.json depends on these values: a change redraws every run.
func TestNewPinned(t *testing.T) {
	if got := New(1).Uint64(); got != 0x9647d53234b558ac {
		t.Fatalf("New(1) first draw %#x", got)
	}
	if got := New(1, 7).Uint64(); got != 0x302fcf0ae22b3626 {
		t.Fatalf("New(1, 7) first draw %#x", got)
	}
}
