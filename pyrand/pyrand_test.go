package pyrand

import (
	"encoding/json"
	"math"
	"math/big"
	"os"
	"slices"
	"testing"
)

// testdata/vectors.json was drawn by CPython 3.13's random.Random, one fresh generator per
// seed, the calls in the order below.
type vector struct {
	Seed      string      `json:"seed"`
	Bits32    []uint64    `json:"bits32"`
	Random    []float64   `json:"random"`
	Bits      [][2]uint64 `json:"bits"`
	Below     [][2]int    `json:"below"`
	Sample    [][3]any    `json:"sample"`
	Shuffle20 []int       `json:"shuffle20"`
	Choices   []int       `json:"choices"`
	Lognorm   []float64   `json:"lognorm"`
	Randint   []int       `json:"randint"`
}

func TestMatchesCPython(t *testing.T) {
	data, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vs []vector
	if err := json.Unmarshal(data, &vs); err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		seed, ok := new(big.Int).SetString(v.Seed, 10)
		if !ok {
			t.Fatalf("bad seed %q", v.Seed)
		}
		r := New(seed)
		for i, want := range v.Bits32 {
			if got := r.Getrandbits(32); got != want {
				t.Fatalf("seed %s: bits32[%d] = %d, want %d", v.Seed, i, got, want)
			}
		}
		for i, want := range v.Random {
			if got := r.Random(); got != want {
				t.Fatalf("seed %s: random[%d] = %v, want %v", v.Seed, i, got, want)
			}
		}
		for _, kb := range v.Bits {
			if got := r.Getrandbits(int(kb[0])); got != kb[1] {
				t.Fatalf("seed %s: getrandbits(%d) = %d, want %d", v.Seed, kb[0], got, kb[1])
			}
		}
		for _, nb := range v.Below {
			if got := r.Below(nb[0]); got != nb[1] {
				t.Fatalf("seed %s: randrange(%d) = %d, want %d", v.Seed, nb[0], got, nb[1])
			}
		}
		for _, s := range v.Sample {
			nn, k := int(s[0].(float64)), int(s[1].(float64))
			var want []int
			for _, x := range s[2].([]any) {
				want = append(want, int(x.(float64)))
			}
			if got := r.Sample(nn, k); !slices.Equal(got, want) {
				t.Fatalf("seed %s: sample(range(%d), %d) = %v, want %v", v.Seed, nn, k, got, want)
			}
		}
		xs := make([]int, 20)
		for i := range xs {
			xs[i] = i
		}
		Shuffle(r, xs)
		if !slices.Equal(xs, v.Shuffle20) {
			t.Fatalf("seed %s: shuffle = %v, want %v", v.Seed, xs, v.Shuffle20)
		}
		for i, want := range v.Choices {
			if got := r.Choice([]float64{0.65, 0.25, 0.10}) + 1; got != want {
				t.Fatalf("seed %s: choices[%d] = %d, want %d", v.Seed, i, got, want)
			}
		}
		for i, want := range v.Lognorm {
			if got := r.Lognormvariate(3.0, 1.0); !withinUlps(got, want, 2) {
				t.Fatalf("seed %s: lognorm[%d] = %v, want %v", v.Seed, i, got, want)
			}
		}
		for i, want := range v.Randint {
			if got := r.Randint(0, 99); got != want {
				t.Fatalf("seed %s: randint[%d] = %d, want %d", v.Seed, i, got, want)
			}
		}
	}
}

// withinUlps allows Go's math.Exp its last-bit difference from glibc's exp. The planner only
// uses rounded lognormal values, so the difference cannot reach a plan.
func withinUlps(a, b float64, ulps int) bool {
	lo, hi := b, b
	for range ulps {
		lo, hi = math.Nextafter(lo, math.Inf(-1)), math.Nextafter(hi, math.Inf(1))
	}
	return lo <= a && a <= hi
}

func TestRoundHalfEven(t *testing.T) {
	for _, c := range []struct {
		x    float64
		want int
	}{{0.5, 0}, {1.5, 2}, {2.5, 2}, {2.6, 3}, {-0.5, 0}} {
		if got := Round(c.x); got != c.want {
			t.Errorf("Round(%v) = %d, want %d", c.x, got, c.want)
		}
	}
}
