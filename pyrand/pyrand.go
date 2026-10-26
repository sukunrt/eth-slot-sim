// Package pyrand reproduces CPython 3.13's random.Random for an int seed, draw for draw: the
// Mersenne Twister, its seeding, and the methods the planner uses. The schedule and topology
// draws were made in Python first; this keeps every seed's plan identical to the one the
// Python generator drew.
package pyrand

import (
	"math"
	"math/big"
	"math/bits"
	"slices"
)

const (
	n         = 624
	m         = 397
	matrixA   = 0x9908b0df
	upperMask = 0x80000000
	lowerMask = 0x7fffffff
)

// nvMagic is CPython's NV_MAGICCONST = 4·exp(-0.5)/sqrt(2), fixed as its exact float so the
// libm in use cannot move it.
const nvMagic = 1.7155277699214135

type Rand struct {
	mt  [n]uint32
	mti int
}

// New seeds like random.Random(seed): the absolute value, as little-endian 32-bit words,
// through init_by_array.
func New(seed *big.Int) *Rand {
	abs := new(big.Int).Abs(seed)
	var key []uint32
	mask := big.NewInt(0xffffffff)
	for abs.Sign() > 0 {
		key = append(key, uint32(new(big.Int).And(abs, mask).Uint64()))
		abs.Rsh(abs, 32)
	}
	if len(key) == 0 {
		key = []uint32{0}
	}
	r := &Rand{}
	r.initByArray(key)
	return r
}

func NewInt(seed int64) *Rand {
	return New(big.NewInt(seed))
}

func (r *Rand) initGenrand(s uint32) {
	r.mt[0] = s
	for i := 1; i < n; i++ {
		r.mt[i] = 1812433253*(r.mt[i-1]^(r.mt[i-1]>>30)) + uint32(i)
	}
	r.mti = n
}

func (r *Rand) initByArray(key []uint32) {
	r.initGenrand(19650218)
	i, j := 1, 0
	for k := max(n, len(key)); k > 0; k-- {
		r.mt[i] = (r.mt[i] ^ ((r.mt[i-1] ^ (r.mt[i-1] >> 30)) * 1664525)) + key[j] + uint32(j)
		i++
		j++
		if i >= n {
			r.mt[0] = r.mt[n-1]
			i = 1
		}
		if j >= len(key) {
			j = 0
		}
	}
	for k := n - 1; k > 0; k-- {
		r.mt[i] = (r.mt[i] ^ ((r.mt[i-1] ^ (r.mt[i-1] >> 30)) * 1566083941)) - uint32(i)
		i++
		if i >= n {
			r.mt[0] = r.mt[n-1]
			i = 1
		}
	}
	r.mt[0] = 0x80000000
}

func (r *Rand) uint32() uint32 {
	if r.mti >= n {
		mag := [2]uint32{0, matrixA}
		var kk int
		for kk = 0; kk < n-m; kk++ {
			y := (r.mt[kk] & upperMask) | (r.mt[kk+1] & lowerMask)
			r.mt[kk] = r.mt[kk+m] ^ (y >> 1) ^ mag[y&1]
		}
		for ; kk < n-1; kk++ {
			y := (r.mt[kk] & upperMask) | (r.mt[kk+1] & lowerMask)
			r.mt[kk] = r.mt[kk+(m-n)] ^ (y >> 1) ^ mag[y&1]
		}
		y := (r.mt[n-1] & upperMask) | (r.mt[0] & lowerMask)
		r.mt[n-1] = r.mt[m-1] ^ (y >> 1) ^ mag[y&1]
		r.mti = 0
	}
	y := r.mt[r.mti]
	r.mti++
	y ^= y >> 11
	y ^= (y << 7) & 0x9d2c5680
	y ^= (y << 15) & 0xefc60000
	y ^= y >> 18
	return y
}

// Random is random(): a 53-bit float in [0, 1).
func (r *Rand) Random() float64 {
	a, b := r.uint32()>>5, r.uint32()>>6
	return (float64(a)*67108864.0 + float64(b)) * (1.0 / 9007199254740992.0)
}

// Getrandbits is getrandbits(k) for k ≤ 64.
func (r *Rand) Getrandbits(k int) uint64 {
	if k <= 32 {
		if k == 0 {
			return 0
		}
		return uint64(r.uint32() >> (32 - k))
	}
	var out uint64
	for i := 0; k > 0; i, k = i+1, k-32 {
		w := r.uint32()
		if k < 32 {
			w >>= 32 - k
		}
		out |= uint64(w) << (32 * i)
	}
	return out
}

// Below is _randbelow(n) = randrange(n): uniform in [0, n), n > 0.
func (r *Rand) Below(n int) int {
	k := bits.Len64(uint64(n))
	x := r.Getrandbits(k)
	for x >= uint64(n) {
		x = r.Getrandbits(k)
	}
	return int(x)
}

// Randint is randint(a, b): uniform in [a, b].
func (r *Rand) Randint(a, b int) int {
	return a + r.Below(b-a+1)
}

// Sample is sample(range(n), k): k distinct ints from [0, n), in draw order. For any other
// population, index it with the result.
func (r *Rand) Sample(n, k int) []int {
	if k < 0 || k > n {
		panic("pyrand: sample larger than population or negative")
	}
	result := make([]int, k)
	setsize := 21
	if k > 5 {
		setsize += pow4(int(math.Ceil(math.Log(float64(k*3)) / math.Log(4))))
	}
	if n <= setsize {
		pool := make([]int, n)
		for i := range pool {
			pool[i] = i
		}
		for i := range k {
			j := r.Below(n - i)
			result[i] = pool[j]
			pool[j] = pool[n-i-1]
		}
		return result
	}
	selected := make(map[int]bool, k)
	for i := range k {
		j := r.Below(n)
		for selected[j] {
			j = r.Below(n)
		}
		selected[j] = true
		result[i] = j
	}
	return result
}

// SampleFrom is sample(pop, k).
func SampleFrom[T any](r *Rand, pop []T, k int) []T {
	idx := r.Sample(len(pop), k)
	out := make([]T, k)
	for i, j := range idx {
		out[i] = pop[j]
	}
	return out
}

// Shuffle is shuffle(xs).
func Shuffle[T any](r *Rand, xs []T) {
	for i := len(xs) - 1; i > 0; i-- {
		j := r.Below(i + 1)
		xs[i], xs[j] = xs[j], xs[i]
	}
}

// Choice is choices(range(len(weights)), weights)[0]: an index drawn with the given weights.
func (r *Rand) Choice(weights []float64) int {
	cum := make([]float64, len(weights))
	total := 0.0
	for i, w := range weights {
		total += w
		cum[i] = total
	}
	x := r.Random() * total
	hi := len(cum) - 1
	i, _ := slices.BinarySearchFunc(cum[:hi], x, func(c, t float64) int {
		if c <= t {
			return -1
		}
		return 1
	})
	return i
}

func (r *Rand) Normalvariate(mu, sigma float64) float64 {
	var z float64
	for {
		u1 := r.Random()
		u2 := 1.0 - r.Random()
		z = nvMagic * (u1 - 0.5) / u2
		if z*z/4.0 <= -math.Log(u2) {
			break
		}
	}
	return mu + z*sigma
}

func (r *Rand) Lognormvariate(mu, sigma float64) float64 {
	return math.Exp(r.Normalvariate(mu, sigma))
}

// Round is Python's round(x) for a float: half to even.
func Round(x float64) int {
	return int(math.RoundToEven(x))
}

func pow4(e int) int {
	return 1 << (2 * e)
}
