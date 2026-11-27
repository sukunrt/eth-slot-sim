package schedule

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sort"

	"github.com/ethp2p/slot-sim/pyrand"
)

// DrawParams are the draw knobs. V, C and s_c are independent (only C·s_c ≤ V). A phase is
// off at its zero: NumColumns, SyncSubnets, PTCSize, Decoupled.
type DrawParams struct {
	N                 int
	V                 int
	C                 int // committees per slot (= active attestation subnets)
	Sc                int // attesters per committee per slot
	SubnetCount       int
	SubnetsPerNode    int // subnets a node subscribes (capped at the count; finality subnets too)
	SubscribeFloor    int // min subscribers per active (or finality) subnet
	TargetAggregators int // per committee
	Seed              int64
	NumSlots          int

	// Data columns. Every ordinary node holds CustodyFloor seeded-random columns;
	// F = round(FullCustodyFraction·|supers|) supernodes hold all of them (the relay backbone).
	NumColumns          int
	CustodyFloor        int
	FullCustodyFraction float64
	ColumnBackboneFloor int // min F, so every column subnet has a backbone core
	PerSubnetFloor      int // thin-column top-up (0 = off; the backbone covers every column)

	// Sync committee: SyncSize member nodes, member j on subnet j % SyncSubnets;
	// SyncTargetAggregators per subnet per slot.
	SyncSize              int
	SyncSubnets           int
	SyncTargetAggregators int

	// Decoupled consensus (replaces committees and sync; needs data columns). AcVoteSize validators
	// vote on the availability chain each slot; finality subnets partition the VALIDATOR set;
	// FinalityAttestationAggregators validators per finality committee, drawn from the whole set.
	Decoupled                      bool
	AcVoteSize                     int
	AcSlotsPerFinalitySlot         int
	FsSubnets                      int
	FinalityAttestationAggregators int

	PTCSize int // Payload Timeliness Committee per slot (0 ⇒ off)

	// Segregation: round s % k's validators attest in AC slot s, aggregators drawn every slot.
	ValidatorSegregation bool
	// Each (subnet, round) cell is dealt into this many publish buckets (stagger) or
	// committees (FC committees, when > 1). Both need segregation; they exclude each other.
	FCAttestationStaggerBuckets  int
	FCCommitteesPerSubnetPerSlot int
	// PQ: this many nodes per round merge FC aggregates (0 ⇒ none). Needs segregation.
	ProofAggregators int

	// Validator→node distribution. "uniform": v on node v % N. "tiered": regular nodes draw
	// count i+1 with RegularWeights[i], supernodes a log-normal truncated to
	// [SuperMin, SuperMax] with mean SuperMean. "explicit": ExplicitCounts. Under
	// tiered/explicit V = Σ counts (the V knob is ignored) and ids are contiguous by node.
	Dist           string
	RegularWeights []float64
	SuperMin       int
	SuperMax       int
	SuperMean      float64
	DistSeed       int64
	ExplicitCounts []int
}

// rng is the generator for one draw stream, keyed by integers only.
func rng(seed int64, stream ...int) *pyrand.Rand {
	mixed := big.NewInt(seed)
	mul := big.NewInt(1_000_003)
	for _, s := range stream {
		mixed.Mul(mixed, mul)
		mixed.Add(mixed, big.NewInt(int64(s)))
	}
	return pyrand.New(mixed)
}

// Generate draws the plan. Block proposers rotate over the sorted supernodes (all nodes when
// there are none), or over the full-custody set when columns are on: a proposer originates
// every column, so it must hold them all.
func Generate(p DrawParams, supers []int) (*Assignment, error) {
	supers = slices.Sorted(slices.Values(supers))
	var counts []int
	if p.Dist != "uniform" && p.Dist != "" {
		var err error
		if counts, err = validatorCounts(p, supers); err != nil {
			return nil, err
		}
		p.V = 0
		for _, c := range counts {
			p.V += c
		}
	}
	nodeOf := func(val int) int { return val % p.N }
	if counts != nil {
		bounds := make([]int, len(counts))
		total := 0
		for i, c := range counts {
			total += c
			bounds[i] = total
		}
		nodeOf = func(val int) int {
			return sort.Search(len(bounds), func(i int) bool { return bounds[i] > val })
		}
	}
	if !p.Decoupled {
		if p.C*p.Sc > p.V {
			return nil, fmt.Errorf("C*s_c (%d) > V (%d): too many committee positions", p.C*p.Sc, p.V)
		}
		if p.C > p.SubnetCount {
			return nil, fmt.Errorf("C (%d) > subnet_count (%d): no committee→subnet map", p.C, p.SubnetCount)
		}
	}
	a := &Assignment{SubnetSubscribers: [][]int{}, ValidatorCounts: counts}
	if !p.Decoupled {
		a.SubnetSubscribers = drawSubscribers(p, p.C, 1)
	}

	proposers := supers
	if len(proposers) == 0 {
		proposers = make([]int, p.N)
		for i := range proposers {
			proposers[i] = i
		}
	}
	if p.NumColumns > 0 {
		if len(supers) == 0 {
			return nil, errors.New("data columns need supernodes (super_node_fraction > 0) for the backbone")
		}
		f := pyrand.Round(p.FullCustodyFraction * float64(len(supers)))
		if f < p.ColumnBackboneFloor {
			return nil, fmt.Errorf("full-custody F=%d < column_backbone_floor (%d): "+
				"raise full_custody_fraction or super_node_fraction", f, p.ColumnBackboneFloor)
		}
		a.FullCustody = pyrand.SampleFrom(rng(p.Seed, 4), supers, f)
		slices.Sort(a.FullCustody)
		a.NumColumns = p.NumColumns
		a.ColumnSubscribers = columnSubscribers(p, a.FullCustody)
		proposers = a.FullCustody
	}

	if p.SyncSubnets > 0 && !p.Decoupled {
		if p.SyncSize > p.N {
			return nil, fmt.Errorf("sync_size (%d) > N (%d)", p.SyncSize, p.N)
		}
		if p.SyncSubnets > p.SyncSize {
			return nil, fmt.Errorf("sync_subnets (%d) > sync_size (%d)", p.SyncSubnets, p.SyncSize)
		}
		members := rng(p.Seed, 6).Sample(p.N, p.SyncSize)
		a.SyncSubscribers = make([][]int, p.SyncSubnets)
		for j, node := range members {
			a.SyncSubscribers[j%p.SyncSubnets] = append(a.SyncSubscribers[j%p.SyncSubnets], node)
		}
		for _, s := range a.SyncSubscribers {
			slices.Sort(s)
		}
	}

	if p.ValidatorSegregation && !p.Decoupled {
		return nil, errors.New("validator_segregation requires decoupled")
	}
	if p.FCAttestationStaggerBuckets > 0 && !p.ValidatorSegregation {
		return nil, errors.New("fc_attestation_stagger_buckets requires validator_segregation")
	}
	if p.FCCommitteesPerSubnetPerSlot < 1 {
		return nil, errors.New("fc_committees_per_subnet_per_slot must be >= 1")
	}
	if p.FCCommitteesPerSubnetPerSlot > 1 {
		if !p.ValidatorSegregation {
			return nil, errors.New("fc_committees_per_subnet_per_slot > 1 requires validator_segregation")
		}
		if p.FCAttestationStaggerBuckets > 0 {
			return nil, errors.New("fc_committees_per_subnet_per_slot > 1 excludes the stagger")
		}
	}
	if p.ProofAggregators > 0 && !p.ValidatorSegregation {
		return nil, errors.New("proof_aggregators requires validator_segregation")
	}
	if p.ProofAggregators > p.N {
		return nil, fmt.Errorf("proof_aggregators (%d) > N (%d)", p.ProofAggregators, p.N)
	}
	if p.Decoupled {
		if p.NumColumns <= 0 {
			return nil, errors.New("decoupled consensus needs data columns (num_columns > 0) — " +
				"they gate the AC vote")
		}
		if p.AcVoteSize > p.V {
			return nil, fmt.Errorf("ac_vote_size (%d) > V (%d)", p.AcVoteSize, p.V)
		}
		if p.FsSubnets > p.N {
			return nil, fmt.Errorf("fs_subnets (%d) > N (%d)", p.FsSubnets, p.N)
		}
		a.FinalitySubscribers = drawSubscribers(p, p.FsSubnets, 9)
		r := rng(p.Seed, 12)
		a.FinalitySubnetOf = make([]int, p.V)
		a.ValidatorsPerSubnet = make([]int, p.FsSubnets)
		for v := range a.FinalitySubnetOf {
			a.FinalitySubnetOf[v] = r.Below(p.FsSubnets)
			a.ValidatorsPerSubnet[a.FinalitySubnetOf[v]]++
		}
		if p.ValidatorSegregation {
			k := p.AcSlotsPerFinalitySlot
			if k < 1 {
				return nil, errors.New("validator_segregation needs ac_slots_per_finality_slot >= 1")
			}
			r := rng(p.Seed, 13)
			a.FinalityRoundOf = make([]int, p.V)
			a.ValidatorsPerRoundSubnet = make([][]int, k)
			for i := range a.ValidatorsPerRoundSubnet {
				a.ValidatorsPerRoundSubnet[i] = make([]int, p.FsSubnets)
			}
			for v := range a.FinalityRoundOf {
				a.FinalityRoundOf[v] = r.Below(k)
				a.ValidatorsPerRoundSubnet[a.FinalityRoundOf[v]][a.FinalitySubnetOf[v]]++
			}
		}
	}

	a.Params = Params{
		N: p.N, V: p.V, C: p.C, Sc: p.Sc, SubnetCount: p.SubnetCount,
		SubnetsPerNode: p.SubnetsPerNode, SubscribeFloor: p.SubscribeFloor,
		TargetAggregators: p.TargetAggregators, Seed: uint64(p.Seed), NumSlots: p.NumSlots,
		PTCSize: p.PTCSize,
	}
	if p.Decoupled {
		a.Params.AcVoteSize = p.AcVoteSize
		a.Params.AcSlotsPerFinalitySlot = p.AcSlotsPerFinalitySlot
		a.Params.FsSubnets = p.FsSubnets
		a.Params.FinalityAttestationAggregators = p.FinalityAttestationAggregators
		if p.FCCommitteesPerSubnetPerSlot > 1 {
			a.Params.FCCommitteesPerSubnetPerSlot = p.FCCommitteesPerSubnetPerSlot
		}
		a.Params.ProofAggregators = p.ProofAggregators
	}
	a.Slots = make([]SlotPlan, p.NumSlots)
	for s := range a.Slots {
		a.Slots[s] = slotPlan(p, a, s, proposers[s%len(proposers)], nodeOf)
	}
	return a, nil
}

// superSigma is the supernode tier's log-normal shape; μ is solved for the mean.
const superSigma = 1.0

func validatorCounts(p DrawParams, supers []int) ([]int, error) {
	switch p.Dist {
	case "explicit":
		if len(p.ExplicitCounts) != p.N {
			return nil, errors.New("explicit dist needs explicit_counts of length N")
		}
		return slices.Clone(p.ExplicitCounts), nil
	case "tiered":
	default:
		return nil, fmt.Errorf("unknown dist %q", p.Dist)
	}
	if len(supers) == 0 {
		return nil, errors.New("tiered dist needs supernodes (super_node_fraction > 0)")
	}
	lo, hi := float64(p.SuperMin), float64(p.SuperMax)
	if !(lo <= p.SuperMean && p.SuperMean <= hi) {
		return nil, fmt.Errorf("super_mean (%v) must lie in [super_min, super_max] [%d, %d]",
			p.SuperMean, p.SuperMin, p.SuperMax)
	}
	r := rng(p.DistSeed, 11)
	mu := lognormMu(lo, hi, p.SuperMean, superSigma)
	counts := make([]int, p.N)
	for node := range counts {
		if slices.Contains(supers, node) {
			for {
				x := r.Lognormvariate(mu, superSigma)
				if lo <= x && x <= hi {
					counts[node] = pyrand.Round(x)
					break
				}
			}
		} else {
			counts[node] = r.Choice(p.RegularWeights) + 1
		}
	}
	return counts, nil
}

// lognormMu is the μ for which log-normal(μ, σ) truncated to [lo, hi] has the given mean.
// The truncated mean grows with μ, so bisection converges.
func lognormMu(lo, hi, mean, sigma float64) float64 {
	phi := func(z float64) float64 { return 0.5 * (1 + math.Erf(z/math.Sqrt(2))) }
	truncMean := func(mu float64) float64 {
		a, b := (math.Log(lo)-mu)/sigma, (math.Log(hi)-mu)/sigma
		denom := phi(b) - phi(a)
		if denom <= 0 {
			if a > 0 {
				return lo
			}
			return hi
		}
		return math.Exp(mu+sigma*sigma/2) * (phi(b-sigma) - phi(a-sigma)) / denom
	}
	loMu, hiMu := math.Log(lo)-4*sigma, math.Log(hi)+4*sigma
	for range 100 {
		mid := (loMu + hiMu) / 2
		if truncMean(mid) < mean {
			loMu = mid
		} else {
			hiMu = mid
		}
	}
	return (loMu + hiMu) / 2
}

// drawSubscribers is a stable subscribe set over count subnets: every node subscribes
// min(SubnetsPerNode, count) random subnets, then each subnet below the floor is topped up,
// so it has ≥ min(SubscribeFloor, N) subscribers (its mesh core).
func drawSubscribers(p DrawParams, count, stream int) [][]int {
	r := rng(p.Seed, stream)
	subs := make([]map[int]bool, count)
	for i := range subs {
		subs[i] = map[int]bool{}
	}
	spn := min(p.SubnetsPerNode, count)
	for node := range p.N {
		for _, s := range r.Sample(count, spn) {
			subs[s][node] = true
		}
	}
	topUp(r, subs, min(p.SubscribeFloor, p.N), p.N)
	return sortedSets(subs)
}

// columnSubscribers: column i's custodians are the full-custody backbone plus the ordinary
// nodes that drew i.
func columnSubscribers(p DrawParams, fullCustody []int) [][]int {
	r := rng(p.Seed, 5)
	cols := make([]map[int]bool, p.NumColumns)
	for i := range cols {
		cols[i] = map[int]bool{}
		for _, node := range fullCustody {
			cols[i][node] = true
		}
	}
	custody := min(p.CustodyFloor, p.NumColumns)
	for node := range p.N {
		if slices.Contains(fullCustody, node) {
			continue
		}
		for _, c := range r.Sample(p.NumColumns, custody) {
			cols[c][node] = true
		}
	}
	if floor := min(p.PerSubnetFloor, p.N); floor > 0 {
		topUp(r, cols, floor, p.N)
	}
	return sortedSets(cols)
}

func topUp(r *pyrand.Rand, sets []map[int]bool, floor, n int) {
	for _, s := range sets {
		if len(s) >= floor {
			continue
		}
		var extra []int
		for node := range n {
			if !s[node] {
				extra = append(extra, node)
			}
		}
		pyrand.Shuffle(r, extra)
		for _, node := range extra[:floor-len(s)] {
			s[node] = true
		}
	}
}

func sortedSets(sets []map[int]bool) [][]int {
	out := make([][]int, len(sets))
	for i, s := range sets {
		out[i] = make([]int, 0, len(s))
		for node := range s {
			out[i] = append(out[i], node)
		}
		slices.Sort(out[i])
	}
	return out
}

func slotPlan(p DrawParams, a *Assignment, slot, proposer int, nodeOf func(int) int) SlotPlan {
	sp := SlotPlan{
		Slot: slot, Proposer: proposer,
		Committees: [][]AttesterRef{}, SubnetOf: []int{}, Aggregators: [][]int{},
	}
	refs := func(vals []int, subnet func(pos int) int) []AttesterRef {
		out := make([]AttesterRef, len(vals))
		for pos, v := range vals {
			out[pos] = AttesterRef{Node: nodeOf(v), Val: v, Subnet: subnet(pos), Position: pos}
		}
		return out
	}
	global := func(int) int { return 0 }
	if !p.Decoupled {
		vals := rng(p.Seed, 2, slot).Sample(p.V, p.C*p.Sc)
		aggRng := rng(p.Seed, 3, slot)
		for ci := range p.C {
			seats := refs(vals[ci*p.Sc:(ci+1)*p.Sc], func(int) int { return ci })
			sp.Committees = append(sp.Committees, seats)
			sp.SubnetOf = append(sp.SubnetOf, ci)
			subs := a.SubnetSubscribers[ci]
			aggs := pyrand.SampleFrom(aggRng, subs, min(p.TargetAggregators, len(subs)))
			slices.Sort(aggs)
			sp.Aggregators = append(sp.Aggregators, aggs)
		}
	}
	if a.SyncSubscribers != nil {
		r := rng(p.Seed, 7, slot)
		sp.SyncAggregators = make([][]int, len(a.SyncSubscribers))
		for i, subs := range a.SyncSubscribers {
			sp.SyncAggregators[i] = pyrand.SampleFrom(r, subs, min(p.SyncTargetAggregators, len(subs)))
			slices.Sort(sp.SyncAggregators[i])
		}
	}
	if p.Decoupled {
		sp.ACVoters = refs(rng(p.Seed, 8, slot).Sample(p.V, p.AcVoteSize), global)
		// Base: one draw per finality slot, on its boundary slot. Segregated: a fresh draw every
		// slot. Same stream; the modes exclude each other.
		var aggRng *pyrand.Rand
		if p.ValidatorSegregation {
			aggRng = rng(p.Seed, 10, slot)
		} else if slot%p.AcSlotsPerFinalitySlot == 0 {
			aggRng = rng(p.Seed, 10, slot/p.AcSlotsPerFinalitySlot)
		}
		if aggRng != nil {
			committees := p.FCCommitteesPerSubnetPerSlot * p.FsSubnets
			sp.FinalityAggregators = make([][]AttesterRef, committees)
			for c := range committees {
				vals := aggRng.Sample(p.V, min(p.FinalityAttestationAggregators, p.V))
				sp.FinalityAggregators[c] = refs(vals, func(int) int { return c % p.FsSubnets })
			}
		}
	}
	buckets := p.FCAttestationStaggerBuckets
	if p.FCCommitteesPerSubnetPerSlot > 1 {
		buckets = p.FCCommitteesPerSubnetPerSlot
	}
	if buckets > 0 && a.ValidatorsPerRoundSubnet != nil {
		cells := a.ValidatorsPerRoundSubnet[slot%p.AcSlotsPerFinalitySlot]
		sp.FinalityAttestationBuckets = make([][]int, len(cells))
		for subnet, size := range cells {
			sp.FinalityAttestationBuckets[subnet] = dealBuckets(rng(p.Seed, 15, slot, subnet), size, buckets)
		}
	}
	if p.ProofAggregators > 0 {
		sp.ProofAggregators = rng(p.Seed, 16, slot).Sample(p.N, p.ProofAggregators)
		slices.Sort(sp.ProofAggregators)
	}
	if p.PTCSize > 0 {
		sp.PTCVoters = refs(rng(p.Seed, 14, slot).Sample(p.V, min(p.PTCSize, p.V)), global)
	}
	return sp
}

// dealBuckets deals a cell's shuffled positions round-robin from a random start bucket, so
// bucket sizes differ by ≤ 1 and small cells do not pile into bucket 0.
func dealBuckets(r *pyrand.Rand, size, buckets int) []int {
	order := make([]int, size)
	for i := range order {
		order[i] = i
	}
	pyrand.Shuffle(r, order)
	start := r.Below(buckets)
	out := make([]int, size)
	for i, pos := range order {
		out[pos] = (start + i) % buckets
	}
	return out
}
