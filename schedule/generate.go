package schedule

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

// FinalityGroupDegree is the same-subnet neighbour floor for finality-subnet members: the
// attestation flood needs every member able to form a full D=8 mesh, which the connectivity tree
// alone (leaves at degree 1) cannot give.
const FinalityGroupDegree = 12

// The draw keys. Each draw has its own generator, newRand(seed, key...), so a change to one
// draw does not move the others: the generator is ChaCha8 seeded with the SHA-256 of the
// key. A per-slot draw adds the slot to its key, so the draw of
// slot n does not depend on num_slots. Every schedule.json depends on these numbers: a new
// draw gets a new number, and no number changes. The keys of the three seeds are separate
// sets.
const (
	// The schedule seed.
	keySubnets             = 1
	keyCommittees          = 2 // + slot
	keyAggregators         = 3 // + slot
	keyFullCustody         = 4
	keyColumns             = 5
	keySyncMembers         = 6
	keySyncAggregators     = 7 // + slot
	keyACVoters            = 8 // + slot
	keyFinalitySubnets     = 9
	keyFinalityAggregators = 10 // + slot
	keyFinalitySubnetOf    = 12
	keyFinalityRoundOf     = 13
	keyPTCVoters           = 14 // + slot
	keyFinalityBuckets     = 15 // + slot, subnet
	keyProofAggregators    = 16 // + slot

	// The validator-distribution seed.
	keyValidatorCounts = 11

	// The topology seed. The peer graph and the countries use the seed with no key.
	keySupernodes = 7
)

func newRand(seed int64, key ...int) *rand.Rand {
	b := binary.LittleEndian.AppendUint64(nil, uint64(seed))
	for _, k := range key {
		b = binary.LittleEndian.AppendUint64(b, uint64(k))
	}
	return rand.New(rand.NewChaCha8(sha256.Sum256(b)))
}

// Generate validates c, draws the schedule and the topology, and returns the complete
// schedule.json value (Run = *c, Peers = the topology's peer lists) plus the topology. The
// topology gets the draw's supernode set and node groups, so the bandwidths, the proposers and
// the peer graph agree. Every draw has its own generator, newRand(seed, key...), so
// one config gives one run.
func Generate(c *config.Config) (*Assignment, *topology.Topology, error) {
	if err := Validate(c); err != nil {
		return nil, nil, err
	}
	supers := supernodes(c)
	a, err := newDraw(c, supers).assignment()
	if err != nil {
		return nil, nil, err
	}
	t := &c.Topology
	var countries []string
	if t.Placement != nil {
		countries = make([]string, len(t.Placement))
		for i, p := range t.Placement {
			countries[i] = p.Country
		}
	}
	topo := topology.Draw(topology.Params{
		NumNodes:        t.NumNodes,
		Degree:          t.Degree,
		Supers:          supers,
		Countries:       countries,
		MinLatencyMs:    t.MinLatencyMs,
		LatencyMultiple: t.LatencyMultiple,
		Bandwidth: topology.Bandwidth{HomeUp: t.HomeUploadMbps, HomeDown: t.HomeDownloadMbps,
			SuperUp: t.SuperUploadMbps, SuperDown: t.SuperDownloadMbps},
	}, a.Groups(), newRand(t.Seed))
	a.Run = *c
	a.Peers = topo.PeerLists()
	return a, topo, nil
}

// Groups are the node sets the peer graph must serve: each subnet, column and sync group
// floods within itself, each proposer publishes into the column groups, and the finality
// subnets carry the attestation flood.
func (a *Assignment) Groups() topology.Groups {
	publishers := make([]int, len(a.Slots))
	for i, sp := range a.Slots {
		publishers[i] = sp.Proposer
	}
	return topology.Groups{
		Connected:   slices.Concat(a.SubnetSubscribers, a.ColumnSubscribers, a.SyncSubscribers),
		Publishers:  publishers,
		PublishInto: a.ColumnSubscribers,
		Dense:       a.FinalitySubscribers,
		DenseDegree: FinalityGroupDegree,
	}
}

func supernodes(c *config.Config) []int {
	t := &c.Topology
	if t.Placement == nil {
		return topology.SupernodeIDs(t.NumNodes, t.SuperNodeFraction,
			newRand(t.Seed, keySupernodes))
	}
	var out []int
	for i, p := range t.Placement {
		if p.Supernode {
			out = append(out, i)
		}
	}
	return out
}

func fullCustody(c *config.Config, supers int) int {
	return int(math.RoundToEven(c.DataColumns.FullCustodyFraction * float64(supers)))
}

// draw is the state one Generate derives from the config; every other knob is read from the
// config where the draw uses it.
type draw struct {
	c      *config.Config
	n      int
	v      int   // Σ counts under a tiered or explicit distribution
	supers []int // sorted
	counts []int // validators per node; nil when uniform
	nodeOf func(val int) int
	// Per committee and per sync subnet; 0 without an aggregate deadline.
	aggregators     int
	syncAggregators int
	// Per (subnet, round) cell: the stagger's publish buckets, or X under FC committees.
	buckets          int
	ptcSize          int
	proofAggregators int
}

func newDraw(c *config.Config, supers []int) *draw {
	d := &draw{c: c, n: c.Topology.NumNodes, v: c.Attestation.Validators, supers: supers}
	d.nodeOf = func(val int) int { return val % d.n }
	if !uniform(c) {
		d.counts = d.validatorCounts()
		bounds := make([]int, len(d.counts))
		d.v = 0
		for i, n := range d.counts {
			d.v += n
			bounds[i] = d.v
		}
		d.nodeOf = func(val int) int {
			return sort.Search(len(bounds), func(i int) bool { return bounds[i] > val })
		}
	}
	if c.Attestation.AggregateDueMs > 0 {
		d.aggregators = c.Attestation.TargetAggregators
		if c.Sync.Enabled {
			d.syncAggregators = c.Sync.TargetAggregators
		}
	}
	d.buckets = fcAttestationStaggerBuckets(c)
	if dc := &c.DecoupledConsensus; dc.Enabled && dc.FCCommitteesPerSubnetPerSlot > 1 {
		d.buckets = dc.FCCommitteesPerSubnetPerSlot
	}
	if c.EPBS.Enabled {
		d.ptcSize = c.EPBS.PTCSize
	}
	if c.PQ.Enabled && c.PQ.MergeMode == config.PQMergeProofAggregators {
		d.proofAggregators = c.PQ.ProofAggregators
	}
	return d
}

// assignment draws the schedule. Block proposers rotate over the sorted supernodes (all nodes
// when there are none), or over the full-custody set when columns are on: a proposer
// originates every column, so it must hold them all. Columns without supernodes have no
// full-custody backbone: every node custodies custody_floor columns, and a proposer publishes
// the others by fanout.
func (d *draw) assignment() (*Assignment, error) {
	c, at, dc := d.c, &d.c.Attestation, &d.c.DecoupledConsensus
	if !dc.Enabled && at.Committees*at.CommitteeSize > d.v {
		return nil, fmt.Errorf("C*s_c (%d) > V (%d): too many committee positions",
			at.Committees*at.CommitteeSize, d.v)
	}
	if dc.Enabled && dc.AcVoteSize > d.v {
		return nil, fmt.Errorf("ac_vote_size (%d) > V (%d)", dc.AcVoteSize, d.v)
	}
	a := &Assignment{SubnetSubscribers: [][]int{}, ValidatorCounts: d.counts}
	if !dc.Enabled {
		a.SubnetSubscribers = d.subscribers(at.Committees, keySubnets)
	}

	proposers := d.supers
	if len(proposers) == 0 {
		proposers = make([]int, d.n)
		for i := range proposers {
			proposers[i] = i
		}
	}
	if cols := &c.DataColumns; cols.Enabled && cols.NumColumns > 0 {
		if len(d.supers) > 0 {
			a.FullCustody = sampleFrom(newRand(c.Seed, keyFullCustody), d.supers,
				fullCustody(c, len(d.supers)))
			slices.Sort(a.FullCustody)
			proposers = a.FullCustody
		}
		a.NumColumns = cols.NumColumns
		a.ColumnSubscribers = d.columnSubscribers(a.FullCustody)
	}

	if s := &c.Sync; s.Enabled && s.Subnets > 0 {
		members := sample(newRand(c.Seed, keySyncMembers), d.n, s.Size)
		a.SyncSubscribers = make([][]int, s.Subnets)
		for j, node := range members {
			a.SyncSubscribers[j%s.Subnets] = append(a.SyncSubscribers[j%s.Subnets], node)
		}
		for _, subs := range a.SyncSubscribers {
			slices.Sort(subs)
		}
	}

	if dc.Enabled {
		a.FinalitySubscribers = d.subscribers(dc.FsSubnets, keyFinalitySubnets)
		r := newRand(c.Seed, keyFinalitySubnetOf)
		a.FinalitySubnetOf = make([]int, d.v)
		a.ValidatorsPerSubnet = make([]int, dc.FsSubnets)
		for v := range a.FinalitySubnetOf {
			a.FinalitySubnetOf[v] = r.IntN(dc.FsSubnets)
			a.ValidatorsPerSubnet[a.FinalitySubnetOf[v]]++
		}
		k := dc.AcSlotsPerFinalitySlot
		r = newRand(c.Seed, keyFinalityRoundOf)
		a.FinalityRoundOf = make([]int, d.v)
		a.ValidatorsPerRoundSubnet = make([][]int, k)
		for i := range a.ValidatorsPerRoundSubnet {
			a.ValidatorsPerRoundSubnet[i] = make([]int, dc.FsSubnets)
		}
		for v := range a.FinalityRoundOf {
			a.FinalityRoundOf[v] = r.IntN(k)
			a.ValidatorsPerRoundSubnet[a.FinalityRoundOf[v]][a.FinalitySubnetOf[v]]++
		}
	}

	a.Params = Params{
		N: d.n, V: d.v, C: at.Committees, Sc: at.CommitteeSize, SubnetCount: at.SubnetCount,
		SubnetsPerNode: at.SubnetsPerNode, SubscribeFloor: at.SubscribeFloor,
		TargetAggregators: d.aggregators, Seed: uint64(c.Seed), NumSlots: c.NumSlots,
		ProofAggregators: d.proofAggregators, PTCSize: d.ptcSize,
	}
	if dc.Enabled {
		a.Params.AcVoteSize = dc.AcVoteSize
		a.Params.AcSlotsPerFinalitySlot = dc.AcSlotsPerFinalitySlot
		a.Params.FsSubnets = dc.FsSubnets
		a.Params.FinalityAttestationAggregators = dc.FinalityAttestationAggregators
		if dc.FCCommitteesPerSubnetPerSlot > 1 {
			a.Params.FCCommitteesPerSubnetPerSlot = dc.FCCommitteesPerSubnetPerSlot
		}
	}
	a.Slots = make([]SlotPlan, c.NumSlots)
	for s := range a.Slots {
		a.Slots[s] = d.slotPlan(a, s, proposers[s%len(proposers)])
	}
	return a, nil
}

func sample(r *rand.Rand, n, k int) []int {
	if k < 0 || k > n {
		panic(fmt.Sprintf("sample %d of %d", k, n))
	}
	moved := make(map[int]int, k)
	at := func(i int) int {
		if v, ok := moved[i]; ok {
			return v
		}
		return i
	}
	out := make([]int, k)
	for i := range out {
		j := i + r.IntN(n-i)
		out[i] = at(j)
		moved[j] = at(i)
	}
	return out
}

func sampleFrom[T any](r *rand.Rand, pop []T, k int) []T {
	out := make([]T, k)
	for i, j := range sample(r, len(pop), k) {
		out[i] = pop[j]
	}
	return out
}

func shuffle(r *rand.Rand, xs []int) {
	r.Shuffle(len(xs), func(i, j int) { xs[i], xs[j] = xs[j], xs[i] })
}

func choice(r *rand.Rand, weights []float64) int {
	total := 0.0
	for _, w := range weights {
		total += w
	}
	x := r.Float64() * total
	for i, w := range weights {
		if x < w {
			return i
		}
		x -= w
	}
	return len(weights) - 1
}

// superSigma is the supernode tier's log-normal shape; μ is solved for the mean.
const superSigma = 1.0

func (d *draw) validatorCounts() []int {
	vd := &d.c.ValidatorDistribution
	if vd.Type == "explicit" {
		return slices.Clone(vd.Counts)
	}
	lo, hi := float64(vd.Super.Min), float64(vd.Super.Max)
	r := newRand(vd.Seed, keyValidatorCounts)
	mu := lognormMu(lo, hi, vd.Super.Mean, superSigma)
	counts := make([]int, d.n)
	for node := range counts {
		if slices.Contains(d.supers, node) {
			for {
				x := math.Exp(mu + superSigma*r.NormFloat64())
				if lo <= x && x <= hi {
					counts[node] = int(math.RoundToEven(x))
					break
				}
			}
		} else {
			counts[node] = choice(r, vd.Regular.Weights) + 1
		}
	}
	return counts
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

// subscribers is a stable subscribe set over count subnets: every node subscribes
// min(subnets_per_node, count) random subnets, then each subnet below the floor is topped up,
// so it has ≥ min(subscribe_floor, N) subscribers (its mesh core).
func (d *draw) subscribers(count, key int) [][]int {
	at := &d.c.Attestation
	r := newRand(d.c.Seed, key)
	subs := make([]map[int]bool, count)
	for i := range subs {
		subs[i] = map[int]bool{}
	}
	spn := min(at.SubnetsPerNode, count)
	for node := range d.n {
		for _, s := range sample(r, count, spn) {
			subs[s][node] = true
		}
	}
	topUp(r, subs, min(at.SubscribeFloor, d.n), d.n)
	return sortedSets(subs)
}

// columnSubscribers: column i's custodians are the full-custody backbone plus the ordinary
// nodes that drew i.
func (d *draw) columnSubscribers(fullCustody []int) [][]int {
	dc := &d.c.DataColumns
	r := newRand(d.c.Seed, keyColumns)
	cols := make([]map[int]bool, dc.NumColumns)
	for i := range cols {
		cols[i] = map[int]bool{}
		for _, node := range fullCustody {
			cols[i][node] = true
		}
	}
	custody := min(dc.CustodyFloor, dc.NumColumns)
	for node := range d.n {
		if slices.Contains(fullCustody, node) {
			continue
		}
		for _, col := range sample(r, dc.NumColumns, custody) {
			cols[col][node] = true
		}
	}
	if floor := min(dc.PerSubnetFloor, d.n); floor > 0 {
		topUp(r, cols, floor, d.n)
	}
	return sortedSets(cols)
}

func topUp(r *rand.Rand, sets []map[int]bool, floor, n int) {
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
		shuffle(r, extra)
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

func (d *draw) slotPlan(a *Assignment, slot, proposer int) SlotPlan {
	c, at, dc := d.c, &d.c.Attestation, &d.c.DecoupledConsensus
	sp := SlotPlan{
		Slot: slot, Proposer: proposer,
		Committees: [][]AttesterRef{}, SubnetOf: []int{}, Aggregators: [][]int{},
	}
	refs := func(vals []int, subnet func(pos int) int) []AttesterRef {
		out := make([]AttesterRef, len(vals))
		for pos, v := range vals {
			out[pos] = AttesterRef{Node: d.nodeOf(v), Val: v, Subnet: subnet(pos), Position: pos}
		}
		return out
	}
	global := func(int) int { return 0 }
	if !dc.Enabled {
		sc := at.CommitteeSize
		vals := sample(newRand(c.Seed, keyCommittees, slot), d.v, at.Committees*sc)
		aggRng := newRand(c.Seed, keyAggregators, slot)
		for ci := range at.Committees {
			seats := refs(vals[ci*sc:(ci+1)*sc], func(int) int { return ci })
			sp.Committees = append(sp.Committees, seats)
			sp.SubnetOf = append(sp.SubnetOf, ci)
			subs := a.SubnetSubscribers[ci]
			aggs := []int{}
			if at.Enabled {
				aggs = sampleFrom(aggRng, subs, min(d.aggregators, len(subs)))
			}
			slices.Sort(aggs)
			sp.Aggregators = append(sp.Aggregators, aggs)
		}
	}
	if a.SyncSubscribers != nil && d.syncAggregators > 0 {
		r := newRand(c.Seed, keySyncAggregators, slot)
		sp.SyncAggregators = make([][]int, len(a.SyncSubscribers))
		for i, subs := range a.SyncSubscribers {
			sp.SyncAggregators[i] = sampleFrom(r, subs, min(d.syncAggregators, len(subs)))
			slices.Sort(sp.SyncAggregators[i])
		}
	}
	if dc.Enabled {
		sp.ACVoters = refs(sample(newRand(c.Seed, keyACVoters, slot), d.v, dc.AcVoteSize), global)
		aggRng := newRand(c.Seed, keyFinalityAggregators, slot)
		committees := dc.FCCommitteesPerSubnetPerSlot * dc.FsSubnets
		sp.FinalityAggregators = make([][]AttesterRef, committees)
		for com := range committees {
			vals := sample(aggRng, d.v, min(dc.FinalityAttestationAggregators, d.v))
			sp.FinalityAggregators[com] = refs(vals, func(int) int { return com % dc.FsSubnets })
		}
	}
	if d.buckets > 0 && a.ValidatorsPerRoundSubnet != nil {
		cells := a.ValidatorsPerRoundSubnet[slot%dc.AcSlotsPerFinalitySlot]
		sp.FinalityAttestationBuckets = make([][]int, len(cells))
		for subnet, size := range cells {
			r := newRand(c.Seed, keyFinalityBuckets, slot, subnet)
			sp.FinalityAttestationBuckets[subnet] = dealBuckets(r, size, d.buckets)
		}
	}
	if d.proofAggregators > 0 {
		sp.ProofAggregators = sample(newRand(c.Seed, keyProofAggregators, slot), d.n, d.proofAggregators)
		slices.Sort(sp.ProofAggregators)
	}
	if d.ptcSize > 0 {
		sp.PTCVoters = refs(sample(newRand(c.Seed, keyPTCVoters, slot), d.v, min(d.ptcSize, d.v)), global)
	}
	return sp
}

// dealBuckets deals a cell's shuffled positions round-robin from a random start bucket, so
// bucket sizes differ by ≤ 1 and small cells do not pile into bucket 0.
func dealBuckets(r *rand.Rand, size, buckets int) []int {
	order := make([]int, size)
	for i := range order {
		order[i] = i
	}
	shuffle(r, order)
	start := r.IntN(buckets)
	out := make([]int, size)
	for i, pos := range order {
		out[pos] = (start + i) % buckets
	}
	return out
}
