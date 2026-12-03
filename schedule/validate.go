package schedule

import (
	"errors"
	"fmt"
	"slices"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

// Validate is every cross-check of a config. Generate calls it first; simctl calls it before a
// remote sync, so a bad config fails before anything is drawn or sent. The draw itself checks
// only what needs a drawn value: the emergent V of a tiered or explicit distribution.
func Validate(c *config.Config) error {
	t := &c.Topology
	if min(t.HomeUploadMbps, t.HomeDownloadMbps, t.SuperUploadMbps, t.SuperDownloadMbps) <= 0 {
		return errors.New("topology bandwidths must be positive")
	}
	if t.Placement != nil {
		if len(t.Placement) != t.NumNodes {
			return fmt.Errorf("placement has %d nodes, not %d", len(t.Placement), t.NumNodes)
		}
		if t.SuperNodeFraction > 0 {
			return errors.New("set placement or super_node_fraction, not both")
		}
		var unknown []string
		for _, p := range t.Placement {
			if !topology.Known(p.Country) && !slices.Contains(unknown, p.Country) {
				unknown = append(unknown, p.Country)
			}
		}
		if unknown != nil {
			slices.Sort(unknown)
			return fmt.Errorf("placement has unknown countries: %q", unknown)
		}
	}
	if !slices.Contains([]string{"error", "warning", "info", "debug", "trace"}, c.LogLevel) {
		return fmt.Errorf("log_level %q: want error|warning|info|debug|trace", c.LogLevel)
	}
	if typ := c.ValidatorDistribution.Type; !slices.Contains(
		[]string{"uniform", "tiered", "explicit"}, typ) {
		return fmt.Errorf("validator_distribution.type %q: want uniform|tiered|explicit", typ)
	}
	if c.EPBS.Enabled && c.EPBS.ConsensusBlockSize <= 0 {
		return errors.New("epbs.consensus_block_size must be > 0")
	}
	// A worst-case-staggered node joins at MeshJoinStaggerSeconds and must still settle
	// before slot 0, else it publishes into an unformed mesh.
	if c.StartupSeconds <= c.MeshJoinStaggerSeconds {
		return fmt.Errorf("startup_seconds (%d) must exceed mesh_join_stagger_seconds (%d)",
			c.StartupSeconds, c.MeshJoinStaggerSeconds)
	}
	for _, check := range []func(*config.Config) error{
		checkCommittees, checkTransport, checkDataColumns, checkSync, checkDecoupled, checkPQ,
		checkAggregateTransport, checkValidatorDistribution, checkOnly,
	} {
		if err := check(c); err != nil {
			return err
		}
	}
	return nil
}

func uniform(c *config.Config) bool {
	return c.ValidatorDistribution.Type == "uniform"
}

func checkCommittees(c *config.Config) error {
	if c.DecoupledConsensus.Enabled {
		return nil
	}
	a := &c.Attestation
	if uniform(c) && a.Committees*a.CommitteeSize > a.Validators {
		return fmt.Errorf("C*s_c (%d) > V (%d): too many committee positions",
			a.Committees*a.CommitteeSize, a.Validators)
	}
	if a.Committees > a.SubnetCount {
		return fmt.Errorf("C (%d) > subnet_count (%d): no committee→subnet map",
			a.Committees, a.SubnetCount)
	}
	return nil
}

// maxPollinateCommittee is MAX_VALIDATORS_PER_COMMITTEE, the limit of a Pollinate bitlist.
const maxPollinateCommittee = 2048

func checkTransport(c *config.Config) error {
	switch c.Attestation.Transport {
	case "", config.TransportGossipsub:
		return nil
	case config.TransportPollinate:
	default:
		return fmt.Errorf("attestation.transport %q: want %s|%s", c.Attestation.Transport,
			config.TransportGossipsub, config.TransportPollinate)
	}
	if n := c.Attestation.CommitteeSize; n > maxPollinateCommittee {
		return fmt.Errorf("pollinate: committee_size (%d) > %d", n, maxPollinateCommittee)
	}
	p := &c.Pollinate
	if p.MDTickMs <= 0 || p.RequestTimeoutMs <= 0 || p.BatchSize <= 0 {
		return errors.New("pollinate: md_tick_ms, request_timeout_ms and batch_size must be > 0")
	}
	if min(p.SyncTickMs, p.DMD, p.DSync, p.DForward, p.DPublish) < 0 {
		return errors.New("pollinate: sync_tick_ms and the peer counts must be >= 0")
	}
	return nil
}

// maxWoofProof is MAX_STARK_PROOF_SIZE, the largest proof woof sends.
const maxWoofProof = 1 << 20

func checkAggregateTransport(c *config.Config) error {
	switch c.PQ.AggregateTransport {
	case "", config.TransportGossipsub:
		return nil
	case config.TransportWoof:
	default:
		return fmt.Errorf("pq.aggregate_transport %q: want %s|%s", c.PQ.AggregateTransport,
			config.TransportGossipsub, config.TransportWoof)
	}
	if !c.PQ.Enabled {
		return errors.New("pq.aggregate_transport woof needs pq")
	}
	if c.PQ.ProofSize > maxWoofProof {
		return fmt.Errorf("woof: pq.proof_size (%d) > %d", c.PQ.ProofSize, maxWoofProof)
	}
	w := &c.Woof
	if w.AnnounceIntervalMs <= 0 || w.MaxRequestsPerPeer <= 0 || w.RequestTimeoutMs <= 0 {
		return errors.New("woof: announce_interval_ms, max_requests_per_peer and " +
			"request_timeout_ms must be > 0")
	}
	if min(w.PushPeers, w.PushPhaseMs, w.RequestDelayMs, w.RequestTimeoutNsPerByte, w.ServeLimit,
		w.ClockDisparityMs) < 0 {
		return errors.New("woof: push_peers, push_phase_ms, request_delay_ms, " +
			"request_timeout_ns_per_byte, serve_limit and clock_disparity_ms must be >= 0")
	}
	return nil
}

func checkDataColumns(c *config.Config) error {
	dc := &c.DataColumns
	if !dc.Enabled {
		return nil
	}
	// Non-uniform: V = Σ counts ≥ N, as every count is ≥ 1.
	if uniform(c) && c.Attestation.Validators < c.Topology.NumNodes {
		return fmt.Errorf("data_columns need V (%d) >= N (%d): every node must validate "+
			"(uniform custody)", c.Attestation.Validators, c.Topology.NumNodes)
	}
	if supers := supernodes(c); dc.NumColumns > 0 && len(supers) > 0 {
		if f := fullCustody(c, len(supers)); f < dc.ColumnBackboneFloor {
			return fmt.Errorf("full-custody F=%d < column_backbone_floor (%d): "+
				"raise full_custody_fraction or super_node_fraction", f, dc.ColumnBackboneFloor)
		}
	}
	return nil
}

func checkSync(c *config.Config) error {
	s := &c.Sync
	if !s.Enabled {
		return nil
	}
	n := c.Topology.NumNodes
	if s.Size > n {
		return fmt.Errorf("sync.size (%d) > N (%d): members are a subset of the nodes", s.Size, n)
	}
	if s.Subnets > s.Size {
		return fmt.Errorf("sync.subnets (%d) > sync.size (%d)", s.Subnets, s.Size)
	}
	return nil
}

func checkDecoupled(c *config.Config) error {
	dc := &c.DecoupledConsensus
	if !dc.Enabled {
		return nil
	}
	if c.Attestation.Enabled {
		return errors.New("decoupled_consensus replaces attestations: set attestation.enabled=false")
	}
	if !c.DataColumns.Enabled {
		return errors.New("decoupled_consensus needs data_columns enabled (they gate the AC vote)")
	}
	if c.DataColumns.NumColumns <= 0 {
		return errors.New("decoupled_consensus needs data_columns.num_columns > 0")
	}
	n := c.Topology.NumNodes
	if uniform(c) && dc.AcVoteSize > c.Attestation.Validators {
		return fmt.Errorf("ac_vote_size (%d) > V (%d)", dc.AcVoteSize, c.Attestation.Validators)
	}
	if dc.AcSlotsPerFinalitySlot < 1 {
		return errors.New("ac_slots_per_finality_slot must be >= 1")
	}
	if dc.FsSubnets > n {
		return fmt.Errorf("fs_subnets (%d) > N (%d)", dc.FsSubnets, n)
	}
	if dc.RoundAggregationFraction <= 0 || dc.RoundAggregationFraction >= 100 {
		return errors.New("round_aggregation_fraction must be in (0, 100)")
	}
	aggMs := finalityAggregationDueMs(c)
	x := dc.FCCommitteesPerSubnetPerSlot
	const knob = "fc_committees_per_subnet_per_slot"
	switch {
	case x < 1:
		return fmt.Errorf("%s must be >= 1", knob)
	case x > 1:
		if dc.FCAttestationStagger {
			return fmt.Errorf("%s > 1 excludes fc_attestation_stagger", knob)
		}
		if x > aggMs {
			return fmt.Errorf("%s (%d) > the aggregation deadline (%d ms)", knob, x, aggMs)
		}
	case dc.FCAttestationStagger:
		if dc.FCAttestationStaggerStepMs <= 0 {
			return errors.New("fc_attestation_stagger_step_ms must be > 0")
		}
		if dc.FCAttestationStaggerTailMs < 0 || dc.FCAttestationStaggerTailMs >= aggMs {
			return fmt.Errorf("fc_attestation_stagger_tail_ms (%d) must be in [0, the aggregation "+
				"deadline (%d ms))", dc.FCAttestationStaggerTailMs, aggMs)
		}
	case dc.FCAttestationOffsetMs >= aggMs:
		return fmt.Errorf("fc_attestation_offset_ms (%d) must be < the aggregation deadline "+
			"(%d ms)", dc.FCAttestationOffsetMs, aggMs)
	}
	return nil
}

func checkPQ(c *config.Config) error {
	q := &c.PQ
	if !q.Enabled {
		return nil
	}
	decoupled := c.DecoupledConsensus.Enabled
	if !decoupled && !c.Attestation.Enabled {
		return errors.New("pq needs attestations or decoupled_consensus")
	}
	if c.Sync.Enabled && c.Sync.TargetAggregators > 0 {
		return errors.New("pq has no sync aggregation: sync.target_aggregators must be 0")
	}
	if q.SignatureSize <= 0 || q.ProofSize <= 0 {
		return errors.New("pq.signature_size and pq.proof_size must be > 0")
	}
	if q.MergeFanIn < 1 {
		return errors.New("pq.merge_fan_in must be >= 1")
	}
	if q.InclusionDelaySlots < 1 {
		return errors.New("pq.inclusion_delay_slots must be >= 1")
	}
	switch q.MergeMode {
	case config.PQMergeProofAggregators:
		if q.ProofAggregators < 0 || q.ProofAggregators > c.Topology.NumNodes {
			return fmt.Errorf("pq.proof_aggregators (%d) must be in [0, N (%d)]",
				q.ProofAggregators, c.Topology.NumNodes)
		}
		if q.ProofAggregators > 0 && !decoupled && c.Attestation.Committees == 0 {
			return errors.New("pq.proof_aggregators needs committees or decoupled_consensus")
		}
		if aggMs := aggregationDueMs(c); q.MergeDueMs <= aggMs {
			return fmt.Errorf("pq.merge_due_ms (%d) must be > the aggregation deadline (%d ms)",
				q.MergeDueMs, aggMs)
		}
		// The latest merge (at merge_due_ms, merge_fan_in inputs) must end before the block of
		// slot n + inclusion_delay_slots, or that block can never include it.
		end := float64(q.MergeDueMs) + float64(q.MergeFanIn)*q.MergeMsPerProof
		block := q.InclusionDelaySlots*c.SlotDurationSeconds*1000 + c.OffsetMs
		if end >= float64(block) {
			return fmt.Errorf("pq: the merge can end at %.0f ms into the round, not before the "+
				"block of slot n + inclusion_delay_slots (%d ms)", end, block)
		}
	case config.PQMergeProposer:
		for _, k := range []string{"proof_aggregators", "merge_due_ms"} {
			if c.IsSet("pq." + k) {
				return fmt.Errorf("pq.%s is for merge_mode: proof_aggregators", k)
			}
		}
	default:
		return fmt.Errorf("pq.merge_mode %q: set proof_aggregators or proposer", q.MergeMode)
	}
	if min(q.ProveMsPerSignature, q.MergeMsPerProof, q.XMSSVerifyMs, q.AggregateVerifyMs,
		q.MergedVerifyMs) < 0 {
		return errors.New("pq compute times must be >= 0")
	}
	return nil
}

func checkValidatorDistribution(c *config.Config) error {
	vd := &c.ValidatorDistribution
	switch vd.Type {
	case "tiered":
		if len(supernodes(c)) == 0 {
			return errors.New("tiered validator_distribution needs supernodes " +
				"(super_node_fraction > 0 or a placement)")
		}
		sum := 0.0
		for _, w := range vd.Regular.Weights {
			if w < 0 {
				return errors.New("regular.weights must be non-empty and non-negative")
			}
			sum += w
		}
		if len(vd.Regular.Weights) == 0 || sum <= 0 {
			return errors.New("regular.weights must be non-empty and non-negative")
		}
		s := vd.Super
		if !(1 <= s.Min && float64(s.Min) <= s.Mean && s.Mean <= float64(s.Max)) {
			return errors.New("super tier needs 1 <= min <= mean <= max")
		}
	case "explicit":
		if vd.Counts == nil || len(vd.Counts) != c.Topology.NumNodes {
			return errors.New("explicit validator_distribution needs counts of length num_nodes")
		}
		floor := 0
		if c.DataColumns.Enabled {
			floor = 1
		}
		for _, n := range vd.Counts {
			if n < floor {
				return fmt.Errorf("explicit counts must all be >= %d (data-columns custody)", floor)
			}
		}
	}
	return nil
}

func checkOnly(c *config.Config) error {
	if p := c.AssumedParticipation; !(p > 0 && p <= 1) {
		return fmt.Errorf("assumed_participation (%v) must be in (0, 1]", p)
	}
	if len(c.Only) == 0 {
		return nil
	}
	stages := []string{config.OnlyAttestations, config.OnlyAggregations}
	for i, s := range c.Only {
		if !slices.Contains(stages, s) {
			return fmt.Errorf("only %q: want %s|%s", s, stages[0], stages[1])
		}
		if slices.Contains(c.Only[:i], s) {
			return fmt.Errorf("only lists %q twice", s)
		}
	}
	dc, a := &c.DecoupledConsensus, &c.Attestation
	if !dc.Enabled && (!a.Enabled || a.Committees == 0) {
		return errors.New("only needs attestations (committees > 0) or decoupled_consensus")
	}
	if !slices.Contains(c.Only, config.OnlyAggregations) {
		return nil
	}
	if dc.Enabled {
		if dc.FinalityAttestationAggregators <= 0 {
			return errors.New("only aggregations needs " +
				"decoupled_consensus.finality_attestation_aggregators > 0")
		}
	} else if a.AggregateDueMs <= 0 || a.TargetAggregators <= 0 {
		return errors.New("only aggregations needs attestation.aggregate_due_ms > 0 and " +
			"attestation.target_aggregators > 0")
	}
	return nil
}

// Notes are the knobs the YAML sets but the run ignores. They read the YAML's keys
// (config.IsSet), so a config built in Go has none.
func Notes(c *config.Config) []string {
	var notes []string
	if !uniform(c) && c.IsSet("attestation.validators") {
		notes = append(notes, fmt.Sprintf(
			"validator_distribution=%s: V is emergent — attestation.validators ignored",
			c.ValidatorDistribution.Type))
	}
	dc := &c.DecoupledConsensus
	if dc.Enabled && c.IsSet("decoupled_consensus.fc_attestation_offset_ms") &&
		dc.FCAttestationOffsetMs != 0 {
		mode := ""
		if dc.FCAttestationStagger {
			mode = "fc_attestation_stagger"
		}
		if dc.FCCommitteesPerSubnetPerSlot > 1 {
			mode = "fc_committees_per_subnet_per_slot"
		}
		if mode != "" {
			notes = append(notes, fmt.Sprintf("%s: fc_attestation_offset_ms (%d) ignored", mode,
				dc.FCAttestationOffsetMs))
		}
	}
	if c.IsSet("assumed_participation") && !(slices.Contains(c.Only, config.OnlyAggregations) &&
		!slices.Contains(c.Only, config.OnlyAttestations)) {
		notes = append(notes, fmt.Sprintf("assumed_participation (%v) ignored: "+
			"only [aggregations] uses it", c.AssumedParticipation))
	}
	if c.IsSet("pollinate") && c.Attestation.Transport != config.TransportPollinate {
		notes = append(notes, "pollinate ignored: attestation.transport is not pollinate")
	}
	if c.IsSet("woof") && c.PQ.AggregateTransport != config.TransportWoof {
		notes = append(notes, "woof ignored: pq.aggregate_transport is not woof")
	}
	return notes
}

func aggregationDueMs(c *config.Config) int {
	if c.DecoupledConsensus.Enabled {
		return finalityAggregationDueMs(c)
	}
	return c.Attestation.AggregateDueMs
}

func finalityAggregationDueMs(c *config.Config) int {
	return c.DecoupledConsensus.RoundAggregationFraction * c.SlotDurationSeconds * 1000 / 100
}

func fcAttestationStaggerBuckets(c *config.Config) int {
	dc := &c.DecoupledConsensus
	if !dc.Enabled || !dc.FCAttestationStagger {
		return 0
	}
	window := finalityAggregationDueMs(c) - dc.FCAttestationStaggerTailMs
	return (window + dc.FCAttestationStaggerStepMs - 1) / dc.FCAttestationStaggerStepMs
}
