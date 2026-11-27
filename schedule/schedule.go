// Package schedule is the per-run schedule: the proposer schedule, the attestation committees
// + subnet subscribers, the data-column custody, and the sync and finality memberships.
// Generate draws it (generate.go), once per run, in the planner (the topology seam:
// validators→nodes→committees→subnets); the nodes unmarshal schedule.json into typed values
// and read it through per-node accessors. The exported structs are exactly the schedule.json
// schema, so the unmarshal output and a hand-built value are the same type — tests build
// arbitrary schedules as in-memory literals, independent of the generator.
package schedule

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
)

// Params are the assignment knobs (V, C, s_c independent; only C·s_c ≤ V is enforced,
// in the generator). Fields mirror schedule.json.
type Params struct {
	N              int `json:"n"`
	V              int `json:"v"`
	C              int `json:"c"`
	Sc             int `json:"sc"`
	SubnetCount    int `json:"subnet_count"`
	SubnetsPerNode int `json:"subnets_per_node"`
	SubscribeFloor int `json:"subscribe_floor"`
	// TargetAggregators is the aggregators drawn per committee (clamped to the subnet's
	// subscriber count); each publishes one distinct aggregate.
	TargetAggregators int    `json:"target_aggregators"`
	Seed              uint64 `json:"seed"`
	NumSlots          int    `json:"num_slots"`
	// Decoupled-consensus knobs (0 ⇒ phase off). AcVoteSize is the per-slot VRF-selected validator
	// count voting on the availability chain (one global topic); AcSlotsPerFinalitySlot is k (a
	// finality slot spans k AC slots); FsSubnets is the node-partitioned finality subnet count;
	// FinalityAttestationAggregators is the aggregators drawn per finality committee per round.
	// FCCommitteesPerSubnetPerSlot is X, the committees per subnet per round (0 ⇒ 1).
	AcVoteSize                     int `json:"ac_vote_size,omitempty"`
	AcSlotsPerFinalitySlot         int `json:"ac_slots_per_finality_slot,omitempty"`
	FsSubnets                      int `json:"fs_subnets,omitempty"`
	FinalityAttestationAggregators int `json:"finality_attestation_aggregators,omitempty"`
	FCCommitteesPerSubnetPerSlot   int `json:"fc_committees_per_subnet_per_slot,omitempty"`
	ProofAggregators               int `json:"proof_aggregators,omitempty"`
	// PTCSize is the per-slot VRF-selected Payload Timeliness Committee size (ePBS; 0 ⇒ no
	// PTC votes drawn).
	PTCSize int `json:"ptc_size,omitempty"`
}

// Run is the scenario: the resolved config (config.Config.Resolved), with every default filled
// in and each absent phase written as disabled. Run mirrors only the knobs the nodes read, with
// the same names (snake_case in JSON, CamelCase here). It has no per-field defaults: an omitted
// key unmarshals to a zero that is a wrong value, so the planner writes every key.
// RPCLogNode's off value is -1.
type Run struct {
	SlotDurationSeconds int `json:"slot_duration_seconds"`
	BlockSize           int `json:"block_size"`
	VerifyDelayMs       int `json:"verify_delay_ms"`
	OffsetMs            int `json:"offset_ms"`
	JitterMs            int `json:"jitter_ms"`

	// Bring-up cadence: a node dials within DialStaggerSeconds, joins within
	// MeshJoinStaggerSeconds more, then settles until programStart + StartupSeconds (slot 0).
	// DrainSeconds keeps the receive loops alive after the last slot.
	StartupSeconds         int `json:"startup_seconds"`
	DialStaggerSeconds     int `json:"dial_stagger_seconds"`
	MeshJoinStaggerSeconds int `json:"mesh_join_stagger_seconds"`
	DrainSeconds           int `json:"drain_seconds"`

	RPCLogNode            int  `json:"rpc_log_node"`
	GossipsubBandwidthLog bool `json:"gossipsub_bandwidth_log"`

	Gossipsub          GossipsubConfig          `json:"gossipsub"`
	Attestation        AttestationConfig        `json:"attestation"`
	DataColumns        DataColumnsConfig        `json:"data_columns"`
	Sync               SyncConfig               `json:"sync"`
	DecoupledConsensus DecoupledConsensusConfig `json:"decoupled_consensus"`
	EPBS               EPBSConfig               `json:"epbs"`
	PQ                 PQConfig                 `json:"pq"`
}

type GossipsubConfig struct {
	D     int `json:"d"`
	DLow  int `json:"d_low"`
	DHigh int `json:"d_high"`
}

// AttestationConfig's deadlines are read by the sync and decoupled phases too (the AC vote uses
// AttestationDueMs), so they matter even when Enabled is false. The batch knobs size every
// batched verify queue, not only the attestation one.
type AttestationConfig struct {
	Enabled          bool          `json:"enabled"`
	AttestationDueMs int           `json:"attestation_due_ms"`
	AggregateDueMs   int           `json:"aggregate_due_ms"`
	PrepMs           int           `json:"prep_ms"`
	VerifyDelayMs    int           `json:"verify_delay_ms"`
	PerItemMs        float64       `json:"per_item_ms"` // fractional: 0.01 ⇒ 10µs
	BatchWindowMs    int           `json:"batch_window_ms"`
	BatchMaxItems    int           `json:"batch_max_items"`
	Transport        string        `json:"transport"` // classic | partial
	Partial          PartialConfig `json:"partial"`
}

type PartialConfig struct {
	PublishIntervalMs      int  `json:"publish_interval_ms"`
	MaxPeersPerAttestation int  `json:"max_peers_per_attestation"`
	MaxIWantPerPosition    int  `json:"max_iwant_per_position"`
	AttestationDataSize    int  `json:"attestation_data_size"`
	SignatureSize          int  `json:"signature_size"`
	DisableMetadataGossip  bool `json:"disable_metadata_gossip"`
}

// DataColumnsConfig sizes the per-node column verifier; custody membership lives in the plan.
type DataColumnsConfig struct {
	Blobs                    int `json:"blobs"` // 0: no columns published or custodied
	VerifyServiceMs          int `json:"verify_service_ms"`
	VerifyParallelismSuper   int `json:"verify_parallelism_super"`
	VerifyParallelismRegular int `json:"verify_parallelism_regular"`
}

type SyncConfig struct {
	Enabled bool `json:"enabled"`
}

// DecoupledConsensusConfig carries the finality-chain timing. The round size and the
// segregation variant come from the plan (Params.AcSlotsPerFinalitySlot, Segregated).
type DecoupledConsensusConfig struct {
	Enabled                         bool `json:"enabled"`
	FCAttestationOffsetMs           int  `json:"fc_attestation_offset_ms"`
	FinalitySlotAggregationFraction int  `json:"finality_slot_aggregation_fraction"`
	RoundAggregationFraction        int  `json:"round_aggregation_fraction"`
	FCAttestationStagger            bool `json:"fc_attestation_stagger"`
	FCAttestationStaggerTailMs      int  `json:"fc_attestation_stagger_tail_ms"`
	FCAttestationStaggerStepMs      int  `json:"fc_attestation_stagger_step_ms"`
	FCCommitteesPerSubnetPerSlot    int  `json:"fc_committees_per_subnet_per_slot"`
}

type EPBSConfig struct {
	Enabled            bool `json:"enabled"`
	ConsensusBlockSize int  `json:"consensus_block_size"`
	PayloadOffsetMs    int  `json:"payload_offset_ms"`
	PayloadJitterMs    int  `json:"payload_jitter_ms"`
	PTCDueMs           int  `json:"ptc_due_ms"`
}

// PQConfig is the post-quantum send path. The proof aggregators come from the plan.
type PQConfig struct {
	Enabled             bool    `json:"enabled"`
	SignatureSize       int     `json:"signature_size"`
	ProofSize           int     `json:"proof_size"`
	MergeMode           string  `json:"merge_mode"`
	InclusionDelaySlots int     `json:"inclusion_delay_slots"`
	MergeFanIn          int     `json:"merge_fan_in"`
	MergeDueMs          int     `json:"merge_due_ms"`
	ProveMsPerSignature float64 `json:"prove_ms_per_signature"`
	MergeMsPerProof     float64 `json:"merge_ms_per_proof"`
	XMSSVerifyMs        float64 `json:"xmss_verify_ms"`
	AggregateVerifyMs   float64 `json:"aggregate_verify_ms"`
	MergedVerifyMs      float64 `json:"merged_verify_ms"`
}

// AttesterRef is one committee seat: which node publishes, which validator, on which
// subnet, at which position within the schedule.
type AttesterRef struct {
	Node     int `json:"node"`
	Val      int `json:"val"`
	Subnet   int `json:"subnet"`
	Position int `json:"position"`
}

// SlotPlan is one slot's committee draw (who attests where) plus its block proposer
// and aggregators.
type SlotPlan struct {
	Slot        int             `json:"slot"`
	Committees  [][]AttesterRef `json:"committees"`  // [committee] → its s_c attesters
	SubnetOf    []int           `json:"subnet_of"`   // [committee] → subnet id
	Proposer    int             `json:"proposer"`    // node that publishes this slot's block (a supernode)
	Aggregators [][]int         `json:"aggregators"` // [committee] → aggregator node ids
	// SyncAggregators[i] = aggregator node ids on sync subnet i (drawn from SyncSubscribers[i]);
	// each publishes one contribution on the global topic. Empty/nil when the sync phase is off.
	SyncAggregators [][]int `json:"sync_aggregators,omitempty"`
	// ACVoters = the VRF-selected validators voting on the availability chain this slot — a flat set
	// (no committees, no subnets; one global topic), so a node hosting m of them emits m votes.
	// Empty/nil when the decoupled-consensus phase is off.
	ACVoters []AttesterRef `json:"ac_voters,omitempty"`
	// PTCVoters = the VRF-selected Payload Timeliness Committee this slot — a flat set like
	// ACVoters (no committees, no subnets; one global topic). Empty/nil when PTC is off.
	PTCVoters []AttesterRef `json:"ptc_voters,omitempty"`
	// FinalityAggregators[c] = the aggregator refs for finality committee c this round —
	// finality_attestation_aggregators VALIDATORS sampled from the entire set (unrelated to subnet
	// membership or hosting); the host node carries the duty. Committee c is subnet c % S at
	// committee position c / S (S finality subnets), so c == subnet with one committee per subnet.
	// Present only on a finality-boundary slot (slot % k == 0) or, segregated, on every slot.
	FinalityAggregators [][]AttesterRef `json:"finality_aggregators,omitempty"`
	// ProofAggregators = the nodes that merge this round's FC aggregates (PQ). Nil when off.
	ProofAggregators []int `json:"proof_aggregators,omitempty"`
	// FinalityAttestationBuckets[subnet][position] = the publish bucket (staggered FC attestations)
	// or the committee position (FC committees) of the validator at that position of this slot's
	// (subnet, round) cell. Nil when both are off.
	FinalityAttestationBuckets [][]int `json:"finality_attestation_buckets,omitempty"`
}

// Assignment is the whole run's plan: the stable per-subnet subscribe set plus the
// per-slot committee draws.
type Assignment struct {
	Params Params `json:"params"`
	// Run is the scenario both backends execute; Peers[i] is node i's sorted long-lived
	// neighbour list, drawn from the same topology Shadow's GML is built from. Both are
	// written by the planner for every run — a hand-built test assignment may leave Peers nil
	// (PeersOf then returns nil and the node dials nothing).
	Run   Run     `json:"run"`
	Peers [][]int `json:"peers,omitempty"`
	// SubnetSubscribers[s] = nodes subscribing active subnet s (stable for the run); the
	// receivers/relayers a publisher dials into.
	SubnetSubscribers [][]int `json:"subnet_subscribers"`
	// Data-columns custody (the dissemination + gate phase). Empty/0 when the phase is off.
	// NumColumns is the column-subnet count; ColumnSubscribers[i] = nodes custodying column
	// i (the full-custody backbone ∪ the ordinary nodes that drew i); FullCustody = nodes
	// holding every column. Drawn by Generate, carried here verbatim (the nodes never re-derive
	// the full-custody set).
	NumColumns        int     `json:"num_columns,omitempty"`
	ColumnSubscribers [][]int `json:"column_subscribers,omitempty"`
	FullCustody       []int   `json:"full_custody,omitempty"`
	// Sync-committee membership (the dissemination + contribution phase). Empty when off.
	// SyncSubscribers[i] = the member nodes on sync subnet i (stable for the run; a member is on
	// exactly one subnet) — both the subnet's mesh and the per-subnet coverage set. Drawn by
	// Generate, carried here verbatim. The transpose of the per-node membership attribute.
	SyncSubscribers [][]int `json:"sync_subscribers,omitempty"`
	// Decoupled-consensus membership (empty when the phase is off). FinalitySubscribers[i] = the
	// member nodes on finality subnet i — the attestation-style subscribe draw (subnets_per_node
	// per node, subscribe_floor per subnet), the subnet's STABLE mesh/receiver core.
	// FinalitySubnetOf[val] = the subnet validator val attests on
	// — finality subnets partition the VALIDATOR set (an independent
	// uniform draw per validator, decoupled from where keys live); a node publishes on its
	// duties' subnets via fan-out when it isn't a member. ValidatorsPerSubnet[i] = that draw's
	// per-subnet counts (~V/S ± binomial noise), carried for the scaled aggregate size and the
	// coverage count. Drawn by Generate.
	FinalitySubscribers [][]int `json:"finality_subscribers,omitempty"`
	FinalitySubnetOf    []int   `json:"finality_subnet_of,omitempty"`
	ValidatorsPerSubnet []int   `json:"validators_per_subnet,omitempty"`
	// Validator segregation (empty when off — its presence IS how this side detects the variant;
	// see Segregated). FinalityRoundOf[val] = the round (0..k-1) validator val attests in: AC slot
	// s is round s % k, and only round-(s%k) validators emit finality attestations in it (an
	// independent uniform draw, stable for the run). ValidatorsPerRoundSubnet[r][i] = the (round,
	// subnet) cell counts of the two independent draws (Σ_r per subnet = ValidatorsPerSubnet[i], ΣΣ
	// = V) — they size the cell-scaled round aggregate. Drawn by Generate.
	FinalityRoundOf          []int   `json:"finality_round_of,omitempty"`
	ValidatorsPerRoundSubnet [][]int `json:"validators_per_round_subnet,omitempty"`
	// ValidatorCounts[node] = hosted-validator count (the Dist seam). When present, validator ids are contiguous by node: node i
	// hosts [Σ counts[:i], Σ counts[:i+1]) and Params.V = Σ counts. Empty ⇒ uniform v % N.
	// Drawn by Generate, carried here verbatim.
	ValidatorCounts []int      `json:"validator_counts,omitempty"`
	Slots           []SlotPlan `json:"slots"`

	// ranks caches the finality position tables (built once on first use, so the finality
	// draws must not be mutated afterward) — the partial transport's position space.
	ranks finalityRanks
}

// Load reads a schedule.json written by the planner (package plan).
func Load(path string) (*Assignment, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var a Assignment
	if err := json.Unmarshal(data, &a); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &a, nil
}

// PeersOf returns node's long-lived neighbours. Nil for a node outside the table, so an
// assignment without a peers section dials nothing instead of panicking.
func (a *Assignment) PeersOf(node int) []int {
	if node < 0 || node >= len(a.Peers) {
		return nil
	}
	return a.Peers[node]
}

// Segregated reports whether this plan was generated with validator segregation
// (per-AC-slot finality rounds): the presence of finality_round_of in schedule.json is the
// variant detection — the schedule itself is the one source of truth, so the slot-keyed
// accessors (FinalityAttestationDuties, FinalityAggregations) branch on it, not on a driver flag.
func (a *Assignment) Segregated() bool {
	return len(a.FinalityRoundOf) > 0
}

// AttestDuty is one attestation a node owes: which validator, on which subnet, at which committee
// position — the partial transport's wire identity (the committee seat for standard attestations,
// the finality cell rank for finality attestations; zero for AC votes, which stay classic).
// Content-free — the vote is decided later, by the coupling. Bucket is a finality attestation's
// publish bucket under the FC-attestation stagger, its committee position under FC committees, zero
// otherwise.
type AttestDuty struct {
	Subnet   int
	Val      int
	Position int
	Bucket   int
}

// ACVoteDuty is one availability-chain vote a node owes: which validator. The AC vote rides one
// global topic (no subnet) and is content-free until the coupling decides it — so unlike AttestDuty
// it carries only Val.
type ACVoteDuty struct {
	Val int
}

// PTCDuty is one PTC vote a node owes: which validator. Like ACVoteDuty — one global topic,
// content decided at the deadline.
type PTCDuty struct {
	Val int
}

// View is one node's slice of the plan, materialized once by Assignment.Node: the node's own
// duties per slot plus the shared membership tables it needs (dial targets, aggregate sizing).
// Plain data — a test can build one as a literal. It is the only handle a NodeRunner holds on
// the plan, so a runner can never ask about another node's duties. The zero value is the
// no-plan view (block-only runs): empty Proposes ⇒ cyclic proposers, and no duties owed. The
// shared tables are slice headers into the Assignment, not copies.
type View struct {
	NumColumns int // column-subnet count (0 ⇒ the column phase is off)

	// Per-AC-slot duties, indexed by slot (each len == the plan's slot count).
	Proposes             []bool         // this node publishes slot s's block
	AttestDuties         [][]AttestDuty // one per hosted validator seated in slot s's committees
	ACVoteDuties         [][]ACVoteDuty // one per hosted validator in slot s's VRF draw
	PTCDuties            [][]PTCDuty    // one per hosted validator in slot s's PTC draw (ePBS)
	AggregateSubnets     [][]int        // subnets this node aggregates in slot s (one aggregate each)
	SyncAggregateSubnets [][]int        // sync subnets this node aggregates in slot s (one contribution each)

	// Finality rounds, indexed by the round key n: the finality slot in base mode
	// (ceil(NumSlots/k) rounds, duties identical every round), the AC slot under segregation
	// (NumSlots rounds, round n%k's validators only). Nil when the plan has no finality chain.
	FinalityAttestationDuties [][]AttestDuty // one (val, subnet) per hosted attester in round n
	FinalityAggregations      [][]int        // finality committees this node aggregates in round n
	// FinalityCommitteeSizes[n][c] = committee c's attesting population in round n (sizes its
	// aggregates). Nil unless the plan has FC committees.
	FinalityCommitteeSizes [][]int

	// Plan-wide phase facts: whether the plan draws committee / sync-subnet / finality
	// aggregators at all. The runner's download-side joins, the finality teardown deadline,
	// and config validation key off these — the emit side needs only the per-slot duty
	// slices above.
	HasAggregators         bool
	HasSyncAggregators     bool
	HasFinalityAggregators bool
	HasProofAggregators    bool

	// ProofAggregator[n] = this node merges round n's FC aggregates (PQ; n is the AC slot).
	ProofAggregator []bool

	// Stable per-node facts.
	SubscribedSubnets []int // attestation subnets this node meshes for the whole run
	CustodyColumns    []int // column subnets this node custodies (all NumColumns when FullCustody)
	FullCustody       bool  // data-column supernode: holds every column (the relay backbone)
	SyncSubnet        int   // this node's sync-committee subnet; -1 unless SyncMember
	SyncMember        bool
	FinalitySubnets   []int // this node's stable finality subnets (attestation-style subscribe)
	FinalityMember    bool  // len(FinalitySubnets) > 0

	// Shared tables (the whole plan's: dial targets and aggregate sizing).
	Subscribers              [][]int // Subscribers[subnet] = the nodes subscribing an attestation subnet
	FinalitySubscribers      [][]int // FinalitySubscribers[subnet] = the nodes on a finality subnet
	ValidatorsPerSubnet      []int   // per-finality-subnet draw count (sizes base-mode aggregates)
	ValidatorsPerRoundSubnet [][]int // (round, subnet) cell counts (sizes round aggregates)
}

// Node materializes one node's view of the assignment.
func (a *Assignment) Node(node int) View {
	v := View{
		NumColumns:               a.NumColumns,
		FullCustody:              slices.Contains(a.FullCustody, node),
		SyncSubnet:               -1,
		Subscribers:              a.SubnetSubscribers,
		FinalitySubscribers:      a.FinalitySubscribers,
		ValidatorsPerSubnet:      a.ValidatorsPerSubnet,
		ValidatorsPerRoundSubnet: a.ValidatorsPerRoundSubnet,
	}

	// Stable memberships. Sync subnets cover members only; finality subnets partition all N
	// nodes (every node is a member when the decoupled phase is on).
	for subnet, members := range a.SubnetSubscribers {
		if slices.Contains(members, node) {
			v.SubscribedSubnets = append(v.SubscribedSubnets, subnet)
		}
	}
	if v.FullCustody { // a full-custody node holds every column
		v.CustodyColumns = make([]int, a.NumColumns)
		for i := range v.CustodyColumns {
			v.CustodyColumns[i] = i
		}
	} else { // an ordinary node holds its seeded-random membership in ColumnSubscribers
		for col, members := range a.ColumnSubscribers {
			if slices.Contains(members, node) {
				v.CustodyColumns = append(v.CustodyColumns, col)
			}
		}
	}
	for s, members := range a.SyncSubscribers {
		if slices.Contains(members, node) {
			v.SyncSubnet, v.SyncMember = s, true
			break
		}
	}
	for s, members := range a.FinalitySubscribers {
		if slices.Contains(members, node) {
			v.FinalitySubnets = append(v.FinalitySubnets, s)
		}
	}
	v.FinalityMember = len(v.FinalitySubnets) > 0

	// Per-slot duties.
	v.Proposes = make([]bool, len(a.Slots))
	v.AttestDuties = make([][]AttestDuty, len(a.Slots))
	v.ACVoteDuties = make([][]ACVoteDuty, len(a.Slots))
	v.PTCDuties = make([][]PTCDuty, len(a.Slots))
	v.AggregateSubnets = make([][]int, len(a.Slots))
	v.SyncAggregateSubnets = make([][]int, len(a.Slots))
	for s, sp := range a.Slots {
		v.Proposes[s] = sp.Proposer == node
		for _, com := range sp.Committees {
			for _, r := range com {
				if r.Node == node { // k>1 possible on the same subnet
					v.AttestDuties[s] = append(v.AttestDuties[s],
						AttestDuty{Subnet: r.Subnet, Val: r.Val, Position: r.Position})
				}
			}
		}
		for _, r := range sp.ACVoters {
			if r.Node == node {
				v.ACVoteDuties[s] = append(v.ACVoteDuties[s], ACVoteDuty{Val: r.Val})
			}
		}
		for _, r := range sp.PTCVoters {
			if r.Node == node {
				v.PTCDuties[s] = append(v.PTCDuties[s], PTCDuty{Val: r.Val})
			}
		}
		// Aggregators is per committee (SubnetOf maps committee → subnet); SyncAggregators is
		// indexed by subnet directly.
		for ci, aggs := range sp.Aggregators {
			if slices.Contains(aggs, node) {
				v.AggregateSubnets[s] = append(v.AggregateSubnets[s], sp.SubnetOf[ci])
			}
		}
		for subnet, aggs := range sp.SyncAggregators {
			if slices.Contains(aggs, node) {
				v.SyncAggregateSubnets[s] = append(v.SyncAggregateSubnets[s], subnet)
			}
			v.HasSyncAggregators = v.HasSyncAggregators || len(aggs) > 0
		}
		for _, aggs := range sp.Aggregators {
			v.HasAggregators = v.HasAggregators || len(aggs) > 0
		}
		for _, aggs := range sp.FinalityAggregators {
			v.HasFinalityAggregators = v.HasFinalityAggregators || len(aggs) > 0
		}
		if len(sp.ProofAggregators) > 0 {
			if v.ProofAggregator == nil {
				v.ProofAggregator = make([]bool, len(a.Slots))
			}
			v.ProofAggregator[s] = slices.Contains(sp.ProofAggregators, node)
			v.HasProofAggregators = true
		}
	}

	// Finality rounds (present when the plan carries the decoupled chain).
	if k := a.Params.AcSlotsPerFinalitySlot; k > 0 && len(a.FinalitySubnetOf) > 0 {
		rounds := (len(a.Slots) + k - 1) / k // finality slots (base mode)
		if a.Segregated() {
			rounds = len(a.Slots) // every AC slot is a round
		}
		v.FinalityAttestationDuties = make([][]AttestDuty, rounds)
		v.FinalityAggregations = make([][]int, rounds)
		for n := range rounds {
			v.FinalityAttestationDuties[n] = a.finalityAttestationDuties(node, n)
			v.FinalityAggregations[n] = a.finalityAggregations(node, n)
		}
		if a.FinalityCommittees() > 1 {
			v.FinalityCommitteeSizes = make([][]int, rounds)
			for n := range rounds {
				v.FinalityCommitteeSizes[n] = a.finalityCommitteeSizes(n)
			}
		}
	}
	return v
}

// FinalityCommittees returns X, the finality committees per subnet per round (at least 1).
func (a *Assignment) FinalityCommittees() int {
	return max(1, a.Params.FCCommitteesPerSubnetPerSlot)
}

// HasFinalityAttestationBuckets reports whether the plan carries an FC-attestation bucket draw (the
// stagger or FC committees).
func (a *Assignment) HasFinalityAttestationBuckets() bool {
	return slices.ContainsFunc(a.Slots, func(sp SlotPlan) bool {
		return len(sp.FinalityAttestationBuckets) > 0
	})
}

// MaxFinalityAttestationBucket returns the highest FC-attestation bucket in the plan; 0 when the
// plan has none.
func (a *Assignment) MaxFinalityAttestationBucket() int {
	m := 0
	for _, sp := range a.Slots {
		for _, cell := range sp.FinalityAttestationBuckets {
			if len(cell) > 0 {
				m = max(m, slices.Max(cell))
			}
		}
	}
	return m
}

// finalityAttestationDuties returns the finality attestations node owes in round `slot` — one (val,
// subnet) pair per hosted validator, the subnet from FinalitySubnetOf (one node's keys can land on
// many subnets; it fans out where it isn't a member). Base mode ignores slot: every hosted
// validator attests once per finality slot. Under segregation the duties are the hosted validators
// whose FinalityRoundOf round is slot % k. With ValidatorCounts (the Dist seam) hosted ids are
// contiguous by node: [Σ counts[:node], Σ counts[:node+1]); otherwise uniform V→N: the validators v
// with v % N == node.
func (a *Assignment) finalityAttestationDuties(node, slot int) []AttestDuty {
	include := func(int) bool { return true }
	if a.Segregated() {
		round := slot % a.Params.AcSlotsPerFinalitySlot
		include = func(val int) bool { return a.FinalityRoundOf[val] == round }
	}
	var out []AttestDuty
	duty := func(val int) {
		if include(val) {
			d := AttestDuty{Subnet: a.FinalitySubnetOf[val], Val: val,
				Position: a.FinalityPosition(val)}
			d.Bucket = a.finalityAttestationBucket(slot, d.Subnet, d.Position)
			out = append(out, d)
		}
	}
	if c := a.ValidatorCounts; len(c) > 0 {
		start := 0
		for _, n := range c[:node] {
			start += n
		}
		for val := start; val < start+c[node]; val++ {
			duty(val)
		}
		return out
	}
	for val := node; val < a.Params.V; val += a.Params.N {
		duty(val)
	}
	return out
}

func (a *Assignment) finalityAttestationBucket(slot, subnet, position int) int {
	if !a.Segregated() || slot >= len(a.Slots) {
		return 0
	}
	buckets := a.Slots[slot].FinalityAttestationBuckets
	if subnet >= len(buckets) || position >= len(buckets[subnet]) {
		return 0
	}
	return buckets[subnet][position]
}

// finalityAggregations returns the finality committees node aggregates in round `slot` — the
// committees with an aggregator ref hosted here, deduped (two selected validators on one node
// yield one aggregate). Aggregator validators are sampled from the ENTIRE set, so the node is
// generally NOT a member of these subnets: it pre-joins their meshes one AC slot ahead. Base
// mode: the round's draw is stored on the boundary AC slot (slot·k). Under segregation every
// AC slot is a round with its own draw. Nil if the node aggregates nothing or the round is out
// of range.
func (a *Assignment) finalityAggregations(node, slot int) []int {
	k := a.Params.AcSlotsPerFinalitySlot
	if k <= 0 {
		return nil
	}
	idx := slot
	if !a.Segregated() {
		idx = slot * k
	}
	if idx < 0 || idx >= len(a.Slots) {
		return nil
	}
	var out []int
	for c, aggs := range a.Slots[idx].FinalityAggregators {
		for _, r := range aggs {
			if r.Node == node {
				out = append(out, c) // committees ascend, so out is sorted
				break
			}
		}
	}
	return out
}

// finalityCommitteeSizes returns the committee populations of round (AC slot) n, indexed by
// committee c: the positions of subnet c % S's cell dealt to committee position c / S.
func (a *Assignment) finalityCommitteeSizes(n int) []int {
	x, s := a.FinalityCommittees(), len(a.FinalitySubscribers)
	sizes := make([]int, x*s)
	if n >= len(a.Slots) {
		return sizes
	}
	for subnet, cell := range a.Slots[n].FinalityAttestationBuckets {
		for _, i := range cell {
			if i < x && subnet < s {
				sizes[i*s+subnet]++
			}
		}
	}
	return sizes
}
