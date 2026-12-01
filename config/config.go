// Package config is the run configuration: one YAML file, decoded strictly (an unknown or
// stale key is an error), with every default in this file. Every block is always there: an
// absent phase block is its defaults with enabled false, and a present one is on unless it
// sets enabled: false. EPBS is on by default. The config is schedule.json's run section, with
// the same names, so a knob has one name in YAML, JSON and Go. The json tags name the YAML
// keys too. The cross-checks are in schedule.Validate.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"go.yaml.in/yaml/v3"
)

type Config struct {
	Topology    Topology    `json:"topology"`
	Gossipsub   Gossipsub   `json:"gossipsub"`
	Attestation Attestation `json:"attestation"`
	// The Pollinate parameters, for attestation.transport: pollinate.
	Pollinate Pollinate `json:"pollinate"`
	// The woof parameters, for pq.aggregate_transport: woof.
	Woof        Woof        `json:"woof"`
	DataColumns DataColumns `json:"data_columns"`
	Sync        Sync        `json:"sync"`
	// Replaces attestations.
	DecoupledConsensus DecoupledConsensus `json:"decoupled_consensus"`
	EPBS               EPBS               `json:"epbs"`
	PQ                 PQ                 `json:"pq"`
	// Uniform (the default): validator v on node v % N.
	ValidatorDistribution ValidatorDistribution `json:"validator_distribution"`
	NumSlots              int                   `json:"num_slots"`
	SlotDurationSeconds   int                   `json:"slot_duration_seconds"`
	BlockSize             int                   `json:"block_size"`
	VerifyDelayMs         int                   `json:"verify_delay_ms"`
	OffsetMs              int                   `json:"offset_ms"`
	JitterMs              int                   `json:"jitter_ms"`
	// Bring-up: a node dials within DialStaggerSeconds, joins within MeshJoinStaggerSeconds
	// more, then settles until StartupSeconds (slot 0). DrainSeconds keeps the receive loops
	// alive after the last slot for the dissemination tail.
	StartupSeconds         int     `json:"startup_seconds"`
	DialStaggerSeconds     int     `json:"dial_stagger_seconds"`
	MeshJoinStaggerSeconds int     `json:"mesh_join_stagger_seconds"`
	DrainSeconds           int     `json:"drain_seconds"`
	StopTimeMinutes        float64 `json:"stop_time_minutes"`
	// Shadow's own: error|warning|info|debug|trace.
	LogLevel string `json:"log_level"`
	Seed     int64  `json:"seed"` // the schedule draw
	// Gossipsub RPC debug log on this node (-1 = off).
	RPCLogNode            int  `json:"rpc_log_node"`
	GossipsubBandwidthLog bool `json:"gossipsub_bandwidth_log"` // RPC bytes every 100 ms
	// Shadow pcap per host, headers only (96 B a packet).
	Pcap bool `json:"pcap"`
	// The stages on the wire, OnlyAttestations and/or OnlyAggregations; absent = the full run.
	// The rest of the config is the full scenario, and its draw is the full run's.
	Only []string `json:"only"`
	// The fraction of its committee's bits an aggregate carries when aggregations go out
	// without attestations.
	AssumedParticipation float64 `json:"assumed_participation"`

	set map[string]bool // dotted keys present in the YAML
}

type Topology struct {
	NumNodes          int     `json:"num_nodes"`
	Degree            int     `json:"degree"` // target peers per node (K)
	Seed              int64   `json:"seed"`
	SuperNodeFraction float64 `json:"super_node_fraction"`
	LatencyMultiple   float64 `json:"latency_multiple"`
	MinLatencyMs      int     `json:"min_node_to_node_latency_ms"`
	HomeUploadMbps    int     `json:"home_upload_mbps"`
	HomeDownloadMbps  int     `json:"home_download_mbps"`
	SuperUploadMbps   int     `json:"super_upload_mbps"`
	SuperDownloadMbps int     `json:"super_download_mbps"`
	// One entry per node, in node order: its country and supernode bandwidth, in place of the
	// seeded draws (for example copied from another simulator's run).
	Placement []NodePlacement `json:"placement"`
}

type NodePlacement struct {
	Country   string `json:"country"`
	Supernode bool   `json:"supernode"`
}

type Gossipsub struct {
	D     int `json:"d"`
	DLow  int `json:"d_low"`
	DHigh int `json:"d_high"`
}

// Attestation holds V and the deadlines, which the schedule draw and the column, sync and
// decoupled phases read also when Enabled is false. Enabled adds the block→attestation
// response.
type Attestation struct {
	Enabled           bool    `json:"enabled"`
	Validators        int     `json:"validators"` // V
	Committees        int     `json:"committees"` // C, active subnets per slot
	CommitteeSize     int     `json:"committee_size"`
	SubnetCount       int     `json:"subnet_count"`
	SubnetsPerNode    int     `json:"subnets_per_node"`
	SubscribeFloor    int     `json:"subscribe_floor"`
	AttestationDueMs  int     `json:"attestation_due_ms"`
	PrepMs            int     `json:"prep_ms"`
	VerifyDelayMs     int     `json:"verify_delay_ms"`
	PerItemMs         float64 `json:"per_item_ms"`
	BatchWindowMs     int     `json:"batch_window_ms"`
	BatchMaxItems     int     `json:"batch_max_items"` // 0 = uncapped
	TargetAggregators int     `json:"target_aggregators"`
	AggregateDueMs    int     `json:"aggregate_due_ms"` // 0 ⇒ no aggregators drawn
	// The attestation subnet topics: TransportGossipsub (also "") or TransportPollinate.
	Transport string `json:"transport"`
}

// Pollinate holds the Pollinate protocol parameters. The defaults are pollinate.DefaultConfig.
type Pollinate struct {
	DMD              int `json:"d_md"`
	MDTickMs         int `json:"md_tick_ms"`
	DSync            int `json:"d_sync"`
	SyncTickMs       int `json:"sync_tick_ms"` // 0 = sync off
	RequestTimeoutMs int `json:"request_timeout_ms"`
	DForward         int `json:"d_forward"`
	DPublish         int `json:"d_publish"`
	BatchSize        int `json:"batch_size"`
}

type DataColumns struct {
	Enabled                  bool    `json:"enabled"`
	NumColumns               int     `json:"num_columns"`
	Blobs                    int     `json:"blobs"`
	CustodyFloor             int     `json:"custody_floor"`
	FullCustodyFraction      float64 `json:"full_custody_fraction"` // of the supernodes
	ColumnBackboneFloor      int     `json:"column_backbone_floor"`
	PerSubnetFloor           int     `json:"per_subnet_floor"` // 0 = off
	VerifyServiceMs          int     `json:"verify_service_ms"`
	VerifyParallelismSuper   int     `json:"verify_parallelism_super"`
	VerifyParallelismRegular int     `json:"verify_parallelism_regular"`
}

type Sync struct {
	Enabled           bool `json:"enabled"`
	Size              int  `json:"size"` // member nodes, ≤ N
	Subnets           int  `json:"subnets"`
	TargetAggregators int  `json:"target_aggregators"`
}

type DecoupledConsensus struct {
	Enabled                bool `json:"enabled"`
	AcVoteSize             int  `json:"ac_vote_size"`
	AcSlotsPerFinalitySlot int  `json:"ac_slots_per_finality_slot"` // k
	FsSubnets              int  `json:"fs_subnets"`
	// Per finality committee per round.
	FinalityAttestationAggregators int `json:"finality_attestation_aggregators"`
	// Offset into the AC slot; ignored under the stagger and FC committees.
	FCAttestationOffsetMs    int `json:"fc_attestation_offset_ms"`
	RoundAggregationFraction int `json:"round_aggregation_fraction"`
	// Each validator attests at round start + b·step, its bucket b drawn per round, the buckets
	// filling [0, aggregation deadline − tail).
	FCAttestationStagger       bool `json:"fc_attestation_stagger"`
	FCAttestationStaggerTailMs int  `json:"fc_attestation_stagger_tail_ms"`
	FCAttestationStaggerStepMs int  `json:"fc_attestation_stagger_step_ms"`
	// X > 1 deals each (subnet, round) cell into X committees; committee i
	// attests at floor(i·D/X) ms and aggregates at floor((i+1)·D/X) ms, D the aggregation
	// deadline.
	FCCommitteesPerSubnetPerSlot int `json:"fc_committees_per_subnet_per_slot"`
}

// EPBS is the two-phase block send, on by default: a consensus block at the block instant,
// the payload (BlockSize) and the columns PayloadOffsetMs + U(0, PayloadJitterMs) later. PTC
// members vote payload_present when they hold the payload and their custody columns, or at
// PTCDueMs with what they hold. PTCSize 0 turns the PTC off.
type EPBS struct {
	Enabled            bool `json:"enabled"`
	ConsensusBlockSize int  `json:"consensus_block_size"`
	PayloadOffsetMs    int  `json:"payload_offset_ms"`
	PayloadJitterMs    int  `json:"payload_jitter_ms"`
	PTCSize            int  `json:"ptc_size"` // clamped to V by the draw
	PTCDueMs           int  `json:"ptc_due_ms"`
}

// PQ is the post-quantum mode, on legacy attestations or on decoupled consensus. Every signed
// message carries an XMSS signature of SignatureSize bytes, and every aggregate (attestation or
// FC) a STARK proof of ProofSize bytes. Sync members send XMSS messages and nobody aggregates
// them. Round n is slot n's committees (legacy) or FC committees (decoupled). MergeMode (no
// default) says who merges the aggregates of a round's committees, up to MergeFanIn of them.
// InclusionDelaySlots (no default) says which block includes round n: the block of slot n +
// InclusionDelaySlots (consensus-specs pq: MIN_ATTESTATION_INCLUSION_DELAY_PQ).
// proof_aggregators: each round, ProofAggregators drawn nodes merge when that many arrive, or at
// MergeDueMs into the round, and gossip the merged aggregate. proposer: that block's proposer
// merges round n's into its block, the merge ending by its block instant. Compute is a
// sleep. An aggregator proves ProveMsPerSignature per attester after its
// deadline, a merge takes MergeMsPerProof per input, and each hop verifies XMSSVerifyMs per
// signature, AggregateVerifyMs per aggregate and MergedVerifyMs per merged proof. Defaults:
// XMSS_SIGNATURE_SIZE of the consensus-specs pq branch, leanVM aggregation benchmarks.
// SupersetAggregates (default on) is the aggregate gossip rule of consensus-specs pq: a node
// ignores an aggregate whose bits an aggregate it has seen for the same committee contains.
type PQ struct {
	Enabled             bool    `json:"enabled"`
	SignatureSize       int     `json:"signature_size"`
	ProofSize           int     `json:"proof_size"`
	MergeMode           string  `json:"merge_mode"`        // proof_aggregators | proposer
	ProofAggregators    int     `json:"proof_aggregators"` // per round; 0 ⇒ no merge
	InclusionDelaySlots int     `json:"inclusion_delay_slots"`
	MergeFanIn          int     `json:"merge_fan_in"`
	MergeDueMs          int     `json:"merge_due_ms"`
	ProveMsPerSignature float64 `json:"prove_ms_per_signature"`
	MergeMsPerProof     float64 `json:"merge_ms_per_proof"`
	XMSSVerifyMs        float64 `json:"xmss_verify_ms"`
	AggregateVerifyMs   float64 `json:"aggregate_verify_ms"`
	MergedVerifyMs      float64 `json:"merged_verify_ms"`
	SupersetAggregates  bool    `json:"superset_aggregates"`
	// The aggregate, finality aggregate and merged aggregate topics: TransportGossipsub (also "")
	// or TransportWoof.
	AggregateTransport string `json:"aggregate_transport"`
}

// Woof holds the woof protocol parameters. The defaults are woof.DefaultConfig.
type Woof struct {
	PushPeers               int `json:"push_peers"`
	PushPhaseMs             int `json:"push_phase_ms"`
	AnnounceIntervalMs      int `json:"announce_interval_ms"`
	MaxRequestsPerPeer      int `json:"max_requests_per_peer"`
	RequestDelayMs          int `json:"request_delay_ms"`
	RequestTimeoutMs        int `json:"request_timeout_ms"`
	RequestTimeoutNsPerByte int `json:"request_timeout_ns_per_byte"`
	ServeLimit              int `json:"serve_limit"` // 0 = serve all requests
	ClockDisparityMs        int `json:"clock_disparity_ms"`
}

// ValidatorDistribution: uniform keeps v % N. tiered: regular nodes draw 1..len(weights)
// keys, supernodes a truncated log-normal; explicit takes Counts. Under both, V is Σ counts
// and attestation.validators is ignored.
type ValidatorDistribution struct {
	Type    string      `json:"type"` // uniform | tiered | explicit
	Regular RegularTier `json:"regular"`
	Super   SuperTier   `json:"super"`
	Counts  []int       `json:"counts"`
	Seed    int64       `json:"seed"` // independent of the schedule seed
}

type RegularTier struct {
	Weights []float64 `json:"weights"` // P(count = index+1)
}

type SuperTier struct {
	Min  int     `json:"min"`
	Max  int     `json:"max"`
	Mean float64 `json:"mean"`
}

// Default is the config of an empty file: every phase block at its defaults with Enabled
// false, EPBS on.
func Default() Config {
	c := Config{
		Topology: Topology{NumNodes: 25, Degree: 8, Seed: 42, LatencyMultiple: 1.0,
			HomeUploadMbps: 25, HomeDownloadMbps: 50, SuperUploadMbps: 1024,
			SuperDownloadMbps: 1024},
		Gossipsub:              Gossipsub{D: 8, DLow: 6, DHigh: 12},
		Attestation:            DefaultAttestation(),
		Pollinate:              DefaultPollinate(),
		Woof:                   DefaultWoof(),
		DataColumns:            DefaultDataColumns(),
		Sync:                   DefaultSync(),
		DecoupledConsensus:     DefaultDecoupledConsensus(),
		EPBS:                   DefaultEPBS(),
		PQ:                     DefaultPQ(),
		ValidatorDistribution:  DefaultValidatorDistribution(),
		NumSlots:               5,
		SlotDurationSeconds:    12,
		BlockSize:              128 * 1024,
		VerifyDelayMs:          10,
		JitterMs:               2000,
		StartupSeconds:         60,
		DialStaggerSeconds:     1,
		MeshJoinStaggerSeconds: 30,
		DrainSeconds:           30,
		StopTimeMinutes:        5.0,
		LogLevel:               "info",
		Seed:                   1,
		RPCLogNode:             -1,
		AssumedParticipation:   1.0,
	}
	for _, on := range c.phases() {
		*on = false
	}
	return c
}

func (c *Config) phases() map[string]*bool {
	return map[string]*bool{
		"attestation":         &c.Attestation.Enabled,
		"data_columns":        &c.DataColumns.Enabled,
		"sync":                &c.Sync.Enabled,
		"decoupled_consensus": &c.DecoupledConsensus.Enabled,
		"pq":                  &c.PQ.Enabled,
	}
}

func DefaultAttestation() Attestation {
	return Attestation{
		Enabled: true, Validators: 64, Committees: 1, CommitteeSize: 8, SubnetCount: 64,
		SubnetsPerNode: 2, SubscribeFloor: 10, AttestationDueMs: 4000, VerifyDelayMs: 10,
		PerItemMs: 0.01, BatchWindowMs: 10, BatchMaxItems: 300, TargetAggregators: 16,
		AggregateDueMs: 8000, Transport: TransportGossipsub,
	}
}

// The attestation transports.
const (
	TransportGossipsub = "gossipsub"
	TransportPollinate = "pollinate"
	TransportWoof      = "woof"
)

func DefaultWoof() Woof {
	return Woof{
		PushPeers: 2, PushPhaseMs: 250, AnnounceIntervalMs: 50, MaxRequestsPerPeer: 1,
		RequestDelayMs: 100, RequestTimeoutMs: 500, RequestTimeoutNsPerByte: 16_000, ServeLimit: 1,
		ClockDisparityMs: 500,
	}
}

func DefaultPollinate() Pollinate {
	return Pollinate{
		DMD: 10, MDTickMs: 50, DSync: 1, SyncTickMs: 500, RequestTimeoutMs: 500, DForward: 1,
		DPublish: 8, BatchSize: 2,
	}
}

func DefaultDataColumns() DataColumns {
	return DataColumns{
		Enabled: true, NumColumns: 128, Blobs: 6, CustodyFloor: 8, FullCustodyFraction: 0.5,
		ColumnBackboneFloor: 3, VerifyServiceMs: 3, VerifyParallelismSuper: 16,
		VerifyParallelismRegular: 4,
	}
}

func DefaultSync() Sync {
	return Sync{Enabled: true, Size: 512, Subnets: 4, TargetAggregators: 16}
}

func DefaultDecoupledConsensus() DecoupledConsensus {
	return DecoupledConsensus{
		Enabled: true, AcVoteSize: 512, AcSlotsPerFinalitySlot: 10, FsSubnets: 40,
		FinalityAttestationAggregators: 16, FCAttestationOffsetMs: 1000,
		RoundAggregationFraction: 67, FCAttestationStaggerTailMs: 2000,
		FCAttestationStaggerStepMs: 1000, FCCommitteesPerSubnetPerSlot: 1,
	}
}

func DefaultEPBS() EPBS {
	return EPBS{
		Enabled: true, ConsensusBlockSize: 2048, PayloadOffsetMs: 500, PayloadJitterMs: 500,
		PTCSize: 512, PTCDueMs: 9000,
	}
}

// The pq merge modes.
const (
	PQMergeProofAggregators = "proof_aggregators"
	PQMergeProposer         = "proposer"
)

// The stages only can name.
const (
	OnlyAttestations = "attestations"
	OnlyAggregations = "aggregations"
)

// DefaultPQ: a 16 → 1 merge takes 1.33 s, aggregating 1,400 signatures 1.12 s (AX42). MergeMode
// and InclusionDelaySlots have no default: a pq config must name them.
func DefaultPQ() PQ {
	return PQ{
		Enabled: true, SignatureSize: 2404, ProofSize: 300_000, ProofAggregators: 4,
		MergeFanIn: 16, MergeDueMs: 12000, ProveMsPerSignature: 0.8,
		MergeMsPerProof: 83.125, XMSSVerifyMs: 0.01, AggregateVerifyMs: 6, MergedVerifyMs: 9,
		SupersetAggregates: true, AggregateTransport: TransportGossipsub,
	}
}

func DefaultValidatorDistribution() ValidatorDistribution {
	return ValidatorDistribution{
		Type:    "uniform",
		Regular: RegularTier{Weights: []float64{0.65, 0.25, 0.10}},
		Super:   SuperTier{Min: 1, Max: 1000, Mean: 200.0},
		Seed:    7,
	}
}

// Load reads and decodes a config file. It does not validate: schedule.Validate does.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse decodes in two passes: the first finds which blocks are present, so each present,
// non-null phase block is on before the strict second pass (YAML → JSON → struct) fills in
// the YAML's values. It returns decode errors only.
func Parse(data []byte) (*Config, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	c := Default()
	c.set = map[string]bool{}
	if len(root.Content) == 0 {
		return &c, nil
	}
	doc := root.Content[0]
	if doc.Kind != yaml.MappingNode {
		return nil, errors.New("config is not a mapping")
	}
	var tree any
	if err := doc.Decode(&tree); err != nil {
		return nil, err
	}
	asJSON, err := json.Marshal(tree)
	if err != nil {
		return nil, err
	}
	keys := map[string]*yaml.Node{}
	collectKeys(doc, "", keys)
	for k := range keys {
		c.set[k] = true
	}
	present := func(key string) bool { return keys[key] != nil && keys[key].Tag != "!!null" }
	for key, on := range c.phases() {
		*on = present(key)
	}
	dec := json.NewDecoder(bytes.NewReader(asJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if c.PQ.Enabled && present("sync") && !c.set["sync.target_aggregators"] {
		c.Sync.TargetAggregators = 0 // pq has no sync aggregation
	}
	return &c, nil
}

// IsSet reports whether the dotted YAML key (for example "pq.merge_due_ms") is in the parsed
// file. It is false for a config built in Go.
func (c *Config) IsSet(key string) bool {
	return c.set[key]
}

func collectKeys(n *yaml.Node, prefix string, out map[string]*yaml.Node) {
	if n.Kind != yaml.MappingNode {
		return
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := prefix + n.Content[i].Value
		out[key] = n.Content[i+1]
		collectKeys(n.Content[i+1], key+".", out)
	}
}

// YAML writes every key, in field order: Parse of it gives the same values back.
func (c *Config) YAML() ([]byte, error) {
	asJSON, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	var n yaml.Node
	if err := yaml.Unmarshal(asJSON, &n); err != nil {
		return nil, err
	}
	blockStyle(&n)
	return yaml.Marshal(&n)
}

func blockStyle(n *yaml.Node) {
	n.Style &^= yaml.FlowStyle | yaml.DoubleQuotedStyle
	for _, c := range n.Content {
		blockStyle(c)
	}
}
