// Package config is the run configuration: one YAML file, decoded strictly (an unknown or
// stale key is an error), with every default and every cross-check in this file. A phase is
// on when its block is present (and enabled). The resolved config is schedule.json's run
// section, with the same names, so a knob has one name in YAML, JSON and Go. The json tags
// name the YAML keys too.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"

	"go.yaml.in/yaml/v3"

	"github.com/ethp2p/slot-sim/topology"
)

type Config struct {
	Topology    Topology     `json:"topology"`
	Gossipsub   Gossipsub    `json:"gossipsub"`
	Attestation *Attestation `json:"attestation"`
	DataColumns *DataColumns `json:"data_columns"`
	Sync        *Sync        `json:"sync"`
	// Replaces attestations and sync.
	DecoupledConsensus *DecoupledConsensus `json:"decoupled_consensus"`
	EPBS               EPBS                `json:"epbs"`
	PQ                 *PQ                 `json:"pq"`
	// Absent or uniform: validator v on node v % N.
	ValidatorDistribution *ValidatorDistribution `json:"validator_distribution"`
	NumSlots              int                    `json:"num_slots"`
	SlotDurationSeconds   int                    `json:"slot_duration_seconds"`
	BlockSize             int                    `json:"block_size"`
	VerifyDelayMs         int                    `json:"verify_delay_ms"`
	OffsetMs              int                    `json:"offset_ms"`
	JitterMs              int                    `json:"jitter_ms"`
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

// Attestation: present ⇒ the run has a schedule (V and the deadlines). Enabled adds the
// block→attestation response; the column, sync and decoupled phases keep the block with
// Enabled false.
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
	// Transport of the attestation-class floods (attestations, finality attestations).
	Transport string   `json:"transport"` // classic | partial
	Partial   *Partial `json:"partial"`
}

type Partial struct {
	PublishIntervalMs      int  `json:"publish_interval_ms"`
	MaxPeersPerAttestation int  `json:"max_peers_per_attestation"` // 0 ⇒ 2·D
	MaxIWantPerPosition    int  `json:"max_iwant_per_position"`
	AttestationDataSize    int  `json:"attestation_data_size"`
	SignatureSize          int  `json:"signature_size"`
	DisableMetadataGossip  bool `json:"disable_metadata_gossip"`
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
	// Ignored under segregation (RoundAggregationFraction replaces it).
	FinalitySlotAggregationFraction int `json:"finality_slot_aggregation_fraction"`
	// Offset into the finality slot (segregated: the AC slot); ignored under the stagger and
	// FC committees.
	FCAttestationOffsetMs    int  `json:"fc_attestation_offset_ms"`
	ValidatorSegregation     bool `json:"validator_segregation"`
	RoundAggregationFraction int  `json:"round_aggregation_fraction"`
	// Segregated only: each validator attests at round start + b·step, its bucket b drawn per
	// round, the buckets filling [0, aggregation deadline − tail).
	FCAttestationStagger       bool `json:"fc_attestation_stagger"`
	FCAttestationStaggerTailMs int  `json:"fc_attestation_stagger_tail_ms"`
	FCAttestationStaggerStepMs int  `json:"fc_attestation_stagger_step_ms"`
	// Segregated only: X > 1 deals each (subnet, round) cell into X committees; committee i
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

// PQ is the post-quantum mode, segregated decoupled only. Every signed message carries an
// XMSS signature of SignatureSize bytes, and every aggregate a STARK proof of ProofSize bytes.
// MergeMode (no default) says who merges the FC aggregates of different committees, up to
// MergeFanIn of them. proof_aggregators: each round, ProofAggregators drawn nodes merge when
// that many arrive, or at MergeDueMs into the round, and gossip the merged aggregate. proposer:
// the proposer of slot n + InclusionDelaySlots merges round n's into its block, the merge ending
// by its block instant (consensus-specs pq: MIN_ATTESTATION_INCLUSION_DELAY_PQ). Compute is a
// sleep. An aggregator proves ProveMsPerSignature per attester after its
// deadline, a merge takes MergeMsPerProof per input, and each hop verifies XMSSVerifyMs per
// signature, AggregateVerifyMs per FC aggregate and MergedVerifyMs per merged proof. Defaults:
// XMSS_SIGNATURE_SIZE of the consensus-specs pq branch, leanVM aggregation benchmarks.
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

func Default() Config {
	bw := topology.DefaultBandwidth
	return Config{
		Topology: Topology{NumNodes: 25, Degree: 8, Seed: 42, LatencyMultiple: 1.0,
			HomeUploadMbps: bw.HomeUp, HomeDownloadMbps: bw.HomeDown,
			SuperUploadMbps: bw.SuperUp, SuperDownloadMbps: bw.SuperDown},
		Gossipsub:              Gossipsub{D: 8, DLow: 6, DHigh: 12},
		EPBS:                   DefaultEPBS(),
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
	}
}

func DefaultAttestation() Attestation {
	return Attestation{
		Enabled: true, Validators: 64, Committees: 1, CommitteeSize: 8, SubnetCount: 64,
		SubnetsPerNode: 2, SubscribeFloor: 10, AttestationDueMs: 4000, VerifyDelayMs: 10,
		PerItemMs: 0.01, BatchWindowMs: 10, BatchMaxItems: 300, TargetAggregators: 16,
		AggregateDueMs: 8000, Transport: "classic",
	}
}

func DefaultPartial() Partial {
	return Partial{
		PublishIntervalMs: 20, MaxIWantPerPosition: 10, AttestationDataSize: 128,
		SignatureSize: 96,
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
		FinalityAttestationAggregators: 16, FinalitySlotAggregationFraction: 50,
		FCAttestationOffsetMs:    1000,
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

// DefaultPQ: a 16 → 1 merge takes 1.33 s, aggregating 1,400 signatures 1.12 s (AX42). MergeMode
// has no default: a pq config must name it.
func DefaultPQ() PQ {
	return PQ{
		Enabled: true, SignatureSize: 2404, ProofSize: 300_000, ProofAggregators: 4,
		InclusionDelaySlots: 2, MergeFanIn: 16, MergeDueMs: 12000, ProveMsPerSignature: 0.8,
		MergeMsPerProof: 83.125, XMSSVerifyMs: 0.01, AggregateVerifyMs: 6, MergedVerifyMs: 9,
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

// Load reads and validates a config file.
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

// Parse decodes in two passes: the first finds which optional blocks are present, so each
// gets its defaults before the strict second pass (YAML → JSON → struct) fills in the YAML's
// values.
func Parse(data []byte) (*Config, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	c := Default()
	c.set = map[string]bool{}
	if len(root.Content) == 0 {
		return &c, c.Validate()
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
	if present("attestation") {
		a := DefaultAttestation()
		if present("attestation.partial") {
			p := DefaultPartial()
			a.Partial = &p
		}
		c.Attestation = &a
	}
	if present("data_columns") {
		d := DefaultDataColumns()
		c.DataColumns = &d
	}
	if present("sync") {
		s := DefaultSync()
		c.Sync = &s
	}
	if present("decoupled_consensus") {
		d := DefaultDecoupledConsensus()
		c.DecoupledConsensus = &d
	}
	if present("pq") {
		q := DefaultPQ()
		c.PQ = &q
	}
	if present("validator_distribution") {
		v := DefaultValidatorDistribution()
		c.ValidatorDistribution = &v
	}
	dec := json.NewDecoder(bytes.NewReader(asJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	return &c, c.Validate()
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

// Notes are the knobs the YAML sets but the run ignores.
func (c *Config) Notes() []string {
	var notes []string
	vd := c.ValidatorDistribution
	if vd != nil && vd.Type != "uniform" && c.set["attestation.validators"] {
		notes = append(notes, fmt.Sprintf(
			"validator_distribution=%s: V is emergent — attestation.validators ignored", vd.Type))
	}
	dc := c.DecoupledConsensus
	if c.DecoupledOn() && c.set["decoupled_consensus.fc_attestation_offset_ms"] &&
		dc.FCAttestationOffsetMs != 0 {
		mode := ""
		if dc.FCAttestationStagger {
			mode = "fc_attestation_stagger"
		}
		if dc.FCCommitteesPerSubnetPerSlot > 1 {
			mode = "fc_committees_per_subnet_per_slot"
		}
		if mode != "" {
			notes = append(notes, fmt.Sprintf("%s: fc_attestation_offset_ms (%d) ignored", mode, dc.FCAttestationOffsetMs))
		}
	}
	return notes
}

// Supers is the sorted supernode set: from the placement if there is one, else the seeded
// draw.
func (t *Topology) Supers() []int {
	if t.Placement == nil {
		return topology.SupernodeIDs(t.NumNodes, t.SuperNodeFraction, t.Seed)
	}
	var out []int
	for i, p := range t.Placement {
		if p.Supernode {
			out = append(out, i)
		}
	}
	return out
}

func (c *Config) AttestationOn() bool {
	return c.Attestation != nil && c.Attestation.Enabled
}

func (c *Config) DataColumnsOn() bool {
	return c.DataColumns != nil && c.DataColumns.Enabled
}

func (c *Config) SyncOn() bool {
	return c.Sync != nil && c.Sync.Enabled
}

func (c *Config) DecoupledOn() bool {
	return c.DecoupledConsensus != nil && c.DecoupledConsensus.Enabled
}

func (c *Config) PQOn() bool {
	return c.PQ != nil && c.PQ.Enabled
}

func (c *Config) distUniform() bool {
	return c.ValidatorDistribution == nil || c.ValidatorDistribution.Type == "uniform"
}

// FinalityAggregationDueMs is the finality aggregation deadline, offset into the round:
// RoundAggregationFraction% of the AC slot when segregated, else
// FinalitySlotAggregationFraction% of the finality slot.
func (c *Config) FinalityAggregationDueMs() int {
	dc := c.DecoupledConsensus
	slotMs := c.SlotDurationSeconds * 1000
	if dc.ValidatorSegregation {
		return dc.RoundAggregationFraction * slotMs / 100
	}
	return dc.FinalitySlotAggregationFraction * dc.AcSlotsPerFinalitySlot * slotMs / 100
}

// FCAttestationStaggerBuckets is ceil((deadline − tail) / step): bucket b attests at b·step and the
// last bucket stays before deadline − tail. 0 when the stagger is off.
func (c *Config) FCAttestationStaggerBuckets() int {
	if !c.DecoupledOn() || !c.DecoupledConsensus.FCAttestationStagger {
		return 0
	}
	dc := c.DecoupledConsensus
	window := c.FinalityAggregationDueMs() - dc.FCAttestationStaggerTailMs
	return (window + dc.FCAttestationStaggerStepMs - 1) / dc.FCAttestationStaggerStepMs
}

func (c *Config) Validate() error {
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
	if a := c.Attestation; a != nil && a.Transport != "classic" && a.Transport != "partial" {
		return fmt.Errorf("attestation.transport %q: want classic|partial", a.Transport)
	}
	if vd := c.ValidatorDistribution; vd != nil &&
		!slices.Contains([]string{"uniform", "tiered", "explicit"}, vd.Type) {
		return fmt.Errorf("validator_distribution.type %q: want uniform|tiered|explicit", vd.Type)
	}
	// A worst-case-staggered node joins at MeshJoinStaggerSeconds and must still settle
	// before slot 0, else it publishes into an unformed mesh.
	if c.StartupSeconds <= c.MeshJoinStaggerSeconds {
		return fmt.Errorf("startup_seconds (%d) must exceed mesh_join_stagger_seconds (%d)",
			c.StartupSeconds, c.MeshJoinStaggerSeconds)
	}
	for _, check := range []func() error{
		c.checkDataColumns, c.checkSync, c.checkDecoupled, c.checkPQ, c.checkPartialTransport,
		c.checkValidatorDistribution,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Config) checkDataColumns() error {
	if !c.DataColumnsOn() {
		return nil
	}
	// Custody needs the schedule, built from the attestation block.
	if c.Attestation == nil {
		return errors.New("data_columns need an attestation block (V and the committee)")
	}
	if len(c.Topology.Supers()) == 0 {
		return errors.New("data_columns need supernodes (super_node_fraction > 0 or a placement)")
	}
	// Non-uniform: V = Σ counts ≥ N, as every count is ≥ 1.
	if c.distUniform() && c.Attestation.Validators < c.Topology.NumNodes {
		return fmt.Errorf("data_columns need V (%d) >= N (%d): every node must validate "+
			"(uniform custody)", c.Attestation.Validators, c.Topology.NumNodes)
	}
	return nil
}

func (c *Config) checkSync() error {
	if !c.SyncOn() {
		return nil
	}
	if c.Attestation == nil {
		return errors.New("sync needs an attestation block (it reuses the attestation deadlines)")
	}
	n := c.Topology.NumNodes
	if c.Sync.Size > n {
		return fmt.Errorf("sync.size (%d) > N (%d): members are a subset of the nodes", c.Sync.Size, n)
	}
	if c.Sync.Subnets > c.Sync.Size {
		return fmt.Errorf("sync.subnets (%d) > sync.size (%d)", c.Sync.Subnets, c.Sync.Size)
	}
	return nil
}

func (c *Config) checkDecoupled() error {
	dc := c.DecoupledConsensus
	if dc == nil {
		return nil
	}
	if dc.ValidatorSegregation && !dc.Enabled {
		return errors.New("validator_segregation requires decoupled_consensus.enabled")
	}
	if !dc.Enabled {
		return nil
	}
	if c.Attestation == nil {
		return errors.New("decoupled_consensus needs an attestation block (it reuses V + the deadline)")
	}
	if c.Attestation.Enabled {
		return errors.New("decoupled_consensus replaces attestations: set attestation.enabled=false")
	}
	if c.SyncOn() {
		return errors.New("decoupled_consensus and sync are mutually exclusive")
	}
	if !c.DataColumnsOn() {
		return errors.New("decoupled_consensus needs data_columns enabled (they gate the AC vote)")
	}
	n := c.Topology.NumNodes
	if c.distUniform() && dc.AcVoteSize > c.Attestation.Validators {
		return fmt.Errorf("ac_vote_size (%d) > V (%d)", dc.AcVoteSize, c.Attestation.Validators)
	}
	if dc.FsSubnets > n {
		return fmt.Errorf("fs_subnets (%d) > N (%d)", dc.FsSubnets, n)
	}
	if dc.ValidatorSegregation {
		if dc.RoundAggregationFraction <= 0 || dc.RoundAggregationFraction >= 100 {
			return errors.New("round_aggregation_fraction must be in (0, 100)")
		}
	} else if dc.FinalitySlotAggregationFraction <= 0 || dc.FinalitySlotAggregationFraction >= 100 {
		return errors.New("finality_slot_aggregation_fraction must be in (0, 100)")
	}
	aggMs := c.FinalityAggregationDueMs()
	x := dc.FCCommitteesPerSubnetPerSlot
	const knob = "fc_committees_per_subnet_per_slot"
	switch {
	case x < 1:
		return fmt.Errorf("%s must be >= 1", knob)
	case x > 1:
		if !dc.ValidatorSegregation {
			return fmt.Errorf("%s > 1 needs validator_segregation", knob)
		}
		if dc.FCAttestationStagger {
			return fmt.Errorf("%s > 1 excludes fc_attestation_stagger", knob)
		}
		if x > aggMs {
			return fmt.Errorf("%s (%d) > the aggregation deadline (%d ms)", knob, x, aggMs)
		}
	case dc.FCAttestationStagger:
		if !dc.ValidatorSegregation {
			return errors.New("fc_attestation_stagger requires validator_segregation")
		}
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

func (c *Config) checkPQ() error {
	if !c.PQOn() {
		return nil
	}
	if !c.DecoupledOn() || !c.DecoupledConsensus.ValidatorSegregation {
		return errors.New("pq needs decoupled_consensus with validator_segregation")
	}
	if c.Attestation.Transport == "partial" {
		return errors.New("pq excludes attestation.transport: partial")
	}
	q := c.PQ
	if q.SignatureSize <= 0 || q.ProofSize <= 0 {
		return errors.New("pq.signature_size and pq.proof_size must be > 0")
	}
	if q.MergeFanIn < 1 {
		return errors.New("pq.merge_fan_in must be >= 1")
	}
	switch q.MergeMode {
	case PQMergeProofAggregators:
		if c.set["pq.inclusion_delay_slots"] {
			return errors.New("pq.inclusion_delay_slots is for merge_mode: proposer")
		}
		if q.ProofAggregators < 0 || q.ProofAggregators > c.Topology.NumNodes {
			return fmt.Errorf("pq.proof_aggregators (%d) must be in [0, N (%d)]",
				q.ProofAggregators, c.Topology.NumNodes)
		}
		if aggMs := c.FinalityAggregationDueMs(); q.MergeDueMs <= aggMs {
			return fmt.Errorf("pq.merge_due_ms (%d) must be > the aggregation deadline (%d ms)",
				q.MergeDueMs, aggMs)
		}
	case PQMergeProposer:
		for _, k := range []string{"proof_aggregators", "merge_due_ms"} {
			if c.set["pq."+k] {
				return fmt.Errorf("pq.%s is for merge_mode: proof_aggregators", k)
			}
		}
		if q.InclusionDelaySlots < 1 {
			return errors.New("pq.inclusion_delay_slots must be >= 1")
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

func (c *Config) checkPartialTransport() error {
	a := c.Attestation
	if a == nil || a.Transport != "partial" {
		return nil
	}
	if !a.Enabled && !c.DecoupledOn() {
		return errors.New("transport: partial is a transport, not a phase — it needs " +
			"attestation.enabled or decoupled_consensus.enabled")
	}
	return nil
}

func (c *Config) checkValidatorDistribution() error {
	vd := c.ValidatorDistribution
	if vd == nil || vd.Type == "uniform" {
		return nil
	}
	if c.Attestation == nil {
		return errors.New("validator_distribution needs an attestation block (the schedule gate)")
	}
	switch vd.Type {
	case "tiered":
		if len(c.Topology.Supers()) == 0 {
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
		if c.DataColumnsOn() {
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

// Resolved is the config with every absent phase written as disabled (with its defaults) and
// the partial knobs filled in: schedule.json's run section. Go readers have no per-field
// defaults, so every key is written.
func (c *Config) Resolved() Config {
	r := *c
	a := DefaultAttestation()
	a.Enabled = false
	if c.Attestation != nil {
		a = *c.Attestation
	}
	if a.Partial == nil {
		p := DefaultPartial()
		a.Partial = &p
	}
	r.Attestation = &a
	if c.DataColumns == nil {
		d := DefaultDataColumns()
		d.Enabled = false
		r.DataColumns = &d
	}
	if c.Sync == nil {
		s := DefaultSync()
		s.Enabled = false
		r.Sync = &s
	}
	if c.DecoupledConsensus == nil {
		d := DefaultDecoupledConsensus()
		d.Enabled = false
		r.DecoupledConsensus = &d
	}
	if c.PQ == nil {
		q := DefaultPQ()
		q.Enabled = false
		r.PQ = &q
	}
	return r
}

// YAML is the config as given (absent phases null), in field order.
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
