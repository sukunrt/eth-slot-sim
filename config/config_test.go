package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ethp2p/slot-sim/topology"
)

func load(t *testing.T, body string) (*Config, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return Load(p)
}

func mustLoad(t *testing.T, body string) *Config {
	t.Helper()
	c, err := load(t, body)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func columnsYAML(n, v int, superFrac float64) string {
	return fmt.Sprintf("topology:\n  num_nodes: %d\n  super_node_fraction: %v\n"+
		"attestation:\n  validators: %d\ndata_columns:\n  num_columns: 32\n", n, superFrac, v)
}

const (
	syncBody  = "  size: 8\n  subnets: 2\n"
	attestOn  = "  enabled: true\n"
	attestOff = "  enabled: false\n"
)

func syncYAML(body, attest string) string {
	return "topology:\n  num_nodes: 16\nattestation:\n  validators: 16\n" + attest +
		"sync:\n" + body
}

const (
	cols8  = "data_columns:\n  num_columns: 8\n"
	dcBody = "  ac_vote_size: 8\n  ac_slots_per_finality_slot: 2\n" +
		"  fs_subnets: 2\n  finality_attestation_aggregators: 2\n"
	segBody = dcBody + "  validator_segregation: true\n"
	// 20 s > 50%·2·12 s = 12 s.
	attestationOffsetBody = dcBody +
		"  finality_slot_aggregation_fraction: 50\n  fc_attestation_offset_ms: 20000\n"
	placement = "  placement:\n  - {country: ireland, supernode: true}\n"
)

func decoupledYAML(attest, columns, dc string) string {
	return "topology:\n  num_nodes: 16\n  super_node_fraction: 0.5\n" +
		"attestation:\n  enabled: " + attest + "\n  validators: 32\n" + columns +
		"decoupled_consensus:\n" + dc
}

func decoupled(dc string) string { return decoupledYAML("false", cols8, dc) }

func segregated(extra string) string { return decoupled(segBody + extra) }

func pq(body string) string {
	return segregated("") + "pq:\n  merge_mode: proof_aggregators\n" + body
}

func pqProposer(body string) string {
	return segregated("") + "pq:\n  merge_mode: proposer\n" + body
}

func TestLoadMinimal(t *testing.T) {
	c := mustLoad(t, "topology:\n  num_nodes: 12\n  degree: 4\nnum_slots: 3\nblock_size: 65536\n")
	got := []int{c.Topology.NumNodes, c.Topology.Degree, c.NumSlots, c.BlockSize,
		c.SlotDurationSeconds, c.Gossipsub.D, c.VerifyDelayMs, c.StartupSeconds}
	if want := []int{12, 4, 3, 65536, 12, 8, 10, 60}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestLoads(t *testing.T) {
	tiered := "topology:\n  num_nodes: 12\n  super_node_fraction: 0.5\n" +
		"attestation:\n  enabled: false\nvalidator_distribution:\n  type: tiered\n"
	partial := "topology:\n  num_nodes: 8\n" +
		"attestation:\n  validators: 16\n  transport: partial\n" +
		"  partial:\n    publish_interval_ms: 50\n    signature_size: 48\n"
	tests := []struct {
		name string
		yaml string
		got  func(*Config) any
		want any
	}{
		{
			"attestation_aggregate_overrides",
			"attestation:\n  target_aggregators: 4\n  aggregate_due_ms: 9000\n",
			func(c *Config) any {
				return [2]int{c.Attestation.TargetAggregators, c.Attestation.AggregateDueMs}
			},
			[2]int{4, 9000},
		},
		{
			"data_columns", columnsYAML(20, 40, 0.25),
			func(c *Config) any { return [2]any{c.DataColumns.NumColumns, c.DataColumns.Enabled} },
			[2]any{32, true},
		},
		{
			"sync", syncYAML(syncBody, attestOn),
			func(c *Config) any { return [3]any{c.Sync.Size, c.Sync.Subnets, c.Sync.Enabled} },
			[3]any{8, 2, true},
		},
		{
			// Sync disseminates and is measured without attestations.
			"sync_allows_attestation_disabled", syncYAML(syncBody, attestOff),
			func(c *Config) any { return [2]bool{c.Sync.Enabled, c.Attestation.Enabled} },
			[2]bool{true, false},
		},
		{
			"decoupled", decoupled(dcBody),
			func(c *Config) any {
				dc := c.DecoupledConsensus
				return [3]any{dc.Enabled, dc.AcVoteSize, dc.FsSubnets}
			},
			[3]any{true, 8, 2},
		},
		{
			"segregated", segregated(""),
			func(c *Config) any {
				dc := c.DecoupledConsensus
				return [2]any{dc.ValidatorSegregation, dc.RoundAggregationFraction}
			},
			[2]any{true, 67},
		},
		{
			// A base fraction that would fail the base checks is ignored under segregation.
			"base_fraction_ignored_when_segregated",
			segregated("  finality_slot_aggregation_fraction: 0\n"),
			func(c *Config) any { return c.DecoupledConsensus.ValidatorSegregation },
			true,
		},
		{
			// The offset is ignored under FC committees, so it may exceed the deadline.
			"fc_committees",
			segregated("  fc_committees_per_subnet_per_slot: 4\n" +
				"  fc_attestation_offset_ms: 9000\n"),
			func(c *Config) any {
				return [2]int{c.DecoupledConsensus.FCCommitteesPerSubnetPerSlot,
					c.FCAttestationStaggerBuckets()}
			},
			[2]int{4, 0},
		},
		{
			"validator_distribution_tiered_defaults", tiered,
			func(c *Config) any {
				vd := c.ValidatorDistribution
				return [2]any{vd.Regular.Weights, vd.Super}
			},
			[2]any{[]float64{0.65, 0.25, 0.10}, SuperTier{Min: 1, Max: 1000, Mean: 200}},
		},
		{
			"partial_transport", partial,
			func(c *Config) any {
				a := c.Attestation
				return [3]any{a.Transport, a.Partial.PublishIntervalMs, a.Partial.SignatureSize}
			},
			[3]any{"partial", 50, 48},
		},
		{
			// Decoupled replaces attestations: partial governs the finality attestations.
			"partial_transport_with_decoupled",
			strings.Replace(decoupled(dcBody), "attestation:\n",
				"attestation:\n  transport: partial\n", 1),
			func(c *Config) any { return c.Attestation.Transport },
			"partial",
		},
		{
			"pq", pq("  merge_fan_in: 8\n"),
			func(c *Config) any { return [3]any{c.PQOn(), c.PQ.MergeFanIn, c.PQ.SignatureSize} },
			[3]any{true, 8, 2404},
		},
		{
			"pq_proposer", pqProposer("  inclusion_delay_slots: 3\n"),
			func(c *Config) any { return [2]any{c.PQ.MergeMode, c.PQ.InclusionDelaySlots} },
			[2]any{PQMergeProposer, 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.got(mustLoad(t, tt.yaml)); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFCAttestationStaggerBuckets(t *testing.T) {
	const on = "  fc_attestation_stagger: true\n"
	tests := []struct {
		name string
		yaml string
		want int
	}{
		{"9s_due_2s_tail", segregated(on + "  round_aggregation_fraction: 75\n"), 7},
		{"8040ms_due_rounds_up", segregated(on), 7},
		{"half_second_step", segregated(on + "  fc_attestation_stagger_step_ms: 500\n"), 13},
		// The offset is ignored under the stagger, so it may exceed the deadline.
		{"offset_ignored", segregated(on + "  fc_attestation_offset_ms: 9000\n"), 7},
		{"off", segregated(""), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mustLoad(t, tt.yaml).FCAttestationStaggerBuckets(); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestDefaults(t *testing.T) {
	tests := []struct {
		name      string
		got, want any
	}{
		{
			// TARGET_AGGREGATORS_PER_COMMITTEE; AGGREGATE_DUE is 6667 bp of a 12 s slot.
			"attestation", DefaultAttestation(),
			Attestation{
				Enabled: true, Validators: 64, Committees: 1, CommitteeSize: 8, SubnetCount: 64,
				SubnetsPerNode: 2, SubscribeFloor: 10, AttestationDueMs: 4000, VerifyDelayMs: 10,
				PerItemMs: 0.01, BatchWindowMs: 10, BatchMaxItems: 300, TargetAggregators: 16,
				AggregateDueMs: 8000, Transport: "classic",
			},
		},
		{
			"partial", DefaultPartial(),
			Partial{PublishIntervalMs: 20, MaxIWantPerPosition: 10, AttestationDataSize: 128,
				SignatureSize: 96},
		},
		{
			"data_columns", DefaultDataColumns(),
			DataColumns{Enabled: true, NumColumns: 128, Blobs: 6, CustodyFloor: 8,
				FullCustodyFraction: 0.5, ColumnBackboneFloor: 3, VerifyServiceMs: 3,
				VerifyParallelismSuper: 16, VerifyParallelismRegular: 4},
		},
		{
			"sync", DefaultSync(),
			Sync{Enabled: true, Size: 512, Subnets: 4, TargetAggregators: 16},
		},
		{
			"decoupled", DefaultDecoupledConsensus(),
			DecoupledConsensus{Enabled: true, AcVoteSize: 512, AcSlotsPerFinalitySlot: 10,
				FsSubnets: 40, FinalityAttestationAggregators: 16,
				FinalitySlotAggregationFraction: 50,
				FCAttestationOffsetMs:           1000, RoundAggregationFraction: 67,
				FCAttestationStaggerTailMs: 2000, FCAttestationStaggerStepMs: 1000,
				FCCommitteesPerSubnetPerSlot: 1},
		},
		{
			"pq", DefaultPQ(),
			PQ{Enabled: true, SignatureSize: 2404, ProofSize: 300_000, ProofAggregators: 4,
				InclusionDelaySlots: 2, MergeFanIn: 16, MergeDueMs: 12000, ProveMsPerSignature: 0.8,
				MergeMsPerProof: 83.125, XMSSVerifyMs: 0.01, AggregateVerifyMs: 6,
				MergedVerifyMs: 9},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !reflect.DeepEqual(tt.got, tt.want) {
				t.Fatalf("got %+v, want %+v", tt.got, tt.want)
			}
		})
	}
}

func TestDisabledSkipsValidation(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		enabled func(*Config) bool
	}{
		{
			"data_columns", "topology:\n  num_nodes: 20\ndata_columns:\n  enabled: false\n",
			func(c *Config) bool { return c.DataColumns.Enabled },
		},
		{
			"sync",
			"topology:\n  num_nodes: 16\nsync:\n  enabled: false\n  size: 99\n  subnets: 2\n",
			func(c *Config) bool { return c.Sync.Enabled },
		},
		{
			"decoupled",
			"topology:\n  num_nodes: 16\n" +
				"decoupled_consensus:\n  enabled: false\n  fs_subnets: 99\n",
			func(c *Config) bool { return c.DecoupledConsensus.Enabled },
		},
		{
			"pq", "topology:\n  num_nodes: 16\npq:\n  enabled: false\n  merge_fan_in: 0\n",
			func(c *Config) bool { return c.PQOn() },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.enabled(mustLoad(t, tt.yaml)) {
				t.Fatal("enabled, want disabled")
			}
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	// An empty match accepts any error.
	tests := []struct {
		name, yaml, match string
	}{
		{"placement_length_must_match", "topology:\n  num_nodes: 2\n" + placement,
			"placement has 1 nodes"},
		{"placement_excludes_super_node_fraction",
			"topology:\n  num_nodes: 1\n  super_node_fraction: 0.5\n" + placement, "not both"},
		{"placement_country_must_be_known",
			"topology:\n  num_nodes: 1\n  placement:\n  - {country: atlantis}\n",
			"unknown countries"},
		{"unknown_key_is_rejected", "num_attestors: 8\n", ""},
		{"data_columns_require_supernodes", columnsYAML(20, 40, 0), ""},
		{"data_columns_require_v_at_least_n", columnsYAML(50, 40, 0.25), ""},
		{"data_columns_require_attestation",
			"topology:\n  num_nodes: 20\n  super_node_fraction: 0.25\n" +
				"data_columns:\n  num_columns: 32\n", ""},
		// Sync reuses the attestation deadlines.
		{"sync_requires_attestation", "topology:\n  num_nodes: 16\nsync:\n" + syncBody, ""},
		{"sync_size_exceeds_n", syncYAML("  size: 20\n  subnets: 2\n", attestOn), ""},
		{"sync_subnets_exceed_size", syncYAML("  size: 4\n  subnets: 8\n", attestOn), ""},
		{"decoupled_requires_columns_enabled", decoupledYAML("false", "", dcBody), ""},
		// No data_columns either, so decoupled's own check fires.
		{"decoupled_requires_attestation_block",
			"topology:\n  num_nodes: 8\n  super_node_fraction: 0.25\n" +
				"decoupled_consensus:\n  ac_vote_size: 8\n  fs_subnets: 2\n", "attestation block"},
		{"decoupled_ac_vote_size_exceeds_v", decoupled("  ac_vote_size: 99\n  fs_subnets: 2\n"),
			""},
		{"decoupled_fs_subnets_exceeds_n", decoupled("  ac_vote_size: 8\n  fs_subnets: 99\n"),
			""},
		{"decoupled_rejects_attestation_emit", decoupledYAML("true", cols8, dcBody), ""},
		{"decoupled_rejects_sync", decoupled(dcBody) + "sync:\n" + syncBody, ""},
		{"decoupled_attestation_offset_must_precede_aggregation",
			decoupled(attestationOffsetBody), ""},
		{"segregation_requires_enabled", decoupled("  enabled: false\n" + segBody), ""},
		{"round_fraction_bounds_0", segregated("  round_aggregation_fraction: 0\n"), ""},
		{"round_fraction_bounds_100", segregated("  round_aggregation_fraction: 100\n"), ""},
		// Per AC slot: 67%·12 s = 8040 ms.
		{"attestation_offset_must_precede_round_deadline",
			segregated("  fc_attestation_offset_ms: 9000\n"), ""},
		{"stagger_requires_segregation",
			decoupled(strings.Replace(attestationOffsetBody, "20000", "0", 1) +
				"  fc_attestation_stagger: true\n"),
			"requires validator_segregation"},
		{"stagger_step_must_be_positive",
			segregated("  fc_attestation_stagger: true\n  fc_attestation_stagger_step_ms: 0\n"),
			"step_ms"},
		// The tail must leave room for bucket 0 before 8040 ms.
		{"stagger_tail_must_precede_round_deadline",
			segregated("  fc_attestation_stagger: true\n  fc_attestation_stagger_tail_ms: 8040\n"),
			"tail_ms"},
		{"fc_committees_at_least_one", segregated("  fc_committees_per_subnet_per_slot: 0\n"),
			">= 1"},
		{"fc_committees_require_segregation",
			decoupled(strings.Replace(attestationOffsetBody, "20000", "0", 1) +
				"  fc_committees_per_subnet_per_slot: 2\n"),
			"needs validator_segregation"},
		{"fc_committees_exclude_stagger",
			segregated("  fc_committees_per_subnet_per_slot: 2\n  fc_attestation_stagger: true\n"),
			"excludes fc_attestation_stagger"},
		// B[1] = floor(8040/X) must be > 0.
		{"fc_committees_fit_the_deadline",
			segregated("  fc_committees_per_subnet_per_slot: 8041\n"), "aggregation deadline"},
		{"validator_distribution_tiered_needs_supers",
			"topology:\n  num_nodes: 12\nattestation:\n  enabled: false\n" +
				"validator_distribution:\n  type: tiered\n", "super_node_fraction"},
		{"validator_distribution_explicit_checks_length",
			"topology:\n  num_nodes: 12\nattestation:\n  enabled: false\n" +
				"validator_distribution:\n  type: explicit\n  counts: [1, 2, 3]\n",
			"length num_nodes"},
		// The transport carries attestation-class floods: it needs a phase that has them.
		{"partial_transport_needs_a_phase",
			"topology:\n  num_nodes: 8\n" +
				"attestation:\n  enabled: false\n  validators: 16\n  transport: partial\n", ""},
		{"pq_requires_decoupled", "topology:\n  num_nodes: 16\npq:\n  enabled: true\n",
			"validator_segregation"},
		{"pq_requires_segregation", decoupled(dcBody) + "pq:\n  enabled: true\n",
			"validator_segregation"},
		{"pq_merge_mode_required", segregated("") + "pq:\n  enabled: true\n", "merge_mode"},
		{"pq_merge_mode_known", segregated("") + "pq:\n  merge_mode: builder\n", "merge_mode"},
		{"pq_proposer_rejects_proof_aggregators", pqProposer("  proof_aggregators: 2\n"),
			"proof_aggregators is for"},
		{"pq_proposer_rejects_merge_due", pqProposer("  merge_due_ms: 11000\n"),
			"merge_due_ms is for"},
		{"pq_proposer_inclusion_delay_positive", pqProposer("  inclusion_delay_slots: 0\n"),
			">= 1"},
		{"pq_proof_aggregators_rejects_inclusion_delay", pq("  inclusion_delay_slots: 2\n"),
			"inclusion_delay_slots is for"},
		{"pq_excludes_partial", strings.Replace(pq("  enabled: true\n"), "attestation:\n",
			"attestation:\n  transport: partial\n", 1), "excludes"},
		{"pq_sizes_positive", pq("  proof_size: 0\n"), "> 0"},
		{"pq_proof_aggregators_at_most_n", pq("  proof_aggregators: 17\n"), "N (16)"},
		{"pq_merge_fan_in_at_least_one", pq("  merge_fan_in: 0\n"), ">= 1"},
		// Per AC slot: 67%·12 s = 8040 ms.
		{"pq_merge_due_after_deadline", pq("  merge_due_ms: 8040\n"), "aggregation deadline"},
		{"pq_compute_non_negative", pq("  merge_ms_per_proof: -1\n"), ">= 0"},
		{"partial_block_rejects_unknown_keys",
			"topology:\n  num_nodes: 8\n" +
				"attestation:\n  validators: 16\n  transport: partial\n" +
				"  partial:\n    bogus_knob: 1\n", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.yaml)
			if err == nil {
				t.Fatal("loaded, want an error")
			}
			if !strings.Contains(err.Error(), tt.match) {
				t.Fatalf("error %q does not contain %q", err, tt.match)
			}
		})
	}
}

func TestPlacementSupers(t *testing.T) {
	tc := Topology{NumNodes: 3, Placement: []NodePlacement{
		{Country: "ireland", Supernode: true}, {Country: "japan"},
		{Country: "ireland", Supernode: true}}}
	if got := tc.Supers(); !slices.Equal(got, []int{0, 2}) {
		t.Fatalf("placement supers = %v, want [0 2]", got)
	}
	tc = Topology{NumNodes: 20, SuperNodeFraction: 0.5, Seed: 7}
	if got, want := tc.Supers(), topology.SupernodeIDs(20, 0.5, 7); !slices.Equal(got, want) {
		t.Fatalf("drawn supers = %v, want %v", got, want)
	}
}
