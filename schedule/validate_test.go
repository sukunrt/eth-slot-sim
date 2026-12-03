package schedule

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

func parse(t *testing.T, yaml string) *config.Config {
	t.Helper()
	c, err := config.Parse([]byte(yaml))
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
	placement = "  placement:\n  - {country: ireland, supernode: true}\n"
)

func decoupledYAML(attest, columns, dc string) string {
	return "topology:\n  num_nodes: 16\n  super_node_fraction: 0.5\n" +
		"attestation:\n  enabled: " + attest + "\n  validators: 32\n" + columns +
		"decoupled_consensus:\n" + dc
}

func decoupled(dc string) string { return decoupledYAML("false", cols8, dc) }

func segregated(extra string) string { return decoupled(dcBody + extra) }

func pq(body string) string {
	return segregated("") + "pq:\n  merge_mode: proof_aggregators\n" + withDelay(body)
}

func pqLegacy(mode, body string) string {
	return syncYAML(syncBody, attestOn) + "pq:\n  merge_mode: " + mode + "\n" + withDelay(body)
}

func pqProposer(body string) string {
	return segregated("") + "pq:\n  merge_mode: proposer\n" + withDelay(body)
}

// legacyOnly is a full legacy scenario: columns, sync, attestations and their aggregators.
const (
	legacyOnly = "topology:\n  num_nodes: 20\n  super_node_fraction: 0.5\n" +
		"attestation:\n  validators: 40\ndata_columns:\n  num_columns: 32\nsync:\n" + syncBody
	onlyAtt  = "only: [attestations]\n"
	onlyAgg  = "only: [aggregations]\n"
	onlyBoth = "only: [attestations, aggregations]\n"
)

var onlyForms = []struct{ name, yaml string }{
	{"attestations", onlyAtt}, {"aggregations", onlyAgg}, {"both", onlyBoth},
}

func pollinateYAML(extra string) string {
	return "attestation:\n  transport: pollinate\n" + extra
}

// withDelay sets inclusion_delay_slots: 2 unless body sets it.
func withDelay(body string) string {
	if strings.Contains(body, "inclusion_delay_slots") {
		return body
	}
	return "  inclusion_delay_slots: 2\n" + body
}

func TestValidConfig(t *testing.T) {
	tiered := "topology:\n  num_nodes: 12\n  super_node_fraction: 0.5\n" +
		"attestation:\n  enabled: false\nvalidator_distribution:\n  type: tiered\n"
	tests := []struct{ name, yaml string }{
		{"data_columns_without_supernodes", columnsYAML(20, 40, 0)},
		{"attestation_aggregate_overrides",
			"attestation:\n  target_aggregators: 4\n  aggregate_due_ms: 9000\n"},
		// 13 of 20 supernodes: F = 6 holds the backbone floor of 3.
		{"data_columns", columnsYAML(20, 40, 0.5)},
		{"sync", syncYAML(syncBody, attestOn)},
		// Sync disseminates and is measured without attestations.
		{"sync_allows_attestation_disabled", syncYAML(syncBody, attestOff)},
		{"decoupled", decoupled(dcBody)},
		{"decoupled_sync", decoupled(dcBody) + "sync:\n" + syncBody},
		{"segregated", segregated("")},
		// The offset is ignored under FC committees, so it may exceed the deadline.
		{"fc_committees", segregated("  fc_committees_per_subnet_per_slot: 4\n" +
			"  fc_attestation_offset_ms: 9000\n")},
		{"validator_distribution_tiered_defaults", tiered},
		{"pq", pq("  merge_fan_in: 8\n")},
		{"pq_legacy", pqLegacy(config.PQMergeProofAggregators, "")},
		{"pq_proposer", pqProposer("  inclusion_delay_slots: 3\n")},
		// The attestation block always exists: V and the deadlines are its defaults.
		{"data_columns_without_attestation_block",
			"topology:\n  num_nodes: 20\n  super_node_fraction: 0.5\n" +
				"data_columns:\n  num_columns: 32\n"},
		{"sync_without_attestation_block", "topology:\n  num_nodes: 16\nsync:\n" + syncBody},
		// 7 of 8 supernodes: F = 4.
		{"decoupled_without_attestation_block",
			"topology:\n  num_nodes: 8\n  super_node_fraction: 0.75\n" + cols8 +
				"decoupled_consensus:\n  ac_vote_size: 8\n  fs_subnets: 2\n"},
		{"only_attestations_without_aggregators",
			"attestation:\n  aggregate_due_ms: 0\nonly: [attestations]\n"},
		{"assumed_participation_one", "assumed_participation: 1\n"},
		{"transport_empty", "attestation:\n  transport: \"\"\n"},
		{"pollinate", pollinateYAML("")},
		{"pollinate_sync_off", pollinateYAML("pollinate:\n  sync_tick_ms: 0\n")},
		{"pollinate_committee_at_most_2048", "attestation:\n  validators: 2048\n" +
			"  committee_size: 2048\n  transport: pollinate\n"},
		{"gossipsub_committee_above_2048",
			"attestation:\n  validators: 4096\n  committee_size: 2049\n"},
		{"woof", pq("  aggregate_transport: woof\n")},
		{"woof_legacy", pqLegacy("proof_aggregators", "  aggregate_transport: woof\n")},
		{"woof_push_off", pq("  aggregate_transport: woof\n") + "woof:\n  push_peers: 0\n"},
	}
	for _, f := range onlyForms {
		tests = append(tests,
			struct{ name, yaml string }{"only_legacy_" + f.name, legacyOnly + f.yaml},
			struct{ name, yaml string }{"only_decoupled_" + f.name, segregated("") + f.yaml},
			struct{ name, yaml string }{"only_pq_" + f.name, pq("") + f.yaml})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := Validate(parse(t, tt.yaml)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDisabledSkipsValidation(t *testing.T) {
	tests := []struct{ name, yaml string }{
		{"data_columns", "topology:\n  num_nodes: 20\ndata_columns:\n  enabled: false\n"},
		{"sync", "topology:\n  num_nodes: 16\nsync:\n  enabled: false\n  size: 99\n  subnets: 2\n"},
		{"decoupled", "topology:\n  num_nodes: 16\n" +
			"decoupled_consensus:\n  enabled: false\n  fs_subnets: 99\n"},
		{"pq", "topology:\n  num_nodes: 16\npq:\n  enabled: false\n  merge_fan_in: 0\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := Validate(parse(t, tt.yaml)); err != nil {
				t.Fatal(err)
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
		{"epbs_needs_a_consensus_block_size", "epbs:\n  consensus_block_size: 0\n",
			"consensus_block_size"},
		{"data_columns_require_v_at_least_n", columnsYAML(50, 40, 0.25), ""},
		// 5 of 20 supernodes: F = round(2.5) = 2.
		{"full_custody_below_backbone_floor", columnsYAML(20, 40, 0.25), "column_backbone_floor"},
		{"sync_size_exceeds_n", syncYAML("  size: 20\n  subnets: 2\n", attestOn), ""},
		{"sync_subnets_exceed_size", syncYAML("  size: 4\n  subnets: 8\n", attestOn), ""},
		{"decoupled_requires_columns_enabled", decoupledYAML("false", "", dcBody), ""},
		{"decoupled_ac_vote_size_exceeds_v", decoupled("  ac_vote_size: 99\n  fs_subnets: 2\n"),
			""},
		{"decoupled_fs_subnets_exceeds_n", decoupled("  ac_vote_size: 8\n  fs_subnets: 99\n"),
			""},
		{"decoupled_rejects_attestation_emit", decoupledYAML("true", cols8, dcBody), ""},
		{"round_fraction_bounds_0", segregated("  round_aggregation_fraction: 0\n"), ""},
		{"round_fraction_bounds_100", segregated("  round_aggregation_fraction: 100\n"), ""},
		// Per AC slot: 67%·12 s = 8040 ms.
		{"attestation_offset_must_precede_round_deadline",
			segregated("  fc_attestation_offset_ms: 9000\n"), ""},
		{"stagger_step_must_be_positive",
			segregated("  fc_attestation_stagger: true\n  fc_attestation_stagger_step_ms: 0\n"),
			"step_ms"},
		// The tail must leave room for bucket 0 before 8040 ms.
		{"stagger_tail_must_precede_round_deadline",
			segregated("  fc_attestation_stagger: true\n  fc_attestation_stagger_tail_ms: 8040\n"),
			"tail_ms"},
		{"fc_committees_at_least_one", segregated("  fc_committees_per_subnet_per_slot: 0\n"),
			">= 1"},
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
		{"pq_requires_votes", "topology:\n  num_nodes: 16\npq:\n  enabled: true\n",
			"needs attestations or decoupled_consensus"},
		{"pq_requires_attestation_enabled",
			syncYAML(syncBody, attestOff) + "pq:\n  merge_mode: proposer\n" + withDelay(""),
			"needs attestations or decoupled_consensus"},
		{"pq_rejects_sync_aggregation",
			syncYAML(syncBody+"  target_aggregators: 2\n", attestOn) +
				"pq:\n  merge_mode: proposer\n" + withDelay(""),
			"sync.target_aggregators must be 0"},
		// aggregate_due_ms defaults to 8000.
		{"pq_legacy_merge_due_after_deadline", pqLegacy(config.PQMergeProofAggregators,
			"  merge_due_ms: 8000\n"), "aggregation deadline (8000 ms)"},
		{"pq_merge_mode_required", segregated("") + "pq:\n  enabled: true\n" + withDelay(""),
			"merge_mode"},
		{"pq_merge_mode_known", segregated("") + "pq:\n  merge_mode: builder\n" + withDelay(""),
			"merge_mode"},
		{"pq_proposer_rejects_proof_aggregators", pqProposer("  proof_aggregators: 2\n"),
			"proof_aggregators is for"},
		{"pq_proposer_rejects_merge_due", pqProposer("  merge_due_ms: 11000\n"),
			"merge_due_ms is for"},
		{"pq_proposer_inclusion_delay_positive", pqProposer("  inclusion_delay_slots: 0\n"),
			">= 1"},
		{"pq_proof_aggregators_inclusion_delay_positive", pq("  inclusion_delay_slots: 0\n"),
			"inclusion_delay_slots must be >= 1"},
		// The latest merge ends at 12000 + 16·83.125 ms, after the block of slot n + 1.
		{"pq_merge_must_precede_block", pq("  inclusion_delay_slots: 1\n"),
			"not before the block"},
		{"pq_sizes_positive", pq("  proof_size: 0\n"), "> 0"},
		{"pq_proof_aggregators_at_most_n", pq("  proof_aggregators: 17\n"), "N (16)"},
		{"pq_merge_fan_in_at_least_one", pq("  merge_fan_in: 0\n"), ">= 1"},
		// Per AC slot: 67%·12 s = 8040 ms.
		{"pq_merge_due_after_deadline", pq("  merge_due_ms: 8040\n"), "aggregation deadline"},
		{"pq_compute_non_negative", pq("  merge_ms_per_proof: -1\n"), ">= 0"},
		{"only_stage_known", legacyOnly + "only: [blocks]\n",
			`only "blocks": want attestations|aggregations`},
		{"only_stage_once", legacyOnly + "only: [aggregations, attestations, aggregations]\n",
			`only lists "aggregations" twice`},
		{"only_needs_a_vote_chain", "topology:\n  num_nodes: 16\nsync:\n" + syncBody + onlyAtt,
			"only needs attestations"},
		{"only_needs_attestation_enabled", syncYAML(syncBody, attestOff) + onlyAgg,
			"only needs attestations"},
		{"only_needs_committees", "attestation:\n  committees: 0\n" + onlyAtt, "committees > 0"},
		{"only_aggregations_needs_aggregate_due", "attestation:\n  aggregate_due_ms: 0\n" + onlyAgg,
			"aggregate_due_ms > 0"},
		{"only_both_needs_aggregate_due", "attestation:\n  aggregate_due_ms: 0\n" + onlyBoth,
			"aggregate_due_ms > 0"},
		{"only_aggregations_needs_target_aggregators",
			"attestation:\n  target_aggregators: 0\n" + onlyAgg, "target_aggregators > 0"},
		{"only_aggregations_needs_finality_aggregators",
			decoupled("  ac_vote_size: 8\n  fs_subnets: 2\n"+
				"  finality_attestation_aggregators: 0\n") + onlyAgg,
			"finality_attestation_aggregators > 0"},
		{"transport_known", "attestation:\n  transport: classic\n",
			`attestation.transport "classic": want gossipsub|pollinate`},
		{"pollinate_committee_above_2048", "attestation:\n  validators: 4096\n" +
			"  committee_size: 2049\n  transport: pollinate\n", "committee_size (2049) > 2048"},
		{"pollinate_md_tick_positive", pollinateYAML("pollinate:\n  md_tick_ms: 0\n"), "> 0"},
		{"pollinate_counts_non_negative", pollinateYAML("pollinate:\n  d_publish: -1\n"),
			">= 0"},
		{"aggregate_transport_known", pq("  aggregate_transport: pollinate\n"),
			`pq.aggregate_transport "pollinate": want gossipsub|woof`},
		{"woof_needs_pq", "pq:\n  enabled: false\n  aggregate_transport: woof\n",
			"woof needs pq"},
		{"woof_proof_at_most_1mib", pq("  aggregate_transport: woof\n  proof_size: 1048577\n"),
			"proof_size (1048577) > 1048576"},
		{"woof_announce_positive",
			pq("  aggregate_transport: woof\n") + "woof:\n  announce_interval_ms: 0\n", "> 0"},
		{"woof_counts_non_negative",
			pq("  aggregate_transport: woof\n") + "woof:\n  push_peers: -1\n", ">= 0"},
		{"assumed_participation_positive", "assumed_participation: 0\n", "(0, 1]"},
		{"assumed_participation_at_most_one", "assumed_participation: 1.5\n", "(0, 1]"},
		{"assumed_participation_checked_with_only", legacyOnly + onlyAgg +
			"assumed_participation: -0.5\n", "(0, 1]"},
		// An only config is a full scenario: the phase checks still hold.
		{"only_keeps_phase_checks", decoupledYAML("true", cols8, dcBody) + onlyAtt,
			"replaces attestations"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(parse(t, tt.yaml))
			if err == nil {
				t.Fatal("valid, want an error")
			}
			if !strings.Contains(err.Error(), tt.match) {
				t.Fatalf("error %q does not contain %q", err, tt.match)
			}
		})
	}
}

func TestAssumedParticipationNotes(t *testing.T) {
	const set = "assumed_participation: 0.5\n"
	tests := []struct {
		name, yaml string
		noted      bool
	}{
		{"no_only", legacyOnly + set, true},
		{"attestations", legacyOnly + onlyAtt + set, true},
		{"both", legacyOnly + onlyBoth + set, true},
		{"aggregations", legacyOnly + onlyAgg + set, false},
		{"decoupled_aggregations", segregated("") + onlyAgg + set, false},
		{"default", legacyOnly + onlyAtt, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := parse(t, tt.yaml)
			if err := Validate(c); err != nil {
				t.Fatal(err)
			}
			if got := hasNote(c, "assumed_participation"); got != tt.noted {
				t.Fatalf("noted %v, want %v: %q", got, tt.noted, Notes(c))
			}
		})
	}
}

func TestPollinateNotes(t *testing.T) {
	const set = "pollinate:\n  d_publish: 4\n"
	for name, tt := range map[string]struct {
		yaml  string
		noted bool
	}{
		"gossipsub": {set, true},
		"pollinate": {pollinateYAML(set), false},
		"default":   {"num_slots: 3\n", false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := hasNote(parse(t, tt.yaml), "pollinate ignored"); got != tt.noted {
				t.Fatalf("noted %v, want %v", got, tt.noted)
			}
		})
	}
}

func TestWoofNotes(t *testing.T) {
	const set = "woof:\n  push_peers: 4\n"
	for name, tt := range map[string]struct {
		yaml  string
		noted bool
	}{
		"gossipsub": {pq("") + set, true},
		"woof":      {pq("  aggregate_transport: woof\n") + set, false},
		"default":   {"num_slots: 3\n", false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := hasNote(parse(t, tt.yaml), "woof ignored"); got != tt.noted {
				t.Fatalf("noted %v, want %v", got, tt.noted)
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
		{"fc_committees", segregated("  fc_committees_per_subnet_per_slot: 4\n"), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := parse(t, tt.yaml)
			if err := Validate(c); err != nil {
				t.Fatal(err)
			}
			if got := fcAttestationStaggerBuckets(c); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestAggregationDueMs(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want int
	}{
		{"legacy", pqLegacy(config.PQMergeProofAggregators, ""), 8000},
		{"decoupled", segregated(""), 8040},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := aggregationDueMs(parse(t, tt.yaml)); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestPlacementSupers(t *testing.T) {
	c := config.Default()
	c.Topology = config.Topology{NumNodes: 3, Placement: []config.NodePlacement{
		{Country: "ireland", Supernode: true}, {Country: "japan"},
		{Country: "ireland", Supernode: true}}}
	if got := supernodes(&c); !slices.Equal(got, []int{0, 2}) {
		t.Fatalf("placement supers = %v, want [0 2]", got)
	}
	c.Topology = config.Topology{NumNodes: 20, SuperNodeFraction: 0.5, Seed: 7}
	if got, want := supernodes(&c), topology.SupernodeIDs(20, 0.5,
		newRand(7, keySupernodes)); !slices.Equal(got, want) {
		t.Fatalf("drawn supers = %v, want %v", got, want)
	}
	if got := supernodes(parse(t, columnsYAML(20, 40, 0))); len(got) != 0 {
		t.Fatalf("supers = %v without a fraction or a placement, want none", got)
	}
}
