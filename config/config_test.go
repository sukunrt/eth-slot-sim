package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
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
	syncBody = "  size: 8\n  subnets: 2\n"
	attestOn = "  enabled: true\n"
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

func decoupled(dc string) string {
	return "topology:\n  num_nodes: 16\n  super_node_fraction: 0.5\n" +
		"attestation:\n  enabled: false\n  validators: 32\n" + cols8 + "decoupled_consensus:\n" + dc
}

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

// withDelay sets inclusion_delay_slots: 2 unless body sets it.
func withDelay(body string) string {
	if strings.Contains(body, "inclusion_delay_slots") {
		return body
	}
	return "  inclusion_delay_slots: 2\n" + body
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
			func(c *Config) any {
				s := c.Sync
				return [4]any{s.Size, s.Subnets, s.Enabled, s.TargetAggregators}
			},
			[4]any{8, 2, true, 16},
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
			func(c *Config) any { return c.DecoupledConsensus.RoundAggregationFraction },
			67,
		},
		{
			"fc_committees",
			segregated("  fc_committees_per_subnet_per_slot: 4\n" +
				"  fc_attestation_offset_ms: 9000\n"),
			func(c *Config) any {
				dc := c.DecoupledConsensus
				return [2]int{dc.FCCommitteesPerSubnetPerSlot, dc.FCAttestationOffsetMs}
			},
			[2]int{4, 9000},
		},
		{
			"validator_distribution_tiered_defaults", tiered,
			func(c *Config) any {
				vd := c.ValidatorDistribution
				return [3]any{vd.Type, vd.Regular.Weights, vd.Super}
			},
			[3]any{"tiered", []float64{0.65, 0.25, 0.10}, SuperTier{Min: 1, Max: 1000, Mean: 200}},
		},
		{
			"pq", pq("  merge_fan_in: 8\n"),
			func(c *Config) any { return [3]any{c.PQ.Enabled, c.PQ.MergeFanIn, c.PQ.SignatureSize} },
			[3]any{true, 8, 2404},
		},
		{
			"pq_legacy_zeroes_sync_aggregation", pqLegacy(PQMergeProofAggregators, ""),
			func(c *Config) any {
				return [3]any{c.PQ.Enabled, c.Attestation.Enabled, c.Sync.TargetAggregators}
			},
			[3]any{true, true, 0},
		},
		{
			"pq_keeps_set_sync_aggregation",
			syncYAML(syncBody+"  target_aggregators: 2\n", attestOn) +
				"pq:\n  merge_mode: proposer\n" + withDelay(""),
			func(c *Config) any { return c.Sync.TargetAggregators },
			2,
		},
		{
			"pq_zeroes_disabled_sync_block",
			syncYAML("  enabled: false\n", attestOn) + "pq:\n  merge_mode: proposer\n" +
				withDelay(""),
			func(c *Config) any { return [2]any{c.Sync.Enabled, c.Sync.TargetAggregators} },
			[2]any{false, 0},
		},
		{
			"pq_keeps_absent_sync", pq(""),
			func(c *Config) any { return [2]any{c.Sync.Enabled, c.Sync.TargetAggregators} },
			[2]any{false, 16},
		},
		{
			"pq_proposer", pqProposer("  inclusion_delay_slots: 3\n"),
			func(c *Config) any { return [2]any{c.PQ.MergeMode, c.PQ.InclusionDelaySlots} },
			[2]any{PQMergeProposer, 3},
		},
		{
			"no_validation",
			"topology:\n  num_nodes: 16\nsync:\n  size: 99\nlog_level: bogus\n",
			func(c *Config) any { return [3]any{c.Sync.Enabled, c.Sync.Size, c.LogLevel} },
			[3]any{true, 99, "bogus"},
		},
		{
			"only_absent", "num_slots: 3\n",
			func(c *Config) any { return [2]any{c.Only, c.AssumedParticipation} },
			[2]any{[]string(nil), 1.0},
		},
		{
			"only", "only: [attestations, aggregations]\nassumed_participation: 0.5\n",
			func(c *Config) any { return [2]any{c.Only, c.AssumedParticipation} },
			[2]any{[]string{OnlyAttestations, OnlyAggregations}, 0.5},
		},
		{
			"only_block_list", "only:\n- aggregations\n",
			func(c *Config) any { return c.Only },
			[]string{OnlyAggregations},
		},
		{
			"pollinate", "attestation:\n  transport: pollinate\n" +
				"pollinate:\n  request_timeout_ms: 2000\n  sync_tick_ms: 0\n",
			func(c *Config) any {
				p := c.Pollinate
				return [4]any{c.Attestation.Transport, p.RequestTimeoutMs, p.SyncTickMs, p.DMD}
			},
			[4]any{TransportPollinate, 2000, 0, 10},
		},
		{
			"woof", "pq:\n  aggregate_transport: woof\nwoof:\n  push_peers: 0\n",
			func(c *Config) any {
				return [3]any{c.PQ.AggregateTransport, c.Woof.PushPeers, c.Woof.AnnounceIntervalMs}
			},
			[3]any{TransportWoof, 0, 50},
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

func TestPresenceEnables(t *testing.T) {
	phases := []struct {
		key, knob string
		on        func(*Config) bool
	}{
		{"attestation", "validators: 8", func(c *Config) bool { return c.Attestation.Enabled }},
		{"data_columns", "blobs: 2", func(c *Config) bool { return c.DataColumns.Enabled }},
		{"sync", "size: 6", func(c *Config) bool { return c.Sync.Enabled }},
		{"decoupled_consensus", "fs_subnets: 2",
			func(c *Config) bool { return c.DecoupledConsensus.Enabled }},
		{"pq", "merge_fan_in: 8", func(c *Config) bool { return c.PQ.Enabled }},
	}
	forms := []struct {
		name, yaml string
		want       bool
	}{
		{"absent", "num_slots: 3\n", false},
		{"null", "KEY:\n", false},
		{"empty", "KEY: {}\n", true},
		{"knob", "KEY:\n  KNOB\n", true},
		{"enabled_false", "KEY:\n  enabled: false\n  KNOB\n", false},
		{"enabled_true", "KEY:\n  enabled: true\n", true},
	}
	for _, p := range phases {
		for _, f := range forms {
			t.Run(p.key+"/"+f.name, func(t *testing.T) {
				body := strings.NewReplacer("KEY", p.key, "KNOB", p.knob).Replace(f.yaml)
				if got := p.on(mustLoad(t, body)); got != f.want {
					t.Fatalf("enabled = %v, want %v", got, f.want)
				}
			})
		}
	}
}

func TestAbsentBlockIsDefaultsDisabled(t *testing.T) {
	a, d, s, dc, q := DefaultAttestation(), DefaultDataColumns(), DefaultSync(),
		DefaultDecoupledConsensus(), DefaultPQ()
	a.Enabled, d.Enabled, s.Enabled, dc.Enabled, q.Enabled = false, false, false, false, false
	want := []any{a, d, s, dc, q, DefaultEPBS(), DefaultValidatorDistribution(),
		DefaultPollinate(), DefaultWoof()}
	blocks := func(c *Config) []any {
		return []any{c.Attestation, c.DataColumns, c.Sync, c.DecoupledConsensus, c.PQ, c.EPBS,
			c.ValidatorDistribution, c.Pollinate, c.Woof}
	}
	for name, body := range map[string]string{
		"empty":  "",
		"absent": "num_slots: 3\n",
		"null": "attestation:\ndata_columns: null\nsync: ~\ndecoupled_consensus:\npq:\n" +
			"epbs:\nvalidator_distribution:\npollinate:\nwoof:\n",
	} {
		t.Run(name, func(t *testing.T) {
			if got := blocks(mustLoad(t, body)); !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
	t.Run("default", func(t *testing.T) {
		c := Default()
		if got := blocks(&c); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
}

func TestDefaults(t *testing.T) {
	tests := []struct {
		name      string
		got, want any
	}{
		{
			"topology", Default().Topology,
			Topology{NumNodes: 25, Degree: 8, Seed: 42, LatencyMultiple: 1.0,
				HomeUploadMbps: 25, HomeDownloadMbps: 50, SuperUploadMbps: 1024,
				SuperDownloadMbps: 1024},
		},
		{
			// TARGET_AGGREGATORS_PER_COMMITTEE; AGGREGATE_DUE is 6667 bp of a 12 s slot.
			"attestation", DefaultAttestation(),
			Attestation{
				Enabled: true, Validators: 64, Committees: 1, CommitteeSize: 8, SubnetCount: 64,
				SubnetsPerNode: 2, SubscribeFloor: 10, AttestationDueMs: 4000, VerifyDelayMs: 10,
				PerItemMs: 0.01, BatchWindowMs: 10, BatchMaxItems: 300, TargetAggregators: 16,
				AggregateDueMs: 8000, Transport: TransportGossipsub,
			},
		},
		{
			// pollinate.DefaultConfig
			"pollinate", DefaultPollinate(),
			Pollinate{DMD: 10, MDTickMs: 50, DSync: 1, SyncTickMs: 500, RequestTimeoutMs: 500,
				DForward: 1, DPublish: 8, BatchSize: 2},
		},
		{
			// woof.DefaultConfig
			"woof", DefaultWoof(),
			Woof{PushPeers: 2, PushPhaseMs: 250, AnnounceIntervalMs: 50, MaxRequestsPerPeer: 1,
				RequestDelayMs: 100, RequestTimeoutMs: 500, RequestTimeoutNsPerByte: 16_000,
				ServeLimit: 1, ClockDisparityMs: 500},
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
				FCAttestationOffsetMs: 1000, RoundAggregationFraction: 67,
				FCAttestationStaggerTailMs: 2000, FCAttestationStaggerStepMs: 1000,
				FCCommitteesPerSubnetPerSlot: 1},
		},
		{
			"pq", DefaultPQ(),
			PQ{Enabled: true, SignatureSize: 2404, ProofSize: 300_000, ProofAggregators: 4,
				MergeFanIn: 16, MergeDueMs: 12000, ProveMsPerSignature: 0.8,
				MergeMsPerProof: 83.125, XMSSVerifyMs: 0.01, AggregateVerifyMs: 6,
				MergedVerifyMs: 9, SupersetAggregates: true,
				AggregateTransport: TransportGossipsub},
		},
		{"only", Default().Only, []string(nil)},
		{"assumed_participation", Default().AssumedParticipation, 1.0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !reflect.DeepEqual(tt.got, tt.want) {
				t.Fatalf("got %+v, want %+v", tt.got, tt.want)
			}
		})
	}
}

func TestUnknownKeyIsRejected(t *testing.T) {
	tests := []struct{ name, yaml string }{
		{"top_level", "num_attestors: 8\n"},
		{"validator_segregation_is_gone", segregated("  validator_segregation: true\n")},
		{"finality_slot_aggregation_fraction_is_gone",
			segregated("  finality_slot_aggregation_fraction: 50\n")},
		{"in_pollinate", "pollinate:\n  d_announce: 4\n"},
		{"in_default_block", "epbs:\n  ptc: 4\n"},
		{"near_only", "only: [attestations]\nonly_stages: [aggregations]\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.yaml)
			if err == nil || !strings.Contains(err.Error(), "unknown field") {
				t.Fatalf("error %v, want an unknown field", err)
			}
		})
	}
}

func TestOnlyIsAList(t *testing.T) {
	if _, err := load(t, "only: attestations\n"); err == nil {
		t.Fatal("only as a scalar decoded, want an error")
	}
}

func TestIsSet(t *testing.T) {
	c := mustLoad(t, "pq:\n  merge_due_ms: 9000\nsync:\n  size: 4\n")
	for key, want := range map[string]bool{
		"pq": true, "pq.merge_due_ms": true, "pq.merge_fan_in": false, "sync.size": true,
		"sync.target_aggregators": false, "attestation": false,
	} {
		if got := c.IsSet(key); got != want {
			t.Errorf("IsSet(%q) = %v, want %v", key, got, want)
		}
	}
	if d := Default(); d.IsSet("pq") {
		t.Error("Default().IsSet(\"pq\") = true, want false")
	}
}

func TestYAMLRoundTrip(t *testing.T) {
	inGo := Default()
	inGo.Sync = DefaultSync()
	inGo.Topology.Placement = []NodePlacement{{Country: "ireland", Supernode: true}}
	configs := map[string]*Config{
		"default": func() *Config { c := Default(); return &c }(),
		"in_go":   &inGo,
		"columns": mustLoad(t, columnsYAML(20, 40, 0.25)),
		"pq":      mustLoad(t, pq("  merge_fan_in: 8\n")),
		"pq_sync": mustLoad(t, pqLegacy(PQMergeProofAggregators, "")),
		"explicit": mustLoad(t, "topology:\n  num_nodes: 1\n"+placement+
			"validator_distribution:\n  type: explicit\n  counts: [3]\n"),
		"only": mustLoad(t, "only: [aggregations, attestations]\n"+
			"assumed_participation: 0.5\n"),
		"only_empty": mustLoad(t, "only: []\n"),
		"pollinate": mustLoad(t, "attestation:\n  transport: pollinate\n"+
			"pollinate:\n  d_publish: 4\n  sync_tick_ms: 0\n"),
	}
	for name, c := range configs {
		t.Run(name, func(t *testing.T) {
			out, err := c.YAML()
			if err != nil {
				t.Fatal(err)
			}
			got, err := Parse(out)
			if err != nil {
				t.Fatal(err)
			}
			want := *c
			got.set, want.set = nil, nil
			if !reflect.DeepEqual(*got, want) {
				t.Fatalf("round trip:\n got %+v\nwant %+v\nyaml:\n%s", *got, want, out)
			}
		})
	}
}

func TestYAMLWritesAbsentOnlyAsNull(t *testing.T) {
	c := Default()
	out, err := c.YAML()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "\nonly: null\n") {
		t.Fatalf("yaml lacks only: null:\n%s", out)
	}
}
