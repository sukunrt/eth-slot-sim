package schedule

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/topology"
)

// runFixtureYAML is the config behind testdata/run_schedule.json: every optional block on and
// every knob off its default, so a dropped field or a missed seconds→ms conversion shows up as
// a wrong value.
const runFixtureYAML = `
topology:
  num_nodes: 12
  degree: 5
  seed: 3
  super_node_fraction: 0.5
  latency_multiple: 2.0
  min_node_to_node_latency_ms: 1
gossipsub: {d: 7, d_low: 5, d_high: 11}
attestation:
  enabled: false
  validators: 24
  committees: 1
  committee_size: 2
  subscribe_floor: 2
  attestation_due_ms: 3500
  aggregate_due_ms: 7500
  prep_ms: 25
  verify_delay_ms: 11
  per_item_ms: 0.02
  batch_window_ms: 9
  batch_max_items: 250
  transport: pollinate
pollinate:
  d_md: 9
  md_tick_ms: 40
  d_sync: 2
  sync_tick_ms: 400
  request_timeout_ms: 250
  d_forward: 2
  d_publish: 7
  batch_size: 12
woof:
  push_peers: 3
  push_phase_ms: 200
  announce_interval_ms: 40
  max_requests_per_peer: 2
  request_delay_ms: 90
  request_timeout_ms: 400
  request_timeout_ns_per_byte: 12000
  serve_limit: 2
  clock_disparity_ms: 400
data_columns:
  num_columns: 4
  blobs: 7
  custody_floor: 2
  full_custody_fraction: 0.5
  column_backbone_floor: 3
  verify_service_ms: 5
  verify_parallelism_super: 12
  verify_parallelism_regular: 3
sync:
  size: 6
  subnets: 2
decoupled_consensus:
  ac_vote_size: 6
  ac_slots_per_finality_slot: 2
  fs_subnets: 3
  finality_attestation_aggregators: 2
  fc_attestation_offset_ms: 1500
  round_aggregation_fraction: 70
  fc_attestation_stagger: true
  fc_attestation_stagger_tail_ms: 1500
  fc_attestation_stagger_step_ms: 500
epbs:
  consensus_block_size: 3072
  payload_offset_ms: 400
  payload_jitter_ms: 600
  ptc_size: 5
  ptc_due_ms: 8500
pq:
  merge_mode: proof_aggregators
  inclusion_delay_slots: 2
  signature_size: 2000
  proof_size: 250000
  proof_aggregators: 3
  merge_fan_in: 8
  merge_due_ms: 9500
  prove_ms_per_signature: 0.7
  merge_ms_per_proof: 80
  xmss_verify_ms: 0.02
  aggregate_verify_ms: 5
  merged_verify_ms: 8
  aggregate_transport: woof
num_slots: 4
slot_duration_seconds: 10
block_size: 65536
verify_delay_ms: 12
offset_ms: 100
jitter_ms: 1500
startup_seconds: 45
dial_stagger_seconds: 2
mesh_join_stagger_seconds: 20
drain_seconds: 25
seed: 5
gossipsub_bandwidth_log: true
`

const attestYAML = "topology:\n  num_nodes: 3\n  degree: 2\n" +
	"attestation:\n  validators: 24\n  committees: 1\n  committee_size: 2\n  subscribe_floor: 2\n"

// V >= N, supernodes for the column backbone, attestation off but set for V and the AC
// deadline.
const dcYAML = "topology:\n  num_nodes: 16\n  degree: 6\n  super_node_fraction: 0.5\n" +
	"attestation:\n  enabled: false\n  validators: 32\n" +
	"data_columns:\n  num_columns: 8\n" +
	"decoupled_consensus:\n  ac_vote_size: 8\n  ac_slots_per_finality_slot: 2\n" +
	"  fs_subnets: 2\n  finality_attestation_aggregators: 2\n"

const staggeredYAML = dcYAML +
	"  round_aggregation_fraction: 75\n  fc_attestation_stagger: true\n"

func build(t *testing.T, c *config.Config) (*Assignment, *topology.Topology) {
	t.Helper()
	a, topo, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	return a, topo
}

func jsonOf(t *testing.T, v any) any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func jsonAt(v any, path ...string) any {
	for _, k := range path {
		m, _ := v.(map[string]any)
		v = m[k]
	}
	return v
}

type jsonCheck struct {
	path []string
	want any
}

func checkJSON(t *testing.T, doc any, checks []jsonCheck) {
	t.Helper()
	for _, c := range checks {
		if got, want := jsonAt(doc, c.path...), jsonOf(t, c.want); !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, want %v", strings.Join(c.path, "."), got, want)
		}
	}
}

func hasNote(c *config.Config, sub string) bool {
	return slices.ContainsFunc(Notes(c), func(n string) bool { return strings.Contains(n, sub) })
}

func TestRunSectionIsConfig(t *testing.T) {
	c := parse(t, runFixtureYAML)
	a, _ := build(t, c)
	if got, want := jsonAt(jsonOf(t, a), "run"), jsonOf(t, c); !reflect.DeepEqual(got, want) {
		t.Fatalf("run = %v\nwant %v", got, want)
	}
}

// Without an attestation block there is still a draw: every slot has a proposer (slot % N
// without supernodes), and run writes every key, the inert ones explicit.
func TestDocWithoutAttestationBlock(t *testing.T) {
	c := config.Default()
	c.Topology.NumNodes, c.Topology.Degree, c.NumSlots = 3, 2, 2
	a, topo := build(t, &c)
	checkJSON(t, jsonOf(t, a), []jsonCheck{
		{[]string{"params", "n"}, 3},
		{[]string{"params", "seed"}, 1},
		{[]string{"params", "num_slots"}, 2},
		{[]string{"peers"}, topo.PeerLists()},
		{[]string{"run", "slot_duration_seconds"}, 12},
		{[]string{"run", "attestation", "enabled"}, false},
		{[]string{"run", "sync", "enabled"}, false},
		{[]string{"run", "decoupled_consensus", "enabled"}, false},
		{[]string{"run", "pq", "enabled"}, false},
		{[]string{"run", "data_columns", "verify_parallelism_regular"}, 4},
		{[]string{"run", "rpc_log_node"}, -1}, // never 0: that names node 0
		{[]string{"run", "gossipsub_bandwidth_log"}, false},
	})
	var proposers []int
	for _, s := range a.Slots {
		proposers = append(proposers, s.Proposer)
	}
	if !slices.Equal(proposers, []int{0, 1}) {
		t.Fatalf("proposers = %v, want [0 1]", proposers)
	}
}

// The nodes publish no aggregate with attestations off, so the draw must name no aggregator:
// the analysis expects one aggregate per drawn aggregator.
func TestAttestationOffDrawsNoAggregators(t *testing.T) {
	c := config.Default()
	c.Topology.NumNodes, c.NumSlots = 12, 2
	a, _ := build(t, &c)
	for _, s := range a.Slots {
		for ci, aggs := range s.Aggregators {
			if len(aggs) != 0 {
				t.Errorf("slot %d committee %d has aggregators %v", s.Slot, ci, aggs)
			}
		}
	}
}

// schedule_test.go parses testdata/run_schedule.json; regenerate it (Generate + Save of
// runFixtureYAML) if the draw changes.
func TestRunFixtureIsCurrent(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "run_schedule.json"))
	if err != nil {
		t.Fatal(err)
	}
	var want any
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	a, _ := build(t, parse(t, runFixtureYAML))
	if got := jsonOf(t, a); !reflect.DeepEqual(got, want) {
		t.Fatal("stale run fixture; regenerate it")
	}
}

func TestPlacementDrivesTopologyAndProposers(t *testing.T) {
	c := parse(t, runFixtureYAML)
	// full_custody_fraction 0.5 of 6 leaves the backbone floor of 3.
	supers := []int{0, 3, 5, 7, 8, 10}
	countries := make([]string, 12)
	placement := make([]config.NodePlacement, 12)
	for i := range countries {
		countries[i] = "ireland"
		if i%2 == 1 {
			countries[i] = "japan"
		}
		placement[i] = config.NodePlacement{Country: countries[i],
			Supernode: slices.Contains(supers, i)}
	}
	bw := c.Topology
	c.Topology = config.Topology{NumNodes: 12, Degree: 5, Seed: 3, LatencyMultiple: 1,
		HomeUploadMbps: bw.HomeUploadMbps, HomeDownloadMbps: bw.HomeDownloadMbps,
		SuperUploadMbps: bw.SuperUploadMbps, SuperDownloadMbps: bw.SuperDownloadMbps,
		Placement: placement}
	a, topo := build(t, c)
	var gotCountries []string
	var gotSupers []int
	for _, n := range topo.Nodes {
		gotCountries = append(gotCountries, n.Country)
		if n.Supernode && n.UploadMbps == bw.SuperUploadMbps {
			gotSupers = append(gotSupers, n.Num)
		}
	}
	if !slices.Equal(gotCountries, countries) {
		t.Errorf("countries = %v, want %v", gotCountries, countries)
	}
	if !slices.Equal(gotSupers, supers) {
		t.Errorf("supernode bandwidth on %v, want %v", gotSupers, supers)
	}
	for _, s := range a.Slots {
		if !slices.Contains(supers, s.Proposer) {
			t.Errorf("slot %d proposer %d is not a supernode", s.Slot, s.Proposer)
		}
	}
}

func TestDocCarriesDrawRunAndPeers(t *testing.T) {
	a, topo := build(t, parse(t, attestYAML))
	doc := jsonOf(t, a)
	checkJSON(t, doc, []jsonCheck{
		{[]string{"params", "v"}, 24},
		{[]string{"run", "attestation", "enabled"}, true},
		{[]string{"peers"}, topo.PeerLists()},
	})
	if slots, _ := jsonAt(doc, "slots").([]any); len(slots) == 0 {
		t.Error("no slots")
	}
}

func TestDrawCarriesAggregatorKnobs(t *testing.T) {
	a, _ := build(t, parse(t, attestYAML+"  target_aggregators: 4\n"))
	if a.Params.TargetAggregators != 4 {
		t.Errorf("target_aggregators = %d, want 4", a.Params.TargetAggregators)
	}
	if got := len(a.Slots[0].Aggregators); got != 1 {
		t.Errorf("slot 0 has %d aggregator sets, want 1 (one per committee)", got)
	}
}

func TestAggregateDueZeroDrawsNoAggregators(t *testing.T) {
	a, _ := build(t, parse(t, attestYAML+"  aggregate_due_ms: 0\n"))
	for _, s := range a.Slots {
		for _, aggs := range s.Aggregators {
			if len(aggs) != 0 {
				t.Fatalf("slot %d aggregators %v, want none", s.Slot, aggs)
			}
		}
	}
}

func TestDrawCarriesSyncKnobs(t *testing.T) {
	a, _ := build(t, parse(t, "topology:\n  num_nodes: 16\n  degree: 4\n"+
		"attestation:\n  validators: 16\n  committees: 1\n  committee_size: 2\n"+
		"  subscribe_floor: 2\n"+
		"sync:\n  size: 8\n  subnets: 2\n  target_aggregators: 2\n"))
	if len(a.SyncSubscribers) != 2 {
		t.Fatalf("sync subnets %d, want 2", len(a.SyncSubscribers))
	}
	members := 0
	for _, s := range a.SyncSubscribers {
		members += len(s)
	}
	if members != 8 {
		t.Errorf("sync members %d, want 8", members)
	}
	if got := len(a.Slots[0].SyncAggregators); got != 2 {
		t.Errorf("slot 0 sync aggregator sets %d, want 2", got)
	}
}

func TestRunSectionCarriesDecoupledKnobs(t *testing.T) {
	a, _ := build(t, parse(t, dcYAML))
	checkJSON(t, jsonAt(jsonOf(t, a), "run", "decoupled_consensus"), []jsonCheck{
		{[]string{"enabled"}, true},
		{[]string{"ac_slots_per_finality_slot"}, 2},
		{[]string{"fc_attestation_offset_ms"}, 1000},
		{[]string{"round_aggregation_fraction"}, 67},
	})
}

func TestDrawCarriesDecoupledKnobs(t *testing.T) {
	a, _ := build(t, parse(t, dcYAML))
	// Every node subscribes a finality subnet.
	if len(a.FinalitySubscribers) != 2 {
		t.Fatalf("finality subnets %d, want 2", len(a.FinalitySubscribers))
	}
	var nodes []int
	for _, subs := range a.FinalitySubscribers {
		nodes = append(nodes, subs...)
	}
	slices.Sort(nodes)
	if nodes = slices.Compact(nodes); len(nodes) != 16 || nodes[0] != 0 || nodes[15] != 15 {
		t.Errorf("finality subscribers cover %v, want 0..15", nodes)
	}
	sum := 0
	for _, n := range a.ValidatorsPerSubnet {
		sum += n
	}
	if sum != 32 {
		t.Errorf("validators_per_subnet sums to %d, want V = 32", sum)
	}
	s0, s1 := a.Slots[0], a.Slots[1]
	if len(s0.ACVoters) != 8 {
		t.Errorf("slot 0 AC voters %d, want 8", len(s0.ACVoters))
	}
	if len(s0.Committees) != 0 {
		t.Errorf("slot 0 committees %v, want none: decoupled replaces them", s0.Committees)
	}
	if s0.FinalityAggregators == nil || s1.FinalityAggregators == nil {
		t.Error("a slot has no finality aggregators: every slot is a round")
	}
	if len(a.FinalityRoundOf) != 32 {
		t.Errorf("finality_round_of len %d, want 32", len(a.FinalityRoundOf))
	}
	if a.ValidatorsPerRoundSubnet == nil {
		t.Error("no validators_per_round_subnet")
	}
}

func bucketSet(t *testing.T, a *Assignment) map[int]bool {
	t.Helper()
	out := map[int]bool{}
	for _, s := range a.Slots {
		if s.FinalityAttestationBuckets == nil {
			t.Fatalf("slot %d has no finality attestation buckets", s.Slot)
		}
		for _, cell := range s.FinalityAttestationBuckets {
			for _, b := range cell {
				out[b] = true
			}
		}
	}
	return out
}

func TestDrawCarriesFCAttestationBuckets(t *testing.T) {
	c := parse(t, staggeredYAML)
	a, _ := build(t, c)
	for b := range bucketSet(t, a) {
		if b < 0 || b >= 7 {
			t.Errorf("bucket %d outside [0, 7)", b)
		}
	}
	// The default offset is not a user choice.
	if hasNote(c, "ignored") {
		t.Errorf("notes %q, want none", Notes(c))
	}
}

func TestStaggerNotesExplicitOffset(t *testing.T) {
	c := parse(t, staggeredYAML+"  fc_attestation_offset_ms: 500\n")
	if !hasNote(c, "fc_attestation_offset_ms (500) ignored") {
		t.Errorf("notes %q lack the ignored offset", Notes(c))
	}
}

func TestDrawCarriesFCCommittees(t *testing.T) {
	c := parse(t, dcYAML+
		"  fc_committees_per_subnet_per_slot: 3\n  fc_attestation_offset_ms: 500\n")
	a, _ := build(t, c)
	if got := a.Params.FCCommitteesPerSubnetPerSlot; got != 3 {
		t.Errorf("fc_committees_per_subnet_per_slot = %d, want 3", got)
	}
	for _, s := range a.Slots {
		if len(s.FinalityAggregators) != 6 {
			t.Errorf("slot %d finality committees %d, want 3·2", s.Slot, len(s.FinalityAggregators))
		}
	}
	for b := range bucketSet(t, a) {
		if b < 0 || b >= 3 {
			t.Errorf("committee position %d outside [0, 3)", b)
		}
	}
	if !hasNote(c, "fc_committees_per_subnet_per_slot: fc_attestation_offset_ms (500) ignored") {
		t.Errorf("notes %q lack the ignored offset", Notes(c))
	}
}
