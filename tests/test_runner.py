"""TDD for the pure runner helpers (GML, shadow.yaml, and the schedule.json run section)."""

import json
from pathlib import Path

from simctl import config, runner, topology

# The Go contract fixture: a schedule.json build_schedule_doc actually produced, parsed by
# schedule/run_test.go. Both halves below drive it from _fixture_config.
_RUN_FIXTURE = Path(__file__).parent.parent / "schedule" / "testdata" / "run_schedule.json"


def _toy_topology() -> topology.Topology:
    nodes = [
        topology.NodeSpec(num=i, upload_bw_mbps=25, download_bw_mbps=50, country="US")
        for i in range(3)
    ]
    # triangle ring 0-1-2-0, both directions
    edges = [
        topology.Edge(0, 1, 10), topology.Edge(1, 0, 10),
        topology.Edge(1, 2, 20), topology.Edge(2, 1, 20),
        topology.Edge(2, 0, 30), topology.Edge(0, 2, 30),
    ]
    return topology.Topology(nodes=nodes, edges=edges, fanout_nodes=set())


def test_compute_peer_lists():
    peers = runner.compute_peer_lists(_toy_topology())
    assert peers[0] == [1, 2]
    assert peers[1] == [0, 2]
    assert peers[2] == [0, 1]


def test_generate_gml_has_bandwidth_and_edges():
    topo = _toy_topology()
    gml = runner.generate_gml(topo)
    assert "graph [" in gml
    assert 'host_bandwidth_up "25 Mbit"' in gml
    assert 'host_bandwidth_down "50 Mbit"' in gml
    # one self-loop per node + one edge per topology edge
    assert gml.count("edge [") == len(topo.nodes) + len(topo.edges)
    assert 'latency "10 ms"' in gml


def test_generate_shadow_yaml_structure():
    topo = _toy_topology()
    cfg = config.SimConfig(topology=config.TopologyConfig(num_nodes=3, degree=2))
    sh = runner.generate_shadow_yaml(cfg, topo, "/run/schedule.json")

    assert set(sh["hosts"]) == {"node0", "node1", "node2"}
    h0 = sh["hosts"]["node0"]
    assert h0["network_node_id"] == 0
    proc = h0["processes"][0]
    assert proc["path"] == "./slot-sim-node"
    assert proc["start_time"] == "0 sec"
    assert proc["args"] == "-node-num=0 -schedule=/run/schedule.json"

    assert sh["network"]["use_shortest_path"] is True
    assert sh["network"]["graph"]["type"] == "gml"
    assert sh["general"]["stop_time"].endswith("min")
    assert "host_option_defaults" not in sh


def test_generate_shadow_yaml_pcap():
    cfg = config.SimConfig(topology=config.TopologyConfig(num_nodes=3, degree=2), pcap=True)
    sh = runner.generate_shadow_yaml(cfg, _toy_topology(), "/run/schedule.json")
    assert sh["host_option_defaults"] == {"pcap_enabled": True, "pcap_capture_size": "96 B"}


def test_simnet_params_are_the_three_run_paths(tmp_path):
    p = runner._simnet_params(tmp_path)
    assert set(p) == {"topology", "schedule", "csv"}
    assert p["topology"] == str((tmp_path / "topology.json").resolve())
    assert p["schedule"] == str((tmp_path / "schedule.json").resolve())
    assert p["csv"] == str((tmp_path / "simnet_arrivals.csv").resolve())


def _fixture_config() -> config.SimConfig:
    """The config behind both halves of the run-section contract: every optional block on
    (sync excepted — decoupled replaces it) and every knob off its default, so a dropped
    field or a missed seconds→ms conversion shows up as a wrong value."""
    return config.SimConfig(
        topology=config.TopologyConfig(
            num_nodes=12, degree=5, seed=3, super_node_fraction=0.5,
            latency_multiple=2.0, min_node_to_node_latency_ms=1,
        ),
        gossipsub=config.GossipsubParams(D=7, Dlow=5, Dhigh=11),
        attestation=config.AttestationConfig(
            enabled=False, validators=24, committees=1, committee_size=2, subscribe_floor=2,
            attestation_due_ms=3500, aggregate_due_ms=7500, prep_ms=25,
            verify_delay_ms=11, per_item_ms=0.02, batch_window_ms=9, batch_max_items=250,
            transport="partial",
            partial=config.PartialConfig(
                publish_interval_ms=30, max_peers_per_attestation=4,
                max_iwant_per_position=7, attestation_data_size=160,
                signature_size=112, disable_metadata_gossip=True,
            ),
        ),
        data_columns=config.DataColumnsConfig(
            num_columns=4, blobs=7, custody_floor=2, full_custody_fraction=0.5,
            column_backbone_floor=3, verify_service_ms=5,
            verify_parallelism_super=12, verify_parallelism_regular=3,
        ),
        decoupled_consensus=config.DecoupledConsensusConfig(
            ac_vote_size=6, ac_slots_per_finality_slot=2, fs_subnets=3, fs_aggregators=2,
            finality_slot_aggregation_fraction=40, fc_vote_offset_ms=1500,
            validator_segregation=True, round_aggregation_fraction=70,
        ),
        epbs=config.EPBSConfig(
            consensus_block_size=3072, payload_offset_ms=400, payload_jitter_ms=600,
            ptc_size=5, ptc_due_ms=8500,
        ),
        num_slots=4, slot_duration_seconds=10, block_size=65536,
        verify_delay_ms=12, offset_ms=100, jitter_ms=1500,
        startup_seconds=45, dial_stagger_seconds=2, mesh_join_stagger_seconds=20,
        drain_seconds=25, seed=5, gossipsub_bandwidth_log=True,
    )


def test_run_section_is_total_and_scaled():
    # The whole object, verbatim: `run` is TOTAL (Go has no per-field defaults), and the
    # seconds fields are the ones a missed *1000 would silently break by 1000x.
    assert runner._run_section(_fixture_config()) == {
        "slot_ms": 10000,
        "block_size": 65536,
        "blobs": 7,
        "verify_ms": 12,
        "offset_ms": 100,
        "jitter_ms": 1500,
        "d": 7, "dlo": 5, "dhi": 11,
        "startup_ms": 45000,
        "dial_stagger_ms": 2000,
        "mesh_join_stagger_ms": 20000,
        "drain_ms": 25000,
        "rpc_log_node": -1,
        "gossipsub_bandwidth_log": True,
        "epbs": True,
        "consensus_block_size": 3072,
        "payload_offset_ms": 400,
        "payload_jitter_ms": 600,
        "ptc_due_ms": 8500,
        "attest": False,
        "att_due_ms": 3500,
        "agg_due_ms": 7500,
        "prep_ms": 25,
        "att_verify_ms": 11,
        "att_per_item_ms": 0.02,
        "att_batch_window_ms": 9,
        "att_batch_max": 250,
        "sync": False,
        "decoupled": True,
        "k": 2,
        "fc_vote_offset_ms": 1500,
        "fc_agg_fraction": 40,
        "fc_segregated": True,
        "fc_round_agg_fraction": 70,
        "col_verify_service_ms": 5,
        "col_verify_super": 12,
        "col_verify_regular": 3,
        "transport": "partial",
        "partial_publish_interval_ms": 30,
        "partial_max_peers_per_attestation": 4,
        "partial_max_iwant_per_position": 7,
        "partial_attestation_data_size": 160,
        "partial_signature_size": 112,
        "partial_disable_metadata_gossip": True,
    }


def test_run_section_phase_flags_off_by_default():
    # A plain block-only config still writes every key, with the inert ones explicit.
    r = runner._run_section(config.SimConfig())
    assert r["attest"] is False and r["sync"] is False and r["decoupled"] is False
    assert r["fc_segregated"] is False and r["transport"] == "classic"
    assert r["col_verify_regular"] == 4 and r["partial_signature_size"] == 96
    assert r["rpc_log_node"] == -1  # never 0: that names node 0
    assert r["gossipsub_bandwidth_log"] is False


def test_committed_go_run_fixture_is_current():
    # schedule/run_test.go parses this exact file; regenerate it if the merge changes.
    cfg = _fixture_config()
    assignment = runner._schedule_assignment(cfg)
    topo = runner._build_topology(cfg, assignment)
    got = runner.build_schedule_doc(cfg, assignment, topo)
    assert got == json.loads(_RUN_FIXTURE.read_text()), "stale run fixture; regenerate it"


def test_placement_drives_topology_and_proposers():
    cfg = _fixture_config()
    supers = {0, 3, 5, 7, 8, 10}  # full_custody_fraction 0.5 leaves the backbone floor of 3
    countries = ["japan" if i % 2 else "ireland" for i in range(12)]
    cfg.topology = config.TopologyConfig(num_nodes=12, degree=5, seed=3, placement=[
        config.NodePlacement(country=c, supernode=i in supers) for i, c in enumerate(countries)])
    assignment = runner._schedule_assignment(cfg)
    topo = runner._build_topology(cfg, assignment)
    assert [n.country for n in topo.nodes] == countries
    assert {n.num for n in topo.nodes if n.upload_bw_mbps == 1024} == supers
    assert {s.proposer for s in assignment.slots} <= supers


def test_build_schedule_doc_block_only():
    # No attestation block ⇒ no Python Assignment, but the FILE still exists: params.n
    # feeds the cyclic slot%N proposer, and run + peers carry the rest.
    cfg = config.SimConfig(topology=config.TopologyConfig(num_nodes=3, degree=2), num_slots=2)
    doc = runner.build_schedule_doc(cfg, None, _toy_topology())
    assert doc["params"] == {"n": 3, "seed": 1, "num_slots": 2}
    assert doc["slots"] == []
    assert doc["peers"] == [[1, 2], [0, 2], [0, 1]]
    assert doc["run"]["slot_ms"] == 12000


def test_build_schedule_doc_merges_the_assignment():
    cfg = _attest_config(validators=24, committees=1, committee_size=2, subscribe_floor=2)
    assignment = runner._schedule_assignment(cfg)
    doc = runner.build_schedule_doc(cfg, assignment, _toy_topology())
    assert doc["params"]["v"] == 24  # the draw survives the merge
    assert doc["slots"] and doc["run"]["attest"] is True
    assert doc["peers"] == [[1, 2], [0, 2], [0, 1]]


def _attest_config(**att_over) -> config.SimConfig:
    return config.SimConfig(
        topology=config.TopologyConfig(num_nodes=3, degree=2),
        attestation=config.AttestationConfig(**att_over),
    )


def test_schedule_assignment_carries_aggregator_knobs():
    cfg = _attest_config(validators=24, committees=1, committee_size=2,
                         subscribe_floor=2, target_aggregators=4)
    a = runner._schedule_assignment(cfg)
    assert a.params.target_aggregators == 4
    assert len(a.slots[0].aggregators) == cfg.attestation.committees  # one set per committee


def test_aggregate_due_zero_draws_no_aggregators():
    cfg = _attest_config(validators=24, committees=1, committee_size=2,
                         subscribe_floor=2, aggregate_due_ms=0)
    a = runner._schedule_assignment(cfg)
    assert all(not aggs for s in a.slots for aggs in s.aggregators)


def test_schedule_assignment_carries_sync_knobs():
    cfg = config.SimConfig(
        topology=config.TopologyConfig(num_nodes=16, degree=4),
        attestation=config.AttestationConfig(
            validators=16, committees=1, committee_size=2, subscribe_floor=2
        ),
        sync=config.SyncConfig(size=8, subnets=2, target_aggregators=2),
    )
    a = runner._schedule_assignment(cfg)
    assert a.sync_subscribers is not None and len(a.sync_subscribers) == 2
    assert sum(len(s) for s in a.sync_subscribers) == 8  # size member nodes
    assert a.slots[0].sync_aggregators is not None and len(a.slots[0].sync_aggregators) == 2


def _decoupled_config(**overrides):
    # A valid decoupled config: attestation off (supplies V + the AC deadline), data columns on
    # (the AC gate), supernodes for the backbone, V >= N.
    base = dict(
        topology=config.TopologyConfig(num_nodes=16, degree=6, super_node_fraction=0.5),
        attestation=config.AttestationConfig(enabled=False, validators=32),
        data_columns=config.DataColumnsConfig(num_columns=8),
        decoupled_consensus=config.DecoupledConsensusConfig(
            ac_vote_size=8, ac_slots_per_finality_slot=2, fs_subnets=2, fs_aggregators=2
        ),
    )
    base.update(overrides)
    return config.SimConfig(**base)


def test_run_section_carries_decoupled_knobs():
    r = runner._run_section(_decoupled_config())
    assert r["decoupled"] is True and r["k"] == 2
    assert r["fc_vote_offset_ms"] == 1000 and r["fc_agg_fraction"] == 50
    assert r["att_due_ms"] == 4000  # the AC-vote deadline is the attestation one, reused
    assert r["fc_segregated"] is False


def test_schedule_assignment_carries_decoupled_knobs():
    a = runner._schedule_assignment(_decoupled_config())
    # Every node subscribes finality subnets; validators_per_subnet sums to V; no committees.
    assert a.finality_subscribers is not None and len(a.finality_subscribers) == 2
    assert {node for subs in a.finality_subscribers for node in subs} == set(range(16))
    assert a.validators_per_subnet is not None and sum(a.validators_per_subnet) == 32
    assert a.slots[0].ac_voters is not None and len(a.slots[0].ac_voters) == 8
    assert a.slots[0].committees == []  # decoupled replaces committees
    assert a.slots[0].finality_aggregators is not None  # slot 0 is a finality boundary
    assert a.slots[1].finality_aggregators is None  # a non-boundary slot carries none


def _segregated_config():
    return _decoupled_config(
        decoupled_consensus=config.DecoupledConsensusConfig(
            ac_vote_size=8, ac_slots_per_finality_slot=2, fs_subnets=2, fs_aggregators=2,
            validator_segregation=True,
        ),
    )


def test_schedule_assignment_carries_segregation():
    a = runner._schedule_assignment(_segregated_config())
    assert a.finality_round_of is not None and len(a.finality_round_of) == 32
    assert a.validators_per_round_subnet is not None  # k×fs cell counts
    assert a.slots[1].finality_aggregators is not None  # every slot is a round


def test_stop_time_covers_startup_slots_drain():
    # startup 120s + 10 slots * 12s + the run's own 40s drain > the config's 1 min floor.
    cfg = config.SimConfig(num_slots=10, slot_duration_seconds=12, startup_seconds=120,
                           drain_seconds=40, stop_time_minutes=1)
    sh = runner.generate_shadow_yaml(cfg, _toy_topology(), "/run/schedule.json")
    minutes = float(sh["general"]["stop_time"].removesuffix(" min"))
    assert minutes * 60 >= 120 + 10 * 12 + 40  # startup + run + the whole drain
