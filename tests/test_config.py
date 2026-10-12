"""TDD for the slimmed block-dissemination config."""

import pytest

from simctl import config


def test_load_minimal(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(
        "topology:\n"
        "  num_nodes: 12\n"
        "  degree: 4\n"
        "num_slots: 3\n"
        "block_size: 65536\n"
    )
    cfg = config.load_config(p)
    assert cfg.topology.num_nodes == 12
    assert cfg.topology.degree == 4
    assert cfg.num_slots == 3
    assert cfg.block_size == 65536
    assert cfg.slot_duration_seconds == 12  # default
    assert cfg.gossipsub.d == 8  # default
    assert cfg.verify_delay_ms == 10  # default
    assert cfg.startup_seconds == 60  # default


def test_attestation_loads_aggregate_overrides(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(
        "attestation:\n"
        "  target_aggregators: 4\n"
        "  aggregate_due_ms: 9000\n"
    )
    cfg = config.load_config(p)
    assert cfg.attestation.target_aggregators == 4
    assert cfg.attestation.aggregate_due_ms == 9000


# --- yaml helpers -------------------------------------------------------------


def _columns_yaml(num_nodes, validators, super_frac, body="  num_columns: 32\n"):
    return (
        "topology:\n"
        f"  num_nodes: {num_nodes}\n"
        f"  super_node_fraction: {super_frac}\n"
        "attestation:\n"
        f"  validators: {validators}\n"
        "data_columns:\n" + body
    )


def _sync_yaml(num_nodes, validators, body="  size: 8\n  subnets: 2\n", attest="  enabled: true\n"):
    return (
        "topology:\n"
        f"  num_nodes: {num_nodes}\n"
        "attestation:\n"
        f"  validators: {validators}\n" + attest
        + "sync:\n" + body
    )


def _decoupled_yaml(num_nodes=16, validators=32, super_frac=0.5, dc_body=None,
                    attest_enabled=False, columns="  num_columns: 8\n", extra=""):
    dc = dc_body if dc_body is not None else (
        "  ac_vote_size: 8\n  ac_slots_per_finality_slot: 2\n  fs_subnets: 2\n  fs_aggregators: 2\n"
    )
    return (
        "topology:\n"
        f"  num_nodes: {num_nodes}\n"
        f"  super_node_fraction: {super_frac}\n"
        "attestation:\n"
        f"  enabled: {'true' if attest_enabled else 'false'}\n"
        f"  validators: {validators}\n"
        + ("data_columns:\n" + columns if columns else "")
        + "decoupled_consensus:\n" + dc
        + extra
    )


def _segregated_body(extra=""):
    return (
        "  ac_vote_size: 8\n  ac_slots_per_finality_slot: 2\n  fs_subnets: 2\n  fs_aggregators: 2\n"
        "  validator_segregation: true\n" + extra
    )


# --- loads tests (parsed values) ----------------------------------------------


def test_data_columns_loads(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(_columns_yaml(20, 40, 0.25))
    cfg = config.load_config(p)
    assert cfg.data_columns.num_columns == 32 and cfg.data_columns.enabled is True


def test_sync_loads(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(_sync_yaml(16, 16))
    cfg = config.load_config(p)
    assert cfg.sync.size == 8 and cfg.sync.subnets == 2 and cfg.sync.enabled is True


def test_sync_allows_attestation_disabled(tmp_path):
    # A sync run with attestations off is allowed (disseminate+measure sync, no attestations).
    p = tmp_path / "c.yaml"
    p.write_text(_sync_yaml(16, 16, attest="  enabled: false\n"))
    cfg = config.load_config(p)
    assert cfg.sync.enabled is True and cfg.attestation.enabled is False


def test_decoupled_loads(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml())
    cfg = config.load_config(p)
    assert cfg.decoupled_consensus.enabled is True
    assert cfg.decoupled_consensus.ac_vote_size == 8 and cfg.decoupled_consensus.fs_subnets == 2


def test_segregated_loads(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml(dc_body=_segregated_body()))
    cfg = config.load_config(p)
    assert cfg.decoupled_consensus.validator_segregation is True
    assert cfg.decoupled_consensus.round_aggregation_fraction == 67


def test_base_fraction_ignored_when_segregated(tmp_path):
    # finality_slot_aggregation_fraction is ignored under segregation — even a value that would
    # fail the base checks loads fine.
    p = tmp_path / "c.yaml"
    p.write_text(
        _decoupled_yaml(dc_body=_segregated_body("  finality_slot_aggregation_fraction: 0\n"))
    )
    cfg = config.load_config(p)
    assert cfg.decoupled_consensus.validator_segregation is True


@pytest.mark.parametrize("extra,want", [
    pytest.param("  round_aggregation_fraction: 75\n", 7, id="9s_due_2s_tail"),
    pytest.param("", 7, id="8040ms_due_rounds_up"),
    pytest.param("  fc_vote_stagger_step_ms: 500\n", 13, id="half_second_step"),
    # The offset is ignored under the stagger, so it may exceed the deadline.
    pytest.param("  fc_vote_offset_ms: 9000\n", 7, id="offset_ignored"),
])
def test_fc_vote_stagger_buckets(tmp_path, extra, want):
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml(dc_body=_segregated_body("  fc_vote_stagger: true\n" + extra)))
    assert config.load_config(p).fc_vote_stagger_buckets() == want


def test_fc_vote_stagger_buckets_off(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml(dc_body=_segregated_body()))
    assert config.load_config(p).fc_vote_stagger_buckets() == 0


def test_fc_committees_loads(tmp_path):
    # The offset is ignored under FC committees, so it may exceed the deadline.
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_committees_per_subnet_per_slot: 4\n  fc_vote_offset_ms: 9000\n")))
    cfg = config.load_config(p)
    assert cfg.decoupled_consensus.fc_committees_per_subnet_per_slot == 4
    assert cfg.fc_vote_stagger_buckets() == 0


def test_validator_distribution_tiered_loads_with_defaults(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(
        "topology:\n"
        "  num_nodes: 12\n"
        "  super_node_fraction: 0.5\n"
        "attestation:\n"
        "  enabled: false\n"
        "validator_distribution:\n"
        "  type: tiered\n"
    )
    cfg = config.load_config(p)
    vd = cfg.validator_distribution
    assert vd.regular.weights == [0.65, 0.25, 0.10]
    assert (vd.super.min, vd.super.max, vd.super.mean) == (1, 1000, 200.0)


def test_partial_transport_loads(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(
        "topology:\n  num_nodes: 8\n"
        "attestation:\n  validators: 16\n  transport: partial\n"
        "  partial:\n    publish_interval_ms: 50\n    signature_size: 48\n"
    )
    cfg = config.load_config(p)
    assert cfg.attestation.transport == "partial"
    assert cfg.attestation.partial.publish_interval_ms == 50
    assert cfg.attestation.partial.signature_size == 48


def test_partial_transport_with_decoupled(tmp_path):
    # Decoupled on (attestations replaced): partial governs the finality votes.
    p = tmp_path / "c.yaml"
    p.write_text(_decoupled_yaml()
                 .replace("attestation:\n", "attestation:\n  transport: partial\n"))
    cfg = config.load_config(p)
    assert cfg.attestation.transport == "partial"


# --- pure model defaults ------------------------------------------------------


@pytest.mark.parametrize("factory,want", [
    pytest.param(config.AttestationConfig,
                 {"target_aggregators": 16,  # TARGET_AGGREGATORS_PER_COMMITTEE
                  "aggregate_due_ms": 8000},  # AGGREGATE_DUE (6667 bp of a 12 s slot)
                 id="attestation_aggregate"),
    pytest.param(config.DataColumnsConfig,
                 {"enabled": True, "num_columns": 128, "blobs": 6, "custody_floor": 8,
                  "full_custody_fraction": 0.5, "column_backbone_floor": 3,
                  "per_subnet_floor": 0, "verify_service_ms": 3,
                  "verify_parallelism_super": 16, "verify_parallelism_regular": 4},
                 id="data_columns"),
    pytest.param(config.SyncConfig,
                 {"enabled": True, "size": 512, "subnets": 4, "target_aggregators": 16},
                 id="sync"),
    pytest.param(config.DecoupledConsensusConfig,
                 {"enabled": True, "ac_vote_size": 512, "ac_slots_per_finality_slot": 10,
                  "fs_subnets": 40, "fs_aggregators": 16,
                  "finality_slot_aggregation_fraction": 50, "fc_vote_offset_ms": 1000},
                 id="decoupled"),
    pytest.param(config.DecoupledConsensusConfig,
                 {"validator_segregation": False, "round_aggregation_fraction": 67},
                 id="segregation"),
    pytest.param(config.AttestationConfig,
                 {"transport": "classic", "partial": None},
                 id="partial_transport"),
    pytest.param(config.PartialConfig,
                 {"publish_interval_ms": 20,
                  "max_peers_per_attestation": 0,  # 0 ⇒ 2·D
                  "max_iwant_per_position": 10, "attestation_data_size": 128,
                  "signature_size": 96, "disable_metadata_gossip": False},
                 id="partial"),
])
def test_model_defaults(factory, want):
    m = factory()
    for field, value in want.items():
        assert getattr(m, field) == value, field


# --- enabled=False skips the phase's validation -------------------------------


@pytest.mark.parametrize("yaml_body,attr", [
    pytest.param("topology:\n  num_nodes: 20\ndata_columns:\n  enabled: false\n",
                 "data_columns", id="data_columns"),
    pytest.param("topology:\n  num_nodes: 16\nsync:\n  enabled: false\n  size: 99\n  subnets: 2\n",
                 "sync", id="sync"),
    pytest.param("topology:\n  num_nodes: 16\n"
                 "decoupled_consensus:\n  enabled: false\n  fs_subnets: 99\n",
                 "decoupled_consensus", id="decoupled"),
])
def test_disabled_skips_validation(tmp_path, yaml_body, attr):
    p = tmp_path / "c.yaml"
    p.write_text(yaml_body)
    cfg = config.load_config(p)
    assert getattr(cfg, attr).enabled is False


# --- invalid configs raise ----------------------------------------------------

_VOTE_OFFSET_BODY = (
    "  ac_vote_size: 8\n  ac_slots_per_finality_slot: 2\n  fs_subnets: 2\n  fs_aggregators: 2\n"
    "  finality_slot_aggregation_fraction: 50\n  fc_vote_offset_ms: 20000\n"  # 20s > 50%·2·12s=12s
)

_PLACEMENT = "  placement:\n  - {country: ireland, supernode: true}\n"

_RAISE_CASES = [
    pytest.param("topology:\n  num_nodes: 2\n" + _PLACEMENT, "placement has 1 nodes",
                 id="placement_length_must_match"),
    pytest.param("topology:\n  num_nodes: 1\n  super_node_fraction: 0.5\n" + _PLACEMENT,
                 "not both", id="placement_excludes_super_node_fraction"),
    pytest.param("topology:\n  num_nodes: 1\n  placement:\n  - {country: atlantis}\n",
                 "unknown countries", id="placement_country_must_be_known"),
    pytest.param("num_attestors: 8\n", None, id="unknown_key_is_rejected"),
    # no supernodes ⇒ no backbone
    pytest.param(_columns_yaml(20, 40, 0.0), None, id="data_columns_require_supernodes"),
    # V=40 < N=50
    pytest.param(_columns_yaml(50, 40, 0.25), None, id="data_columns_require_v_at_least_n"),
    pytest.param("topology:\n  num_nodes: 20\n  super_node_fraction: 0.25\n"
                 "data_columns:\n  num_columns: 32\n",
                 None, id="data_columns_require_attestation"),
    # sync reuses the attestation deadlines, so the attestation block must be present.
    pytest.param("topology:\n  num_nodes: 16\nsync:\n  size: 8\n  subnets: 2\n",
                 None, id="sync_requires_attestation"),
    pytest.param(_sync_yaml(16, 16, "  size: 20\n  subnets: 2\n"),
                 None, id="sync_size_exceeds_n_raises"),
    pytest.param(_sync_yaml(16, 16, "  size: 4\n  subnets: 8\n"),
                 None, id="sync_subnets_exceed_size_raises"),
    pytest.param(_decoupled_yaml(columns=""), None, id="decoupled_requires_columns_enabled"),
    # no attestation block at all (and no data_columns, so decoupled's own check fires)
    pytest.param("topology:\n  num_nodes: 8\n  super_node_fraction: 0.25\n"
                 "decoupled_consensus:\n  ac_vote_size: 8\n  fs_subnets: 2\n",
                 "attestation block", id="decoupled_requires_attestation_block"),
    pytest.param(_decoupled_yaml(dc_body="  ac_vote_size: 99\n  fs_subnets: 2\n"),
                 None, id="decoupled_ac_vote_size_exceeds_v_raises"),
    pytest.param(_decoupled_yaml(dc_body="  ac_vote_size: 8\n  fs_subnets: 99\n"),
                 None, id="decoupled_fs_subnets_exceeds_n_raises"),
    # decoupled replaces attestations; the old attestation emit must be off.
    pytest.param(_decoupled_yaml(attest_enabled=True),
                 None, id="decoupled_rejects_attestation_emit"),
    # decoupled and sync are mutually exclusive (both replace the finality/attestation phases).
    pytest.param(_decoupled_yaml(extra="sync:\n  size: 8\n  subnets: 2\n"),
                 None, id="decoupled_rejects_sync"),
    # fc_vote_offset_ms must be < finality_slot_aggregation_fraction% · k · slot.
    pytest.param(_decoupled_yaml(dc_body=_VOTE_OFFSET_BODY),
                 None, id="decoupled_vote_offset_must_precede_aggregation"),
    pytest.param(_decoupled_yaml(dc_body="  enabled: false\n" + _segregated_body()),
                 None, id="segregation_requires_enabled"),
    pytest.param(_decoupled_yaml(dc_body=_segregated_body("  round_aggregation_fraction: 0\n")),
                 None, id="round_fraction_bounds_0"),
    pytest.param(_decoupled_yaml(dc_body=_segregated_body("  round_aggregation_fraction: 100\n")),
                 None, id="round_fraction_bounds_100"),
    # Per-AC-slot bound: fc_vote_offset_ms < round_aggregation_fraction% · slot (67%·12s = 8040ms).
    pytest.param(_decoupled_yaml(dc_body=_segregated_body("  fc_vote_offset_ms: 9000\n")),
                 None, id="vote_offset_must_precede_round_deadline"),
    pytest.param(_decoupled_yaml(dc_body=_VOTE_OFFSET_BODY.replace("20000", "0")
                                 + "  fc_vote_stagger: true\n"),
                 "requires validator_segregation", id="stagger_requires_segregation"),
    pytest.param(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_vote_stagger: true\n  fc_vote_stagger_step_ms: 0\n")),
                 "step_ms", id="stagger_step_must_be_positive"),
    # 67%·12s = 8040ms: the tail must leave room for bucket 0.
    pytest.param(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_vote_stagger: true\n  fc_vote_stagger_tail_ms: 8040\n")),
                 "tail_ms", id="stagger_tail_must_precede_round_deadline"),
    pytest.param(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_committees_per_subnet_per_slot: 0\n")),
                 ">= 1", id="fc_committees_at_least_one"),
    pytest.param(_decoupled_yaml(dc_body=_VOTE_OFFSET_BODY.replace("20000", "0")
                                 + "  fc_committees_per_subnet_per_slot: 2\n"),
                 "needs validator_segregation", id="fc_committees_require_segregation"),
    pytest.param(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_committees_per_subnet_per_slot: 2\n  fc_vote_stagger: true\n")),
                 "excludes fc_vote_stagger", id="fc_committees_exclude_stagger"),
    # 67%·12s = 8040ms: B[1] = floor(8040/X) must be > 0.
    pytest.param(_decoupled_yaml(dc_body=_segregated_body(
        "  fc_committees_per_subnet_per_slot: 8041\n")),
                 "aggregation deadline", id="fc_committees_fit_the_deadline"),
    pytest.param("topology:\n"
                 "  num_nodes: 12\n"
                 "attestation:\n"
                 "  enabled: false\n"
                 "validator_distribution:\n"
                 "  type: tiered\n",
                 "super_node_fraction", id="validator_distribution_tiered_needs_supers"),
    pytest.param("topology:\n"
                 "  num_nodes: 12\n"
                 "attestation:\n"
                 "  enabled: false\n"
                 "validator_distribution:\n"
                 "  type: explicit\n"
                 "  counts: [1, 2, 3]\n",
                 "length num_nodes", id="validator_distribution_explicit_checks_length"),
    # The transport carries attestation-class floods: it needs attestations or decoupled on.
    pytest.param("topology:\n  num_nodes: 8\n"
                 "attestation:\n  enabled: false\n  validators: 16\n  transport: partial\n",
                 None, id="partial_transport_needs_a_phase"),
    pytest.param("topology:\n  num_nodes: 8\n"
                 "attestation:\n  validators: 16\n  transport: partial\n"
                 "  partial:\n    bogus_knob: 1\n",
                 None, id="partial_block_rejects_unknown_keys"),
]


@pytest.mark.parametrize("yaml_body,match", _RAISE_CASES)
def test_invalid_config_raises(tmp_path, yaml_body, match):
    p = tmp_path / "c.yaml"
    p.write_text(yaml_body)
    with pytest.raises(Exception, match=match):  # match=None means no filtering
        config.load_config(p)


def test_placement_sets_supers():
    tc = config.TopologyConfig(num_nodes=3, placement=[
        {"country": "ireland", "supernode": True}, {"country": "japan"},
        {"country": "ireland", "supernode": True}])
    assert tc.supers() == {0, 2}
    assert config.TopologyConfig(num_nodes=20, super_node_fraction=0.5, seed=7).supers() == \
        config.topology.supernode_ids(20, 0.5, 7)
