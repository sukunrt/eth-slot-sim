"""Shadow + simnet run orchestration.

Generates the schedule assignment (when the config has an attestation block — present
even with enabled: false for the column/sync/decoupled phases, which build on it), the
topology and GML network, and one Shadow host per node. build_schedule_doc merges the
draw with the run section (_run_section: every scenario knob) and the peer graph into
schedule.json, written for EVERY run — so a host needs only -node-num and -schedule, the
simnet backend only three paths, and both backends read one file. Also drives the simnet
backend and the cross-backend comparison.
"""

import json
import math
import os
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from analysis import check_arrivals
from simctl import schedule
from simctl import config as config_module
from simctl.config import SimConfig
from simctl.manifest import format_dir_timestamp, random_suffix, write_json_atomic
from simctl.topology import (
    Topology,
    apply_placement,
    generate_random_topology,
    generate_ring_topology,
    generate_subnet_topology,
)


def _schedule_assignment(config: SimConfig) -> schedule.Assignment | None:
    """The schedule assignment for this run, or None if the config has no attestation block.
    Presence of the block — not attestation.enabled — is the gate: the column/sync/decoupled
    phases keep the block (enabled: false) because it supplies V and the deadline, and config
    validation enforces that. Any assignment also switches _build_topology to the
    subnet-biased graph, so every membership group it carries is wired as a connected piece.
    Block proposers are drawn from the topology's supernode set (tc.supers(), the same set
    that gets supernode bandwidth), so only supernodes propose."""
    a = config.attestation
    if a is None:
        return None
    tc = config.topology
    supers = sorted(tc.supers())
    col_kwargs: dict[str, Any] = {}
    dc = config.data_columns
    if dc is not None and dc.enabled:  # the data-columns phase adds custody to schedule.json
        col_kwargs = dict(
            num_columns=dc.num_columns,
            custody_floor=dc.custody_floor,
            full_custody_fraction=dc.full_custody_fraction,
            column_backbone_floor=dc.column_backbone_floor,
            per_subnet_floor=dc.per_subnet_floor,
        )
    sync_kwargs: dict[str, Any] = {}
    sc = config.sync
    if sc is not None and sc.enabled:  # the sync phase adds node-based membership to schedule.json
        sync_kwargs = dict(
            sync_size=sc.size,
            sync_subnets=sc.subnets,
            sync_target_aggregators=sc.target_aggregators,
        )
    dist_kwargs: dict[str, Any] = {}
    vd = config.validator_distribution
    if vd is not None and vd.type != "uniform":  # the Dist seam: V becomes Σ counts (emergent)
        if "validators" in a.model_fields_set:
            print(f"validator_distribution={vd.type}: V is emergent — attestation.validators ignored")
        dist_kwargs = dict(
            dist=vd.type,
            regular_weights=tuple(vd.regular.weights),
            super_min=vd.super.min,
            super_max=vd.super.max,
            super_mean=vd.super.mean,
            dist_seed=vd.seed,
            explicit_counts=tuple(vd.counts) if vd.counts is not None else None,
        )
    epbs_kwargs: dict[str, Any] = {}
    if config.epbs.enabled and config.epbs.ptc_size > 0:  # the PTC draw rides schedule.json
        epbs_kwargs = dict(ptc_size=config.epbs.ptc_size)
    dcc_kwargs: dict[str, Any] = {}
    dcc = config.decoupled_consensus
    if dcc is not None and dcc.enabled:  # decoupled replaces committee + sync gen with AC/FC membership
        dcc_kwargs = dict(
            decoupled=True,
            ac_vote_size=dcc.ac_vote_size,
            ac_slots_per_finality_slot=dcc.ac_slots_per_finality_slot,
            fs_subnets=dcc.fs_subnets,
            fs_aggregators=dcc.fs_aggregators,
            validator_segregation=dcc.validator_segregation,
        )
    return schedule.generate(
        schedule.Params(
            n=tc.num_nodes,
            v=a.validators,
            c=a.committees,
            sc=a.committee_size,
            subnet_count=a.subnet_count,
            subnets_per_node=a.subnets_per_node,
            subscribe_floor=a.subscribe_floor,
            target_aggregators=a.target_aggregators,
            seed=config.seed,
            num_slots=config.num_slots,
            **col_kwargs,
            **sync_kwargs,
            **epbs_kwargs,
            **dcc_kwargs,
            **dist_kwargs,
        ),
        supers=supers,
    )


def get_root() -> Path:
    """Repo root (parent of the simctl package)."""
    return Path(__file__).parent.parent.resolve()


def compute_peer_lists(topology: Topology) -> dict[int, list[int]]:
    """Per-node sorted neighbor list extracted from topology edges."""
    peers: dict[int, set[int]] = {node.num: set() for node in topology.nodes}
    for edge in topology.edges:
        peers[edge.source].add(edge.target)
        peers[edge.target].add(edge.source)
    return {num: sorted(s) for num, s in peers.items()}


def generate_gml(topology: Topology) -> str:
    """GML network graph for Shadow: per-node bandwidth, self-loops, and one
    edge per topology edge with its latency. latency_multiple is already baked into
    topology.json (topology._latency), so both backends see the same numbers."""
    lines = ["graph [", "  directed 0"]
    for node in topology.nodes:
        lines.extend([
            "  node [",
            f"    id {node.num}",
            f'    host_bandwidth_up "{node.upload_bw_mbps} Mbit"',
            f'    host_bandwidth_down "{node.download_bw_mbps} Mbit"',
            "  ]",
        ])
    for node in topology.nodes:
        lines.extend([
            "  edge [",
            f"    source {node.num}",
            f"    target {node.num}",
            '    latency "1 ms"',
            "    packet_loss 0.0",
            "  ]",
        ])
    for edge in topology.edges:
        lines.extend([
            "  edge [",
            f"    source {edge.source}",
            f"    target {edge.target}",
            f'    latency "{edge.latency_ms} ms"',
            "    packet_loss 0.0",
            "  ]",
        ])
    lines.append("]")
    return "\n".join(lines)


def _host_args(node_num: int, schedule_path: str) -> str:
    """Command-line args for one slot-sim-node host: its node number and the schedule.
    Every scenario knob lives in schedule.json's run section, which both backends read —
    the path is absolute because a Shadow host's cwd is its own data dir."""
    return f"-node-num={node_num} -schedule={schedule_path}"


def _stop_time_minutes(config: SimConfig) -> int:
    """Shadow stop_time in whole minutes (Shadow rejects fractional values):
    enough for startup + the run + the drain window + margin, never below the
    config's floor. The drain is the run's own, so a drain longer than a slot cannot
    make Shadow stop mid-drain."""
    needed = (config.startup_seconds + config.num_slots * config.slot_duration_seconds
              + config.drain_seconds + 30)
    return max(math.ceil(config.stop_time_minutes), math.ceil(needed / 60))


def generate_shadow_yaml(
    config: SimConfig,
    topology: Topology,
    schedule_path: str,
    binary_path: str = "./slot-sim-node",
) -> dict[str, Any]:
    """Shadow configuration: one host per node, plus the GML network. schedule_path is
    always set — every run writes a schedule.json, and it carries the whole scenario."""
    gml = generate_gml(topology)
    hosts: dict[str, Any] = {}
    for node in topology.nodes:
        hosts[f"node{node.num}"] = {
            "network_node_id": node.num,
            "processes": [{
                "path": binary_path,
                "args": _host_args(node.num, schedule_path),
                "start_time": "0 sec",
            }],
        }
    doc: dict[str, Any] = {
        "general": {
            "stop_time": f"{_stop_time_minutes(config)} min",
            "log_level": config.log_level,
            "progress": True,
            "heartbeat_interval": "10s",
        },
        "network": {
            "graph": {"type": "gml", "inline": gml},
            "use_shortest_path": True,
        },
        "hosts": hosts,
    }
    if config.pcap:  # <interface>.pcap per host; a record keeps the full packet length
        doc["host_option_defaults"] = {"pcap_enabled": True, "pcap_capture_size": "96 B"}
    return doc


def write_shadow_config(config_dict: dict[str, Any], path: Path) -> None:
    with open(path, "w") as f:
        yaml.dump(config_dict, f, default_flow_style=False, sort_keys=False)


def build_node(output_path: Path) -> None:
    """Build the slot-sim-node Go binary (one Shadow host) to output_path."""
    _go_build("./cmd/slot-sim-node", output_path)


def _go_build(pkg: str, output_path: Path) -> None:
    subprocess.run(
        ["go", "build", "-buildvcs=false", "-o", str(output_path.resolve()), pkg],
        check=True,
        cwd=get_root(),
    )


def _run_section(config: SimConfig) -> dict[str, Any]:
    """The `run` section of schedule.json: every scenario knob both backends need, as one
    TOTAL object — every key on every run, with an explicit value for the inert ones. Go's
    schedule.Run has no per-field defaults, so an omitted key would unmarshal to a zero that
    is a WRONG value (col_verify_regular 0, partial_signature_size 0), not a default.
    Durations are milliseconds; the SimConfig's seconds fields are multiplied here."""
    a = config.attestation or config_module.AttestationConfig()
    dc = config.data_columns or config_module.DataColumnsConfig()
    sc = config.sync
    dcc = config.decoupled_consensus
    dcc_on = dcc is not None and dcc.enabled
    dcc = dcc or config_module.DecoupledConsensusConfig()
    e = config.epbs
    pp = a.partial or config_module.PartialConfig()
    return {
        "slot_ms": config.slot_duration_seconds * 1000,
        "block_size": config.block_size,
        "blobs": dc.blobs,  # 0: no columns are published or custodied
        "verify_ms": config.verify_delay_ms,
        "offset_ms": config.offset_ms,
        "jitter_ms": config.jitter_ms,
        "d": config.gossipsub.D,
        "dlo": config.gossipsub.Dlow,
        "dhi": config.gossipsub.Dhigh,
        "startup_ms": config.startup_seconds * 1000,
        "dial_stagger_ms": config.dial_stagger_seconds * 1000,
        "mesh_join_stagger_ms": config.mesh_join_stagger_seconds * 1000,
        "drain_ms": config.drain_seconds * 1000,
        "rpc_log_node": config.rpc_log_node,  # -1 = off; 0 would name node 0
        "gossipsub_bandwidth_log": config.gossipsub_bandwidth_log,
        "epbs": e.enabled,
        "consensus_block_size": e.consensus_block_size,
        "payload_offset_ms": e.payload_offset_ms,
        "payload_jitter_ms": e.payload_jitter_ms,
        "ptc_due_ms": e.ptc_due_ms,  # who votes rides schedule.json's ptc_voters
        # attest is the emit gate; the deadlines are read by the sync and decoupled phases
        # too (the AC vote reuses att_due_ms), so they ride every run.
        "attest": config.attestation is not None and a.enabled,
        "att_due_ms": a.attestation_due_ms,
        "agg_due_ms": a.aggregate_due_ms,
        "prep_ms": a.prep_ms,
        "att_verify_ms": a.verify_delay_ms,
        "att_per_item_ms": a.per_item_ms,
        "att_batch_window_ms": a.batch_window_ms,
        "att_batch_max": a.batch_max_items,
        "sync": sc is not None and sc.enabled,
        "decoupled": dcc_on,
        "k": dcc.ac_slots_per_finality_slot,
        "fc_vote_offset_ms": dcc.fc_vote_offset_ms,
        "fc_agg_fraction": dcc.finality_slot_aggregation_fraction,
        "fc_segregated": dcc_on and dcc.validator_segregation,
        "fc_round_agg_fraction": dcc.round_aggregation_fraction,
        # Custody membership lives in schedule.json; these only size the per-node verifier.
        "col_verify_service_ms": dc.verify_service_ms,
        "col_verify_super": dc.verify_parallelism_super,
        "col_verify_regular": dc.verify_parallelism_regular,
        "transport": a.transport,
        "partial_publish_interval_ms": pp.publish_interval_ms,
        "partial_max_peers_per_attestation": pp.max_peers_per_attestation,
        "partial_max_iwant_per_position": pp.max_iwant_per_position,
        "partial_attestation_data_size": pp.attestation_data_size,
        "partial_signature_size": pp.signature_size,
        "partial_disable_metadata_gossip": pp.disable_metadata_gossip,
    }


def build_schedule_doc(
    config: SimConfig, assignment: schedule.Assignment | None, topology: Topology
) -> dict[str, Any]:
    """The whole schedule.json: the draw (or, block-only, the minimal params both backends
    still need) plus the run section and the peer graph. Written for EVERY run — it is the
    one file the two backends read, so there is nothing left for flags to disagree about."""
    if assignment is not None:
        doc = assignment.to_dict()
    else:
        # No V/C/s_c to draw with, but params.n still feeds the cyclic slot%N proposer.
        doc = {
            "params": {
                "n": len(topology.nodes),
                "seed": config.seed,
                "num_slots": config.num_slots,
            },
            "slots": [],
        }
    peer_lists = compute_peer_lists(topology)
    doc["run"] = _run_section(config)
    doc["peers"] = [peer_lists.get(node.num, []) for node in topology.nodes]
    return doc


def _simnet_params(run_dir: Path) -> dict[str, Any]:
    """Inputs for the simnet (synctest) backend: three per-run paths and nothing else —
    the scenario itself is schedule.json's run section, which both backends read. The
    harness picks this up as JSON via SIMRUN_PARAMS."""
    return {
        "topology": str((run_dir / "topology.json").resolve()),
        "schedule": str((run_dir / "schedule.json").resolve()),
        "csv": str((run_dir / "simnet_arrivals.csv").resolve()),
    }


def _build_topology(config: SimConfig, assignment: schedule.Assignment | None) -> Topology:
    topo = _generate_topology(config, assignment)
    tc = config.topology
    if tc.placement is None:
        return topo
    return apply_placement(topo, [(p.country, p.supernode) for p in tc.placement],
                           tc.min_node_to_node_latency_ms, tc.latency_multiple)


def _generate_topology(config: SimConfig, assignment: schedule.Assignment | None) -> Topology:
    tc = config.topology
    if assignment is not None:
        # Any scheduled run (attestation / columns / sync / decoupled): one discv5-biased
        # graph at target degree K (= tc.degree) where every membership group the schedule
        # carries — attestation subnets, column custodiers, sync subnets, finality subnets —
        # is a connected piece, so each topic floods within its group and the block topic
        # rides the same peers. tc.type only applies to block-only runs (no schedule).
        return generate_subnet_topology(
            num_nodes=tc.num_nodes,
            k=tc.degree,
            seed=tc.seed,
            assignment=assignment,
            super_node_fraction=tc.super_node_fraction,
            min_latency_ms=tc.min_node_to_node_latency_ms,
            latency_multiple=tc.latency_multiple,
        )
    if tc.type == "random":
        return generate_random_topology(
            num_nodes=tc.num_nodes,
            degree=tc.degree,
            seed=tc.seed,
            super_node_fraction=tc.super_node_fraction,
            min_latency_ms=tc.min_node_to_node_latency_ms,
            latency_multiple=tc.latency_multiple,
        )
    return generate_ring_topology(
        num_nodes=tc.num_nodes,
        seed=tc.seed,
        super_node_fraction=tc.super_node_fraction,
        min_latency_ms=tc.min_node_to_node_latency_ms,
        latency_multiple=tc.latency_multiple,
    )


def _create_run_dir(output_dir: Path, config: SimConfig) -> Path:
    for _ in range(20):
        name = (
            f"run-{format_dir_timestamp(datetime.now())}-{random_suffix()}"
            f"-n{config.topology.num_nodes}-D{config.gossipsub.D}"
        )
        candidate = output_dir / name
        try:
            candidate.mkdir(parents=True, exist_ok=False)
            return candidate
        except FileExistsError:
            continue
    raise RuntimeError("could not create a unique run directory after 20 attempts")


def prepare_run_dir(config: SimConfig, output_dir: Path) -> Path:
    """Create a unique run dir and write topology.json, schedule.json, config.yaml, and
    shadow.yaml — everything except the Go binary and the shadow run itself. Shared by
    run_simulation and --dry-run."""
    assignment = _schedule_assignment(config)
    topology = _build_topology(config, assignment)
    doc = build_schedule_doc(config, assignment, topology)

    run_dir = _create_run_dir(output_dir, config)
    topology.save(run_dir / "topology.json")
    schedule_path = str((run_dir / "schedule.json").resolve())
    write_json_atomic(run_dir / "schedule.json", doc)
    with open(run_dir / "config.yaml", "w") as f:
        yaml.dump(config.model_dump(), f, default_flow_style=False, sort_keys=False)
    write_shadow_config(
        generate_shadow_yaml(config, topology, schedule_path), run_dir / "shadow.yaml"
    )
    return run_dir


def _run_shadow(run_dir: Path) -> subprocess.CompletedProcess:
    """Build the node binary into run_dir and run shadow there, logging to
    shadow.log. Assumes shadow.yaml + topology.json already exist in run_dir."""
    build_node(run_dir / "slot-sim-node")
    with open(run_dir / "shadow.log", "w") as log_file:
        return subprocess.run(["shadow", "shadow.yaml"], cwd=run_dir, stdout=log_file, stderr=log_file)


def run_simulation(config: SimConfig, output_dir: Path) -> tuple[Path, subprocess.CompletedProcess]:
    """Build, configure, and run one block-dissemination Shadow simulation.

    Returns (run_dir, completed_process).
    """
    run_dir = prepare_run_dir(config, output_dir)
    result = _run_shadow(run_dir)
    print(f"Shadow completed. Results in: {run_dir}")
    print(f"Exit code: {result.returncode}")
    if result.returncode == 0:
        _convert_to_parquet(run_dir)
    return run_dir, result


def _convert_to_parquet(run_dir: Path) -> None:
    """Convert the run's slog output to parquet event tables (analysis/to_parquet.py) so
    analysis never re-parses the raw JSON — and so the remote flow can tar the small
    parquet view separately. Additive only (raw logs untouched); a conversion failure
    must never taint the run, so it only warns."""
    try:
        from analysis import to_parquet

        out = to_parquet.convert(run_dir)
        print(f"Parquet event tables in: {out}")
    except Exception as e:  # noqa: BLE001 — the raw logs remain the source of truth
        print(f"WARNING: parquet conversion failed ({e}); analyze from the raw logs")


def run_simnet(run_dir: Path) -> Path:
    """Run the in-process simnet backend on run_dir's topology.json + schedule.json under
    synctest — the only clock under which simnet's timing is meaningful (a plain binary on
    the OS clock measures scheduler latency, not the network) — logging to simnet.log. It
    reads the same schedule.json the Shadow hosts do, so the two runs share one scenario.
    synctest runs only under `go test`, so the backend is the TestRun harness driven via
    -tags simnetrun and a SIMRUN_PARAMS JSON. Returns the arrival CSV path."""
    params = _simnet_params(run_dir)
    csv_path = Path(params["csv"])
    params_path = run_dir / "simnet_params.json"
    write_json_atomic(params_path, params)

    env = {**os.environ, "SIMRUN_PARAMS": str(params_path.resolve())}
    cmd = ["go", "test", "-tags", "simnetrun", "-run", "TestRun",
           "-count=1", "-timeout", "600s", "./simnetrun"]
    with open(run_dir / "simnet.log", "w") as log_file:
        subprocess.run(cmd, cwd=get_root(), env=env, stdout=log_file, stderr=log_file, check=True)
    return csv_path


def run_comparison(config: SimConfig, output_dir: Path) -> dict[str, Any]:
    """Run one topology on both backends and return (and save) their arrival CDFs.

    A single run dir is generated; its topology.json is consumed by both Shadow
    and simnet, so the only difference between the two runs is the network
    backend and the CDFs compare like for like. Writes compare.json."""
    run_dir = prepare_run_dir(config, output_dir)

    shadow_proc = _run_shadow(run_dir)
    if shadow_proc.returncode != 0:
        raise RuntimeError(f"shadow failed (exit {shadow_proc.returncode}); see {run_dir}/shadow.log")
    pubs, arrs, node_nums = check_arrivals.load_run(run_dir)
    shadow_res = check_arrivals.analyze(pubs, arrs, node_nums)

    csv_path = run_simnet(run_dir)
    simnet_delays = check_arrivals.delays_from_csv(csv_path)

    comparison: dict[str, Any] = {
        "run_dir": str(run_dir),
        "expected_arrivals": shadow_res.expected,
        "shadow": {
            "arrivals": shadow_res.arrivals,
            "missing": len(shadow_res.missing),
            "duplicates": len(shadow_res.duplicates),
            "cdf_ms": check_arrivals.cdf(shadow_res.delays_ms),
        },
        "simnet": {
            "arrivals": len(simnet_delays),
            "cdf_ms": check_arrivals.cdf(simnet_delays),
        },
    }

    # ePBS: both halves are block-shaped, so the block analyzer covers them per kind (the
    # legacy blocks section above is all-zero when epbs is on).
    if config.epbs.enabled:
        for name, kind in (
            ("consensus_blocks", check_arrivals.CONSENSUS_BLOCK_KIND),
            ("execution_payloads", check_arrivals.EXECUTION_PAYLOAD_KIND),
        ):
            sres = check_arrivals.analyze(pubs, arrs, node_nums, kind=kind)
            sim_delays = check_arrivals.delays_from_csv(csv_path, kind=kind)
            comparison[name] = {
                "expected_arrivals": sres.expected,
                "shadow": {
                    "arrivals": sres.arrivals,
                    "missing": len(sres.missing),
                    "duplicates": len(sres.duplicates),
                    "cdf_ms": check_arrivals.cdf(sres.delays_ms),
                },
                "simnet": {
                    "arrivals": len(sim_delays),
                    "cdf_ms": check_arrivals.cdf(sim_delays),
                },
            }

    # Attestation phase: report both backends' coverage/no-leak + CDF. The simnet check
    # against schedule.json is the only automated coverage test of the real topology.json
    # graph (the Go suites only exercise the in-process discv5Graph). Skipped when
    # attestations are disabled — schedule.json still exists (for the proposer schedule),
    # but no attestation traffic was emitted, so coverage would be a spurious all-missing.
    attest_on = config.attestation is not None and config.attestation.enabled
    subscribers = check_arrivals.load_committee(run_dir) if attest_on else None
    if subscribers is not None:
        schedule_data = json.loads((run_dir / "schedule.json").read_text())
        shadow_att = check_arrivals.analyze_attestations(pubs, arrs, subscribers)
        simnet_att = check_arrivals.analyze_attestations_csv(csv_path, schedule_data)
        comparison["attestations"] = {
            "expected": shadow_att.expected,
            "shadow": _att_summary(shadow_att),
            "simnet": _att_summary(simnet_att),
        }
        if schedule_data["slots"] and schedule_data["slots"][0].get("aggregators"):
            shadow_agg = check_arrivals.analyze_aggregates(pubs, arrs, schedule_data)
            simnet_agg = check_arrivals.analyze_aggregates_csv(csv_path, schedule_data)
            comparison["aggregates"] = {
                "expected": shadow_agg.expected,
                "shadow": _agg_summary(shadow_agg),
                "simnet": _agg_summary(simnet_agg),
            }

    # Data-columns phase: report both backends' column coverage/no-leak + CDF. Independent of
    # the attestation gate above (a columns-only run still disseminates + measures columns).
    columns_on = config.data_columns is not None and config.data_columns.enabled
    if columns_on:
        schedule_data = json.loads((run_dir / "schedule.json").read_text())
        custodiers = {col: set(m) for col, m in enumerate(schedule_data["column_subscribers"])}
        shadow_col = check_arrivals.analyze_columns(pubs, arrs, custodiers)
        simnet_col = check_arrivals.analyze_columns_csv(csv_path, schedule_data)
        comparison["columns"] = {
            "expected": shadow_col.expected,
            "shadow": _col_summary(shadow_col),
            "simnet": _col_summary(simnet_col),
        }

    # Sync-committee phase: per-subnet message coverage/no-leak + fraction-voted-head, and the
    # global contribution coverage. Independent of the attestation/column phases above.
    sync_on = config.sync is not None and config.sync.enabled
    if sync_on:
        schedule_data = json.loads((run_dir / "schedule.json").read_text())
        sync_subs = {i: set(m) for i, m in enumerate(schedule_data["sync_subscribers"])}
        shadow_sm = check_arrivals.analyze_sync_messages(pubs, arrs, sync_subs)
        simnet_sm = check_arrivals.analyze_sync_messages_csv(csv_path, schedule_data)
        comparison["sync_messages"] = {
            "expected": shadow_sm.expected,
            "shadow": _sync_msg_summary(shadow_sm),
            "simnet": _sync_msg_summary(simnet_sm),
        }
        if schedule_data["slots"] and schedule_data["slots"][0].get("sync_aggregators"):
            shadow_sc = check_arrivals.analyze_sync_contributions(pubs, arrs, schedule_data)
            simnet_sc = check_arrivals.analyze_sync_contributions_csv(csv_path, schedule_data)
            comparison["sync_contributions"] = {  # AggregateResult shape; reuse _agg_summary
                "expected": shadow_sc.expected,
                "shadow": _agg_summary(shadow_sc),
                "simnet": _agg_summary(simnet_sc),
            }

    # ePBS PTC votes: global coverage + the payload-present fraction (AttestResult shape;
    # its fraction_voted_block field carries payload_present).
    schedule_path = run_dir / "schedule.json"
    if config.epbs.enabled and schedule_path.exists():
        schedule_data = json.loads(schedule_path.read_text())
        if schedule_data["slots"] and schedule_data["slots"][0].get("ptc_voters"):
            shadow_pv = check_arrivals.analyze_ptc_votes(pubs, arrs, schedule_data)
            simnet_pv = check_arrivals.analyze_ptc_votes_csv(csv_path, schedule_data)
            comparison["ptc_votes"] = {
                "expected": shadow_pv.expected,
                "shadow": _att_summary(shadow_pv, voted_key="fraction_payload_present"),
                "simnet": _att_summary(simnet_pv, voted_key="fraction_payload_present"),
            }

    # Decoupled-consensus phase: global AC-vote coverage + fraction-voted-block (AttestResult shape),
    # per-subnet finality-vote coverage/no-leak (SyncMessageResult shape), and global finality-aggregate
    # coverage (AggregateResult shape). Mutually exclusive with attestation/sync above.
    decoupled_on = config.decoupled_consensus is not None and config.decoupled_consensus.enabled
    if decoupled_on:
        schedule_data = json.loads((run_dir / "schedule.json").read_text())
        shadow_ac = check_arrivals.analyze_ac_votes(pubs, arrs, schedule_data)
        simnet_ac = check_arrivals.analyze_ac_votes_csv(csv_path, schedule_data)
        comparison["ac_votes"] = {
            "expected": shadow_ac.expected,
            "shadow": _att_summary(shadow_ac),
            "simnet": _att_summary(simnet_ac),
        }
        shadow_fv = check_arrivals.analyze_finality_votes(pubs, arrs, schedule_data)
        simnet_fv = check_arrivals.analyze_finality_votes_csv(csv_path, schedule_data)
        comparison["finality_votes"] = {
            "expected": shadow_fv.expected,
            "shadow": _sync_msg_summary(shadow_fv),
            "simnet": _sync_msg_summary(simnet_fv),
        }
        if any(sp.get("finality_aggregators") for sp in schedule_data["slots"]):
            shadow_fa = check_arrivals.analyze_finality_aggregates(pubs, arrs, schedule_data)
            simnet_fa = check_arrivals.analyze_finality_aggregates_csv(csv_path, schedule_data)
            comparison["finality_aggregates"] = {  # AggregateResult shape; reuse _agg_summary
                "expected": shadow_fa.expected,
                "shadow": _agg_summary(shadow_fa),
                "simnet": _agg_summary(simnet_fa),
            }

    # Proposer guard: every scheduled proposer is a supernode, and every Shadow block was
    # published by its slot's proposer. Both backends read this one schedule.json, so a
    # failure means the schedule or the two generated files disagree.
    proposers = check_arrivals.load_proposers(run_dir)
    supernodes = check_arrivals.load_supernodes(run_dir)
    if proposers is not None and supernodes is not None:
        problems = check_arrivals.check_proposers(
            proposers, supernodes, check_arrivals.block_origins(pubs)
        )
        if problems:
            raise RuntimeError("proposer guard failed: " + "; ".join(problems))
        comparison["proposers_are_supernodes"] = True

    write_json_atomic(run_dir / "compare.json", comparison)
    return comparison


def _agg_summary(res: check_arrivals.AggregateResult) -> dict[str, Any]:
    """One backend's aggregate result as a compare.json sub-dict."""
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "published": res.published,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def _col_summary(res: check_arrivals.ColumnResult) -> dict[str, Any]:
    """One backend's column result as a compare.json sub-dict."""
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "published": res.published,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def _att_summary(
    res: check_arrivals.AttestResult, voted_key: str = "fraction_voted_block"
) -> dict[str, Any]:
    """One backend's attestation result as a compare.json sub-dict. voted_key renames the
    vote fraction for the kinds whose publish bool means something else (PTC:
    fraction_payload_present)."""
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        voted_key: res.fraction_voted_block,
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def _sync_msg_summary(res: check_arrivals.SyncMessageResult) -> dict[str, Any]:
    """One backend's sync-message result as a compare.json sub-dict (with fraction_voted_head,
    the un-gated head vote that sits next to the attestation's column-gated fraction_voted_block)."""
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        "fraction_voted_head": res.fraction_voted_head,
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }
