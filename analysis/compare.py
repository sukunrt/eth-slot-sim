"""Compare a run dir's Shadow and simnet arrivals side by side.

`simctl compare` runs one run dir on both backends (one schedule.json and topology.json, so
only the network differs), then calls this module. It writes compare.json and prints the
arrival-CDF table. The phases come from schedule.json's run section (the resolved config); its
`only` keeps the other stages off the wire, block-shaped tables included (check_arrivals.on_wire).

Usage: uv run python -m analysis.compare <run-dir>
"""

import json
import sys
from pathlib import Path
from typing import Any

from analysis import check_arrivals


def compare(run_dir: Path) -> dict[str, Any]:
    schedule_data = json.loads((run_dir / "schedule.json").read_text())
    run = schedule_data["run"]
    pubs, arrs, node_nums = check_arrivals.load_run(run_dir)
    csv_path = run_dir / "simnet_arrivals.csv"

    def block_shaped(kind: int) -> dict[str, Any]:
        sres = check_arrivals.analyze(pubs, arrs, node_nums, kind=kind)
        sim_delays = check_arrivals.delays_from_csv(csv_path, kind=kind)
        return {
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

    def both(analyze, analyze_csv, summary, *args, **kwargs) -> dict[str, Any]:
        shadow = analyze(pubs, arrs, *args)
        simnet = analyze_csv(csv_path, schedule_data)
        return {
            "expected": shadow.expected,
            "shadow": summary(shadow, **kwargs),
            "simnet": summary(simnet, **kwargs),
        }

    epbs = run["epbs"]["enabled"]
    wire = check_arrivals.on_wire(schedule_data)
    comparison: dict[str, Any] = {"run_dir": str(run_dir)}
    # ePBS replaces the block with the consensus block; the payload is a second block-shaped
    # flood.
    if wire.blocks:
        block_kind = check_arrivals.CONSENSUS_BLOCK_KIND if epbs else check_arrivals.BLOCK_KIND
        comparison.update(block_shaped(block_kind))
    if wire.blocks and epbs:
        comparison["execution_payloads"] = block_shaped(check_arrivals.EXECUTION_PAYLOAD_KIND)

    slots = schedule_data["slots"]
    first = slots[0] if slots else {}
    ca = check_arrivals
    # Skipped when attestations are off: schedule.json still exists, but no attestation was
    # emitted, so coverage would be all-missing.
    if run["attestation"]["enabled"]:
        if wire.attestations:
            subscribers = {s: set(m) for s, m in enumerate(schedule_data["subnet_subscribers"])}
            comparison["attestations"] = both(
                ca.analyze_attestations, ca.analyze_attestations_csv, _att_summary, subscribers)
        if wire.aggregates and first.get("aggregators"):
            comparison["aggregates"] = both(
                ca.analyze_aggregates, ca.analyze_aggregates_csv, _agg_summary, schedule_data)
    if wire.blocks and run["data_columns"]["enabled"]:
        custodians = {c: set(m) for c, m in enumerate(schedule_data["column_subscribers"])}
        comparison["columns"] = both(
            ca.analyze_columns, ca.analyze_columns_csv, _agg_summary, custodians)
    if wire.blocks and run["sync"]["enabled"]:
        sync_subs = {i: set(m) for i, m in enumerate(schedule_data["sync_subscribers"])}
        comparison["sync_messages"] = both(
            ca.analyze_sync_messages, ca.analyze_sync_messages_csv, _sync_msg_summary, sync_subs)
        if first.get("sync_aggregators"):
            comparison["sync_contributions"] = both(
                ca.analyze_sync_contributions, ca.analyze_sync_contributions_csv, _agg_summary,
                schedule_data)
    # PTC votes: AttestResult shape; its fraction_voted_block carries payload_present.
    if wire.blocks and epbs and first.get("ptc_voters"):
        comparison["ptc_votes"] = both(
            ca.analyze_ptc_votes, ca.analyze_ptc_votes_csv, _att_summary, schedule_data,
            voted_key="fraction_payload_present")
    if run["decoupled_consensus"]["enabled"]:
        if wire.blocks:
            comparison["ac_votes"] = both(
                ca.analyze_ac_votes, ca.analyze_ac_votes_csv, _att_summary, schedule_data)
        if wire.attestations:
            comparison["finality_attestations"] = both(
                ca.analyze_finality_attestations, ca.analyze_finality_attestations_csv,
                _sync_msg_summary, schedule_data)
        if wire.aggregates and any(sp.get("finality_aggregators") for sp in slots):
            comparison["finality_aggregates"] = both(
                ca.analyze_finality_aggregates, ca.analyze_finality_aggregates_csv,
                _agg_summary, schedule_data)
    if wire.blocks and any(sp.get("proof_aggregators") for sp in slots):
        comparison["merged_aggregates"] = both(
            ca.analyze_merged_aggregates, ca.analyze_merged_aggregates_csv,
            _agg_summary, schedule_data)

    # Proposer guard: every scheduled proposer is a supernode, and every Shadow block was
    # published by its slot's proposer. Both backends read one schedule.json, so a failure
    # means the schedule or the generated files disagree.
    proposers = ca.load_proposers(run_dir)
    supernodes = ca.load_supernodes(run_dir)
    if proposers is not None and supernodes is not None:
        problems = ca.check_proposers(proposers, supernodes, ca.block_origins(pubs))
        if problems:
            raise RuntimeError("proposer guard failed: " + "; ".join(problems))
        comparison["proposers_are_supernodes"] = True

    (run_dir / "compare.json").write_text(json.dumps(comparison, indent=2, sort_keys=True) + "\n")
    return comparison


def _agg_summary(res: Any) -> dict[str, Any]:
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "published": res.published,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def _att_summary(res: Any, voted_key: str = "fraction_voted_block") -> dict[str, Any]:
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        voted_key: res.fraction_voted_block,
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def _sync_msg_summary(res: Any) -> dict[str, Any]:
    return {
        "arrivals": res.arrivals,
        "expected": res.expected,
        "missing": len(res.missing),
        "leaked": len(res.leaked),
        "duplicates": len(res.duplicates),
        "fraction_voted_head": res.fraction_voted_head,
        "cdf_ms": check_arrivals.cdf(res.delays_ms),
    }


def print_comparison(result: dict) -> None:
    print(f"\nrun dir: {result['run_dir']}")
    if "shadow" in result:  # absent when run.only keeps the blocks off the wire
        _print_block_shaped("block", result)
    if result.get("execution_payloads"):
        _print_block_shaped("execution payload", result["execution_payloads"])
    if result.get("attestations"):
        _print_attestations(result["attestations"])


def _print_block_shaped(label: str, r: dict) -> None:
    shadow, simnet = r["shadow"], r["simnet"]
    print(f"\n{label}: expected arrivals {r['expected_arrivals']}")
    print(f"shadow: {shadow['arrivals']} arrivals "
          f"(missing {shadow['missing']}, duplicates {shadow['duplicates']})")
    print(f"simnet: {simnet['arrivals']} arrivals")
    print("arrival-delay CDF (ms):")
    _print_cdf_table(shadow["cdf_ms"], simnet["cdf_ms"])


def _print_cdf_table(shadow_cdf: dict, simnet_cdf: dict) -> None:
    print(f"  {'pct':<5}{'shadow':>11}{'simnet':>11}{'Δ%':>9}")
    for p in ("p50", "p90", "p99", "p100"):
        s, m = shadow_cdf[p], simnet_cdf[p]
        delta = (m - s) / s * 100 if s else 0.0
        print(f"  {p:<5}{s:>11.1f}{m:>11.1f}{delta:>8.1f}%")


def _print_attestations(att: dict) -> None:
    shadow, simnet = att["shadow"], att["simnet"]
    print(f"\nattestations (expected {att['expected']}):")
    for name, r in (("shadow", shadow), ("simnet", simnet)):
        print(f"  {name}: {r['arrivals']} arrivals "
              f"(missing {r['missing']}, leaked {r['leaked']}, dup {r['duplicates']}), "
              f"voted-block {r['fraction_voted_block']:.3f}")
    print("  attestation CDF (ms):")
    _print_cdf_table(shadow["cdf_ms"], simnet["cdf_ms"])


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 2
    print_comparison(compare(Path(argv[1])))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
