"""Equivalence tests: the DuckDB parquet path (analysis/duck_report.py) must produce the
EXACT report dict of the reference implementation (check_arrivals.build_report) on the
same run. Two synthetic runs cover every kind and every loss structure (missing, leaked,
duplicate, publisher drop), plus per-slot CDFs, vote fractions, coverage-at-deadline,
validator skew, and the proposer guard. Extend these fixtures whenever either path grows
a new report field."""

import json

import pytest

from analysis import check_arrivals as ca
from analysis import duck_report, to_parquet

MS = 1_000_000  # ns per ms


def _pub(kind, slot, subnet, attester, origin, t_ms, voted=False):
    return json.dumps(
        {"msg": "publish", "kind": kind, "slot": slot, "subnet": subnet, "attester": attester,
         "origin": origin, "voted_origin": 0 if voted else -1, "t_ns": t_ms * MS}
    )


def _arr(node, kind, slot, subnet, attester, origin, t_ms):
    return json.dumps(
        {"msg": "arrival", "node": node, "kind": kind, "slot": slot, "subnet": subnet,
         "attester": attester, "origin": origin, "t_ns": t_ms * MS}
    )


def _write_run(tmp_path, n, lines, schedule=None, supernodes=()):
    hosts = tmp_path / "shadow.data" / "hosts"
    for i in range(n):
        (hosts / f"node{i}").mkdir(parents=True)
    (hosts / "node0" / "slot-sim-node.1000.stdout").write_text("\n".join(lines) + "\n")
    if schedule is not None:
        (tmp_path / "schedule.json").write_text(json.dumps(schedule))
    if supernodes:
        nodes = [
            {"num": i, "upload_bw_mbps": 2048 if i in supernodes else 100} for i in range(n)
        ]
        (tmp_path / "topology.json").write_text(json.dumps({"nodes": nodes}))
    return tmp_path


def _equivalent(run_dir, capsys):
    """Both paths on one run: identical report dicts, analysis.json contents and stdout. Returns
    the report and the stdout."""
    to_parquet.convert(run_dir)
    raw = ca.build_report(run_dir)
    raw_json = (run_dir / "analysis.json").read_text()
    raw_out = capsys.readouterr().out
    duck = duck_report.build_report(run_dir, run_dir / "parquet")
    assert duck == raw
    assert (run_dir / "analysis.json").read_text() == raw_json
    assert capsys.readouterr().out == raw_out
    return raw, raw_out


def _assert_equivalent(run_dir, capsys):
    return _equivalent(run_dir, capsys)[0]


def test_equivalence_block_only(tmp_path, capsys):
    lines = [
        _pub(1, 0, -1, -1, 0, 0),
        _arr(1, 1, 0, -1, -1, 0, 500),
        _arr(2, 1, 0, -1, -1, 0, 700),
        _arr(2, 1, 0, -1, -1, 0, 800),  # duplicate at node 2
        _pub(1, 1, -1, -1, 0, 12_000),
        _arr(1, 1, 1, -1, -1, 0, 12_400),  # node 2 misses slot 1
        _pub(1, 2, -1, -1, 0, 24_000),  # publisher drop: nobody receives slot 2
        # gossipsub_bandwidth_log lines: JSON, but no event on either path
        json.dumps({"msg": "gossipsub bandwidth", "node": 0, "interval_ms": 100.0,
                    "send_bytes": 4372, "send_publish_bytes": 4145}),
        json.dumps({"msg": "gossipsub topic bandwidth", "node": 0, "event": "send",
                    "topic": "/eth2/00000000/beacon_block/ssz_snappy", "bytes": 4237}),
    ]
    raw = _assert_equivalent(_write_run(tmp_path, 3, lines), capsys)
    blocks = raw["kinds"]["blocks"]
    assert blocks["missing"] == 3 and blocks["duplicates"] == 1 and blocks["publisher_drops"] == 1
    assert raw["result"] == "FAIL"


def test_equivalence_epbs_kinds(tmp_path, capsys):
    """ePBS: consensus blocks + execution payloads are block-shaped kinds; payload lag is
    the per-(node, slot) gap between their first arrivals — duplicates must not skew it."""
    lines = [
        # consensus blocks: slot 0 complete, slot 1 misses node 2
        _pub(10, 0, -1, -1, 0, 0),
        _arr(1, 10, 0, -1, -1, 0, 300),
        _arr(2, 10, 0, -1, -1, 0, 400),
        _pub(10, 1, -1, -1, 0, 12_000),
        _arr(1, 10, 1, -1, -1, 0, 12_300),
        # payloads ~700ms after the block instant; node 1 slot 0 duplicated (lag uses the
        # FIRST copy); node 2's slot-1 payload has no consensus block there → no lag row
        _pub(11, 0, -1, -1, 0, 700),
        _arr(1, 11, 0, -1, -1, 0, 1100),
        _arr(1, 11, 0, -1, -1, 0, 1200),
        _arr(2, 11, 0, -1, -1, 0, 1300),
        _pub(11, 1, -1, -1, 0, 12_700),
        _arr(1, 11, 1, -1, -1, 0, 13_200),
        _arr(2, 11, 1, -1, -1, 0, 13_300),
    ]
    raw = _assert_equivalent(_write_run(tmp_path, 3, lines), capsys)
    kinds = raw["kinds"]
    assert set(kinds) == {"consensus_blocks", "execution_payloads"}
    assert kinds["consensus_blocks"]["missing"] == 1
    assert kinds["execution_payloads"]["missing"] == 0
    assert kinds["execution_payloads"]["duplicates"] == 1
    # lags: node1/slot0 = 1100-300, node2/slot0 = 1300-400, node1/slot1 = 13200-12300
    # → sorted [800, 900, 900]; nearest-rank p50 = ceil(0.5·3) = rank 2 = 900
    assert kinds["execution_payloads"]["payload_lag_ms"] == {
        "count": 3, "p50": 900.0, "p90": 900.0, "p99": 900.0, "p100": 900.0,
    }


def _classic_schedule():
    """n=5, two slots: attestation subnets, aggregate + sync-contribution draws, columns,
    sync members. The slot-1 aggregate/contribution draws get no events at all, so their
    coverage is all-missing — exercising schedule-expected-but-never-published."""
    return {
        "params": {"n": 5, "v": 8, "ac_slots_per_finality_slot": 1},
        "subnet_subscribers": [[1, 2], [3, 4]],
        "column_subscribers": [[0, 1, 2], [2, 3, 4]],
        "sync_subscribers": [[1, 3]],
        "slots": [
            {"slot": 0, "proposer": 0, "committees": [], "subnet_of": [0, 1],
             "aggregators": [[1], [3]], "sync_aggregators": [[2]]},
            {"slot": 1, "proposer": 0, "committees": [], "subnet_of": [0, 1],
             "aggregators": [[2], [4]], "sync_aggregators": [[4]]},
        ],
    }


def test_equivalence_classic_kinds(tmp_path, capsys):
    lines = [
        # blocks: slot 0 complete, slot 1 misses node 4
        _pub(1, 0, -1, -1, 0, 0),
        *[_arr(i, 1, 0, -1, -1, 0, 500 + i) for i in (1, 2, 3, 4)],
        _pub(1, 1, -1, -1, 0, 12_000),
        *[_arr(i, 1, 1, -1, -1, 0, 12_400 + i) for i in (1, 2, 3)],
        # attestations: one delivered + leak at node 3; one publisher drop (=> missing at 4);
        # one on slot 1 for the per-slot view; voted 2/3
        _pub(2, 0, 0, 5, 1, 100, voted=True),
        _arr(2, 2, 0, 0, 5, 1, 300),
        _arr(3, 2, 0, 0, 5, 1, 310),  # node 3 is not a subnet-0 subscriber
        _pub(2, 0, 1, 6, 3, 100),
        _pub(2, 1, 0, 7, 2, 12_100, voted=True),
        _arr(1, 2, 1, 0, 7, 2, 12_300),
        # aggregates: (0,0,1) complete; (0,1,3) misses 4 + leaks at its own aggregator;
        # the slot-1 draws have no events
        _pub(3, 0, 0, 1, -1, 200),
        *[_arr(i, 3, 0, 0, 1, -1, 900 + i) for i in (0, 2, 3, 4)],
        _pub(3, 0, 1, 3, -1, 200),
        *[_arr(i, 3, 0, 1, 3, -1, 900 + i) for i in (0, 1, 2)],
        _arr(3, 3, 0, 1, 3, -1, 860),  # loopback at aggregator 3
        # columns: col 0 complete; col 1 misses 4 and leaks at non-custodier 0
        _pub(4, 0, 0, -1, 0, 50),
        _arr(1, 4, 0, 0, -1, 0, 150),
        _arr(2, 4, 0, 0, -1, 0, 160),
        _pub(4, 0, 1, -1, 0, 50),
        _arr(2, 4, 0, 1, -1, 0, 170),
        _arr(3, 4, 0, 1, -1, 0, 180),
        _arr(0, 4, 0, 1, -1, 0, 190),
        # sync messages: member 1 → 3 delivered; member 3 → 1 duplicated; voted-head 1/2
        _pub(5, 0, 0, 1, -1, 400, voted=True),
        _arr(3, 5, 0, 0, 1, -1, 600),
        _pub(5, 0, 0, 3, -1, 400),
        _arr(1, 5, 0, 0, 3, -1, 650),
        _arr(1, 5, 0, 0, 3, -1, 660),
        # sync contributions: (0,0,2) complete; the slot-1 draw has no events
        _pub(6, 0, 0, 2, -1, 800),
        *[_arr(i, 6, 0, 0, 2, -1, 950 + i) for i in (0, 1, 3, 4)],
    ]
    run = _write_run(tmp_path, 5, lines, schedule=_classic_schedule(), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    kinds = raw["kinds"]
    assert set(kinds) == {
        "blocks", "attestations", "aggregates", "columns", "sync_messages", "sync_contributions",
    }
    att = kinds["attestations"]
    assert att["missing"] == 1 and att["leaked"] == 1 and att["publisher_drops"] == 1
    assert att["fraction_voted_block"] == 2 / 3
    assert kinds["aggregates"]["missing"] == 9 and kinds["aggregates"]["leaked"] == 1
    assert kinds["columns"]["missing"] == 1 and kinds["columns"]["leaked"] == 1
    assert kinds["sync_messages"]["duplicates"] == 1
    assert kinds["sync_contributions"]["missing"] == 4
    assert raw["proposer_guard"]["ok"]


def test_equivalence_legacy_merged(tmp_path, capsys):
    """pq on legacy: slot 0's merged aggregate of proof aggregator 2 reaches every other node;
    slot 1's misses node 4."""
    sched = _classic_schedule()
    sched["run"] = {"pq": {"enabled": True, "merge_mode": "proof_aggregators",
                           "inclusion_delay_slots": 2}}
    for sp in sched["slots"]:
        sp["aggregators"], sp["sync_aggregators"] = [[], []], []
        sp["proof_aggregators"] = [2]
    lines = [
        _pub(13, 0, -1, 2, -1, 9_000),
        *[_arr(i, 13, 0, -1, 2, -1, 9_500 + i) for i in (0, 1, 3, 4)],
        _pub(13, 1, -1, 2, -1, 21_000),
        *[_arr(i, 13, 1, -1, 2, -1, 21_500 + i) for i in (0, 1, 3)],
    ]
    run = _write_run(tmp_path, 5, lines, schedule=sched, supernodes={0})
    raw = _assert_equivalent(run, capsys)
    assert raw["kinds"]["merged_aggregates"]["missing"] == 1


def _decoupled_schedule():
    """n=4, k=2, segregated: per-AC-slot rounds, aggregator draws every slot,
    validator_counts (host = val). The (1,1,2) finality-aggregate draw never publishes,
    so its coverage cell has no deadline and is skipped."""
    return {
        "params": {"n": 4, "v": 4, "ac_slots_per_finality_slot": 2},
        "run": {"pq": {"enabled": True, "merge_mode": "proof_aggregators"}},
        "subnet_subscribers": [],
        "finality_subscribers": [[0, 1], [2, 3]],
        "finality_subnet_of": [0, 0, 1, 1],
        "finality_round_of": [0, 1, 0, 1],
        "validator_counts": [1, 1, 1, 1],
        "slots": [
            {"slot": 0, "proposer": 0, "committees": [], "subnet_of": [],
             "ac_voters": [{"node": 0, "val": 0, "subnet": 0, "position": 0},
                           {"node": 1, "val": 1, "subnet": 0, "position": 1}],
             "finality_aggregators": [[{"node": 1, "val": 1, "subnet": 0, "position": 0}],
                                      [{"node": 3, "val": 3, "subnet": 1, "position": 0}]],
             "proof_aggregators": [2]},
            {"slot": 1, "proposer": 0, "committees": [], "subnet_of": [],
             "ac_voters": [{"node": 2, "val": 2, "subnet": 0, "position": 0}],
             "finality_aggregators": [[{"node": 0, "val": 0, "subnet": 0, "position": 0}],
                                      [{"node": 2, "val": 2, "subnet": 1, "position": 0}]],
             "proof_aggregators": [1]},
        ],
    }


def test_equivalence_decoupled_kinds(tmp_path, capsys):
    lines = [
        # blocks: both slots complete
        _pub(1, 0, -1, -1, 0, 0),
        *[_arr(i, 1, 0, -1, -1, 0, 500 + i) for i in (1, 2, 3)],
        _pub(1, 1, -1, -1, 0, 12_000),
        *[_arr(i, 1, 1, -1, -1, 0, 12_400 + i) for i in (1, 2, 3)],
        # AC votes: val 0 complete; val 1 misses 3 + duplicate at 2; val 2 complete; voted 2/3
        _pub(7, 0, -1, 0, 0, 1000, voted=True),
        *[_arr(i, 7, 0, -1, 0, 0, 1200 + i) for i in (1, 2, 3)],
        _pub(7, 0, -1, 1, 1, 1000),
        _arr(0, 7, 0, -1, 1, 1, 1210),
        _arr(2, 7, 0, -1, 1, 1, 1220),
        _arr(2, 7, 0, -1, 1, 1, 1230),
        _pub(7, 1, -1, 2, 2, 13_000, voted=True),
        *[_arr(i, 7, 1, -1, 2, 2, 13_200 + i) for i in (0, 1, 3)],
        # finality attestations (slot = AC slot under segregation): val 0's attestation reaches
        # its required receiver (node 1) and LEAKS at node 2 (outside allowed(0,0));
        # val 3's slot-1 attestation is a publisher drop (missing at required node 2)
        _pub(8, 0, 0, 0, 0, 2000),
        _arr(1, 8, 0, 0, 0, 0, 2200),
        _arr(2, 8, 0, 0, 0, 0, 2300),
        _pub(8, 0, 1, 2, 2, 2000),
        _arr(3, 8, 0, 1, 2, 2, 2100),
        _pub(8, 1, 0, 1, 1, 14_000),
        _arr(0, 8, 1, 0, 1, 1, 14_200),
        _pub(8, 1, 1, 3, 3, 14_000),
        # finality aggregates: three of the four draws publish + fully disseminate;
        # (1,1,2) never publishes. The publish instants are the coverage deadlines.
        _pub(9, 0, 0, 1, -1, 5000),
        *[_arr(i, 9, 0, 0, 1, -1, 5200 + i) for i in (0, 2, 3)],
        _pub(9, 0, 1, 3, -1, 5000),
        *[_arr(i, 9, 0, 1, 3, -1, 5200 + i) for i in (0, 1, 2)],
        _pub(9, 1, 0, 0, -1, 17_000),
        *[_arr(i, 9, 1, 0, 0, -1, 17_200 + i) for i in (1, 2, 3)],
        # merged aggregates (pq): slot 0's reaches every node; slot 1's misses node 3
        _pub(13, 0, -1, 2, -1, 10_000),
        *[_arr(i, 13, 0, -1, 2, -1, 10_300 + i) for i in (0, 1, 3)],
        _pub(13, 1, -1, 1, -1, 22_000),
        *[_arr(i, 13, 1, -1, 1, -1, 22_300 + i) for i in (0, 2)],
        # the two merges behind them, on the provers of nodes 2 and 1
        json.dumps({"msg": "merge", "node": 2, "slot": 0, "committees": 2, "total": 2,
                    "round_start_ns": 0, "start_ns": 9_800 * MS, "end_ns": 10_000 * MS,
                    "due_ns": 0}),
        json.dumps({"msg": "merge", "node": 1, "slot": 1, "committees": 1, "total": 2,
                    "round_start_ns": 12_000 * MS, "start_ns": 21_900 * MS,
                    "end_ns": 22_000 * MS, "due_ns": 0}),
    ]
    run = _write_run(tmp_path, 4, lines, schedule=_decoupled_schedule(), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    kinds = raw["kinds"]
    assert set(kinds) == {"blocks", "attestations", "ac_votes", "finality_attestations",
                          "finality_aggregates", "merged_aggregates"}
    ac = kinds["ac_votes"]
    assert ac["missing"] == 1 and ac["duplicates"] == 1 and ac["fraction_voted_block"] == 2 / 3
    fatt = kinds["finality_attestations"]
    assert fatt["missing"] == 1 and fatt["leaked"] == 1 and fatt["publisher_drops"] == 1
    # per-slot view counts ALL arrivals (incl. the leak); the headline CDF is strict-only
    assert fatt["per_slot"]["0"]["count"] == 3 and fatt["cdf_ms"]["count"] == 3
    assert fatt["coverage_at_deadline"] == {"0": {"0": 1.0, "1": 1.0}, "1": {"0": 1.0}}
    assert kinds["finality_aggregates"]["missing"] == 3
    assert kinds["merged_aggregates"]["missing"] == 1
    merges = raw["merges"]
    assert merges["mode"] == "proof_aggregators" and merges["merges"] == 2
    assert merges["coverage_mean"] == 0.75
    assert merges["rounds"]["1"] == [{"node": 1, "committees": 1, "total": 2,
                                      "start_ms": 9_900.0, "end_ms": 10_000.0}]
    assert raw["validators"]["v"] == 4
    assert raw["proposer_guard"]["ok"]


def _epbs_ptc_schedule():
    """n=4, one slot: an ePBS run with a PTC draw (ptc_voters gates the section; no
    decoupled/finality membership — PTC rides ePBS, not decoupled)."""
    return {
        "params": {"n": 4, "v": 4, "ptc_size": 3},
        "subnet_subscribers": [],
        "slots": [
            {"slot": 0, "proposer": 0, "committees": [], "subnet_of": [],
             "ptc_voters": [{"node": 1, "val": 1, "subnet": 0, "position": 0},
                            {"node": 2, "val": 2, "subnet": 0, "position": 1},
                            {"node": 3, "val": 3, "subnet": 0, "position": 2}]},
        ],
    }


def test_equivalence_ptc_votes(tmp_path, capsys):
    """PTC votes (kind 12): AC-vote coverage shape over ptc_voters with the
    payload-present headline — full coverage for val 1, a missing receiver + duplicate for
    val 2, and val 3 scheduled-but-unpublished (counts false in the fraction)."""
    lines = [
        # ePBS block family: consensus block + payload, both complete
        _pub(10, 0, -1, -1, 0, 0),
        *[_arr(i, 10, 0, -1, -1, 0, 300 + i) for i in (1, 2, 3)],
        _pub(11, 0, -1, -1, 0, 700),
        *[_arr(i, 11, 0, -1, -1, 0, 1100 + i) for i in (1, 2, 3)],
        # PTC votes at the 9s deadline: val 1 present + complete; val 2 not-present,
        # misses node 3, duplicated at node 0; val 3 never publishes
        _pub(12, 0, -1, 1, 1, 9000, voted=True),
        *[_arr(i, 12, 0, -1, 1, 1, 9200 + i) for i in (0, 2, 3)],
        _pub(12, 0, -1, 2, 2, 9000),
        _arr(0, 12, 0, -1, 2, 2, 9210),
        _arr(0, 12, 0, -1, 2, 2, 9220),
        _arr(1, 12, 0, -1, 2, 2, 9230),
    ]
    run = _write_run(tmp_path, 4, lines, schedule=_epbs_ptc_schedule(), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    kinds = raw["kinds"]
    assert set(kinds) == {"consensus_blocks", "execution_payloads", "ptc_votes", "attestations"}
    ptc = kinds["ptc_votes"]
    assert ptc["published"] == 3 and ptc["expected"] == 9
    assert ptc["missing"] == 4 and ptc["duplicates"] == 1  # val 3's 3 receivers + val 2's one
    assert ptc["fraction_payload_present"] == 1 / 3
    assert raw["proposer_guard"]["ok"]


def test_equivalence_fc_committees(tmp_path, capsys):
    """FC committees (X = 2, one subnet, one round): vals 0, 2 form committee 0 (aggregator
    host 1, publishes at 4.5s), vals 1, 3 committee 1 (host 2, at 9s). Coverage is per
    committee: val 1 reaches host 2 after its deadline ⇒ committee 1 at 0.5, and val 0's late
    copy at host 2 does not count, as host 2 aggregates committee 1 only."""
    schedule = {
        "params": {"n": 4, "v": 4, "ac_slots_per_finality_slot": 1,
                   "fc_committees_per_subnet_per_slot": 2},
        "subnet_subscribers": [],
        "finality_subscribers": [[0, 1, 2, 3]],
        "finality_subnet_of": [0, 0, 0, 0],
        "finality_round_of": [0, 0, 0, 0],
        "validator_counts": [1, 1, 1, 1],
        "slots": [
            {"slot": 0, "proposer": 0, "committees": [], "subnet_of": [],
             "finality_attestation_buckets": [[0, 1, 0, 1]],
             "finality_aggregators": [[{"node": 1, "val": 1, "subnet": 0, "position": 0}],
                                      [{"node": 2, "val": 2, "subnet": 0, "position": 0}]]},
        ],
    }
    lines = [
        _pub(1, 0, -1, -1, 0, 0),
        *[_arr(i, 1, 0, -1, -1, 0, 500 + i) for i in (1, 2, 3)],
        _pub(8, 0, 0, 0, 0, 0),
        _arr(1, 8, 0, 0, 0, 0, 100),
        _arr(2, 8, 0, 0, 0, 0, 9500),
        _arr(3, 8, 0, 0, 0, 0, 100),
        _pub(8, 0, 0, 2, 2, 0),
        *[_arr(i, 8, 0, 0, 2, 2, 100) for i in (0, 1, 3)],
        _pub(8, 0, 0, 1, 1, 4500),
        _arr(0, 8, 0, 0, 1, 1, 4600),
        _arr(2, 8, 0, 0, 1, 1, 9500),
        _arr(3, 8, 0, 0, 1, 1, 4600),
        _pub(8, 0, 0, 3, 3, 4500),
        *[_arr(i, 8, 0, 0, 3, 3, 4600) for i in (0, 1, 2)],
        _pub(9, 0, 0, 1, -1, 4500),
        *[_arr(i, 9, 0, 0, 1, -1, 4700) for i in (0, 2, 3)],
        _pub(9, 0, 1, 2, -1, 9000),
        *[_arr(i, 9, 0, 1, 2, -1, 9200) for i in (0, 1, 3)],
    ]
    run = _write_run(tmp_path, 4, lines, schedule=schedule, supernodes={0})
    raw = _assert_equivalent(run, capsys)
    kinds = raw["kinds"]
    assert kinds["finality_attestations"]["missing"] == 0
    assert kinds["finality_attestations"]["coverage_at_deadline"] == {"0": {"0": 1.0, "1": 0.5}}
    assert kinds["finality_aggregates"]["missing"] == 0


def _fc_vote(slot, val, voted_origin, t_ms):
    return json.dumps(
        {"msg": "publish", "kind": 8, "slot": slot, "subnet": 0, "attester": val, "origin": val,
         "voted_origin": voted_origin, "t_ns": t_ms * MS}
    )


def _fc_agg(slot, committee, aggregator, bits, t_ms, kind=9):
    return json.dumps(
        {"msg": "publish", "kind": kind, "slot": slot, "subnet": committee,
         "attester": aggregator, "origin": -1, "voted_origin": -1, "t_ns": t_ms * MS, "bits": bits}
    )


def _include(node, slot, kind, agg_slot, subnet, attester):
    return json.dumps(
        {"msg": "include", "node": node, "slot": slot, "kind": kind, "agg_slot": agg_slot,
         "subnet": subnet, "attester": attester, "origin": -1}
    )


def _inclusion_schedule(pq=None):
    """n=4, k=1, one subnet, X = 2, three slots: committee 0 = vals 0, 2 (bits 0, 1), committee
    1 = vals 1, 3 (bits 0, 1)."""
    aggs = [[{"node": 1, "val": 1, "subnet": 0, "position": 0},
             {"node": 3, "val": 3, "subnet": 0, "position": 1}],
            [{"node": 2, "val": 2, "subnet": 0, "position": 0}]]
    sched = {
        "params": {"n": 4, "v": 4, "ac_slots_per_finality_slot": 1, "num_slots": 3,
                   "fc_committees_per_subnet_per_slot": 2},
        "subnet_subscribers": [],
        "finality_subscribers": [[0, 1, 2, 3]],
        "finality_subnet_of": [0, 0, 0, 0],
        "finality_round_of": [0, 0, 0, 0],
        "validator_counts": [1, 1, 1, 1],
        "slots": [
            {"slot": s, "proposer": 0, "committees": [], "subnet_of": [],
             "finality_attestation_buckets": [[0, 1, 0, 1]], "finality_aggregators": aggs}
            for s in range(3)
        ],
    }
    if pq is not None:
        sched["run"] = {"pq": pq}
    return sched


def test_equivalence_inclusion(tmp_path, capsys):
    """Slot 0: val 3 is in no aggregate; block 1 includes both committees. Slot 1 votes slot 0's
    block (origin 0); block 2 includes host 3's full committee-0 aggregate, not host 1's. Slot 2's
    block would be slot 3: not covered."""
    lines = [
        *[_fc_vote(0, v, -1, 1000) for v in range(4)],
        _fc_agg(0, 0, 1, "Aw==", 9000),  # vals 0, 2
        _fc_agg(0, 1, 2, "AQ==", 9000),  # val 1
        _include(0, 1, 9, 0, 0, 1),
        _include(0, 1, 9, 0, 1, 2),
        *[_fc_vote(1, v, 0, 13_000) for v in range(4)],
        _fc_agg(1, 0, 1, "AQ==", 21_000),
        _fc_agg(1, 0, 3, "Aw==", 21_000),
        _fc_agg(1, 1, 2, "Aw==", 21_000),
        _include(0, 2, 9, 1, 0, 3),
        _include(0, 2, 9, 1, 1, 2),
        *[_fc_vote(2, v, 0, 25_000) for v in range(4)],
    ]
    run = _write_run(tmp_path, 4, lines, schedule=_inclusion_schedule(), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    fc = raw["inclusion"]["finality_attestations"]
    assert fc["delay"] == 1 and fc["not_covered"] == [2]
    assert [(r["slot"], r["block"], r["published"], r["aggregated"], r["included"],
             r["included_voted_block"]) for r in fc["slots"]] == [(0, 1, 4, 3, 3, 0),
                                                                    (1, 2, 4, 4, 4, 4)]
    assert (fc["published"], fc["aggregated"], fc["included"]) == (8, 7, 7)


def test_equivalence_inclusion_merged(tmp_path, capsys):
    """pq proof_aggregators, d = 1: block 1 includes node 2's merged aggregate of round 0, which
    merged host 1's committee-0 aggregate (vals 0, 2) and host 2's committee-1 one (val 1)."""
    lines = [
        *[_fc_vote(0, v, -1, 1000) for v in range(4)],
        _fc_agg(0, 0, 1, "Aw==", 9000),
        _fc_agg(0, 1, 2, "AQ==", 9000),
        json.dumps({"msg": "merge", "node": 2, "slot": 0, "committees": 2, "total": 2,
                    "round_start_ns": 0, "start_ns": 9500 * MS, "end_ns": 9700 * MS,
                    "due_ns": 0, "inputs": [[0, 1], [1, 2]]}),
        _include(0, 1, 13, 0, -1, 2),
    ]
    pq = {"enabled": True, "merge_mode": "proof_aggregators", "inclusion_delay_slots": 1}
    run = _write_run(tmp_path, 4, lines, schedule=_inclusion_schedule(pq), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    fc = raw["inclusion"]["finality_attestations"]
    assert [(r["slot"], r["aggregated"], r["included"]) for r in fc["slots"]] == [(0, 3, 3)]


# --- run.only: an unchanged plan, only attestations and/or aggregates on the wire ---

EPOCH_MS = ca.SHADOW_EPOCH_NS // MS
ONLY_FORMS = [["attestations"], ["aggregations"], ["attestations", "aggregations"]]


def test_equivalence_pq_best_aggregates(tmp_path, capsys):
    """pq: nodes drop an aggregate whose bits a seen one contains, so committee 0's 1-bit
    aggregate (host 3) reaches only node 0, and that is no loss: every node holds host 1's 2-bit
    one. Committee 1's only aggregate (host 2) never reaches node 3: the one real loss."""
    lines = [
        *[_fc_vote(0, v, -1, 1000) for v in range(4)],
        _fc_agg(0, 0, 1, "Aw==", 9000),
        _fc_agg(0, 0, 3, "AQ==", 9010),
        _fc_agg(0, 1, 2, "AQ==", 9000),
        _arr(0, 9, 0, 0, 1, -1, 9100),
        _arr(2, 9, 0, 0, 1, -1, 9200),
        _arr(3, 9, 0, 0, 1, -1, 9300),
        _arr(0, 9, 0, 0, 3, -1, 9050),
        _arr(0, 9, 0, 1, 2, -1, 9050),
        _arr(1, 9, 0, 1, 2, -1, 9150),
    ]
    pq = {"enabled": True, "merge_mode": "proposer", "inclusion_delay_slots": 1}
    run = _write_run(tmp_path, 4, lines, schedule=_inclusion_schedule(pq), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    best = raw["kinds"]["finality_aggregates"]["best"]
    assert (best["expected"], best["held"], best["missing"]) == (8, 7, 1)
    assert best["missing_examples"] == [[3, 0, 1]]
    assert best["cdf_ms"]["p100"] == 300.0
    assert not raw["kinds"]["finality_aggregates"]["ok"] and raw["result"] == "FAIL"


def test_equivalence_pq_without_superset(tmp_path, capsys):
    """pq.superset_aggregates off: every aggregate must reach every node, so the per-aggregate
    check decides, and there is no best section."""
    lines = [
        *[_fc_vote(0, v, -1, 1000) for v in range(4)],
        _fc_agg(0, 0, 1, "Aw==", 9000),
        _arr(0, 9, 0, 0, 1, -1, 9100),
    ]
    pq = {"enabled": True, "merge_mode": "proposer", "inclusion_delay_slots": 1,
          "superset_aggregates": False}
    run = _write_run(tmp_path, 4, lines, schedule=_inclusion_schedule(pq), supernodes={0})
    raw = _assert_equivalent(run, capsys)
    assert "best" not in raw["kinds"]["finality_aggregates"]
    assert not raw["kinds"]["finality_aggregates"]["ok"]


def _at(slot, ms):
    """ms into a slot on the Shadow clock: startup 1 s, 12 s slots (_only_run)."""
    return EPOCH_MS + 1000 + slot * 12_000 + ms


def _only_run(only, **decoupled):
    """A run section with `only`, pq (so a full run would report merges) and, given decoupled
    knobs, decoupled consensus."""
    return {"only": only, "startup_seconds": 1, "slot_duration_seconds": 12,
            "assumed_participation": 1.0,
            "pq": {"enabled": True, "merge_mode": "proof_aggregators", "inclusion_delay_slots": 1},
            "decoupled_consensus": {"enabled": bool(decoupled), **decoupled}}


def _assert_only(raw, out, kinds):
    assert raw["result"] == "OK" and "RESULT: OK" in out
    assert set(raw["kinds"]) == kinds
    assert "merges" not in raw and "merges (" not in out
    assert raw["proposer_guard"]["ok"]
    assert "not covered" not in out


def _legacy_only_schedule(only):
    """_classic_schedule with seats: committee 0 (subnet 0) = vals 10, 11 on nodes 0, 1;
    committee 1 (subnet 1) = vals 12, 13 on nodes 2, 3. The plan keeps the block-coupled draws
    (proposer, columns, sync, proof aggregators) that run.only keeps off the wire."""
    def seat(val, subnet, pos):
        return {"node": val % 5, "val": val, "subnet": subnet, "position": pos}

    sched = _classic_schedule()
    sched["params"]["num_slots"] = 2
    sched["run"] = _only_run(only)
    for sp in sched["slots"]:
        sp["committees"] = [[seat(10, 0, 0), seat(11, 0, 1)], [seat(12, 1, 0), seat(13, 1, 1)]]
        sp["proof_aggregators"] = [4]
    return sched


def _legacy_only_lines(only):
    """Every seat attests at the attestation deadline (4 s), voting the prior head, to its subnet's
    other subscribers. Every planned aggregator (slot 0: 1, 3; slot 1: 2, 4) publishes at 8 s to
    every other node; slot 0's committee-1 aggregate lacks val 12 (bits 0b10)."""
    subs = {0: (1, 2), 1: (3, 4)}
    bits = {(0, 0): "Aw==", (0, 1): "Ag==", (1, 0): "Aw==", (1, 1): "Aw=="}
    lines = []
    for sp in _classic_schedule()["slots"]:
        s = sp["slot"]
        if "attestations" in only:
            for val, subnet in ((10, 0), (11, 0), (12, 1), (13, 1)):
                o = val % 5
                lines.append(_pub(2, s, subnet, val, o, _at(s, 4000)))
                lines += [_arr(i, 2, s, subnet, val, o, _at(s, 4100 + i))
                          for i in subs[subnet] if i != o]
        if "aggregations" in only:
            for subnet, (agg,) in enumerate(sp["aggregators"]):
                lines.append(_fc_agg(s, subnet, agg, bits[(s, subnet)], _at(s, 8000), kind=3))
                lines += [_arr(i, 3, s, subnet, agg, -1, _at(s, 8100 + i))
                          for i in range(5) if i != agg]
    return lines


@pytest.mark.parametrize("only", ONLY_FORMS)
def test_equivalence_only_legacy(tmp_path, capsys, only):
    """Legacy run.only: no block-shaped, column, sync or merged section, no merges, no FAIL for the
    unpublished blocks. With both stages the inclusion report ends at the aggregates (7 of 8);
    with one it has no chain (no bits, or no attestation)."""
    run = _write_run(tmp_path, 5, _legacy_only_lines(only), schedule=_legacy_only_schedule(only),
                     supernodes={0})
    raw, out = _equivalent(run, capsys)
    on = {"attestations": "attestations", "aggregations": "aggregates"}
    _assert_only(raw, out, {on[o] for o in only})
    if "attestations" in only:
        assert raw["kinds"]["attestations"]["fraction_voted_block"] == 0.0
    if only == ["attestations", "aggregations"]:
        assert raw["inclusion"] == {"attestations": {
            "slots": [{"slot": 0, "published": 4, "aggregated": 3},
                      {"slot": 1, "published": 4, "aggregated": 4}],
            "published": 8, "aggregated": 7}}
        assert ("inclusion (attestations): published 8, aggregated 7 (0.875); "
                "no block on the wire") in out
    else:
        assert "inclusion" not in raw


def _decoupled_only_schedule(only):
    """n=4, V=8 (node i hosts vals 2i, 2i+1), k=1, stagger on: subnet 0 = vals 0-3 (members 0, 1),
    subnet 1 = vals 4-7 (members 2, 3). Aggregator hosts: slot 0 → 1 (subnet 0), 3 (subnet 1);
    slot 1 → 0, 2. The aggregation deadline is 75 % of the 12 s slot: 9 s in. The plan keeps the
    block-coupled draws (AC voters, proof aggregators) that run.only keeps off the wire."""
    def ref(val, subnet, pos=0):
        return {"node": val // 2, "val": val, "subnet": subnet, "position": pos}

    aggs = {0: (2, 6), 1: (0, 4)}
    return {
        "params": {"n": 4, "v": 8, "ac_slots_per_finality_slot": 1, "num_slots": 2},
        "run": _only_run(only, fc_attestation_stagger=True, fc_attestation_stagger_step_ms=2000,
                         round_aggregation_fraction=75),
        "subnet_subscribers": [],
        "finality_subscribers": [[0, 1], [2, 3]],
        "finality_subnet_of": [0, 0, 0, 0, 1, 1, 1, 1],
        "finality_round_of": [0] * 8,
        "validator_counts": [2, 2, 2, 2],
        "slots": [
            {"slot": s, "proposer": 0, "committees": [], "subnet_of": [], "aggregators": [],
             "ac_voters": [ref(1, 0), ref(5, 0, 1)],
             "finality_attestation_buckets": [[0, 1, 2, 3], [3, 2, 1, 0]],
             "finality_aggregators": [[ref(aggs[s][0], 0)], [ref(aggs[s][1], 1)]],
             "proof_aggregators": [3]}
            for s in (0, 1)
        ],
    }


# (slot, val) -> ms into the slot its attestation reaches the aggregator host; else publish + 100
_LATE = {(0, 1): 9001, (1, 2): 9000, (1, 3): 9001, (1, 6): 9500, (1, 7): 9500}


def _decoupled_only_lines(only):
    """Each val attests every slot at its stagger bucket · 2 s, to its subnet's other member (the
    required set: the aggregator hosts are members). Each planned host publishes its aggregate at
    9.5 s, past the configured deadline, to every other node."""
    buckets = [0, 1, 2, 3, 3, 2, 1, 0]
    bits = {(0, 0): "DQ==", (0, 1): "Dw==", (1, 0): "Bw==", (1, 1): "Aw=="}
    hosts = {0: (1, 3), 1: (0, 2)}
    lines = []
    for s in (0, 1):
        if "attestations" in only:
            for val in range(8):
                host, subnet = val // 2, val // 4
                mate = ({0, 1} if subnet == 0 else {2, 3}) - {host}
                t = buckets[val] * 2000
                lines.append(_pub(8, s, subnet, val, host, _at(s, t)))
                lines += [_arr(i, 8, s, subnet, val, host, _at(s, _LATE.get((s, val), t + 100)))
                          for i in mate]
        if "aggregations" in only:
            for subnet, host in enumerate(hosts[s]):
                lines.append(_fc_agg(s, subnet, host, bits[(s, subnet)], _at(s, 9500)))
                lines += [_arr(i, 9, s, subnet, host, -1, _at(s, 9600 + i))
                          for i in range(4) if i != host]
    return lines


@pytest.mark.parametrize("only", ONLY_FORMS)
def test_equivalence_only_decoupled(tmp_path, capsys, only):
    """Decoupled run.only (stagger on): no AC vote, merged aggregate or merge. Coverage at the
    aggregation deadline, by hand: with no aggregate on the wire the deadline is configured,
    1 s + slot · 12 s + 9 s, and each cell counts the attestations of the other host of its
    subnet. Slot 0: host 1 gets val 0 at 100 ms and val 1 at 9001 ms ⇒ 0.5; host 3 gets vals 4, 5
    early ⇒ 1.0. Slot 1: host 0 gets val 2 at 9000 ms (on time) and val 3 at 9001 ⇒ 0.5; host 2
    gets vals 6, 7 at 9.5 s ⇒ 0.0. With aggregates on the wire the deadline is observed, their
    9.5 s publish ⇒ all 1.0."""
    run = _write_run(tmp_path, 4, _decoupled_only_lines(only),
                     schedule=_decoupled_only_schedule(only), supernodes={0})
    raw, out = _equivalent(run, capsys)
    on = {"attestations": "finality_attestations", "aggregations": "finality_aggregates"}
    _assert_only(raw, out, {on[o] for o in only})
    if only == ["attestations"]:
        assert raw["kinds"]["finality_attestations"]["coverage_at_deadline"] == {
            "0": {"0": 0.5, "1": 1.0}, "1": {"0": 0.5, "1": 0.0}}
        assert "    slot 1: subnet 0: 0.500  subnet 1: 0.000" in out
    if only == ["attestations", "aggregations"]:
        assert raw["kinds"]["finality_attestations"]["coverage_at_deadline"] == {
            "0": {"0": 1.0, "1": 1.0}, "1": {"0": 1.0, "1": 1.0}}
        assert raw["inclusion"] == {"finality_attestations": {
            "slots": [{"slot": 0, "published": 8, "aggregated": 7},
                      {"slot": 1, "published": 8, "aggregated": 5}],
            "published": 16, "aggregated": 12}}
    else:
        assert "inclusion" not in raw
    if only == ["aggregations"]:
        assert "coverage" not in out


def test_equivalence_only_fc_committees_deadline(tmp_path, capsys):
    """[attestations] with FC committees (X = 2, D = 9000 ms): committee 0 (vals 0, 2; hosts 1, 3)
    attests at 0 and is due at floor(1 · D / 2) = 4500 ms; committee 1 (vals 1, 3; host 2) attests
    at 4500 and is due at floor(2 · D / 2) = 9000 ms. Val 2 reaches host 3 at 4501 ms ⇒ committee 0
    at 3/4; vals 1, 3 reach host 2 at 8000 and 9000 ms ⇒ committee 1 at 1.0."""
    sched = _inclusion_schedule()
    sched["run"] = _only_run(["attestations"], fc_committees_per_subnet_per_slot=2,
                             round_aggregation_fraction=75)
    late = {(2, 3): 4501, (1, 2): 8000, (3, 2): 9000}  # (val, node) -> ms into slot 0
    lines = []
    for val in range(4):
        t = 0 if val % 2 == 0 else 4500
        lines.append(_fc_vote(0, val, -1, _at(0, t)))
        lines += [_arr(i, 8, 0, 0, val, val, _at(0, late.get((val, i), t + 100)))
                  for i in range(4) if i != val]
    raw, out = _equivalent(_write_run(tmp_path, 4, lines, schedule=sched, supernodes={0}), capsys)
    _assert_only(raw, out, {"finality_attestations"})
    assert raw["kinds"]["finality_attestations"]["coverage_at_deadline"] == {
        "0": {"0": 0.75, "1": 1.0}}
    assert "inclusion" not in raw


@pytest.mark.parametrize("only", [None, []])
def test_equivalence_only_empty_is_full(tmp_path, capsys, only):
    """only null or empty is a full run: the report of the run without the key."""
    reports = []
    for name, sched in (("absent", _legacy_only_schedule(None)),
                        ("set", _legacy_only_schedule(only))):
        if name == "absent":
            del sched["run"]["only"]
        run = _write_run(tmp_path / name, 5, _legacy_only_lines(["attestations", "aggregations"]),
                         schedule=sched, supernodes={0})
        raw, _out = _equivalent(run, capsys)
        reports.append({k: v for k, v in raw.items() if k != "run_dir"})
    assert reports[0] == reports[1]
    assert {"blocks", "columns", "sync_messages", "merged_aggregates"} <= set(reports[0]["kinds"])
    assert "merges" in reports[0] and reports[0]["inclusion"]["attestations"]["delay"] == 1
