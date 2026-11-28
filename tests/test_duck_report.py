"""Equivalence tests: the DuckDB parquet path (analysis/duck_report.py) must produce the
EXACT report dict of the reference implementation (check_arrivals.build_report) on the
same run. Two synthetic runs cover every kind and every loss structure (missing, leaked,
duplicate, publisher drop), plus per-slot CDFs, vote fractions, coverage-at-deadline,
validator skew, and the proposer guard. Extend these fixtures whenever either path grows
a new report field."""

import json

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


def _assert_equivalent(run_dir, capsys):
    """Both paths on one run: identical report dicts (and analysis.json contents)."""
    to_parquet.convert(run_dir)
    raw = ca.build_report(run_dir)
    raw_json = (run_dir / "analysis.json").read_text()
    capsys.readouterr()
    duck = duck_report.build_report(run_dir, run_dir / "parquet")
    assert duck == raw
    assert (run_dir / "analysis.json").read_text() == raw_json
    return raw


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


def _fc_agg(slot, committee, aggregator, bits, t_ms):
    return json.dumps(
        {"msg": "publish", "kind": 9, "slot": slot, "subnet": committee, "attester": aggregator,
         "origin": -1, "voted_origin": -1, "t_ns": t_ms * MS, "bits": bits}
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
