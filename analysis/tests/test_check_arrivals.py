"""TDD for the arrival check/CDF core: parse slog JSON events → verify receipt.

Blocks (kind=1) must reach every node; attestations (kind=2) must reach exactly their
subnet's subscribers and nobody else (missing/leaked/duplicate all fail).
"""

import json

from analysis import check_arrivals as ca

MS = 1_000_000  # ns per ms


def _pub(slot, origin, t_ms):
    return (
        f'{{"msg":"publish","kind":1,"slot":{slot},"subnet":-1,"attester":-1,'
        f'"origin":{origin},"voted_origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _arr(node, slot, origin, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":1,"slot":{slot},"subnet":-1,'
        f'"attester":-1,"origin":{origin},"t_ns":{t_ms * MS}}}'
    )


def _apub(slot, subnet, attester, origin, t_ms, voted):
    return (
        f'{{"msg":"publish","kind":2,"slot":{slot},"subnet":{subnet},"attester":{attester},'
        f'"origin":{origin},"voted_origin":{0 if voted else -1},"t_ns":{t_ms * MS}}}'
    )


def _aarr(node, slot, subnet, attester, origin, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":2,"slot":{slot},"subnet":{subnet},'
        f'"attester":{attester},"origin":{origin},"t_ns":{t_ms * MS}}}'
    )


def test_block_full_receipt_and_delays():
    lines = [
        _pub(0, 0, 0),
        _arr(1, 0, 0, 500),
        _arr(2, 0, 0, 1000),
        '{"msg":"peers connected","node":0}',  # unrelated line is ignored
    ]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze(pubs, arrs, node_nums={0, 1, 2})
    assert res.arrivals == 2
    assert res.expected == 2
    assert res.missing == []
    assert res.duplicates == []
    assert res.delays_ms == [500.0, 1000.0]
    assert res.ok


def test_attestation_full_coverage_ok():
    # attester val 5 on node 0 publishes subnet 3; subscribers {1,2} both receive.
    subs = {3: {1, 2}}
    lines = [_apub(0, 3, 5, 0, 0, True), _aarr(1, 0, 3, 5, 0, 200), _aarr(2, 0, 3, 5, 0, 250)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_attestations(pubs, arrs, subs)
    assert res.expected == 2
    assert res.arrivals == 2
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok
    assert res.fraction_voted_block == 1.0


def test_percentile_nearest_rank():
    delays = [float(x) for x in range(1, 101)]
    assert ca.percentile(delays, 50) == 50.0
    assert ca.percentile(delays, 99) == 99.0
    assert ca.percentile(delays, 100) == 100.0


def test_cdf_summary():
    delays = [float(x) for x in range(1, 101)]
    assert ca.cdf(delays) == {"count": 100, "p50": 50.0, "p90": 90.0, "p99": 99.0, "p100": 100.0}


def test_delays_from_csv_filters_by_kind(tmp_path):
    # Matches Recorder.WriteCSV: node,slot,kind,subnet,attester,delay_ms,voted_origin.
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,1,-1,-1,500,-1\n"  # block
        "2,0,1,-1,-1,1000,-1\n"  # block
        "3,0,2,4,7,40,0\n"  # attestation — excluded from the block CDF
    )
    assert ca.delays_from_csv(csv_path) == [500.0, 1000.0]
    assert ca.delays_from_csv(csv_path, kind=ca.ATTEST_KIND) == [40.0]


# schedule.json shape the simnet CSV check joins against: subscribers per subnet + the draw.
def _committee(subnet_subscribers, committees):
    return {
        "subnet_subscribers": subnet_subscribers,
        "slots": [{"slot": 0, "committees": committees, "subnet_of": list(range(len(committees)))}],
    }


def test_analyze_attestations_csv_coverage_ok(tmp_path):
    # attester val 5 on node 0 publishes subnet 0; subscribers {1,2} both receive.
    data = _committee([[1, 2]], [[{"node": 0, "val": 5, "subnet": 0, "position": 0}]])
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,2,0,5,40,0\n"
        "2,0,2,0,5,55,0\n"
    )
    res = ca.analyze_attestations_csv(csv_path, data)
    assert res.expected == 2 and res.arrivals == 2
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok and res.fraction_voted_block == 1.0


def test_check_proposers_flags_non_supernode():
    # Every scheduled proposer must be a supernode.
    assert ca.check_proposers([2, 3], {2, 3, 5}) == []
    bad = ca.check_proposers([2, 4], {2, 3, 5})
    assert len(bad) == 1 and "proposer 4" in bad[0]


def test_check_proposers_without_supernodes():
    assert ca.check_proposers([4, 7], set()) == []
    assert ca.check_proposers([4, 7], set(), block_origins={0: 4, 1: 9}) != []


def test_check_proposers_flags_origin_off_schedule():
    # When per-slot block origins are known (the Shadow event path), each block must be
    # published by its slot's scheduled proposer.
    bad = ca.check_proposers([2, 3], {2, 3, 9}, block_origins={0: 2, 1: 9})
    assert len(bad) == 1 and "slot 1" in bad[0]


def test_block_origins_include_the_consensus_block():
    pubs = {(ca.BLOCK_KIND, 0, -1, -1, 2): (0, True),
            (ca.CONSENSUS_BLOCK_KIND, 1, -1, -1, 3): (0, True),
            (ca.EXECUTION_PAYLOAD_KIND, 1, -1, -1, 4): (0, True)}
    assert ca.block_origins(pubs) == {0: 2, 1: 3}


def test_load_proposers_and_supernodes(tmp_path):
    (tmp_path / "schedule.json").write_text(
        '{"subnet_subscribers": [], "slots": ['
        '{"slot":0,"committees":[],"subnet_of":[],"proposer":2},'
        '{"slot":1,"committees":[],"subnet_of":[],"proposer":3}]}'
    )
    (tmp_path / "topology.json").write_text(
        '{"nodes":['
        '{"num":0,"upload_bw_mbps":25,"download_bw_mbps":50,"country":"x"},'
        '{"num":2,"upload_bw_mbps":1024,"download_bw_mbps":1024,"country":"x"},'
        '{"num":3,"upload_bw_mbps":1024,"download_bw_mbps":1024,"country":"x"}],'
        '"edges":[]}'
    )
    assert ca.load_proposers(tmp_path) == [2, 3]
    assert ca.load_supernodes(tmp_path) == {2, 3}
    assert ca.check_proposers(ca.load_proposers(tmp_path), ca.load_supernodes(tmp_path)) == []
    flagged = tmp_path / "flagged"
    flagged.mkdir()
    (flagged / "topology.json").write_text(
        '{"nodes":['
        '{"num":0,"upload_bw_mbps":50,"download_bw_mbps":50,"country":"x","supernode":false},'
        '{"num":1,"upload_bw_mbps":500,"download_bw_mbps":500,"country":"x","supernode":true}],'
        '"edges":[]}'
    )
    assert ca.load_supernodes(flagged) == {1}
    empty = tmp_path / "empty"
    empty.mkdir()
    assert ca.load_proposers(empty) is None  # no schedule.json
    assert ca.load_supernodes(empty) is None  # no topology.json


def test_analyze_attestations_csv_detects_missing_and_leak(tmp_path):
    data = _committee([[1, 2]], [[{"node": 0, "val": 5, "subnet": 0, "position": 0}]])
    csv_path = tmp_path / "a.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,2,0,5,40,0\n"  # node 2 (a subscriber) never receives -> missing
        "9,0,2,0,5,40,0\n"  # node 9 is not a subscriber -> leak
    )
    res = ca.analyze_attestations_csv(csv_path, data)
    assert res.missing == [(2, 0, 0, 5, 0)]
    assert res.leaked == [(9, 0, 0, 5, 0)]
    assert not res.ok


# --- aggregates (kind=3, global topic, distinct per aggregator) ----------------
#
# Each aggregator publishes ONE distinct aggregate (signed with its key; the aggregator is
# carried in the attester field). It must reach every node EXCEPT that aggregator, exactly
# once — the aggregates are NOT deduped. Expected = Σ_c |A_c|·(N − 1).


def _garr(node, slot, subnet, aggregator, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":3,"slot":{slot},"subnet":{subnet},'
        f'"attester":{aggregator},"origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _committee_agg(n, aggregators):
    c = len(aggregators)
    return {
        "params": {"n": n},
        "subnet_subscribers": [[] for _ in range(c)],
        "slots": [{
            "slot": 0,
            "committees": [[] for _ in range(c)],
            "subnet_of": list(range(c)),
            "aggregators": aggregators,
        }],
    }


def test_aggregate_detects_duplicate():
    data = _committee_agg(4, [[0]])
    lines = [_garr(1, 0, 0, 0, 900), _garr(1, 0, 0, 0, 910), _garr(2, 0, 0, 0, 900), _garr(3, 0, 0, 0, 950)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_aggregates(pubs, arrs, data)
    assert res.duplicates == [(1, 0, 0, 0)]
    assert not res.ok


def test_analyze_aggregates_csv_coverage_ok(tmp_path):
    # simnet CSV path (kind=3, attester column carries the aggregator, no origin column).
    data = _committee_agg(4, [[0, 1]])
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for agg in (0, 1):
        for node in sorted(set(range(4)) - {agg}):
            rows.append(f"{node},0,3,0,{agg},90,-1")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_aggregates_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def _cpub(slot, col, origin, t_ms):
    return (
        f'{{"msg":"publish","kind":4,"slot":{slot},"subnet":{col},"attester":-1,'
        f'"origin":{origin},"voted_origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _carr(node, slot, col, origin, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":4,"slot":{slot},"subnet":{col},'
        f'"attester":-1,"origin":{origin},"t_ns":{t_ms * MS}}}'
    )


def test_column_full_coverage_ok():
    # column 0, proposer 0; custodiers {0,1,2}; reaches {1,2}.
    custodiers = {0: {0, 1, 2}}
    lines = [_cpub(0, 0, 0, 0), _carr(1, 0, 0, 0, 100), _carr(2, 0, 0, 0, 150)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_columns(pubs, arrs, custodiers)
    assert res.expected == 2 and res.arrivals == 2 and res.published == 1
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def _committee_col(column_subscribers, proposer=0):
    return {
        "params": {"n": 4},
        "subnet_subscribers": [],
        "num_columns": len(column_subscribers),
        "column_subscribers": column_subscribers,
        "slots": [{"slot": 0, "committees": [], "subnet_of": [], "proposer": proposer}],
    }


def test_analyze_columns_csv_coverage_ok(tmp_path):
    data = _committee_col([[0, 1, 2]], proposer=0)
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,4,0,-1,40,-1\n"
        "2,0,4,0,-1,55,-1\n"
    )
    res = ca.analyze_columns_csv(csv_path, data)
    assert res.expected == 2 and res.arrivals == 2 and res.published == 1
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def test_analyze_columns_csv_detects_missing_and_leak(tmp_path):
    data = _committee_col([[0, 1, 2]], proposer=0)
    csv_path = tmp_path / "a.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,4,0,-1,40,-1\n"  # node 2 (a custodier) never receives -> missing
        "9,0,4,0,-1,40,-1\n"  # node 9 not a custodier -> leak
    )
    res = ca.analyze_columns_csv(csv_path, data)
    assert res.missing == [(2, 0, 0, 0)]
    assert res.leaked == [(9, 0, 0, 0)]
    assert not res.ok


# --- sync messages (kind=5, per-subnet, the member in the attester field) -------
#
# Each member publishes ONE message on its subnet (member in the attester field, origin -1, like
# an aggregate). It must reach exactly subscribers(subnet) \ {member} — missing/leaked/duplicate
# all fail. The publish carries the head vote (fraction_voted_head, the sync analogue of
# fraction_voted_block).


def _spub(slot, subnet, member, t_ms, voted):
    return (
        f'{{"msg":"publish","kind":5,"slot":{slot},"subnet":{subnet},"attester":{member},'
        f'"origin":-1,"voted_origin":{0 if voted else -1},"t_ns":{t_ms * MS}}}'
    )


def _sarr(node, slot, subnet, member, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":5,"slot":{slot},"subnet":{subnet},'
        f'"attester":{member},"origin":-1,"t_ns":{t_ms * MS}}}'
    )


def test_sync_message_full_coverage_ok():
    # subnet 0 members {1,2,3}; member 1 publishes, reaches {2,3}.
    subs = {0: {1, 2, 3}}
    lines = [_spub(0, 0, 1, 0, True), _sarr(2, 0, 0, 1, 200), _sarr(3, 0, 0, 1, 250)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_sync_messages(pubs, arrs, subs)
    assert res.expected == 2 and res.arrivals == 2
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok and res.fraction_voted_head == 1.0


def test_sync_message_detects_missing():
    subs = {0: {1, 2, 3}}
    lines = [_spub(0, 0, 1, 0, True), _sarr(2, 0, 0, 1, 200)]  # member 3 missing
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_sync_messages(pubs, arrs, subs)
    assert res.missing == [(3, 0, 0, 1)]
    assert not res.ok


def test_sync_message_detects_leak():
    # node 9 is not a member of subnet 0 — receiving the message is a leak.
    subs = {0: {1, 2, 3}}
    lines = [_spub(0, 0, 1, 0, True), _sarr(2, 0, 0, 1, 200), _sarr(3, 0, 0, 1, 200), _sarr(9, 0, 0, 1, 200)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_sync_messages(pubs, arrs, subs)
    assert res.leaked == [(9, 0, 0, 1)]
    assert not res.ok


def test_sync_message_fraction_voted_head():
    subs = {0: set()}  # publish-side fraction only
    lines = [_spub(0, 0, 1, 0, True), _spub(0, 0, 2, 0, True), _spub(0, 0, 3, 0, False)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_sync_messages(pubs, arrs, subs)
    assert res.published == 3
    assert abs(res.fraction_voted_head - 2 / 3) < 1e-9


def _sync_committee(sync_subscribers, slots=1):
    return {
        "params": {"n": 4},
        "subnet_subscribers": [],
        "sync_subscribers": sync_subscribers,
        "slots": [{"slot": s, "committees": [], "subnet_of": []} for s in range(slots)],
    }


def test_analyze_sync_messages_csv_coverage_ok(tmp_path):
    data = _sync_committee([[1, 2, 3]])  # subnet 0 members {1,2,3}
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for member in (1, 2, 3):  # each member's message reaches the other two
        for node in sorted({1, 2, 3} - {member}):
            rows.append(f"{node},0,5,0,{member},40,0")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_sync_messages_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6  # 3 members × 2
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok and res.fraction_voted_head == 1.0


def test_analyze_sync_messages_csv_detects_missing_and_leak(tmp_path):
    data = _sync_committee([[1, 2, 3]])
    csv_path = tmp_path / "a.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,5,0,1,40,0\n"  # member 1's message reaches only 2 (member 3 missing)
        "9,0,5,0,1,40,0\n"  # node 9 not a member -> leak
    )
    res = ca.analyze_sync_messages_csv(csv_path, data)
    assert (3, 0, 0, 1) in res.missing  # member 1 -> 3 missing
    assert res.leaked == [(9, 0, 0, 1)]
    assert not res.ok


# --- sync contributions (kind=6, global topic, distinct per aggregator) ---------
#
# Each aggregator publishes ONE distinct contribution (the aggregator in the attester field). It
# must reach every node EXCEPT that aggregator, exactly once. sync_aggregators is indexed by
# subnet directly. Expected = Σ_subnet |A|·(N − 1) — the same shape as aggregates.


def _scarr(node, slot, subnet, aggregator, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":6,"slot":{slot},"subnet":{subnet},'
        f'"attester":{aggregator},"origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _sync_committee_agg(n, sync_aggregators):
    return {
        "params": {"n": n},
        "subnet_subscribers": [],
        "sync_subscribers": [[] for _ in sync_aggregators],
        "slots": [{"slot": 0, "committees": [], "subnet_of": [], "sync_aggregators": sync_aggregators}],
    }


def test_sync_contribution_two_subnets():
    # subnet 0 aggregators {0,1}, subnet 1 aggregators {3,4}, N=6 ⇒ 4·(6−1)=20, published 4.
    data = _sync_committee_agg(6, [[0, 1], [3, 4]])
    lines = [
        _scarr(node, 0, sub, agg, 900)
        for sub, aggs in enumerate([[0, 1], [3, 4]])
        for agg in aggs
        for node in set(range(6)) - {agg}
    ]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_sync_contributions(pubs, arrs, data)
    assert res.expected == 20 and res.arrivals == 20 and res.published == 4
    assert res.ok


def test_analyze_sync_contributions_csv_coverage_ok(tmp_path):
    data = _sync_committee_agg(4, [[0, 1]])
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for agg in (0, 1):
        for node in sorted(set(range(4)) - {agg}):
            rows.append(f"{node},0,6,0,{agg},90,-1")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_sync_contributions_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6 and res.ok


# --- AC votes (kind=7, global topic, distinct per (val, publisher), DA-gated vote) -----
#
# Each VRF-selected validator publishes ONE availability-chain vote on the single global topic (the
# validator rides the attester field, its host rides origin). It must reach every node EXCEPT its
# publisher, exactly once — like an aggregate, but the publisher (origin) is excluded, not the
# attester. The publish carries the block vote (fraction_voted_block, the AC analogue of an
# attestation's). num_columns/finality membership are irrelevant here.


def _avpub(slot, val, origin, t_ms, voted):
    return (
        f'{{"msg":"publish","kind":7,"slot":{slot},"subnet":-1,"attester":{val},'
        f'"origin":{origin},"voted_origin":{0 if voted else -1},"t_ns":{t_ms * MS}}}'
    )


def _avarr(node, slot, val, origin, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":7,"slot":{slot},"subnet":-1,'
        f'"attester":{val},"origin":{origin},"t_ns":{t_ms * MS}}}'
    )


def _decoupled_ac(n, ac_voters, k=1):
    # ac_voters: list of (val, node) for slot 0. finality_subscribers present so main() would run it.
    return {
        "params": {"n": n, "v": n, "ac_slots_per_finality_slot": k},
        "subnet_subscribers": [],
        "finality_subscribers": [list(range(n))],
        "slots": [{
            "slot": 0, "committees": [], "subnet_of": [], "proposer": 0,
            "ac_voters": [{"node": nd, "val": val, "subnet": 0, "position": i}
                          for i, (val, nd) in enumerate(ac_voters)],
        }],
    }


def _ac_arrivals(slot, ac_voters, n, t_ms=300):
    # Each voter's vote reaches every node except its publisher (origin == its host node).
    return [
        _avarr(node, slot, val, nd, t_ms)
        for val, nd in ac_voters
        for node in set(range(n)) - {nd}
    ]


def test_ac_vote_full_coverage_ok():
    # voters val0@node0, val1@node1, val2@node2, N=4. Each vote reaches every node but its host.
    voters = [(0, 0), (1, 1), (2, 2)]
    data = _decoupled_ac(4, voters)
    lines = [_avpub(0, val, nd, 100, True) for val, nd in voters] + _ac_arrivals(0, voters, 4)
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_ac_votes(pubs, arrs, data)
    assert res.expected == 9 and res.arrivals == 9  # 3 voters × (4−1)
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.published == 3 and res.ok and res.fraction_voted_block == 1.0


def test_analyze_ac_votes_csv_coverage_ok(tmp_path):
    # simnet CSV path (kind=7, attester=val, no origin column — origin comes from ac_voters).
    voters = [(0, 0), (1, 1)]
    data = _decoupled_ac(4, voters)
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for val, nd in voters:
        for node in sorted(set(range(4)) - {nd}):
            rows.append(f"{node},0,7,-1,{val},90,0")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_ac_votes_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok and res.fraction_voted_block == 1.0


def test_analyze_ac_votes_csv_detects_missing_and_leak(tmp_path):
    voters = [(0, 0)]  # single voter val0@node0
    data = _decoupled_ac(4, voters)
    csv_path = tmp_path / "a.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,7,-1,0,90,0\n"  # nodes 2,3 never receive -> missing
        "0,0,7,-1,0,90,0\n"  # node 0 is the publisher -> leak (loopback not skipped)
    )
    res = ca.analyze_ac_votes_csv(csv_path, data)
    assert res.missing == [(2, 0, -1, 0, 0), (3, 0, -1, 0, 0)]
    assert res.leaked == [(0, 0, -1, 0, 0)]
    assert not res.ok


# --- PTC votes (kind=12, ePBS) --------------------------------------------------------
#
# The AC-vote shape retargeted (analyze_ptc_votes delegates to analyze_ac_votes with
# kind=12 / ptc_voters), so the shared machinery is covered by the AC tests above; these
# pin the retargeting itself — kind, schedule key, and the payload-present headline —
# on both the slog and CSV paths.


def _epbs_ptc(n, ptc_voters):
    # ptc_voters: list of (val, node) for slot 0.
    return {
        "params": {"n": n, "v": n, "ptc_size": len(ptc_voters)},
        "subnet_subscribers": [],
        "slots": [{
            "slot": 0, "committees": [], "subnet_of": [], "proposer": 0,
            "ptc_voters": [{"node": nd, "val": val, "subnet": 0, "position": i}
                           for i, (val, nd) in enumerate(ptc_voters)],
        }],
    }


def test_analyze_ptc_votes_csv(tmp_path):
    # simnet CSV path (kind=12; origin recovered from the schedule's ptc_voters draw).
    voters = [(0, 0), (1, 1)]
    data = _epbs_ptc(4, voters)
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for val, nd in voters:
        for node in sorted(set(range(4)) - {nd}):
            rows.append(f"{node},0,12,-1,{val},90,{0 if val == 0 else -1}")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_ptc_votes_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok and res.fraction_voted_block == 0.5


# --- finality attestations (kind=8, per finality-subnet, distinct per (subnet, val)) ----------
#
# Each node emits ONE finality attestation per validator it hosts, on THAT VALIDATOR'S drawn subnet
# (finality_subnet_of; the validator rides the attester field, its host rides origin). It must reach
# exactly finality_subscribers(subnet) ∪ that finality slot's aggregator HOSTS for the subnet
# (subscribed from the pre-join through the aggregation deadline — collecting the attestations is
# their job, so they are REQUIRED) \ {host} — missing/leaked/duplicate all fail. The finality slot
# rides the slot field. Dissemination-only: no voted bool / no fraction column.


def _fattpub(fslot, subnet, val, origin, t_ms):
    return (
        f'{{"msg":"publish","kind":8,"slot":{fslot},"subnet":{subnet},"attester":{val},'
        f'"origin":{origin},"voted_origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _fattarr(node, fslot, subnet, val, origin, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":8,"slot":{fslot},"subnet":{subnet},'
        f'"attester":{val},"origin":{origin},"t_ns":{t_ms * MS}}}'
    )


def _decoupled_fc(n, v, finality_subscribers, finality_subnet_of, k=1, num_slots=1, fc_aggs=None):
    """Every validator in round 0. fc_aggs (indexed by subnet, VALIDATOR ids, hosts val % n) ride
    every slot."""
    slots = []
    for s in range(num_slots):
        sp = {"slot": s, "committees": [], "subnet_of": [], "proposer": 0}
        if fc_aggs is not None:
            sp["finality_aggregators"] = [
                [{"node": val % n, "val": val, "subnet": sub, "position": p}
                 for p, val in enumerate(vals)]
                for sub, vals in enumerate(fc_aggs)
            ]
        slots.append(sp)
    return {
        "params": {"n": n, "v": v, "ac_slots_per_finality_slot": k},
        "subnet_subscribers": [],
        "finality_subscribers": finality_subscribers,
        "finality_subnet_of": finality_subnet_of,
        "finality_round_of": [0] * len(finality_subnet_of),
        "slots": slots,
    }


def test_finality_attestation_full_coverage_ok():
    # subnet 0 members {1,2,3}; val 5 hosted by node 1 publishes, reaches {2,3}.
    data = _decoupled_fc(4, 8, [[1, 2, 3], [0]], [1, 1, 1, 1, 1, 0, 1, 1])
    lines = [_fattpub(0, 0, 5, 1, 0), _fattarr(2, 0, 0, 5, 1, 200), _fattarr(3, 0, 0, 5, 1, 250)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_finality_attestations(pubs, arrs, data)
    assert res.expected == 2 and res.arrivals == 2 and res.published == 1
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def test_analyze_finality_attestations_csv_coverage_ok(tmp_path):
    # 4 nodes, V=4 (val==node), subnet 0 {0,2}, subnet 1 {1,3}; each val drew its host's own subnet.
    # Each attestation reaches its subnet mate. fslot 0 (k=1). Expected = 2 subnets × 2 attestations
    # × 1.
    data = _decoupled_fc(4, 4, [[0, 2], [1, 3]], [0, 1, 0, 1])
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,0,40,-1\n"  # val 0 (host 0) reaches mate 2
        "0,0,8,0,2,40,-1\n"  # val 2 (host 2) reaches mate 0
        "3,0,8,1,1,40,-1\n"  # val 1 (host 1) reaches mate 3
        "1,0,8,1,3,40,-1\n"  # val 3 (host 3) reaches mate 1
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.expected == 4 and res.arrivals == 4 and res.published == 4
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def test_analyze_finality_attestations_csv_with_validator_counts(tmp_path):
    # The Dist seam: validator_counts [2,1,1] ⇒ node0 hosts vals {0,1}, node1 {2}, node2 {3}
    # (contiguous ids, NOT val % N). Vals 0,1,2 drew subnet 0 {0,1}: node0's two attestations reach
    # node1, node1's attestation reaches node0. Val 3 drew subnet 1 {2}, its own host ⇒ 0 arrivals.
    data = _decoupled_fc(3, 4, [[0, 1], [2]], [0, 0, 0, 1])
    data["validator_counts"] = [2, 1, 1]
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "1,0,8,0,0,40,-1\n"  # val 0 (host 0) reaches mate 1
        "1,0,8,0,1,40,-1\n"  # val 1 (ALSO host 0 under counts) reaches mate 1
        "0,0,8,0,2,40,-1\n"  # val 2 (host 1) reaches mate 0
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.expected == 3 and res.arrivals == 3 and res.published == 4
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok
    # Under the uniform fallback the same arrivals would be wrong (val 1 would host on node 1,
    # making its arrival at node 1 a self-receive and val 2's host node 2 — a different plan).
    del data["validator_counts"]
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert not res.ok


def test_analyze_finality_attestations_csv_fanout_and_aggregator_host(tmp_path):
    # Vals 0,1,2 drew subnet 0 {0,2}; val 1's host (node 1) is NOT a member ⇒ its fan-out
    # attestation is expected at BOTH members. The subnet-0 aggregator val is 3, hosted by node 3 —
    # also not a member — so node 3 is an expected AND required receiver of every subnet-0
    # attestation. Val 3 drew subnet 1 {1,3}: its attestation reaches member 1 (host 3 excluded).
    data = _decoupled_fc(4, 4, [[0, 2], [1, 3]], [0, 0, 0, 1], fc_aggs=[[3], []])
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,0,40,-1\n"  # val 0 (host 0, member): mate 2
        "3,0,8,0,0,45,-1\n"  # ... and aggregator host 3 (not a member; required, not a leak)
        "0,0,8,0,1,40,-1\n"  # val 1's fan-out attestation: member 0
        "2,0,8,0,1,40,-1\n"  # ... member 2
        "3,0,8,0,1,45,-1\n"  # ... aggregator host 3
        "0,0,8,0,2,40,-1\n"  # val 2 (host 2, member): mate 0
        "3,0,8,0,2,45,-1\n"  # ... and aggregator host 3
        "1,0,8,1,3,40,-1\n"  # val 3 (host 3): member 1
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.expected == 8 and res.arrivals == 8 and res.published == 4
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok
    # Without the aggregator-host arrivals, each subnet-0 attestation is missing at node 3.
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,0,40,-1\n"
        "0,0,8,0,1,40,-1\n"
        "2,0,8,0,1,40,-1\n"
        "0,0,8,0,2,40,-1\n"
        "1,0,8,1,3,40,-1\n"
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.missing == [(3, 0, 0, 0), (3, 0, 0, 1), (3, 0, 0, 2)]
    assert not res.ok


def test_analyze_finality_attestations_csv_detects_missing_and_leak(tmp_path):
    # subnet 0 {1,2,3}, V=N=4; vals 1,2,3 drew subnet 0, val 0 subnet 1.
    data = _decoupled_fc(4, 4, [[1, 2, 3], [0]], [1, 0, 0, 0])
    csv_path = tmp_path / "a.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,1,40,-1\n"  # val 1 (host 1) reaches only 2 (member 3 missing)
        "9,0,8,0,1,40,-1\n"  # node 9 not a member -> leak
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert (3, 0, 0, 1) in res.missing  # val 1 -> member 3 missing
    assert res.leaked == [(9, 0, 0, 1)]
    assert not res.ok


# --- per-AC-slot rounds (finality_round_of in schedule.json) ----
#
# The slot field carries the AC slot: expected attesters of slot s are the
# validators whose round is s % k, aggregators ride EVERY slot (keyed by it), and the NEXT slot's
# aggregator hosts — pre-joined before slot s's attestations publish — are allowed (not leaks) but
# not required receivers.


def _segregated_fc(n, v, finality_subscribers, finality_subnet_of, finality_round_of, k=2,
                   num_slots=2, slot_aggs=None):
    """slot_aggs[slot] = per-subnet VALIDATOR id lists riding EVERY slot (the per-round draw)."""
    slots = []
    for s in range(num_slots):
        sp = {"slot": s, "committees": [], "subnet_of": [], "proposer": 0}
        if slot_aggs is not None:
            sp["finality_aggregators"] = _fc_agg_refs(n, slot_aggs[s])
        slots.append(sp)
    vprs = [[0] * len(finality_subscribers) for _ in range(k)]
    for r, sub in zip(finality_round_of, finality_subnet_of):
        vprs[r][sub] += 1
    return {
        "params": {"n": n, "v": v, "ac_slots_per_finality_slot": k},
        "subnet_subscribers": [],
        "finality_subscribers": finality_subscribers,
        "finality_subnet_of": finality_subnet_of,
        "finality_round_of": finality_round_of,
        "validators_per_round_subnet": vprs,
        "slots": slots,
    }


def test_segregated_attestation_expected_round_filtered_csv(tmp_path):
    # V=4 (val==host), subnet 0 {0,2}, subnet 1 {1,3}; rounds: vals 0,1 → 0; vals 2,3 → 1. Slot 0
    # expects ONLY round-0 attestations (vals 0,1), slot 1 only round-1 (vals 2,3) — 4 attestations
    # total over the fslot, not 8 (the base analyzer would expect every val every key).
    data = _segregated_fc(4, 4, [[0, 2], [1, 3]], [0, 1, 0, 1], [0, 0, 1, 1])
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,0,40,-1\n"  # slot 0: val 0 (round 0) reaches mate 2
        "3,0,8,1,1,40,-1\n"  # slot 0: val 1 (round 0) reaches mate 3
        "0,1,8,0,2,40,-1\n"  # slot 1: val 2 (round 1) reaches mate 0
        "1,1,8,1,3,40,-1\n"  # slot 1: val 3 (round 1) reaches mate 1
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.expected == 4 and res.arrivals == 4 and res.published == 4
    assert res.missing == [] and res.leaked == [] and res.duplicates == []
    assert res.ok


def test_segregated_attestation_missing_detected_per_slot(tmp_path):
    data = _segregated_fc(4, 4, [[0, 2], [1, 3]], [0, 1, 0, 1], [0, 0, 1, 1])
    csv_path = tmp_path / "simnet_arrivals.csv"
    csv_path.write_text(
        "node,slot,kind,subnet,attester,delay_ms,voted_origin\n"
        "2,0,8,0,0,40,-1\n"
        "3,0,8,1,1,40,-1\n"
        "1,1,8,1,3,40,-1\n"  # val 2's slot-1 attestation never reached member 0
    )
    res = ca.analyze_finality_attestations_csv(csv_path, data)
    assert res.missing == [(0, 1, 0, 2)]
    assert not res.ok


def test_segregated_receivers_aggregator_keyed_by_ac_slot():
    # Subnet 0 members {1,2}; val 0 (host 0, round 0) publishes in slot 0. Slot 0's subnet-0
    # aggregator host 3 is REQUIRED; slot 1's aggregator host 4 pre-joined at slot 0's start, so
    # its arrival is ALLOWED (not a leak) but its absence is no miss; node 5 is a leak.
    data = _segregated_fc(6, 6, [[1, 2], [4, 5]], [0] * 6, [0, 1, 0, 1, 0, 1],
                          slot_aggs=[[[3], []], [[4], []]])
    base = [_fattpub(0, 0, 0, 0, 0), _fattarr(1, 0, 0, 0, 0, 200), _fattarr(2, 0, 0, 0, 0, 200),
            _fattarr(3, 0, 0, 0, 0, 220)]
    pubs, arrs = ca.parse_events(base)
    res = ca.analyze_finality_attestations(pubs, arrs, data)
    assert res.expected == 3 and res.missing == [] and res.leaked == []
    assert res.ok
    # + the next slot's aggregator host: allowed, still ok.
    pubs, arrs = ca.parse_events(base + [_fattarr(4, 0, 0, 0, 0, 230)])
    res = ca.analyze_finality_attestations(pubs, arrs, data)
    assert res.missing == [] and res.leaked == [] and res.ok
    # Without the slot's OWN aggregator host: a miss.
    pubs, arrs = ca.parse_events(base[:-1])
    res = ca.analyze_finality_attestations(pubs, arrs, data)
    assert res.missing == [(3, 0, 0, 0)] and not res.ok
    # An unrelated node: a leak.
    pubs, arrs = ca.parse_events(base + [_fattarr(5, 0, 0, 0, 0, 230)])
    res = ca.analyze_finality_attestations(pubs, arrs, data)
    assert res.leaked == [(5, 0, 0, 0)] and not res.ok


def test_finality_coverage_at_deadline_segregated():
    # Subnet 0 members {1,2}; slot 0's subnet-0 aggregator host is 3, publishing its aggregate at
    # 8000ms. Attestation of val 0 reaches host 3 at 2000ms (covered); attestation of val 2 reaches
    # it at 9000ms (after the deadline — counted published, not covered) ⇒ coverage 0.5 for (0, 0).
    data = _segregated_fc(6, 6, [[1, 2], [4, 5]], [0] * 6, [0, 1, 0, 1, 0, 1],
                          slot_aggs=[[[3], []], [[3], []]])
    lines = [
        _fattpub(0, 0, 0, 0, 1000), _fattarr(3, 0, 0, 0, 0, 2000),
        _fattpub(0, 0, 2, 2, 1000), _fattarr(3, 0, 0, 2, 2, 9000),
        _fapub(0, 0, 3, 8000),
        # Slot 1 (round 1): val 4's attestation reaches host 3 in time ⇒ coverage 1.0 for (1, 0).
        _fattpub(1, 0, 4, 4, 13000), _fattarr(3, 1, 0, 4, 4, 14000),
        _fapub(1, 0, 3, 20000),
    ]
    pubs, arrs = ca.parse_events(lines)
    cov = ca.finality_coverage_at_deadline(pubs, arrs, data)
    assert cov[(0, 0)] == 0.5
    assert cov[(1, 0)] == 1.0
    assert (0, 1) not in cov  # subnet 1 published no aggregate: no deadline to measure against


def test_finality_coverage_at_deadline_excludes_self_and_base_mode():
    # Base mode (keyed by fslot): the aggregator host IS an attestation's publisher — that pair is
    # excluded (an attestation is not expected back at its own publisher), so coverage is over the
    # other attestation only.
    data = _decoupled_fc(4, 4, [[1, 2]], [0, 0, 0, 0], k=2, num_slots=2, fc_aggs=[[3]])
    lines = [
        _fattpub(0, 0, 3, 3, 1000),  # val 3's host IS aggregator host 3: excluded pair
        _fattpub(0, 0, 1, 1, 1000), _fattarr(3, 0, 0, 1, 1, 2000),  # covered
        _fapub(0, 0, 3, 8000),
    ]
    pubs, arrs = ca.parse_events(lines)
    cov = ca.finality_coverage_at_deadline(pubs, arrs, data)
    assert cov[(0, 0)] == 1.0


# --- finality aggregates (kind=9, global topic, distinct per aggregator host) ----------
#
# Each finality-subnet aggregator HOST publishes ONE distinct aggregate (the host node rides
# attester, origin -1) on the global topic; it must reach every node EXCEPT that host, exactly
# once — the aggregate twin. finality_aggregators rides the finality-BOUNDARY AC slot
# (slot % k == 0) as per-subnet VALIDATOR refs; two refs sharing a host dedupe to one aggregate.
# The finality slot = slot // k rides the arrival's slot field.


def _faarr(node, fslot, subnet, aggregator, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":9,"slot":{fslot},"subnet":{subnet},'
        f'"attester":{aggregator},"origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _fapub(fslot, subnet, aggregator, t_ms):
    return (
        f'{{"msg":"publish","kind":9,"slot":{fslot},"subnet":{subnet},"attester":{aggregator},'
        f'"origin":-1,"voted_origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _decoupled_fc_agg(n, finality_aggregators, k=2, num_slots=None):
    # finality_aggregators (indexed by subnet, VALIDATOR ids; v=n so val==host) rides every k-th
    # slot as refs.
    num_slots = num_slots if num_slots is not None else k
    slots = []
    for s in range(num_slots):
        sp = {"slot": s, "committees": [], "subnet_of": [], "proposer": 0}
        if s % k == 0:
            sp["finality_aggregators"] = _fc_agg_refs(n, finality_aggregators)
        slots.append(sp)
    return {
        "params": {"n": n, "v": n, "ac_slots_per_finality_slot": k},
        "subnet_subscribers": [],
        "finality_subscribers": [list(range(n))],
        "finality_subnet_of": [0] * n,
        "finality_round_of": [0] * n,
        "slots": slots,
    }


def _fc_agg_refs(n, finality_aggregators):
    return [
        [{"node": val % n, "val": val, "subnet": sub, "position": p} for p, val in enumerate(vals)]
        for sub, vals in enumerate(finality_aggregators)
    ]


def test_finality_aggregate_dedupes_shared_host():
    # Two selected validators on one host (vals 0 and 4 → node 0 at N=4) yield ONE aggregate.
    data = _decoupled_fc_agg(4, [[0, 4]], k=2)
    lines = [_fapub(0, 0, 0, 800)] + [_faarr(node, 0, 0, 0, 900) for node in (1, 2, 3)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_finality_aggregates(pubs, arrs, data)
    assert res.published == 1 and res.expected == 3 and res.arrivals == 3
    assert res.ok


def test_analyze_finality_aggregates_csv_coverage_ok(tmp_path):
    data = _decoupled_fc_agg(4, [[0, 1]], k=2)
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for agg in (0, 1):
        for node in sorted(set(range(4)) - {agg}):
            rows.append(f"{node},0,9,0,{agg},90,-1")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_finality_aggregates_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6 and res.ok


def _mapub(slot, aggregator, t_ms):
    return (
        f'{{"msg":"publish","kind":13,"slot":{slot},"subnet":-1,"attester":{aggregator},'
        f'"origin":-1,"voted_origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _maarr(node, slot, aggregator, t_ms):
    return (
        f'{{"msg":"arrival","node":{node},"kind":13,"slot":{slot},"subnet":-1,'
        f'"attester":{aggregator},"origin":-1,"t_ns":{t_ms * MS}}}'
    )


def _pq_schedule(n, proof_aggregators):
    # proof_aggregators[s] = the proof aggregator nodes of slot s
    return {
        "params": {"n": n},
        "slots": [
            {"slot": s, "proof_aggregators": aggs} for s, aggs in enumerate(proof_aggregators)
        ],
    }


def test_merged_aggregate_coverage():
    # Slot 0: node 1's merged aggregate reaches every other node. Slot 1: node 2's misses node 0.
    data = _pq_schedule(4, [[1], [2]])
    lines = [_mapub(0, 1, 10_000)] + [_maarr(node, 0, 1, 10_300) for node in (0, 2, 3)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_merged_aggregates(pubs, arrs, {**data, "slots": data["slots"][:1]})
    assert res.published == 1 and res.expected == 3 and res.arrivals == 3 and res.ok
    lines += [_mapub(1, 2, 22_000)] + [_maarr(node, 1, 2, 22_300) for node in (1, 3)]
    pubs, arrs = ca.parse_events(lines)
    res = ca.analyze_merged_aggregates(pubs, arrs, data)
    assert res.expected == 6 and res.arrivals == 5 and not res.ok


def test_analyze_merged_aggregates_csv_coverage_ok(tmp_path):
    data = _pq_schedule(4, [[0, 3]])
    csv_path = tmp_path / "simnet_arrivals.csv"
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for agg in (0, 3):
        for node in sorted(set(range(4)) - {agg}):
            rows.append(f"{node},0,13,-1,{agg},300,-1")
    csv_path.write_text("\n".join(rows) + "\n")
    res = ca.analyze_merged_aggregates_csv(csv_path, data)
    assert res.expected == 6 and res.arrivals == 6 and res.ok


def _merge(node, rnd, committees, total, round_ms, start_ms, end_ms, due_ms=0):
    return json.dumps({
        "msg": "merge", "node": node, "slot": rnd, "committees": committees, "total": total,
        "round_start_ns": round_ms * MS, "start_ns": start_ms * MS, "end_ns": end_ms * MS,
        "due_ns": due_ms * MS,
    })


def test_merge_report_proposer_waits():
    # Round 0's proposer merges 16 of 16 in time; round 1's prover ends the merge 450 ms past
    # its block instant (due), so that block waited 450 ms. Times are ms into each round.
    lines = [
        _merge(3, 0, 16, 16, 0, 17_000, 18_330, due_ms=24_200),
        _merge(5, 1, 12, 16, 12_000, 36_200, 37_200, due_ms=36_750),
        _pub(0, 0, 0),  # not a merge: ignored
    ]
    merges = ca.parse_merges(lines)
    assert len(merges) == 2
    rep = ca.merge_report(merges, "proposer")
    assert rep["merges"] == 2 and rep["late"] == 1
    assert rep["coverage_mean"] == (1 + 12 / 16) / 2
    assert rep["rounds"]["0"] == [{"node": 3, "committees": 16, "total": 16, "start_ms": 17_000.0,
                                   "end_ms": 18_330.0, "due_ms": 24_200.0, "wait_ms": 0.0}]
    assert rep["rounds"]["1"][0]["wait_ms"] == 450.0
    assert rep["wait_ms"]["p100"] == 450.0


def test_merge_report_proof_aggregators_has_no_wait():
    rep = ca.merge_report(ca.parse_merges([_merge(2, 4, 16, 16, 48_000, 63_000, 64_330)]),
                          "proof_aggregators")
    assert "wait_ms" not in rep and "late" not in rep
    assert rep["rounds"]["4"] == [{"node": 2, "committees": 16, "total": 16, "start_ms": 15_000.0,
                                   "end_ms": 16_330.0}]


# --- the run report (analysis.json + per-slot/loss-structure views) ---


def test_delay_details_per_slot_and_drops():
    # Two block publishes; slot 0 reaches both nodes, slot 1 reaches nobody (publisher-side
    # drop). Delays group by slot; the dropped publish is reported by its full identity key.
    lines = [
        _pub(0, 0, 0),
        _pub(1, 1, 12_000),
        _arr(1, 0, 0, 500),
        _arr(2, 0, 0, 1000),
    ]
    pubs, arrs = ca.parse_events(lines)
    per_slot, drops = ca.delay_details(pubs, arrs, ca.BLOCK_KIND)
    assert per_slot == {0: [500.0, 1000.0]}
    assert drops == [(ca.BLOCK_KIND, 1, -1, -1, 1)]


def test_percentile_grid_keys():
    grid = ca.percentile_grid([float(i) for i in range(1, 101)])
    assert grid["p50"] == 50.0 and grid["p100"] == 100.0
    assert "p99.9" in grid and grid["p99.9"] == 100.0


def test_build_report_writes_json(tmp_path, capsys):
    # A block-only mini run dir: the report carries counts, headline + per-slot CDFs, and
    # the loss-structure views, and lands in analysis.json. This pins the JSON schema the
    # long runs depend on — extend it, don't reshape it.
    hosts = tmp_path / "shadow.data" / "hosts"
    (hosts / "node0").mkdir(parents=True)
    (hosts / "node1").mkdir()
    (hosts / "node2").mkdir()
    (hosts / "node0" / "slot-sim-node.1000.stdout").write_text(
        _pub(0, 0, 0) + "\n" + _pub(1, 0, 12_000) + "\n"
    )
    (hosts / "node1" / "slot-sim-node.1001.stdout").write_text(
        _arr(1, 0, 0, 500) + "\n" + _arr(1, 1, 0, 12_400) + "\n"
    )
    (hosts / "node2" / "slot-sim-node.1002.stdout").write_text(
        _arr(2, 0, 0, 700) + "\n"  # slot 1 never arrives at node 2
    )

    report = ca.build_report(tmp_path)
    out = json.loads((tmp_path / "analysis.json").read_text())
    assert out == report
    assert out["nodes"] == 3 and out["result"] == "FAIL"
    blocks = out["kinds"]["blocks"]
    assert blocks["published"] == 2
    assert blocks["arrivals"] == 3 and blocks["expected"] == 4
    assert blocks["missing"] == 1 and blocks["missing_by_node"] == {"2": 1}
    assert blocks["publisher_drops"] == 0
    assert blocks["per_slot"]["0"]["count"] == 2
    assert blocks["per_slot"]["1"]["count"] == 1
    assert blocks["cdf_ms"]["p50"] == 500.0
    assert blocks["percentiles_ms"]["p99.9"] == 700.0
    text = capsys.readouterr().out
    assert "per-slot" in text and "RESULT: FAIL" in text


def test_inclusion_report_legacy():
    """Slot 0's two committees (seats = positions): committee 0's aggregate holds vals 10 and 11,
    committee 1's only val 12. Block 1 includes committee 0's best aggregate (aggregator 4, both
    bits) but no aggregate of committee 1. Slot 1's block is past the run: not covered."""
    def seat(val, subnet, pos):
        return {"node": val % 4, "val": val, "subnet": subnet, "position": pos}

    schedule = {
        "params": {"n": 4, "num_slots": 2},
        "slots": [
            {"slot": 0, "committees": [[seat(10, 0, 0), seat(11, 0, 1)],
                                       [seat(12, 1, 0), seat(13, 1, 1)]]},
            {"slot": 1, "committees": [[seat(10, 0, 0)]]},
        ],
    }
    votes = {(2, 0, 0, 10): 0, (2, 0, 0, 11): -1, (2, 0, 1, 12): 0, (2, 0, 1, 13): 0,
             (2, 1, 0, 10): 0}
    bits = {(3, 0, 0, 4): b"\x03", (3, 0, 0, 5): b"\x01", (3, 0, 1, 6): b"\x01"}
    rep = ca.inclusion_report(schedule, votes, bits, [(1, 3, 0, 0, 4)], {})
    att = rep["attestations"]
    assert att["not_covered"] == [1]
    assert (att["published"], att["aggregated"], att["included"],
            att["included_voted_block"]) == (4, 3, 2, 1)


def test_inclusion_report_legacy_pq_merged():
    """Legacy under pq, d = 2: block 2 includes node 7's merged aggregate of slot 0, which merged
    committee 0's aggregate of aggregator 4 (vals 10, 11) and committee 1's of aggregator 6
    (val 12). Slot 1's block (3) is past the run: not covered."""
    def seat(val, subnet, pos):
        return {"node": val % 4, "val": val, "subnet": subnet, "position": pos}

    schedule = {
        "params": {"n": 8, "num_slots": 3},
        "run": {"pq": {"enabled": True, "merge_mode": "proof_aggregators",
                       "inclusion_delay_slots": 2}},
        "slots": [
            {"slot": 0, "committees": [[seat(10, 0, 0), seat(11, 0, 1)],
                                       [seat(12, 1, 0), seat(13, 1, 1)]]},
            {"slot": 1, "committees": [[seat(10, 0, 0)]]},
            {"slot": 2, "committees": []},
        ],
    }
    votes = {(2, 0, 0, 10): 0, (2, 0, 0, 11): 0, (2, 0, 1, 12): 0, (2, 0, 1, 13): 0,
             (2, 1, 0, 10): 0}
    bits = {(3, 0, 0, 4): b"\x03", (3, 0, 1, 6): b"\x01"}
    merges = {(0, 7): [(0, 4), (1, 6)]}
    rep = ca.inclusion_report(schedule, votes, bits, [(2, 13, 0, -1, 7)], merges)
    att = rep["attestations"]
    assert att["delay"] == 2 and att["not_covered"] == [1]
    assert (att["published"], att["aggregated"], att["included"]) == (4, 3, 3)


def test_on_wire():
    full = ca.Wire(True, True, True)
    assert full.full
    for data in (None, {}, {"run": None}, {"run": {}}, {"run": {"only": None}},
                 {"run": {"only": []}}):
        assert ca.on_wire(data) == full
    assert ca.on_wire({"run": {"only": ["attestations"]}}) == ca.Wire(False, True, False)
    assert ca.on_wire({"run": {"only": ["aggregations"]}}) == ca.Wire(False, False, True)
    both = ca.on_wire({"run": {"only": ["attestations", "aggregations"]}})
    assert both == ca.Wire(False, True, True) and not both.full


def test_finality_aggregation_due_committees():
    """Go's integer arithmetic (driver.committeeAt): 67 % of a 12 s slot is D = 8040 ms; with X = 7
    and S = 2, committee c is due at floor((c // 2 + 1) · 8040 / 7) ms: c 0, 1 → 1148 (8040 / 7 =
    1148.57, floored, not rounded); c 2 → 2297 (16080 / 7 = 2297.14: (i + 1) · D is floored once,
    not (i + 1) · floor(D / X) = 2296); c 13 → 8040. Slot 3 starts 2 s + 3 · 12 s in."""
    data = {"params": {"fc_committees_per_subnet_per_slot": 7},
            "finality_subscribers": [[0], [1]],
            "run": {"startup_seconds": 2, "slot_duration_seconds": 12,
                    "decoupled_consensus": {"round_aggregation_fraction": 67}}}
    due = ca.finality_aggregation_due(data)
    start = ca.SHADOW_EPOCH_NS + 38_000 * MS
    assert [(due(3, c) - start) // MS for c in (0, 1, 2, 13)] == [1148, 1148, 2297, 8040]
    del data["params"]["fc_committees_per_subnet_per_slot"]  # one committee per subnet: D
    assert due(3, 0) != ca.finality_aggregation_due(data)(3, 0) == start + 8040 * MS
