"""Smoke test for the topology logic copied from batched-attestation-sim."""

from pathlib import Path

import pytest

from simctl import schedule, topology


def _adjacency(topo: topology.Topology) -> dict[int, set[int]]:
    adj: dict[int, set[int]] = {n.num: set() for n in topo.nodes}
    for e in topo.edges:
        adj[e.source].add(e.target)
        adj[e.target].add(e.source)
    return adj


def _connected(adj: dict[int, set[int]], members) -> bool:
    """True if members form one connected piece using only edges internal to the set."""
    members = list(members)
    if len(members) < 2:
        return True
    inset = set(members)
    seen, stack = {members[0]}, [members[0]]
    while stack:
        for nb in adj[stack.pop()]:
            if nb in inset and nb not in seen:
                seen.add(nb)
                stack.append(nb)
    return seen == inset


def test_random_topology_is_connected_with_latencies():
    topo = topology.generate_random_topology(num_nodes=20, degree=6, seed=42)

    assert len(topo.nodes) == 20
    assert {n.num for n in topo.nodes} == set(range(20))
    assert topo.edges, "expected edges"
    assert all(e.latency_ms > 0 for e in topo.edges), "edges need positive latency"

    # Bidirectional adjacency.
    adj = _adjacency(topo)
    for e in topo.edges:
        assert e.source in adj[e.target] and e.target in adj[e.source]

    # Connected: BFS from node 0 reaches everyone (no isolated nodes).
    seen, stack = {0}, [0]
    while stack:
        for nb in adj[stack.pop()]:
            if nb not in seen:
                seen.add(nb)
                stack.append(nb)
    assert seen == set(range(20)), "graph must be connected"


def test_topology_round_trips_through_json(tmp_path: Path):
    topo = topology.generate_random_topology(num_nodes=8, degree=3, seed=1)
    path = tmp_path / "topology.json"
    topo.save(path)
    loaded = topology.load_topology(path)
    assert {n.num for n in loaded.nodes} == {n.num for n in topo.nodes}
    assert len(loaded.edges) >= len(topo.edges)  # load ensures bidirectionality


def test_supernode_ids_deterministic_and_matches_topology_bandwidth():
    # Pure + deterministic: the proposer schedule and the topology bandwidth must agree
    # on exactly the same set, so this function is the single source of truth for both.
    a = topology.supernode_ids(20, 0.5, 7)
    assert a == topology.supernode_ids(20, 0.5, 7)
    assert 0 in a, "node 0 is the always-on supernode (block builder) when fraction is on"
    assert all(0 <= i < 20 for i in a)
    assert 0 < len(a) < 20

    topo = topology.generate_random_topology(
        num_nodes=20, degree=4, seed=7, super_node_fraction=0.5
    )
    bw_supers = {n.num for n in topo.nodes if n.upload_bw_mbps >= 1024}
    assert bw_supers == a, "topology's 1024-Mbps nodes must equal supernode_ids(...)"


def test_apply_placement_sets_country_bandwidth_and_latency():
    topo = topology.generate_random_topology(num_nodes=4, degree=3, seed=7,
                                             super_node_fraction=0.5)
    placement = [("ireland", True), ("japan", False), ("ireland", False), ("japan", True)]
    got = topology.apply_placement(topo, placement, latency_multiple=2.0)
    assert [n.country for n in got.nodes] == [c for c, _ in placement]
    assert [(n.upload_bw_mbps, n.download_bw_mbps) for n in got.nodes] == [
        (1024, 1024), (25, 50), (25, 50), (1024, 1024)]
    assert [(e.source, e.target) for e in got.edges] == [(e.source, e.target) for e in topo.edges]
    lat = topology.load_latencies()
    for e in got.edges:
        a, b = placement[e.source][0], placement[e.target][0]
        assert e.latency_ms == round(lat.get(a, {}).get(b, 100) * 2.0)


def test_supernode_ids_empty_when_fraction_off():
    assert topology.supernode_ids(20, 0.0, 7) == set()
    topo = topology.generate_random_topology(num_nodes=20, degree=4, seed=7)
    assert all(n.upload_bw_mbps < 1024 for n in topo.nodes), "no supernodes at fraction 0"


_K = 12
_ATT_PARAMS = schedule.Params(
    n=30, v=60, c=4, sc=4, subnets_per_node=2, subscribe_floor=10, seed=1, num_slots=1
)
# Decoupled runs ride the same biased graph, on top of the column + global trees. Pins that
# decoupled runs get the same wiring as the other phases.
_FIN_PARAMS = schedule.Params(
    n=30, v=60, c=2, sc=4, subnets_per_node=2, subscribe_floor=10,
    num_columns=8, custody_floor=4, full_custody_fraction=0.5,
    column_backbone_floor=3, decoupled=True, ac_vote_size=8,
    ac_slots_per_finality_slot=2, fs_subnets=4, fs_aggregators=2,
    seed=1, num_slots=2,
)


def _build(params, supers):
    a = schedule.generate(params, supers=supers)
    topo = topology.generate_subnet_topology(num_nodes=30, k=_K, seed=42, assignment=a)
    return a, _adjacency(topo), topo


# Each phase's groups form one connected piece each (using only in-group edges), on top of
# the per-subnet + global trees, so each group's messages flood.
@pytest.mark.parametrize("params,supers,groups", [
    pytest.param(_ATT_PARAMS, None,
                 lambda a: [("subnet", a.subnet_subscribers)], id="subnet"),
    pytest.param(
        schedule.Params(
            n=30, v=60, c=2, sc=4, subnets_per_node=2, subscribe_floor=10,
            num_columns=16, custody_floor=4, full_custody_fraction=0.5,
            column_backbone_floor=3, seed=1, num_slots=1,
        ),
        list(range(6)),  # column custodiers = DA backbone ∪ ordinary drawers
        lambda a: [("subnet", a.subnet_subscribers), ("column", a.column_subscribers)],
        id="column",
    ),
    pytest.param(
        schedule.Params(
            n=30, v=60, c=2, sc=4, subnets_per_node=2, subscribe_floor=10,
            sync_size=20, sync_subnets=4, seed=1, num_slots=1,
        ),
        None,
        lambda a: [("subnet", a.subnet_subscribers), ("sync subnet", a.sync_subscribers)],
        id="sync",
    ),
    pytest.param(_FIN_PARAMS, list(range(6)),
                 lambda a: [("finality subnet", a.finality_subscribers)], id="finality"),
])
def test_subnet_topology_connects_every_group_within_k(params, supers, groups):
    a, adj, topo = _build(params, supers)
    assert {n.num for n in topo.nodes} == set(range(30))
    assert all(e.latency_ms > 0 for e in topo.edges), "edges need positive latency"
    for e in topo.edges:  # symmetric
        assert e.source in adj[e.target] and e.target in adj[e.source]
    assert _connected(adj, range(30)), "block topic would partition"
    for kind, lists in groups(a):
        assert lists, f"schedule must carry {kind} membership"
        for i, subs in enumerate(lists):
            assert _connected(adj, subs), f"{kind} {i} members not connected: {subs}"


def test_subnet_topology_fill_reaches_soft_target_k():
    # Soft target K: fill ran (mean near K, well above the tree-only ~2), none exceeds N-1.
    _, adj, _ = _build(_ATT_PARAMS, None)
    degrees = [len(adj[i]) for i in range(30)]
    assert max(degrees) <= 29
    assert sum(degrees) / 30 >= _K - 1, "fill did not reach K"


def test_subnet_topology_finality_co_member_degree():
    # The vote flood needs a real mesh, not just connectivity: every member holds at
    # least min(FINALITY_GROUP_DEGREE, |subnet|-1) co-member links.
    a, adj, _ = _build(_FIN_PARAMS, list(range(6)))
    for i, subs in enumerate(a.finality_subscribers):
        target = min(topology.FINALITY_GROUP_DEGREE, len(subs) - 1)
        for m in subs:
            got = len(adj[m] & set(subs))
            assert got >= target, f"finality subnet {i} member {m}: {got} co-links < {target}"


def test_subnet_topology_degrades_gracefully_for_small_n():
    # K far larger than N-1, plus a singleton and an empty subnet: no crash/spin, degree
    # capped at N-1, still connected.
    a = schedule.Assignment(
        params=schedule.Params(n=3, v=3, c=3, sc=1),
        subnet_subscribers=[[0, 1, 2], [0], []],
        slots=[],
    )
    topo = topology.generate_subnet_topology(num_nodes=3, k=10, seed=1, assignment=a)
    adj = _adjacency(topo)
    assert all(len(adj[i]) <= 2 for i in range(3)), "degree must not exceed N-1"
    assert _connected(adj, range(3))
