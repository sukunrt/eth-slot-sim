"""M0: the schedule assignment generator — exact-count invariants from a seed.

The assignment is the highest-leverage layer (every later expected-count derives from
it), so it is tested exhaustively before any network exists. Stdlib + pytest only.
"""

import json
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pytest

from simctl import schedule

_NO_SUPERS = object()  # "no supers kwarg", distinct from supers=[]

# Params of the committed Go contract-test fixtures (schedule/testdata/*.json).
_TESTDATA = Path(__file__).parent.parent / "schedule" / "testdata"
_FIXTURE_PARAMS = schedule.Params(
    n=6, v=12, c=2, sc=3, subnets_per_node=1, subscribe_floor=2, seed=1, num_slots=1
)
_DECOUPLED_FIXTURE_PARAMS = schedule.Params(
    n=12, v=24, c=0, sc=0, num_columns=4, full_custody_fraction=0.5, column_backbone_floor=3,
    decoupled=True, ac_vote_size=4, ac_slots_per_finality_slot=2, fs_subnets=3, fs_aggregators=2,
    seed=1, num_slots=4,
)
_SEGREGATED_FIXTURE_PARAMS = schedule.Params(
    n=12, v=24, c=0, sc=0, num_columns=4, full_custody_fraction=0.5, column_backbone_floor=3,
    decoupled=True, validator_segregation=True, ac_vote_size=4, ac_slots_per_finality_slot=2,
    fs_subnets=3, fs_aggregators=2, seed=1, num_slots=4,
)
_STAGGERED_FIXTURE_PARAMS = replace(_SEGREGATED_FIXTURE_PARAMS, fc_vote_stagger_buckets=3)
_COMMITTEES_FIXTURE_PARAMS = replace(_SEGREGATED_FIXTURE_PARAMS,
                                     fc_committees_per_subnet_per_slot=2)


def _attesters(slot: schedule.SlotPlan) -> list[schedule.AttesterRef]:
    return [ref for com in slot.committees for ref in com]


def test_v_to_node_is_a_partition():
    # val -> node is uniform i % N: a partition of V over N with no overlap.
    p = schedule.Params(n=16, v=32, c=1, sc=8, num_slots=3)
    a = schedule.generate(p)
    for slot in a.slots:
        for ref in _attesters(slot):
            assert ref.node == ref.val % p.n
            assert 0 <= ref.val < p.v


def test_each_slot_has_exactly_c_committees_of_sc():
    p = schedule.Params(n=16, v=32, c=2, sc=4, num_slots=5)
    a = schedule.generate(p)
    assert len(a.slots) == p.num_slots
    for slot in a.slots:
        assert len(slot.committees) == p.c
        for com in slot.committees:
            assert len(com) == p.sc
            assert [ref.position for ref in com] == list(range(p.sc))
        attesters = _attesters(slot)
        assert len(attesters) == p.c * p.sc
        assert len({ref.val for ref in attesters}) == p.c * p.sc


def test_committee_to_subnet_is_identity_bijection():
    p = schedule.Params(n=8, v=64, c=4, sc=8, num_slots=2)
    a = schedule.generate(p)
    for slot in a.slots:
        assert slot.subnet_of == list(range(p.c))  # identity into subnets 0..C-1
        for com_idx, com in enumerate(slot.committees):
            for ref in com:
                assert ref.subnet == com_idx


def test_subnet_subscribers_meet_floor_and_in_range():
    p = schedule.Params(n=30, v=60, c=4, sc=4, subnets_per_node=2, subscribe_floor=10)
    a = schedule.generate(p)
    assert len(a.subnet_subscribers) == p.c
    for members in a.subnet_subscribers:
        assert len(members) >= min(p.subscribe_floor, p.n)  # floor per active subnet
        assert members == sorted(set(members))  # sorted, distinct
        assert all(0 <= m < p.n for m in members)
    # Every node subscribes at least one subnet (~subnets_per_node, more after top-up).
    cnt = Counter(m for members in a.subnet_subscribers for m in members)
    assert all(node in cnt for node in range(p.n))


def test_subnet_subscribers_floor_capped_at_n():
    # floor > N can't be met — cap at N (can't have more subscribers than nodes).
    a = schedule.generate(schedule.Params(n=5, v=10, c=1, sc=2, subscribe_floor=10))
    assert len(a.subnet_subscribers[0]) == 5


def test_same_seed_identical_seed_plus_one_differs():
    base = schedule.Params(n=16, v=64, c=2, sc=8, seed=7, num_slots=3)
    assert schedule.generate(base).to_dict() == schedule.generate(base).to_dict()
    other = schedule.Params(n=16, v=64, c=2, sc=8, seed=8, num_slots=3)
    assert schedule.generate(other).to_dict() != schedule.generate(base).to_dict()


@pytest.mark.parametrize("fixture,params,supers", [
    pytest.param("schedule.json", _FIXTURE_PARAMS, _NO_SUPERS, id="go"),
    pytest.param("decoupled_schedule.json", _DECOUPLED_FIXTURE_PARAMS, list(range(8)),
                 id="decoupled"),
    pytest.param("segregated_schedule.json", _SEGREGATED_FIXTURE_PARAMS, list(range(8)),
                 id="segregated"),
    pytest.param("staggered_schedule.json", _STAGGERED_FIXTURE_PARAMS, list(range(8)),
                 id="staggered"),
    pytest.param("committees_schedule.json", _COMMITTEES_FIXTURE_PARAMS, list(range(8)),
                 id="committees"),
])
def test_committed_fixture_is_current(fixture, params, supers):
    # The Go contract tests (schedule/committee_test.go, schedule/schedule_test.go) load these
    # exact files; if the generator changes, regenerate them.
    on_disk = json.loads((_TESTDATA / fixture).read_text())
    kwargs = {} if supers is _NO_SUPERS else {"supers": supers}
    assert schedule.generate(params, **kwargs).to_dict() == on_disk, "stale fixture; regenerate it"


def test_proposers_are_supernodes_round_robin():
    # Block proposers are drawn only from the supernode set, round-robin over its sorted ids.
    p = schedule.Params(n=10, v=40, c=2, sc=4, num_slots=5)
    supers = [9, 3, 5]
    a = schedule.generate(p, supers=supers)
    pool = sorted(supers)
    for sp in a.slots:
        assert sp.proposer == pool[sp.slot % len(pool)]
        assert sp.proposer in supers
    assert [s["proposer"] for s in a.to_dict()["slots"]] == [
        pool[i % len(pool)] for i in range(p.num_slots)
    ]


def test_proposers_fall_back_to_cyclic_without_supernodes():
    p = schedule.Params(n=4, v=16, c=1, sc=2, num_slots=6)
    want = [i % p.n for i in range(p.num_slots)]
    assert [s.proposer for s in schedule.generate(p).slots] == want
    assert [s.proposer for s in schedule.generate(p, supers=[]).slots] == want


# --- aggregators (the t≈8s phase) ---------------------------------------------
#
# An aggregator is, for now, a node drawn from its schedule's subnet subscribers
# (so it already receives the attestations). Each schedule gets
# min(target_aggregators, |subscribers|) of them, seeded per slot.


def test_aggregators_are_subscribers_and_meet_target_count():
    p = schedule.Params(
        n=40, v=80, c=4, sc=4, subnets_per_node=2, subscribe_floor=10,
        target_aggregators=6, num_slots=3,
    )
    a = schedule.generate(p)
    for slot in a.slots:
        assert len(slot.aggregators) == p.c
        for ci, aggs in enumerate(slot.aggregators):
            subs = a.subnet_subscribers[slot.subnet_of[ci]]
            assert len(aggs) == min(p.target_aggregators, len(subs))
            assert aggs == sorted(set(aggs))  # sorted, distinct
            assert set(aggs) <= set(subs)  # drawn only from subscribers


def test_aggregators_clamped_to_subscriber_count():
    # target_aggregators (default 16) > subscribers ⇒ every subscriber aggregates.
    p = schedule.Params(n=12, v=24, c=1, sc=2, subscribe_floor=5, num_slots=1)
    a = schedule.generate(p)
    subs = a.subnet_subscribers[0]
    assert len(subs) <= p.target_aggregators
    assert a.slots[0].aggregators[0] == subs


# --- data-column custody (the dissemination + gate phase) ---------------------
#
# Uniform custody: every ordinary node holds custody_floor columns (a seeded-random
# subset), full-custody nodes (F = round(full_custody_fraction · |supers|), a subset of
# the supernodes) hold all columns and form the relay backbone. Proposers are full-custody.


def test_column_subscribers_uniform_custody_and_backbone():
    supers = list(range(8))  # 8 supernodes
    p = schedule.Params(
        n=20, v=40, c=2, sc=4, num_columns=32, custody_floor=8,
        full_custody_fraction=0.5, column_backbone_floor=3, seed=1, num_slots=4,
    )
    a = schedule.generate(p, supers=supers)
    # F = round(0.5 * 8) = 4 full-custody nodes, a sorted subset of the supernodes.
    assert a.full_custody is not None and len(a.full_custody) == 4
    assert set(a.full_custody) <= set(supers)
    assert a.full_custody == sorted(a.full_custody)

    full = set(a.full_custody)
    assert len(a.column_subscribers) == p.num_columns
    for members in a.column_subscribers:
        assert full <= set(members)  # every column has the full-custody backbone
        assert members == sorted(set(members))
        assert all(0 <= m < p.n for m in members)

    held = Counter(m for members in a.column_subscribers for m in members)
    for node in range(p.n):
        want = p.num_columns if node in full else p.custody_floor
        assert held[node] == want  # uniform: full hold all, ordinary hold custody_floor

    for sp in a.slots:
        assert sp.proposer in full  # proposers originate all columns ⇒ full-custody


# --- sync-committee membership (node-based, stable for the run) ----------------
#
# A seeded subset of sync_size member nodes, each assigned one of sync_subnets subnets
# round-robin (so subnets are even); per slot, sync_target_aggregators members per subnet
# publish a contribution. Members subscribe their one subnet — no backbone, one message each.


def test_sync_subscribers_partition_even_and_in_range():
    p = schedule.Params(
        n=40, v=80, c=2, sc=4, sync_size=20, sync_subnets=4, num_slots=2
    )
    a = schedule.generate(p)
    assert a.sync_subscribers is not None
    assert len(a.sync_subscribers) == p.sync_subnets
    flat = [m for subs in a.sync_subscribers for m in subs]
    # Exactly sync_size distinct member nodes, in range, each on exactly one subnet.
    assert len(flat) == p.sync_size
    assert len(set(flat)) == p.sync_size
    assert all(0 <= m < p.n for m in flat)
    # Subnets are even: round-robin ⇒ each holds floor or ceil of size/subnets, sorted/distinct.
    lo, hi = divmod(p.sync_size, p.sync_subnets)
    for subs in a.sync_subscribers:
        assert len(subs) in (lo, lo + (1 if hi else 0))
        assert subs == sorted(set(subs))


def test_sync_aggregators_are_subscribers_and_clamped():
    # target > a subnet's member count ⇒ every member aggregates (clamped); else exactly target.
    p = schedule.Params(
        n=40, v=80, c=2, sc=4, sync_size=20, sync_subnets=4,
        sync_target_aggregators=3, num_slots=3,
    )
    a = schedule.generate(p)
    for sp in a.slots:
        assert sp.sync_aggregators is not None
        assert len(sp.sync_aggregators) == p.sync_subnets
        for i, aggs in enumerate(sp.sync_aggregators):
            subs = a.sync_subscribers[i]
            assert len(aggs) == min(p.sync_target_aggregators, len(subs))
            assert aggs == sorted(set(aggs))
            assert set(aggs) <= set(subs)


def test_disabled_phases_keep_schedule_json_unchanged():
    # columns/sync/decoupled off ⇒ none of their keys in schedule.json (back-compat).
    p = schedule.Params(n=8, v=16, c=2, sc=4, num_slots=1)
    d = schedule.generate(p, supers=[0, 1]).to_dict()
    assert "column_subscribers" not in d and "full_custody" not in d and "num_columns" not in d
    assert "sync_subscribers" not in d
    assert "finality_subscribers" not in d and "validators_per_subnet" not in d
    assert "finality_subnet_of" not in d
    assert "ac_vote_size" not in d["params"]
    assert all(
        "sync_aggregators" not in s and "ac_voters" not in s and "finality_aggregators" not in s
        for s in d["slots"]
    )


def _decoupled_params(**kw):
    base = dict(
        n=16, v=32, c=0, sc=0, num_columns=8, full_custody_fraction=0.5,
        column_backbone_floor=3, decoupled=True, ac_vote_size=8,
        ac_slots_per_finality_slot=2, fs_subnets=2, fs_aggregators=2, seed=1, num_slots=4,
    )
    base.update(kw)
    return schedule.Params(**base)


_DECOUPLED_SUPERS = list(range(8))  # F = round(0.5*8) = 4 full-custody nodes (>= backbone floor)


def _tiered_params(**kw):
    return _decoupled_params(dist="tiered", **kw)


_RAISE_CASES = [
    pytest.param(schedule.Params(n=4, v=8, c=2, sc=8), _NO_SUPERS, None,
                 id="oversized_committees_raise"),
    pytest.param(schedule.Params(n=200, v=200, c=65, sc=1, subnet_count=64), _NO_SUPERS, None,
                 id="too_many_committees_for_subnets_raise"),
    # F = round(0.5 * 4) = 2 < column_backbone_floor 3 ⇒ generation errors loudly.
    pytest.param(schedule.Params(n=10, v=20, c=1, sc=2, num_columns=16, full_custody_fraction=0.5,
                                 column_backbone_floor=3, num_slots=1),
                 list(range(4)), None, id="full_custody_below_backbone_floor_raises"),
    # No supernodes ⇒ no full-custody backbone ⇒ the column network can't relay.
    pytest.param(schedule.Params(n=10, v=20, c=1, sc=2, num_columns=16, num_slots=1), [], None,
                 id="columns_require_supernodes"),
    pytest.param(schedule.Params(n=8, v=16, c=1, sc=2, sync_size=10, sync_subnets=2),
                 _NO_SUPERS, None, id="sync_size_exceeds_n_raises"),
    pytest.param(schedule.Params(n=20, v=40, c=1, sc=2, sync_size=4, sync_subnets=8),
                 _NO_SUPERS, None, id="sync_subnets_exceeds_size_raises"),
    pytest.param(_decoupled_params(num_columns=0), _DECOUPLED_SUPERS, None,
                 id="decoupled_requires_columns"),
    pytest.param(_decoupled_params(ac_vote_size=100), _DECOUPLED_SUPERS, None,
                 id="ac_vote_size_exceeds_v_raises"),
    pytest.param(_decoupled_params(fs_subnets=100), _DECOUPLED_SUPERS, None,
                 id="fs_subnets_exceeds_n_raises"),
    pytest.param(schedule.Params(n=8, v=16, c=2, sc=4, validator_segregation=True), [0, 1],
                 None, id="segregation_requires_decoupled"),
    pytest.param(_tiered_params(), [], "supernodes", id="tiered_requires_supers"),
    pytest.param(_decoupled_params(fc_vote_stagger_buckets=3), _DECOUPLED_SUPERS,
                 "validator_segregation", id="stagger_requires_segregation"),
    pytest.param(_decoupled_params(fc_committees_per_subnet_per_slot=0), _DECOUPLED_SUPERS,
                 ">= 1", id="fc_committees_at_least_one"),
    pytest.param(_decoupled_params(fc_committees_per_subnet_per_slot=2), _DECOUPLED_SUPERS,
                 "validator_segregation", id="fc_committees_require_segregation"),
    pytest.param(_decoupled_params(validator_segregation=True, fc_vote_stagger_buckets=3,
                                   fc_committees_per_subnet_per_slot=2),
                 _DECOUPLED_SUPERS, "stagger", id="fc_committees_exclude_stagger"),
]


@pytest.mark.parametrize("params,supers,match", _RAISE_CASES)
def test_generate_raises(params, supers, match):
    kwargs = {} if supers is _NO_SUPERS else {"supers": supers}
    with pytest.raises(ValueError, match=match):
        schedule.generate(params, **kwargs)


def test_finality_subscribers_attestation_style():
    p = _decoupled_params(fs_subnets=4, subnets_per_node=2, subscribe_floor=10)
    a = schedule.generate(p, supers=_DECOUPLED_SUPERS)
    assert a.finality_subscribers is not None and len(a.finality_subscribers) == 4
    counts = Counter(node for subs in a.finality_subscribers for node in subs)
    # Every node on ≥ subnets_per_node subnets (the floor top-up only adds), all in range.
    assert set(counts) == set(range(16)) and min(counts.values()) >= 2
    for subs in a.finality_subscribers:
        assert subs == sorted(set(subs)) and len(subs) >= 10
        assert all(0 <= node < 16 for node in subs)


def test_finality_subnet_of_partitions_validators():
    a = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS)
    assert a.finality_subnet_of is not None
    # One independent uniform draw per validator — V entries, each a subnet id.
    assert len(a.finality_subnet_of) == 32
    assert all(0 <= s < 2 for s in a.finality_subnet_of)
    assert a.to_dict()["finality_subnet_of"] == a.finality_subnet_of


def test_finality_subnet_of_under_tiered_covers_emergent_v():
    a = schedule.generate(_decoupled_params(dist="tiered"), supers=_DECOUPLED_SUPERS)
    assert len(a.finality_subnet_of) == a.params.v  # V is emergent (Σ counts)
    assert all(0 <= s < 2 for s in a.finality_subnet_of)


def test_validators_per_subnet_counts_the_draw():
    a = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS)
    assert a.validators_per_subnet is not None
    assert len(a.validators_per_subnet) == 2
    assert sum(a.validators_per_subnet) == 32  # every validator votes on exactly one subnet
    # The per-subnet counts ARE the draw's counts — decoupled from member-node hosting.
    want = Counter(a.finality_subnet_of)
    for subnet, count in enumerate(a.validators_per_subnet):
        assert count == want[subnet]


def test_ac_voters_size_and_fresh_per_slot():
    a = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS)
    seen = []
    for sp in a.slots:
        assert sp.ac_voters is not None
        assert len(sp.ac_voters) == 8  # ac_vote_size distinct validators
        vals = [r.val for r in sp.ac_voters]
        assert len(set(vals)) == 8
        assert all(0 <= r.val < 32 and r.node == r.val % 16 for r in sp.ac_voters)
        seen.append(tuple(sorted(vals)))
        # No committees/subnets on the AC.
        assert sp.committees == [] and sp.subnet_of == [] and sp.aggregators == []
    assert len(set(seen)) > 1, "AC voters should be re-drawn per slot"


def test_fc_aggregators_sampled_from_entire_validator_set():
    # Aggregator validators are unrelated to subnet membership: with the fixed seed and sparse
    # subscribe sets, some sampled validator's host node must fall outside its subnet's members.
    p = _decoupled_params(num_slots=8, fs_subnets=4, subnets_per_node=1, subscribe_floor=1)
    a = schedule.generate(p, supers=_DECOUPLED_SUPERS)
    outside = [
        r
        for sp in a.slots
        if sp.finality_aggregators is not None
        for subnet, aggs in enumerate(sp.finality_aggregators)
        for r in aggs
        if r.node not in a.finality_subscribers[subnet]
    ]
    assert outside, "aggregators look member-drawn; they must come from the entire validator set"


def test_decoupled_proposers_are_full_custody():
    a = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS)
    assert a.full_custody is not None
    for sp in a.slots:
        assert sp.proposer in a.full_custody  # proposer originates all columns


def _segregated_params(**kw):
    return _decoupled_params(validator_segregation=True, **kw)


def test_finality_round_of_partitions_validators_into_rounds():
    a = schedule.generate(_segregated_params(), supers=_DECOUPLED_SUPERS)
    assert a.finality_round_of is not None
    # One independent uniform draw per validator — V entries, each a round in [0, k).
    assert len(a.finality_round_of) == 32
    assert all(0 <= r < 2 for r in a.finality_round_of)
    assert a.to_dict()["finality_round_of"] == a.finality_round_of


def test_finality_round_of_under_tiered_covers_emergent_v():
    a = schedule.generate(_segregated_params(dist="tiered"), supers=_DECOUPLED_SUPERS)
    assert len(a.finality_round_of) == a.params.v  # V is emergent (Σ counts)
    assert all(0 <= r < 2 for r in a.finality_round_of)


def test_validators_per_round_subnet_counts_the_two_draws():
    a = schedule.generate(_segregated_params(), supers=_DECOUPLED_SUPERS)
    assert a.validators_per_round_subnet is not None
    assert len(a.validators_per_round_subnet) == 2  # k rounds
    assert all(len(row) == 2 for row in a.validators_per_round_subnet)  # fs_subnets
    # Each (round, subnet) cell counts the intersection of the two independent draws.
    want = Counter(zip(a.finality_round_of, a.finality_subnet_of))
    for r, row in enumerate(a.validators_per_round_subnet):
        for s, count in enumerate(row):
            assert count == want[(r, s)]
    # Column sums = the subnet draw's counts; total = V.
    for s, count in enumerate(a.validators_per_subnet):
        assert sum(row[s] for row in a.validators_per_round_subnet) == count
    assert sum(sum(row) for row in a.validators_per_round_subnet) == 32
    assert a.to_dict()["validators_per_round_subnet"] == a.validators_per_round_subnet


@pytest.mark.parametrize("segregated", [False, True], ids=["boundary_only", "every_slot"])
def test_fc_aggregators_per_slot_draw(segregated):
    # Base decoupled: aggregators ride only the finality-boundary slot (k=2). Segregated:
    # every AC slot is a round and carries a fresh per-subnet draw.
    params = _segregated_params(num_slots=8) if segregated else _decoupled_params()
    a = schedule.generate(params, supers=_DECOUPLED_SUPERS)
    seen = []
    for sp in a.slots:
        if not (segregated or sp.slot % 2 == 0):
            assert sp.finality_aggregators is None  # only the boundary slot carries them
            continue
        assert sp.finality_aggregators is not None
        assert len(sp.finality_aggregators) == 2  # fs_subnets
        for subnet, aggs in enumerate(sp.finality_aggregators):
            # fs_aggregators VALIDATORS per subnet, sampled from the whole set (clamped to V).
            assert len(aggs) == min(2, 32)
            vals = [r.val for r in aggs]
            assert len(set(vals)) == len(vals)
            for pos, r in enumerate(aggs):
                assert 0 <= r.val < 32
                assert r.node == r.val % 16  # the host node carries the duty
                assert r.subnet == subnet and r.position == pos
        seen.append(tuple(r.val for aggs in sp.finality_aggregators for r in aggs))
    if segregated:
        assert len(set(seen)) > 1, "round aggregators should be re-drawn per AC slot"


def test_segregation_off_keeps_decoupled_schedule_unchanged():
    # Plain decoupled (no segregation) emits neither new key and keeps boundary-only aggregators.
    d = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS).to_dict()
    assert "finality_round_of" not in d and "validators_per_round_subnet" not in d
    assert all(
        ("finality_aggregators" in s) == (s["slot"] % 2 == 0) for s in d["slots"]
    )


def test_fc_vote_buckets_dealt_per_cell():
    params = _segregated_params(v=64, num_slots=6, fc_vote_stagger_buckets=3)
    a = schedule.generate(params, supers=_DECOUPLED_SUPERS)
    assert a.to_dict() == schedule.generate(params, supers=_DECOUPLED_SUPERS).to_dict()
    for sp in a.slots:
        cells = a.validators_per_round_subnet[sp.slot % 2]
        assert sp.finality_vote_buckets is not None
        assert [len(b) for b in sp.finality_vote_buckets] == cells
        for buckets in sp.finality_vote_buckets:
            sizes = Counter(buckets)
            assert set(sizes) <= {0, 1, 2}
            assert max(sizes.values()) - min(sizes[b] for b in range(3)) <= 1
    # Same round, same cells, fresh deal.
    assert a.slots[0].finality_vote_buckets != a.slots[2].finality_vote_buckets


def test_fc_vote_buckets_absent_without_stagger():
    d = schedule.generate(_segregated_params(), supers=_DECOUPLED_SUPERS).to_dict()
    assert all("finality_vote_buckets" not in s for s in d["slots"])


def test_fc_committees_draw():
    # X = 3, S = 2: six aggregator lists per slot, committee c on subnet c % 2. The first S
    # lists are the one-committee draw, and the committee deal is the 3-bucket stagger deal.
    params = _segregated_params(v=64, num_slots=4, fc_committees_per_subnet_per_slot=3)
    a = schedule.generate(params, supers=_DECOUPLED_SUPERS)
    one = schedule.generate(_segregated_params(v=64, num_slots=4), supers=_DECOUPLED_SUPERS)
    staggered = schedule.generate(_segregated_params(v=64, num_slots=4, fc_vote_stagger_buckets=3),
                                  supers=_DECOUPLED_SUPERS)
    for sp, sp1, sps in zip(a.slots, one.slots, staggered.slots):
        assert len(sp.finality_aggregators) == 6
        for c, aggs in enumerate(sp.finality_aggregators):
            assert len(aggs) == 2  # fs_aggregators per committee
            assert all(r.subnet == c % 2 for r in aggs)
        assert sp.finality_aggregators[:2] == sp1.finality_aggregators
        assert sp.finality_vote_buckets == sps.finality_vote_buckets
    assert a.to_dict()["params"]["fc_committees_per_subnet_per_slot"] == 3
    assert "fc_committees_per_subnet_per_slot" not in one.to_dict()["params"]


def test_aggregators_seeded_vary_across_slots():
    base = schedule.Params(
        n=40, v=80, c=2, sc=4, subscribe_floor=20, target_aggregators=4, seed=7, num_slots=4
    )
    a = schedule.generate(base)
    # Different slots draw different aggregators (not all identical across slots).
    per_slot = [tuple(s.aggregators[0]) for s in a.slots]
    assert len(set(per_slot)) > 1, "aggregators should be re-drawn per slot"


# --- validator distribution (the Dist seam) ----------
#
# tiered/explicit replace the uniform v % N map: per-node counts ride schedule.json
# (validator_counts), validator ids are contiguous by node, and V is emergent (Σ counts).


def test_tiered_counts_tiers_sum_and_emergent_v():
    a = schedule.generate(_tiered_params(), supers=_DECOUPLED_SUPERS)
    counts = a.validator_counts
    assert counts is not None and len(counts) == 16
    supers = set(_DECOUPLED_SUPERS)
    for node, c in enumerate(counts):
        if node in supers:
            assert 1 <= c <= 1000
        else:
            assert c in (1, 2, 3)
    assert a.params.v == sum(counts)  # V is emergent
    d = a.to_dict()
    assert d["validator_counts"] == counts
    assert d["params"]["v"] == sum(counts)


def test_tiered_refs_use_contiguous_ranges():
    # Every drawn ref (AC voters here) maps val -> the node whose contiguous range holds it.
    a = schedule.generate(_tiered_params(), supers=_DECOUPLED_SUPERS)
    counts = a.validator_counts
    starts = [0]
    for c in counts:
        starts.append(starts[-1] + c)
    for sp in a.slots:
        for r in sp.ac_voters:
            assert starts[r.node] <= r.val < starts[r.node + 1]
        for aggs in sp.finality_aggregators or []:
            for r in aggs:
                assert starts[r.node] <= r.val < starts[r.node + 1]
    # validators_per_subnet counts the per-validator draw (and Σ over subnets = V).
    want = Counter(a.finality_subnet_of)
    for subnet, count in enumerate(a.validators_per_subnet):
        assert count == want[subnet]
    assert sum(a.validators_per_subnet) == a.params.v


def test_tiered_deterministic_and_dist_seed_varies():
    a = schedule.generate(_tiered_params(), supers=_DECOUPLED_SUPERS)
    b = schedule.generate(_tiered_params(), supers=_DECOUPLED_SUPERS)
    assert a.validator_counts == b.validator_counts
    c = schedule.generate(_tiered_params(dist_seed=8), supers=_DECOUPLED_SUPERS)
    assert a.validator_counts != c.validator_counts


def test_tiered_super_mean_calibrated():
    # Large fleet: the supernode tier's empirical mean lands near super_mean (the μ solve).
    p = _tiered_params(n=1000, fs_subnets=4)
    supers = list(range(500))
    a = schedule.generate(p, supers=supers)
    super_counts = [a.validator_counts[node] for node in supers]
    mean = sum(super_counts) / len(super_counts)
    assert 0.85 * 200 <= mean <= 1.15 * 200, mean


def test_explicit_counts_verbatim_and_length_checked():
    counts = tuple(range(1, 17))  # node i hosts i+1 validators
    a = schedule.generate(
        _decoupled_params(dist="explicit", explicit_counts=counts), supers=_DECOUPLED_SUPERS
    )
    assert a.validator_counts == list(counts)
    assert a.params.v == sum(counts)
    with pytest.raises(ValueError, match="length N"):
        schedule.generate(
            _decoupled_params(dist="explicit", explicit_counts=(1, 2)), supers=_DECOUPLED_SUPERS
        )


def test_uniform_keeps_schedule_json_unchanged():
    a = schedule.generate(_decoupled_params(), supers=_DECOUPLED_SUPERS)
    assert a.validator_counts is None
    assert "validator_counts" not in a.to_dict()
