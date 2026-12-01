"""Verify message receipt and print arrival-delay CDFs for a Shadow run.

Each node logs JSON lines on stdout (slog): a `publish` per message it originates and
an `arrival` per message it receives, with absolute nanosecond timestamps (comparable
across hosts — Shadow shares one clock) and the identity fields
(kind, slot, subnet, attester, origin). Blocks are kind=1 (subnet/attester = -1);
attestations are kind=2; aggregates are kind=3 (attester carries the aggregator, origin = -1).

Blocks must reach every other node. Attestations must reach exactly their subnet's
subscribers (from schedule.json) and nobody else. Aggregates (global topic): each
aggregator publishes one distinct aggregate that must reach every node except that
aggregator, exactly once — missing/leaked/duplicate are all failures. The headline
attestation metric is the fraction that voted for the block. Stdlib only.

Decoupled consensus (opt-in) adds three kinds: AC votes (kind=7, global topic, one per
VRF-selected validator reaching every node but its publisher, carrying its voted block);
finality attestations (kind=8, per finality-subnet, one per hosted validator reaching the other
subnet members); and finality aggregates (kind=9, global topic, one distinct aggregate per
aggregator reaching every node but itself) — the AC/finality twins of aggregates/sync.

ePBS (on by default) replaces the single block with two block-shaped kinds: consensus
blocks (kind=10) and execution payloads (kind=11), both must reach every other node; the
payload-lag metric is the per-(node, slot) gap between their first arrivals. PTC votes
(kind=12, global topic, one per scheduled PTC member reaching every node but its
publisher) carry the payload-present bool — the headline is the fraction that saw the
payload (and their custody columns) when they voted: on arrival, or at the PTC deadline.

Inclusion (when aggregates carry bits): per vote chain (legacy attestations → aggregates → block
n + 1; FC attestations → FC aggregates (→ merged aggregate) → block n + d), per slot how many
published attestations are in some aggregate and how many in one a block included.

run.only (attestations and/or aggregations) keeps the other stages, and always the block
pipeline, off the wire on an unchanged plan: a kind's section runs when its plan is present and
its stage is on the wire (on_wire).

Usage: python analysis/check_arrivals.py <run-dir> [--raw]

The default is the DuckDB fast path over the parquet event tables written by
analysis/to_parquet.py (<run-dir>/parquet, converted from the slog logs on first use) —
minutes faster on big runs. --raw re-parses the raw slog text instead. This module itself
stays stdlib-only: it is the REFERENCE implementation the parquet path
(analysis/duck_report.py) is equivalence-tested against.

Output: the human summary on stdout AND the full machine-readable report in
<run-dir>/analysis.json — per-kind and per-slot CDFs (fine percentile grid), both loss
structures (publisher-side drops vs missing-by-receiver), validator skew, proposer guard.
The JSON is the durable artifact: keep extending it, never reshape it, so old runs stay
comparable and shadow.data never needs re-parsing.
"""

import argparse
import base64
import csv
import json
import math
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable

BLOCK_KIND = 1
ATTEST_KIND = 2
AGGREGATE_KIND = 3
COLUMN_KIND = 4
SYNC_MESSAGE_KIND = 5
SYNC_CONTRIBUTION_KIND = 6
AC_VOTE_KIND = 7
FINALITY_ATTESTATION_KIND = 8
FINALITY_AGGREGATE_KIND = 9
CONSENSUS_BLOCK_KIND = 10
EXECUTION_PAYLOAD_KIND = 11
PTC_VOTE_KIND = 12
MERGED_AGGREGATE_KIND = 13

SHADOW_EPOCH_NS = 946_684_800 * 10**9  # Shadow's clock starts at 2000-01-01T00:00:00Z


@dataclass(frozen=True)
class Wire:
    """The stages a run puts on the wire. blocks is the block pipeline: everything block-coupled
    (blocks / consensus blocks / payloads, columns, AC, PTC and sync votes, merged aggregates,
    merges, inclusions into blocks). attestations and aggregates are the legacy or the finality
    ones."""

    blocks: bool
    attestations: bool
    aggregates: bool

    @property
    def full(self) -> bool:
        return self.blocks and self.attestations and self.aggregates


def on_wire(schedule_data: dict | None) -> Wire:
    """The stages run.only puts on the wire: all three in a full run (only null, empty or absent,
    or no schedule.json), else the listed ones and never the block pipeline. The plan is drawn the
    same either way, so a kind's plan data alone does not mean it was published."""
    only = ((schedule_data or {}).get("run") or {}).get("only") or []
    if not only:
        return Wire(True, True, True)
    return Wire(False, "attestations" in only, "aggregations" in only)


def slot_start_ns(run: dict, slot: int) -> int:
    """A slot's start on the Shadow clock: every host starts at sim time 0 (the Shadow epoch)
    and RunNode starts slot 0 startup_seconds later."""
    return SHADOW_EPOCH_NS + (run["startup_seconds"] + slot * run["slot_duration_seconds"]) * 10**9


# pub key: (kind, slot, subnet, attester, origin) -> (t_ns, voted_origin); voted_origin is the
# voted block's origin, or -1 for the prior head, no block, or a kind that does not vote
PubKey = tuple[int, int, int, int, int]
# arrival: (node, kind, slot, subnet, attester, origin, t_ns)
Arrival = tuple[int, int, int, int, int, int, int]
# merge (pq): (node, round, committees, total, round_start_ns, start_ns, end_ns, due_ns)
Merge = tuple[int, int, int, int, int, int, int, int]


def parse_events(lines: Iterable[str]) -> tuple[dict[PubKey, tuple[int, int]], list[Arrival]]:
    """Parse slog JSON lines into publishes and arrivals; ignore other lines."""
    pubs: dict[PubKey, tuple[int, int]] = {}
    arrs: list[Arrival] = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        match ev.get("msg"):
            case "publish":
                key = (ev["kind"], ev["slot"], ev["subnet"], ev["attester"], ev["origin"])
                pubs[key] = (ev["t_ns"], ev["voted_origin"])
            case "arrival":
                arrs.append(
                    (ev["node"], ev["kind"], ev["slot"], ev["subnet"], ev["attester"], ev["origin"], ev["t_ns"])
                )
    return pubs, arrs


def parse_merges(lines: Iterable[str]) -> list[Merge]:
    """Parse the pq merge lines (metrics.SlogTracer.OnMerge); ignore other lines."""
    merges: list[Merge] = []
    for line in lines:
        line = line.strip()
        if '"merge"' not in line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if ev.get("msg") == "merge":
            merges.append((
                ev["node"], ev["slot"], ev["committees"], ev["total"], ev["round_start_ns"],
                ev["start_ns"], ev["end_ns"], ev["due_ns"],
            ))
    return merges


# Inclusion inputs. votes: (kind, slot, subnet, val) -> voted_origin of each published
# attestation (kinds 2 and 8). bits: (kind, slot, committee, aggregator) -> aggregation bits of
# each published aggregate (kinds 3 and 9). inclusions: (block slot, kind, aggregate slot,
# subnet, attester) per included aggregate. merge_inputs: (round, node) -> [(committee,
# aggregator)] of each pq merge.
Votes = dict[tuple[int, int, int, int], int]
Bits = dict[tuple[int, int, int, int], bytes]
Inclusion = tuple[int, int, int, int, int]
MergeInputs = dict[tuple[int, int], list[tuple[int, int]]]


def parse_inclusion_events(
    lines: Iterable[str],
) -> tuple[Votes, Bits, list[Inclusion], MergeInputs]:
    """Parse what the inclusion report needs from slog lines: the attestation votes, the aggregate
    bits (publish lines), the include lines and the merge inputs; ignore other lines."""
    votes: Votes = {}
    bits: Bits = {}
    inclusions: list[Inclusion] = []
    merge_inputs: MergeInputs = {}
    for line in lines:
        line = line.strip()
        if not line or ('"publish"' not in line and '"include"' not in line
                        and '"merge"' not in line):
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        match ev.get("msg"):
            case "publish":
                kind = ev["kind"]
                if kind in (ATTEST_KIND, FINALITY_ATTESTATION_KIND):
                    votes[(kind, ev["slot"], ev["subnet"], ev["attester"])] = ev["voted_origin"]
                elif kind in (AGGREGATE_KIND, FINALITY_AGGREGATE_KIND) and "bits" in ev:
                    bits[(kind, ev["slot"], ev["subnet"], ev["attester"])] = (
                        base64.b64decode(ev["bits"]))
            case "include":
                inclusions.append(
                    (ev["slot"], ev["kind"], ev["agg_slot"], ev["subnet"], ev["attester"]))
            case "merge":
                merge_inputs[(ev["slot"], ev["node"])] = [
                    (c, a) for c, a in ev.get("inputs") or []]
    return votes, bits, inclusions, merge_inputs


def _bit(b: bytes | None, i: int) -> bool:
    return b is not None and 0 <= i < len(b) * 8 and bool(b[i >> 3] & (1 << (i & 7)))


def _fc_position(schedule_data: dict) -> Callable[[int, int], tuple[int, int]]:
    """(slot, val) -> (committee, index) of a finality attestation, as the Go schedule deals it: the
    cell rank with one committee per subnet; with FC committees, committee bucket·S + subnet and
    the rank among the cell positions of the same bucket (schedule.committeeIndex)."""
    subnet_of = schedule_data["finality_subnet_of"]
    rounds = schedule_data["finality_round_of"]
    subnets = len(schedule_data["finality_subscribers"])
    x = _fc_committees(schedule_data)
    sizes: Counter = Counter()
    rank = []
    for val, subnet in enumerate(subnet_of):
        rank.append(sizes[(subnet, rounds[val])])
        sizes[(subnet, rounds[val])] += 1
    buckets = {sp["slot"]: sp.get("finality_attestation_buckets") for sp in schedule_data["slots"]}
    index: dict[tuple[int, int], list[int]] = {}

    def position(slot: int, val: int) -> tuple[int, int]:
        subnet = subnet_of[val]
        if x <= 1:
            return subnet, rank[val]
        cell = buckets[slot][subnet]
        if (slot, subnet) not in index:
            seen: Counter = Counter()
            idx = []
            for b in cell:
                idx.append(seen[b])
                seen[b] += 1
            index[(slot, subnet)] = idx
        return cell[rank[val]] * subnets + subnet, index[(slot, subnet)][rank[val]]

    return position


def _chain(
    att_kind: int, delay: int | None, num_slots: int,
    position: Callable[[int, int, int], tuple[int, int] | None],
    votes: Votes, aggregated: dict, included: dict,
) -> dict:
    """One vote chain (attestation kind → aggregates → blocks): per slot, the published
    attestations, those whose bit is in any aggregate of their committee, and those whose bit is
    in an aggregate a block included (and of those, the ones that voted for a block). Slots
    whose inclusion block is past the run are listed as not covered and left out of the totals.
    delay None (no block on the wire) ends the chain at the aggregates, over every slot."""
    stages = ("published", "aggregated")
    if delay is not None:
        stages += ("included", "included_voted_block")
    rows: dict[int, dict] = {}
    not_covered: set[int] = set()
    for (kind, slot, subnet, val), voted in sorted(votes.items()):
        if kind != att_kind:
            continue
        if delay is not None and slot + delay >= num_slots:
            not_covered.add(slot)
            continue
        pos = position(slot, subnet, val)
        block = {} if delay is None else {"block": slot + delay}
        row = rows.setdefault(slot, {"slot": slot, **block, **dict.fromkeys(stages, 0)})
        row["published"] += 1
        if pos is None:
            continue
        committee, i = pos
        if any(_bit(b, i) for b in aggregated.get((slot, committee), [])):
            row["aggregated"] += 1
        if delay is not None and any(_bit(b, i) for b in included.get((slot, committee), [])):
            row["included"] += 1
            if voted >= 0:
                row["included_voted_block"] += 1
    slots = [rows[s] for s in sorted(rows)]
    rep: dict = {"slots": slots}
    if delay is not None:
        rep = {"delay": delay, "not_covered": sorted(not_covered), **rep}
    for k in stages:
        rep[k] = sum(r[k] for r in slots)
    return rep


def inclusion_report(schedule_data: dict, votes: Votes, bits: Bits,
                     inclusions: Iterable[Inclusion], merge_inputs: MergeInputs) -> dict:
    """Whose vote reached a block: for each vote chain the run has (legacy attestations →
    aggregates, or FC attestations → FC aggregates, (→ merged aggregate) → block n + d,
    d = pq.inclusion_delay_slots under pq, else 1), per slot how many published attestations
    are in some aggregate and how many in an included one. Bits map to validators through
    schedule.json, as the Go schedule deals committee positions. With no block on the wire
    (run.only) a chain ends at the aggregates: no block, so nothing to include and no slot past
    the run."""
    num_slots = schedule_data["params"]["num_slots"]
    merged_kind = (FINALITY_AGGREGATE_KIND if schedule_data.get("finality_subscribers")
                   else AGGREGATE_KIND)
    pq = schedule_data.get("run", {}).get("pq") or {}
    delay = pq.get("inclusion_delay_slots", 1) if pq.get("enabled") else 1
    if not on_wire(schedule_data).blocks:
        delay = None
    aggregated: dict[int, dict] = {AGGREGATE_KIND: {}, FINALITY_AGGREGATE_KIND: {}}
    for (kind, slot, committee, _agg), b in bits.items():
        aggregated[kind].setdefault((slot, committee), []).append(b)
    included: dict[int, dict] = {AGGREGATE_KIND: {}, FINALITY_AGGREGATE_KIND: {}}
    for _block, kind, slot, subnet, attester in inclusions:
        if kind == MERGED_AGGREGATE_KIND:
            parts = [(c, a) for c, a in merge_inputs.get((slot, attester), [])]
            kind = merged_kind
        else:
            parts = [(subnet, attester)]
        for c, a in parts:
            if (kind, slot, c, a) in bits:
                included[kind].setdefault((slot, c), []).append(bits[(kind, slot, c, a)])
    rep: dict = {}
    if any(k[0] == ATTEST_KIND for k in votes):
        seats = {}
        for sp in schedule_data["slots"]:
            for refs in sp.get("committees") or []:
                for r in refs:
                    seats[(sp["slot"], r["subnet"], r["val"])] = (r["subnet"], r["position"])
        rep["attestations"] = _chain(
            ATTEST_KIND, delay, num_slots, lambda slot, subnet, val: seats.get((slot, subnet, val)),
            votes, aggregated[AGGREGATE_KIND], included[AGGREGATE_KIND])
    if any(k[0] == FINALITY_ATTESTATION_KIND for k in votes):
        fc = _fc_position(schedule_data)
        rep["finality_attestations"] = _chain(
            FINALITY_ATTESTATION_KIND, delay, num_slots, lambda slot, _sub, val: fc(slot, val),
            votes, aggregated[FINALITY_AGGREGATE_KIND], included[FINALITY_AGGREGATE_KIND])
    for name, chain in rep.items():
        p = chain["published"]
        if delay is None:
            a = chain["aggregated"]
            print(f"inclusion ({name}): published {p}, aggregated {a} "
                  f"({a / p if p else 0.0:.3f}); no block on the wire")
            continue
        print(f"inclusion ({name}): published {p}, aggregated {chain['aggregated']}, included "
              f"{chain['included']} ({chain['included'] / p if p else 0.0:.3f}), included "
              f"voting a block {chain['included_voted_block']}; not covered: slots "
              f"{chain['not_covered']}")
    return rep


def merge_mode(schedule_data: dict) -> str | None:
    """The run's pq.merge_mode, or None when pq is off."""
    pq = schedule_data.get("run", {}).get("pq") or {}
    return pq.get("merge_mode") if pq.get("enabled") else None


def superset_on(schedule_data: dict) -> bool:
    """Whether the run drops aggregates by the superset rule: pq on and pq.superset_aggregates
    (on by default; runs from before the knob had the rule whenever pq was on)."""
    pq = schedule_data.get("run", {}).get("pq") or {}
    return bool(pq.get("enabled")) and pq.get("superset_aggregates", True)


BestAggregates = dict[tuple[int, int], tuple[dict[int, int], int]]


def best_aggregates(published: Iterable[tuple[int, int, int, int, bytes]]) -> BestAggregates:
    """Per (slot, committee) of the published (slot, committee, aggregator, t_ns, bits): the
    aggregators whose aggregate has the most bits, with their publish instants, and the first of
    those instants. Under pq a node drops an aggregate whose bits a seen one contains
    (consensus-specs pq), so not every aggregate reaches every node, but every node should end up
    holding one of these."""
    by_key: dict[tuple[int, int], list[tuple[int, int, int]]] = {}
    for slot, subnet, agg, t, bits in published:
        count = int.from_bytes(bits, "little").bit_count()
        by_key.setdefault((slot, subnet), []).append((count, agg, t))
    best: BestAggregates = {}
    for key, aggs in by_key.items():
        top = max(c for c, _, _ in aggs)
        times = {agg: t for c, agg, t in aggs if c == top}
        best[key] = (times, min(times.values()))
    return best


def best_report(label: str, best: BestAggregates, held: dict[tuple[int, int, int], int],
                n: int) -> dict:
    """Per node and (slot, committee): whether and when the node first held a best aggregate
    (held: (node, slot, committee) → t_ns, by arrival or its own publish), from the first
    publish of one."""
    missing: list[tuple[int, int, int]] = []
    delays_ms: list[float] = []
    for (slot, subnet), (_times, first) in sorted(best.items()):
        for node in range(n):
            t = held.get((node, slot, subnet))
            if t is None:
                missing.append((node, slot, subnet))
            else:
                delays_ms.append((t - first) / 1e6)
    rep = {
        "expected": n * len(best),
        "held": n * len(best) - len(missing),
        "missing": len(missing),
        "cdf_ms": cdf(delays_ms),
        "missing_examples": [list(m) for m in missing[:20]],
    }
    c = rep["cdf_ms"]
    print(f"  best {label} per committee (pq): held {rep['held']}/{rep['expected']}, "
          f"missing {rep['missing']}")
    if delays_ms:
        print(f"  best {label} CDF (ms): p50={c['p50']:.1f} p90={c['p90']:.1f} "
              f"p99={c['p99']:.1f} p100={c['p100']:.1f}")
    return rep


def apply_best(rep: dict, best: dict) -> bool:
    """Under pq an aggregate that a node drops is no loss: the kind passes when nothing leaked
    or arrived twice and every node holds a best aggregate of every committee."""
    rep["best"] = best
    rep["ok"] = not rep["leaked"] and not rep["duplicates"] and not best["missing"]
    return rep["ok"]


def _best_held(
    best: BestAggregates, kind: int, arrs: list[Arrival]
) -> dict[tuple[int, int, int], int]:
    held: dict[tuple[int, int, int], int] = {}
    for (slot, subnet), (times, _first) in best.items():
        for agg, t in times.items():
            held[(agg, slot, subnet)] = t
    for node, k, slot, subnet, agg, _o, t in arrs:
        if k != kind or node == agg or agg not in best.get((slot, subnet), ({}, 0))[0]:
            continue
        key = (node, slot, subnet)
        if key not in held or t < held[key]:
            held[key] = t
    return held


def _best_kind(label: str, kind: int, rep: dict, n: int, pubs: dict[PubKey, tuple[int, int]],
               arrs: list[Arrival], bits: Bits) -> bool:
    published = [
        (slot, subnet, agg, pubs[(k, slot, subnet, agg, -1)][0], b)
        for (k, slot, subnet, agg), b in bits.items()
        if k == kind and (k, slot, subnet, agg, -1) in pubs
    ]
    best = best_aggregates(published)
    return apply_best(rep, best_report(label, best, _best_held(best, kind, arrs), n))


def merge_report(merges: list[Merge], mode: str | None) -> dict:
    """The pq merges: per round, who merged how many of its committees and when (ms into the
    round, on the prover: start after any earlier job). A proposer merge also has its due (the
    block instant) and its wait, how long past due it ended: how long the block waited. A
    headline, not a pass/fail invariant."""
    rounds: dict[str, list[dict]] = {}
    ends: list[float] = []
    waits: list[float] = []
    coverage: list[float] = []
    for node, rnd, committees, total, round_ns, start_ns, end_ns, due_ns in sorted(merges):
        row = {
            "node": node, "committees": committees, "total": total,
            "start_ms": (start_ns - round_ns) / 1e6, "end_ms": (end_ns - round_ns) / 1e6,
        }
        if due_ns:
            row["due_ms"] = (due_ns - round_ns) / 1e6
            row["wait_ms"] = max(0.0, (end_ns - due_ns) / 1e6)
            waits.append(row["wait_ms"])
        rounds.setdefault(str(rnd), []).append(row)
        ends.append(row["end_ms"])
        if total:
            coverage.append(committees / total)
    rep: dict = {
        "mode": mode,
        "merges": len(merges),
        "coverage_mean": sum(coverage) / len(coverage) if coverage else 0.0,
        "end_ms": cdf(ends),
        "rounds": rounds,
    }
    print(f"merges ({mode}): {len(merges)}, mean committees merged {rep['coverage_mean']:.3f}, "
          f"end p50={rep['end_ms']['p50']:.1f} ms p100={rep['end_ms']['p100']:.1f} ms")
    if waits:
        rep["late"] = sum(1 for w in waits if w > 0)
        rep["wait_ms"] = cdf(waits)
        print(f"  block wait: {rep['late']} of {len(waits)} late, "
              f"p100={rep['wait_ms']['p100']:.1f} ms")
    return rep


@dataclass
class Result:
    """Block-receipt check: every node != origin receives each block once."""

    arrivals: int
    expected: int
    missing: list[tuple[int, int, int]] = field(default_factory=list)
    duplicates: list[tuple[int, int, int]] = field(default_factory=list)
    delays_ms: list[float] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.missing and not self.duplicates and self.arrivals == self.expected


def analyze(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    node_nums: set[int],
    kind: int = BLOCK_KIND,
) -> Result:
    """Cross-check a block-shaped kind (blocks, ePBS consensus blocks / execution payloads)
    against publishes: every node != origin should receive each published message once."""
    block_pubs = {(s, o): t for (k, s, _sub, _a, o), (t, _v) in pubs.items() if k == kind}
    block_arrs = [(n, s, o, t) for (n, k, s, _sub, _a, o, t) in arrs if k == kind]

    counts = Counter((n, s, o) for n, s, o, _ in block_arrs)
    received = set(counts)
    duplicates = sorted(k for k, c in counts.items() if c > 1)

    missing: list[tuple[int, int, int]] = []
    for slot, origin in block_pubs:
        for node in node_nums:
            if node != origin and (node, slot, origin) not in received:
                missing.append((node, slot, origin))
    missing.sort()

    delays_ms = sorted(
        (t - block_pubs[(s, o)]) / 1e6 for n, s, o, t in block_arrs if (s, o) in block_pubs
    )
    expected = len(block_pubs) * (len(node_nums) - 1)
    return Result(len(block_arrs), expected, missing, duplicates, delays_ms)


def payload_lag(arrs: list[Arrival]) -> list[float]:
    """ePBS headline metric: per (node, slot), the extra wait the payload costs — first
    execution-payload arrival minus first consensus-block arrival, in ms, over the nodes
    that received both. Sorted; empty when the run is not ePBS."""
    first: dict[tuple[int, int, int], int] = {}  # (kind, node, slot) -> min t_ns
    for n, k, s, _sub, _a, _o, t in arrs:
        if k in (CONSENSUS_BLOCK_KIND, EXECUTION_PAYLOAD_KIND):
            key = (k, n, s)
            if key not in first or t < first[key]:
                first[key] = t
    return sorted(
        (t - first[(CONSENSUS_BLOCK_KIND, n, s)]) / 1e6
        for (k, n, s), t in first.items()
        if k == EXECUTION_PAYLOAD_KIND and (CONSENSUS_BLOCK_KIND, n, s) in first
    )


@dataclass
class AttestResult:
    """Attestation check: each attestation reaches exactly subscribers(subnet) \\ {origin}."""

    arrivals: int
    expected: int
    missing: list[tuple[int, int, int, int, int]] = field(default_factory=list)
    leaked: list[tuple[int, int, int, int, int]] = field(default_factory=list)
    duplicates: list[tuple[int, int, int, int, int]] = field(default_factory=list)
    delays_ms: list[float] = field(default_factory=list)
    fraction_voted_block: float = 0.0
    published: int = 0

    @property
    def ok(self) -> bool:
        return (
            not self.missing
            and not self.leaked
            and not self.duplicates
            and self.arrivals == self.expected
        )


def analyze_attestations(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    subscribers: dict[int, set[int]],
) -> AttestResult:
    """Cross-check attestation arrivals against the subscriber sets: each attestation
    reaches exactly subscribers(slot, subnet) \\ {origin} — no missing, leaked, or dup."""
    att_pubs = {(s, sub, a, o): (t, v) for (k, s, sub, a, o), (t, v) in pubs.items() if k == ATTEST_KIND}
    att_arrs = [(n, s, sub, a, o, t) for (n, k, s, sub, a, o, t) in arrs if k == ATTEST_KIND]

    counts = Counter((n, s, sub, a, o) for n, s, sub, a, o, _ in att_arrs)
    received = set(counts)
    duplicates = sorted(k for k, c in counts.items() if c > 1)

    missing: list[tuple[int, int, int, int, int]] = []
    expected = 0
    for slot, subnet, attester, origin in att_pubs:
        for node in subscribers.get(subnet, set()):
            if node == origin:
                continue
            expected += 1
            if (node, slot, subnet, attester, origin) not in received:
                missing.append((node, slot, subnet, attester, origin))
    missing.sort()

    leaked = sorted(
        (n, s, sub, a, o)
        for n, s, sub, a, o, _ in att_arrs
        if n not in subscribers.get(sub, set())
    )
    delays_ms = sorted(
        (t - att_pubs[(s, sub, a, o)][0]) / 1e6
        for n, s, sub, a, o, t in att_arrs
        if (s, sub, a, o) in att_pubs
    )
    block_votes = sum(1 for _t, voted in att_pubs.values() if voted >= 0)
    fraction = block_votes / len(att_pubs) if att_pubs else 0.0
    return AttestResult(
        len(att_arrs), expected, missing, leaked, duplicates, delays_ms, fraction, len(att_pubs)
    )


@dataclass
class ColumnResult:
    """Column check: each column reaches exactly its custodiers \\ {proposer}, once."""

    arrivals: int
    expected: int
    missing: list[tuple[int, int, int, int]] = field(default_factory=list)
    leaked: list[tuple[int, int, int, int]] = field(default_factory=list)
    duplicates: list[tuple[int, int, int, int]] = field(default_factory=list)
    delays_ms: list[float] = field(default_factory=list)
    published: int = 0  # distinct columns (one per active column per slot)

    @property
    def ok(self) -> bool:
        return (
            not self.missing
            and not self.leaked
            and not self.duplicates
            and self.arrivals == self.expected
        )


def analyze_columns(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    custodiers: dict[int, set[int]],
) -> ColumnResult:
    """Cross-check column arrivals (Shadow slog) against the custody sets: each column reaches
    exactly custodiers(column) \\ {origin} — no missing, leaked, or dup. The column index is in
    the subnet field; origin is the proposer (attester is unused, -1)."""
    col_pubs = {(s, col, o): t for (k, s, col, _a, o), (t, _v) in pubs.items() if k == COLUMN_KIND}
    col_arrs = [(n, s, col, o, t) for (n, k, s, col, _a, o, t) in arrs if k == COLUMN_KIND]

    counts = Counter((n, s, col, o) for n, s, col, o, _ in col_arrs)
    received = set(counts)
    duplicates = sorted(k for k, c in counts.items() if c > 1)

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot, col, origin in col_pubs:
        for node in custodiers.get(col, set()):
            if node == origin:
                continue
            expected += 1
            if (node, slot, col, origin) not in received:
                missing.append((node, slot, col, origin))
    missing.sort()

    leaked = sorted(
        (n, s, col, o) for n, s, col, o, _ in col_arrs if n not in custodiers.get(col, set())
    )
    delays_ms = sorted(
        (t - col_pubs[(s, col, o)]) / 1e6 for n, s, col, o, t in col_arrs if (s, col, o) in col_pubs
    )
    return ColumnResult(len(col_arrs), expected, missing, leaked, duplicates, delays_ms, len(col_pubs))


def analyze_columns_csv(path: Path, schedule_data: dict) -> ColumnResult:
    """Column coverage for the simnet backend. The CSV is keyed by (slot, subnet=column) with
    no origin column, so each column's origin is its slot's proposer (which originates every
    column). Custodiers come from schedule.json's column_subscribers; all columns are active
    each slot."""
    custodiers = {col: set(m) for col, m in enumerate(schedule_data["column_subscribers"])}
    proposer_of = {sp["slot"]: sp["proposer"] for sp in schedule_data["slots"]}

    received: dict[tuple[int, int], set[int]] = {}
    counts: Counter = Counter()
    delays_ms: list[float] = []
    leaked: list[tuple[int, int, int, int]] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != COLUMN_KIND:
                continue
            slot, col, node = int(r["slot"]), int(r["subnet"]), int(r["node"])
            origin = proposer_of.get(slot, -1)
            counts[(node, slot, col, origin)] += 1
            received.setdefault((slot, col), set()).add(node)
            delays_ms.append(float(r["delay_ms"]))
            if node not in custodiers.get(col, set()):
                leaked.append((node, slot, col, origin))

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot, origin in proposer_of.items():
        for col in range(len(custodiers)):
            for node in custodiers.get(col, set()):
                if node == origin:
                    continue
                expected += 1
                if node not in received.get((slot, col), set()):
                    missing.append((node, slot, col, origin))
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    published = len(proposer_of) * len(custodiers)
    return ColumnResult(
        sum(counts.values()), expected, sorted(missing), sorted(leaked), duplicates,
        sorted(delays_ms), published,
    )


@dataclass
class SyncMessageResult:
    """Sync-message check: each member's message reaches exactly its subnet's members \\ {member}.
    Carries the head-vote fraction (the sync analogue of an attestation's block-vote fraction)."""

    arrivals: int
    expected: int
    missing: list[tuple[int, int, int, int]] = field(default_factory=list)
    leaked: list[tuple[int, int, int, int]] = field(default_factory=list)
    duplicates: list[tuple[int, int, int, int]] = field(default_factory=list)
    delays_ms: list[float] = field(default_factory=list)
    fraction_voted_head: float = 0.0
    published: int = 0  # distinct messages (one per member per slot)

    @property
    def ok(self) -> bool:
        return (
            not self.missing
            and not self.leaked
            and not self.duplicates
            and self.arrivals == self.expected
        )


def analyze_sync_messages(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    subscribers: dict[int, set[int]],
) -> SyncMessageResult:
    """Cross-check sync-message arrivals (Shadow slog) against the subnet member sets: each
    member's message reaches exactly subscribers(subnet) \\ {member} — no missing, leaked, or dup.
    The member is the attester field (origin -1), like an aggregate's aggregator."""
    sm_pubs = {(s, sub, a): (t, v) for (k, s, sub, a, _o), (t, v) in pubs.items() if k == SYNC_MESSAGE_KIND}
    sm_arrs = [(n, s, sub, a, t) for (n, k, s, sub, a, _o, t) in arrs if k == SYNC_MESSAGE_KIND]

    counts = Counter((n, s, sub, a) for n, s, sub, a, _ in sm_arrs)
    received = set(counts)
    duplicates = sorted(k for k, c in counts.items() if c > 1)

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot, subnet, member in sm_pubs:
        for node in subscribers.get(subnet, set()):
            if node == member:
                continue
            expected += 1
            if (node, slot, subnet, member) not in received:
                missing.append((node, slot, subnet, member))
    missing.sort()

    leaked = sorted(
        (n, s, sub, a) for n, s, sub, a, _ in sm_arrs if n not in subscribers.get(sub, set())
    )
    delays_ms = sorted(
        (t - sm_pubs[(s, sub, a)][0]) / 1e6 for n, s, sub, a, t in sm_arrs if (s, sub, a) in sm_pubs
    )
    head_votes = sum(1 for _t, voted in sm_pubs.values() if voted >= 0)
    fraction = head_votes / len(sm_pubs) if sm_pubs else 0.0
    return SyncMessageResult(
        len(sm_arrs), expected, missing, leaked, duplicates, delays_ms, fraction, len(sm_pubs)
    )


def analyze_sync_messages_csv(path: Path, schedule_data: dict) -> SyncMessageResult:
    """Sync-message coverage for the simnet backend. Keyed by (slot, subnet, attester=member) with
    no origin column; the member is its own origin (excluded from coverage). Members come from
    schedule.json's sync_subscribers (stable across slots); every slot every member publishes one."""
    subscribers = {i: set(m) for i, m in enumerate(schedule_data["sync_subscribers"])}
    slots = [sp["slot"] for sp in schedule_data["slots"]]

    received: dict[tuple[int, int, int], set[int]] = {}
    counts: Counter = Counter()
    voted: dict[tuple[int, int, int], bool] = {}
    delays_ms: list[float] = []
    leaked: list[tuple[int, int, int, int]] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != SYNC_MESSAGE_KIND:
                continue
            slot, subnet, member = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            counts[(node, slot, subnet, member)] += 1
            received.setdefault((slot, subnet, member), set()).add(node)
            voted[(slot, subnet, member)] = int(r["voted_origin"]) >= 0
            delays_ms.append(float(r["delay_ms"]))
            if node not in subscribers.get(subnet, set()):
                leaked.append((node, slot, subnet, member))

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot in slots:
        for subnet, members in subscribers.items():
            for member in members:
                for node in members:
                    if node == member:
                        continue
                    expected += 1
                    if node not in received.get((slot, subnet, member), set()):
                        missing.append((node, slot, subnet, member))
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    head_votes = sum(1 for v in voted.values() if v)
    fraction = head_votes / len(voted) if voted else 0.0
    published = len(slots) * sum(len(m) for m in subscribers.values())
    return SyncMessageResult(
        sum(counts.values()), expected, sorted(missing), sorted(leaked), duplicates,
        sorted(delays_ms), fraction, published,
    )


@dataclass
class AggregateResult:
    """Aggregate check: each aggregator publishes one distinct aggregate (signed with its key)
    on the global topic, which reaches every node EXCEPT that aggregator, exactly once. A node
    receiving it twice (duplicate) or the aggregator receiving its own (leaked) is a failure.
    The aggregator is carried in the attester field (the aggregates are NOT deduped)."""

    arrivals: int
    expected: int
    missing: list[tuple[int, int, int, int]] = field(default_factory=list)
    leaked: list[tuple[int, int, int, int]] = field(default_factory=list)
    duplicates: list[tuple[int, int, int, int]] = field(default_factory=list)
    delays_ms: list[float] = field(default_factory=list)
    published: int = 0  # distinct aggregates (one per aggregator, Σ_c |A_c|)

    @property
    def ok(self) -> bool:
        return (
            not self.missing
            and not self.leaked
            and not self.duplicates
            and self.arrivals == self.expected
        )


def _aggregate_published(schedule_data: dict) -> tuple[set[tuple[int, int, int]], int]:
    """The published aggregates (slot, subnet, aggregator) — one per aggregator — and N."""
    n = schedule_data["params"]["n"]
    published: set[tuple[int, int, int]] = set()
    for sp in schedule_data["slots"]:
        for ci, aggs in enumerate(sp["aggregators"]):
            subnet = sp["subnet_of"][ci]
            for aggregator in aggs:
                published.add((sp["slot"], subnet, aggregator))
    return published, n


def _aggregate_result(
    published: set[tuple[int, int, int]],
    n: int,
    counts: Counter,
    received: dict[tuple[int, int, int], set[int]],
    delays_ms: list[float],
) -> AggregateResult:
    """Shared core: expected = Σ (N − 1) over published aggregates (each reaches every node
    but its aggregator); an arrival at the aggregate's own aggregator is a leak (loopback not
    skipped); a repeat arrival is a duplicate."""
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot, subnet, aggregator in published:
        for node in range(n):
            if node == aggregator:
                continue
            expected += 1
            if node not in received.get((slot, subnet, aggregator), set()):
                missing.append((node, slot, subnet, aggregator))
    leaked = sorted(
        (node, slot, subnet, aggregator)
        for (node, slot, subnet, aggregator) in counts
        if node == aggregator
    )
    return AggregateResult(
        sum(counts.values()), expected, sorted(missing), leaked, duplicates,
        sorted(delays_ms), len(published),
    )


def analyze_aggregates(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> AggregateResult:
    """Cross-check aggregate arrivals (Shadow slog) against the aggregator sets. The aggregator
    is the attester field; origin is unused (-1)."""
    published, n = _aggregate_published(schedule_data)
    agg_pubs = {(s, sub, a): t for (k, s, sub, a, _o), (t, _v) in pubs.items() if k == AGGREGATE_KIND}
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    for node, k, slot, subnet, aggregator, _o, t in arrs:
        if k != AGGREGATE_KIND:
            continue
        counts[(node, slot, subnet, aggregator)] += 1
        received.setdefault((slot, subnet, aggregator), set()).add(node)
        if (slot, subnet, aggregator) in agg_pubs:
            delays_ms.append((t - agg_pubs[(slot, subnet, aggregator)]) / 1e6)
    return _aggregate_result(published, n, counts, received, delays_ms)


def analyze_aggregates_csv(path: Path, schedule_data: dict) -> AggregateResult:
    """Aggregate coverage for the simnet backend. The CSV is keyed by
    (slot, subnet, attester=aggregator); there is no origin column."""
    published, n = _aggregate_published(schedule_data)
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != AGGREGATE_KIND:
                continue
            slot, subnet, aggregator = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            counts[(node, slot, subnet, aggregator)] += 1
            received.setdefault((slot, subnet, aggregator), set()).add(node)
            delays_ms.append(float(r["delay_ms"]))
    return _aggregate_result(published, n, counts, received, delays_ms)


def _sync_contribution_published(schedule_data: dict) -> tuple[set[tuple[int, int, int]], int]:
    """The published contributions (slot, subnet, aggregator) — one per aggregator — and N.
    sync_aggregators is indexed by subnet directly (no subnet_of map)."""
    n = schedule_data["params"]["n"]
    published: set[tuple[int, int, int]] = set()
    for sp in schedule_data["slots"]:
        for subnet, aggs in enumerate(sp.get("sync_aggregators") or []):
            for aggregator in aggs:
                published.add((sp["slot"], subnet, aggregator))
    return published, n


def analyze_sync_contributions(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> AggregateResult:
    """Cross-check sync-contribution arrivals (Shadow slog) against the aggregator sets — the same
    global-topic, distinct-per-aggregator shape as aggregates (aggregator in the attester field)."""
    published, n = _sync_contribution_published(schedule_data)
    cont_pubs = {(s, sub, a): t for (k, s, sub, a, _o), (t, _v) in pubs.items() if k == SYNC_CONTRIBUTION_KIND}
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    for node, k, slot, subnet, aggregator, _o, t in arrs:
        if k != SYNC_CONTRIBUTION_KIND:
            continue
        counts[(node, slot, subnet, aggregator)] += 1
        received.setdefault((slot, subnet, aggregator), set()).add(node)
        if (slot, subnet, aggregator) in cont_pubs:
            delays_ms.append((t - cont_pubs[(slot, subnet, aggregator)]) / 1e6)
    return _aggregate_result(published, n, counts, received, delays_ms)


def analyze_sync_contributions_csv(path: Path, schedule_data: dict) -> AggregateResult:
    """Sync-contribution coverage for the simnet backend (kind=6, attester=aggregator, no origin)."""
    published, n = _sync_contribution_published(schedule_data)
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != SYNC_CONTRIBUTION_KIND:
                continue
            slot, subnet, aggregator = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            counts[(node, slot, subnet, aggregator)] += 1
            received.setdefault((slot, subnet, aggregator), set()).add(node)
            delays_ms.append(float(r["delay_ms"]))
    return _aggregate_result(published, n, counts, received, delays_ms)


def _ac_vote_result(
    published: dict[tuple[int, int, int], bool],
    n: int,
    counts: Counter,
    received: dict[tuple[int, int, int], set[int]],
    delays_ms: list[float],
) -> AttestResult:
    """Shared core: each published AC vote (slot, val, origin) — one per voter on the single global
    topic — must reach every node EXCEPT its publisher (origin), exactly once; a repeat arrival is a
    duplicate and the publisher recording its own copy (loopback not skipped) is a leak. There are no
    subnets, so any other node may receive it (no membership leak). Carries the voted-block fraction
    over the published votes, like an attestation's."""
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    missing: list[tuple[int, int, int, int, int]] = []
    expected = 0
    for slot, val, origin in published:
        for node in range(n):
            if node == origin:
                continue
            expected += 1
            if node not in received.get((slot, val, origin), set()):
                missing.append((node, slot, -1, val, origin))
    leaked = sorted(
        (node, slot, -1, val, origin)
        for (node, slot, val, origin) in counts
        if node == origin
    )
    block_votes = sum(1 for v in published.values() if v)
    fraction = block_votes / len(published) if published else 0.0
    return AttestResult(
        sum(counts.values()), expected, sorted(missing), leaked, duplicates,
        sorted(delays_ms), fraction, len(published),
    )


def analyze_ac_votes(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    schedule_data: dict,
    kind: int = AC_VOTE_KIND,
    voters_key: str = "ac_voters",
) -> AttestResult:
    """Cross-check AC-vote arrivals (Shadow slog) against the per-slot voter sets — the global-topic,
    N−1 coverage shape of an aggregate, but the publisher rides Origin (not Attester) and the vote
    carries its voted block. Each voter publishes one vote, identified by (slot, val, origin).
    kind/voters_key retarget the same shape at the PTC vote (analyze_ptc_votes), whose voted block
    is the payload's origin when the payload was present."""
    n = schedule_data["params"]["n"]
    published: dict[tuple[int, int, int], bool] = {}
    for sp in schedule_data["slots"]:
        for r in sp.get(voters_key) or []:
            key = (sp["slot"], r["val"], r["node"])
            vo = pubs.get((kind, sp["slot"], -1, r["val"], r["node"]), (0, -1))[1]
            published[key] = vo >= 0
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    av_pubs = {(s, a, o): t for (k, s, _sub, a, o), (t, _v) in pubs.items() if k == kind}
    for node, k, slot, _sub, val, origin, t in arrs:
        if k != kind:
            continue
        counts[(node, slot, val, origin)] += 1
        received.setdefault((slot, val, origin), set()).add(node)
        if (slot, val, origin) in av_pubs:
            delays_ms.append((t - av_pubs[(slot, val, origin)]) / 1e6)
    return _ac_vote_result(published, n, counts, received, delays_ms)


def analyze_ptc_votes(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> AttestResult:
    """PTC-vote coverage (ePBS): the AC-vote shape over the per-slot ptc_voters draw; the
    fraction_voted_block field carries the payload-present fraction."""
    return analyze_ac_votes(pubs, arrs, schedule_data, kind=PTC_VOTE_KIND, voters_key="ptc_voters")


def analyze_ac_votes_csv(
    path: Path,
    schedule_data: dict,
    kind: int = AC_VOTE_KIND,
    voters_key: str = "ac_voters",
) -> AttestResult:
    """AC-vote coverage for the simnet backend. The CSV is keyed by (slot, attester=val) with no
    origin column, so each vote's publisher comes from schedule.json's ac_voters draw; the vote
    rides the CSV's voted_origin column. kind/voters_key retarget it at the PTC vote."""
    n = schedule_data["params"]["n"]
    origin_of: dict[tuple[int, int], int] = {}  # (slot, val) -> publishing node
    for sp in schedule_data["slots"]:
        for r in sp.get(voters_key) or []:
            origin_of[(sp["slot"], r["val"])] = r["node"]

    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    voted: dict[tuple[int, int, int], bool] = {}
    delays_ms: list[float] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != kind:
                continue
            slot, val, node = int(r["slot"]), int(r["attester"]), int(r["node"])
            origin = origin_of.get((slot, val), -1)
            counts[(node, slot, val, origin)] += 1
            received.setdefault((slot, val, origin), set()).add(node)
            voted[(slot, val, origin)] = int(r["voted_origin"]) >= 0
            delays_ms.append(float(r["delay_ms"]))

    published = {(s, val, o): voted.get((s, val, o), False) for (s, val), o in origin_of.items()}
    return _ac_vote_result(published, n, counts, received, delays_ms)


def analyze_ptc_votes_csv(path: Path, schedule_data: dict) -> AttestResult:
    """PTC-vote coverage for the simnet backend (see analyze_ptc_votes)."""
    return analyze_ac_votes_csv(path, schedule_data, kind=PTC_VOTE_KIND, voters_key="ptc_voters")


def _finality_receivers(
    schedule_data: dict,
) -> tuple[Callable[[int, int], set[int]], Callable[[int, int], set[int]]]:
    """(required, allowed) receiver sets of an attestation keyed by (AC slot, subnet). required =
    the subnet's stable members ∪ that round's aggregator HOST nodes: the hosts are subscribed from
    the pre-join through the aggregation deadline, and collecting the round's attestations is their
    whole job — REQUIRED receivers, not leaks. `allowed` also includes the NEXT slot's aggregator
    hosts: they pre-join at the start of slot s (for s+1),
    BEFORE slot s's attestations publish, so they hear the round's tail by construction — legitimate
    receivers, but not required (their mesh may still be forming). With FC committees the hosts of
    every committee c on the subnet (c % S) count: each holds the subnet until the deadline. (The
    publisher is excluded by the callers, which know each attestation's host.)"""
    members = {i: set(m) for i, m in enumerate(schedule_data["finality_subscribers"])}
    subnets = len(schedule_data["finality_subscribers"])
    agg_hosts: dict[tuple[int, int], set[int]] = {}
    for sp in schedule_data["slots"]:
        for c, refs in enumerate(sp.get("finality_aggregators") or []):
            agg_hosts.setdefault((sp["slot"], c % subnets), set()).update(r["node"] for r in refs)

    def required(key: int, subnet: int) -> set[int]:
        return members.get(subnet, set()) | agg_hosts.get((key, subnet), set())

    def allowed(key: int, subnet: int) -> set[int]:
        return required(key, subnet) | agg_hosts.get((key + 1, subnet), set())

    return required, allowed


def analyze_finality_attestations(
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    schedule_data: dict,
) -> SyncMessageResult:
    """Cross-check finality-attestation arrivals (Shadow slog) against the expected receiver sets:
    each validator's attestation reaches the required receivers (_finality_receivers) \\ {host} — no
    missing, leaked (beyond the allowed set), or dup. The validator is the attester field and the
    host is the origin (which it's excluded from), like an attestation; the slot field carries the
    AC slot (the expected sets derive from the actual publishes, so the round filter is
    implicit)."""
    required, allowed = _finality_receivers(schedule_data)
    kind = FINALITY_ATTESTATION_KIND
    fatt_pubs = {(s, sub, a, o): t for (k, s, sub, a, o), (t, _v) in pubs.items() if k == kind}
    fatt_arrs = [(n, s, sub, a, o, t) for (n, k, s, sub, a, o, t) in arrs if k == kind]

    # Arrivals at allowed-but-not-required receivers are real receipts but outside the strict
    # got==want contract — dropped from the accounting (not leaks, not counted); beyond the
    # allowed set is a leak.
    leaked = sorted(
        (n, s, sub, a) for n, s, sub, a, _o, _t in fatt_arrs if n not in allowed(s, sub)
    )
    strict = [(n, s, sub, a, o, t) for n, s, sub, a, o, t in fatt_arrs if n in required(s, sub)]

    counts = Counter((n, s, sub, a, o) for n, s, sub, a, o, _ in strict)
    received = set(counts)
    duplicates = sorted((n, s, sub, a) for (n, s, sub, a, _o), c in counts.items() if c > 1)

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    for slot, subnet, val, host in fatt_pubs:
        for node in required(slot, subnet):
            if node == host:
                continue
            expected += 1
            if (node, slot, subnet, val, host) not in received:
                missing.append((node, slot, subnet, val))
    missing.sort()

    delays_ms = sorted(
        (t - fatt_pubs[(s, sub, a, o)]) / 1e6
        for n, s, sub, a, o, t in strict if (s, sub, a, o) in fatt_pubs
    )
    return SyncMessageResult(
        len(strict), expected, missing, leaked, duplicates, delays_ms, 0.0, len(fatt_pubs)
    )


def _finality_attestations(schedule_data: dict) -> list[tuple[int, int, int]]:
    """The (subnet, val, host) of every potential attestation, on ITS validator's drawn subnet
    (finality_subnet_of — subnets partition the validator set, so a host publishes wherever its
    keys landed, fanning out beyond its own membership). The caller filters to the round's
    validators per AC slot. A validator's host comes from validator_counts when present (the Dist
    seam: node i hosts the contiguous ids [Σ counts[:i], Σ counts[:i+1])), else uniform V→N (val % N
    == host) — the same duties FinalityAttestationDuties produces."""
    n = schedule_data["params"]["n"]
    subnet_of = schedule_data["finality_subnet_of"]
    counts = schedule_data.get("validator_counts")
    if counts is not None:
        host_of = []
        for host, c in enumerate(counts):
            host_of += [host] * c
    else:
        host_of = [val % n for val in range(len(subnet_of))]
    return [(subnet, val, host_of[val]) for val, subnet in enumerate(subnet_of)]


def analyze_finality_attestations_csv(path: Path, schedule_data: dict) -> SyncMessageResult:
    """Finality-attestation coverage for the simnet backend. Keyed by (slot=round key, subnet,
    attester=val) with no origin column; an attestation's host (publisher, excluded from its
    coverage) comes from _finality_attestations (validator_counts when present, else val % N).
    Expected receivers come from _finality_receivers (stable members ∪ the round's aggregator
    hosts). The expected attesters of AC slot s are the round-(s % k) validators, one slot per fslot
    each; allowed-but-not-required arrivals (the next round's pre-joined aggregator hosts) are
    dropped from the strict accounting."""
    attestations = _finality_attestations(schedule_data)
    required, allowed = _finality_receivers(schedule_data)
    k = schedule_data["params"]["ac_slots_per_finality_slot"]
    rounds = schedule_data["finality_round_of"]
    keys = [sp["slot"] for sp in schedule_data["slots"]]

    received: dict[tuple[int, int, int], set[int]] = {}
    counts: Counter = Counter()
    delays_ms: list[float] = []
    leaked: list[tuple[int, int, int, int]] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != FINALITY_ATTESTATION_KIND:
                continue
            slot, subnet, val = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            if node not in allowed(slot, subnet):
                leaked.append((node, slot, subnet, val))
                continue
            if node not in required(slot, subnet):
                continue  # the next round's pre-joined aggregator host: real, outside the contract
            counts[(node, slot, subnet, val)] += 1
            received.setdefault((slot, subnet, val), set()).add(node)
            delays_ms.append(float(r["delay_ms"]))

    missing: list[tuple[int, int, int, int]] = []
    expected = 0
    published = 0
    for key in keys:
        for subnet, val, host in attestations:
            if rounds[val] != key % k:
                continue  # not this round's validator
            published += 1
            for node in required(key, subnet):
                if node == host:
                    continue
                expected += 1
                if node not in received.get((key, subnet, val), set()):
                    missing.append((node, key, subnet, val))
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    return SyncMessageResult(
        sum(counts.values()), expected, sorted(missing), sorted(leaked), duplicates,
        sorted(delays_ms), 0.0, published,
    )


def _fc_committees(schedule_data: dict) -> int:
    return schedule_data["params"].get("fc_committees_per_subnet_per_slot", 1)


def _finality_committee_of(schedule_data: dict) -> Callable[[int, int, int], int]:
    if _fc_committees(schedule_data) <= 1:
        return lambda _key, subnet, _val: subnet
    subnets = len(schedule_data["finality_subscribers"])
    rounds = schedule_data["finality_round_of"]
    sizes: Counter = Counter()
    rank = []
    for val, subnet in enumerate(schedule_data["finality_subnet_of"]):
        rank.append(sizes[(subnet, rounds[val])])
        sizes[(subnet, rounds[val])] += 1
    buckets = {sp["slot"]: sp["finality_attestation_buckets"] for sp in schedule_data["slots"]}
    return lambda key, subnet, val: buckets[key][subnet][rank[val]] * subnets + subnet


def _finality_aggregate_published(schedule_data: dict) -> tuple[set[tuple[int, int, int]], int]:
    """The published finality aggregates (AC slot, committee, aggregator host node) — one per
    distinct HOST (two selected validators on one node dedupe to one aggregate) — and N. Every slot
    carries a fresh draw. The committee is the aggregator list's index (the
    subnet with one committee per subnet), as the aggregate's subnet field carries it."""
    n = schedule_data["params"]["n"]
    published: set[tuple[int, int, int]] = set()
    for sp in schedule_data["slots"]:
        for c, refs in enumerate(sp.get("finality_aggregators") or []):
            for ref in refs:
                published.add((sp["slot"], c, ref["node"]))
    return published, n


def finality_aggregation_due(schedule_data: dict) -> Callable[[int, int], int]:
    """(AC slot, committee) -> its configured aggregation deadline, ns on the Shadow clock: the
    slot start + round_aggregation_fraction % of the slot (Go: finalityAggDue). With FC
    committees (X > 1), committee c is due at floor((c // S + 1) · D / X) ms, D that deadline in
    whole ms (Go: committeeAt)."""
    run = schedule_data["run"]
    fraction = run["decoupled_consensus"]["round_aggregation_fraction"]
    due_ns = fraction * run["slot_duration_seconds"] * 10**9 // 100
    x = _fc_committees(schedule_data)
    subnets = len(schedule_data["finality_subscribers"])

    def due(slot: int, committee: int) -> int:
        at = due_ns
        if x > 1:
            at = (committee // subnets + 1) * (due_ns // 10**6) // x * 10**6
        return slot_start_ns(run, slot) + at

    return due


def finality_coverage_at_deadline(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> dict[tuple[int, int], float]:
    """Per (round key, committee): the fraction of the committee's published attestations that
    reached its aggregator HOSTS by the aggregation deadline — "how many of the round's attestations
    does each aggregate capture?", the Python twin of the Go Recorder's FinalityCoverageAtDeadline
    (a headline metric, NOT an invariant: a late tail lowers it without being a failure). With
    aggregates on the wire the deadline is observed: each host's own FinalityAggregate publish
    instant (all of a committee's aggregates publish at one fixed instant by construction), and
    (key, committee) cells whose hosts published no aggregate are skipped (no deadline to measure
    against). Without (run.only), it is the configured one (finality_aggregation_due) for every
    planned host. An attestation is not expected back at its own publisher. Keys are AC slots. An
    attestation's committee is i·S + subnet, i = finality_attestation_buckets at its cell rank (the
    ascending-validator rank of schedule/position.go); it is the subnet with one committee per
    subnet. Shadow-slog only: the simnet CSV carries per-message delays, not the absolute instants
    this comparison needs."""
    agg_pub_t = {(s, sub, a): t for (k, s, sub, a, _o), (t, _v) in pubs.items()
                 if k == FINALITY_AGGREGATE_KIND}
    configured = (None if on_wire(schedule_data).aggregates
                  else finality_aggregation_due(schedule_data))
    first_arr: dict[tuple[int, int, int, int, int], int] = {}
    for n, k, s, sub, a, o, t in arrs:
        if k != FINALITY_ATTESTATION_KIND:
            continue
        key = (n, s, sub, a, o)
        if key not in first_arr or t < first_arr[key]:
            first_arr[key] = t
    published, _n = _finality_aggregate_published(schedule_data)
    hosts: dict[tuple[int, int], set[int]] = {}
    for key, c, host in published:
        hosts.setdefault((key, c), set()).add(host)
    committee_of = _finality_committee_of(schedule_data)
    total: Counter = Counter()
    covered: Counter = Counter()
    for (k, s, sub, val, origin), (_t, _v) in pubs.items():
        if k != FINALITY_ATTESTATION_KIND:
            continue
        c = committee_of(s, sub, val)
        for host in hosts.get((s, c), ()):
            if host == origin:
                continue
            due = agg_pub_t.get((s, c, host)) if configured is None else configured(s, c)
            if due is None:
                continue  # this host never published: no deadline for the pair
            total[(s, c)] += 1
            at = first_arr.get((host, s, sub, val, origin))
            if at is not None and at <= due:
                covered[(s, c)] += 1
    return {cell: covered[cell] / n for cell, n in total.items()}


def _print_coverage_at_deadline(
    kinds: dict, cov: dict[tuple[int, int], float], schedule_data: dict
) -> None:
    label = "committee" if _fc_committees(schedule_data) > 1 else "subnet"
    by_slot: dict[str, dict[str, float]] = {}
    for (slot, cell), frac in sorted(cov.items()):
        by_slot.setdefault(str(slot), {})[str(cell)] = round(frac, 4)
    kinds["finality_attestations"]["coverage_at_deadline"] = by_slot
    print(f"  attestation coverage at the aggregation deadline (per slot/{label}):")
    for slot, cells in by_slot.items():
        line = "  ".join(f"{label} {c}: {f:.3f}" for c, f in cells.items())
        print(f"    slot {slot}: {line}")


def _global_aggregates(
    kind: int, published: set[tuple[int, int, int]], n: int,
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival],
) -> AggregateResult:
    """Cross-check a distinct-per-aggregator global flood (aggregator in the attester field,
    origin -1) against its published set."""
    agg_pubs = {(s, sub, a): t for (k, s, sub, a, _o), (t, _v) in pubs.items() if k == kind}
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    for node, k, slot, subnet, aggregator, _o, t in arrs:
        if k != kind:
            continue
        counts[(node, slot, subnet, aggregator)] += 1
        received.setdefault((slot, subnet, aggregator), set()).add(node)
        if (slot, subnet, aggregator) in agg_pubs:
            delays_ms.append((t - agg_pubs[(slot, subnet, aggregator)]) / 1e6)
    return _aggregate_result(published, n, counts, received, delays_ms)


def _global_aggregates_csv(
    kind: int, published: set[tuple[int, int, int]], n: int, path: Path
) -> AggregateResult:
    """_global_aggregates for the simnet backend's CSV (attester=aggregator, no origin)."""
    counts: Counter = Counter()
    received: dict[tuple[int, int, int], set[int]] = {}
    delays_ms: list[float] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != kind:
                continue
            slot, subnet, aggregator = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            counts[(node, slot, subnet, aggregator)] += 1
            received.setdefault((slot, subnet, aggregator), set()).add(node)
            delays_ms.append(float(r["delay_ms"]))
    return _aggregate_result(published, n, counts, received, delays_ms)


def analyze_finality_aggregates(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> AggregateResult:
    """Cross-check finality-aggregate arrivals (Shadow slog) against the aggregator sets — the same
    global-topic, distinct-per-aggregator shape as aggregates (aggregator in the attester field,
    origin -1). The finality slot rides the slot field."""
    published, n = _finality_aggregate_published(schedule_data)
    return _global_aggregates(FINALITY_AGGREGATE_KIND, published, n, pubs, arrs)


def analyze_finality_aggregates_csv(path: Path, schedule_data: dict) -> AggregateResult:
    """Finality-aggregate coverage for the simnet backend (kind=9, slot=finality slot,
    attester=aggregator, no origin)."""
    published, n = _finality_aggregate_published(schedule_data)
    return _global_aggregates_csv(FINALITY_AGGREGATE_KIND, published, n, path)


def _merged_aggregate_published(schedule_data: dict) -> tuple[set[tuple[int, int, int]], int]:
    """The merged aggregates (slot, -1, proof aggregator) of a pq run — one per proof
    aggregator per slot (slots[].proof_aggregators) — and N."""
    published = {
        (sp["slot"], -1, node)
        for sp in schedule_data["slots"]
        for node in sp.get("proof_aggregators") or []
    }
    return published, schedule_data["params"]["n"]


def analyze_merged_aggregates(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], schedule_data: dict
) -> AggregateResult:
    """Merged-aggregate coverage (kind=13, Shadow slog): every node but the proof aggregator."""
    published, n = _merged_aggregate_published(schedule_data)
    return _global_aggregates(MERGED_AGGREGATE_KIND, published, n, pubs, arrs)


def analyze_merged_aggregates_csv(path: Path, schedule_data: dict) -> AggregateResult:
    """analyze_merged_aggregates for the simnet backend."""
    published, n = _merged_aggregate_published(schedule_data)
    return _global_aggregates_csv(MERGED_AGGREGATE_KIND, published, n, path)


def load_proposers(run_dir: Path) -> list[int] | None:
    """Per-slot block proposer (a supernode) from schedule.json, or None (block-only run)."""
    path = run_dir / "schedule.json"
    if not path.exists():
        return None
    return [sp["proposer"] for sp in json.loads(path.read_text())["slots"]]


def load_supernodes(run_dir: Path) -> set[int] | None:
    """Supernode ids from topology.json, or None if absent. Runs from before the supernode
    flag mark supernodes by 1024 Mbit upload."""
    path = run_dir / "topology.json"
    if not path.exists():
        return None
    nodes = json.loads(path.read_text())["nodes"]
    return {n["num"] for n in nodes if n.get("supernode", n["upload_bw_mbps"] >= 1024)}


def block_origins(pubs: dict[PubKey, tuple[int, int]]) -> dict[int, int]:
    """slot -> publishing node for each block (or ePBS consensus block) publish."""
    return {s: o for (k, s, _sub, _a, o) in pubs if k in (BLOCK_KIND, CONSENSUS_BLOCK_KIND)}


def check_proposers(
    proposers: list[int],
    supernodes: set[int],
    block_origins: dict[int, int] | None = None,
) -> list[str]:
    """Cross-backend proposer guard: every scheduled proposer must be a supernode (if the run
    has any; without supernodes every node proposes in turn), and — when per-slot block
    origins are available (the Shadow event path) — each block must be published by its
    slot's scheduled proposer. Returns human-readable violations ([] means OK), so both
    backends fail loudly if they, or schedule.json and topology.json, ever disagree."""
    problems = []
    for slot, p in enumerate(proposers):
        if supernodes and p not in supernodes:
            problems.append(f"slot {slot}: proposer {p} is not a supernode")
    for slot, origin in (block_origins or {}).items():
        if slot < len(proposers) and origin != proposers[slot]:
            problems.append(
                f"slot {slot}: block origin {origin} != scheduled proposer {proposers[slot]}"
            )
    return problems


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile (matches the Go metrics package)."""
    if not values:
        return 0.0
    s = sorted(values)
    rank = max(math.ceil(p / 100 * len(s)), 1)
    return s[rank - 1]


def cdf(delays_ms: list[float]) -> dict[str, float]:
    """Headline arrival CDF (count + p50/p90/p99/p100). One place computes
    percentiles so the Shadow and simnet backends are summarized identically."""
    return {
        "count": len(delays_ms),
        "p50": percentile(delays_ms, 50),
        "p90": percentile(delays_ms, 90),
        "p99": percentile(delays_ms, 99),
        "p100": percentile(delays_ms, 100),
    }


PERCENTILES = (1, 5, 10, 25, 50, 75, 90, 95, 99, 99.9, 100)


def percentile_grid(delays_ms: list[float]) -> dict[str, float]:
    """Fine percentile grid, enough to plot a CDF from analysis.json without ever
    re-parsing the run's shadow.data."""
    return {f"p{g:g}": percentile(delays_ms, g) for g in PERCENTILES}


def delay_details(
    pubs: dict[PubKey, tuple[int, int]], arrs: list[Arrival], kind: int
) -> tuple[dict[int, list[float]], list[PubKey]]:
    """Per-slot arrival delays and publisher-side drops (publishes nobody received) for one
    kind. Publish and arrival log the same identity fields, so the exact-key match is
    uniform across kinds; for the finality kinds the slot field is the finality slot."""
    pub_t = {key: t for key, (t, _v) in pubs.items() if key[0] == kind}
    per_slot: dict[int, list[float]] = {}
    reached: Counter = Counter()
    for n, k, s, sub, a, o, t in arrs:
        key = (k, s, sub, a, o)
        if k != kind or key not in pub_t:
            continue
        per_slot.setdefault(s, []).append((t - pub_t[key]) / 1e6)
        reached[key] += 1
    drops = sorted(key for key in pub_t if not reached[key])
    return per_slot, drops


def delays_from_csv(path: Path, kind: int = BLOCK_KIND) -> list[float]:
    """Arrival delays (ms) of the given kind from a slot-sim CSV — the simnet backend's
    output, read in the same units as the Shadow path's delays. Pre-attestation CSVs
    have no `kind` column; those rows are all blocks."""
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    return [float(r["delay_ms"]) for r in rows if int(r.get("kind", BLOCK_KIND)) == kind]


def analyze_attestations_csv(path: Path, schedule_data: dict) -> AttestResult:
    """Coverage/no-leak for the simnet backend (the real cross-backend graph). The arrival
    CSV is keyed by (slot, subnet, attester) with no origin column, so each attestation's
    origin comes from schedule.json's draw. Each published attestation must reach exactly
    subscribers(subnet) \\ {origin} — missing/leaked/duplicate all fail."""
    subscribers = {subnet: set(m) for subnet, m in enumerate(schedule_data["subnet_subscribers"])}
    origin_of: dict[tuple[int, int, int], int] = {}  # (slot,subnet,attester) -> publishing node
    for sp in schedule_data["slots"]:
        for com in sp["committees"]:
            for ref in com:
                origin_of[(sp["slot"], ref["subnet"], ref["val"])] = ref["node"]

    received: dict[tuple[int, int, int], set[int]] = {}
    counts: Counter = Counter()
    voted: dict[tuple[int, int, int], bool] = {}
    delays_ms: list[float] = []
    leaked: list[tuple[int, int, int, int, int]] = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if int(r.get("kind", BLOCK_KIND)) != ATTEST_KIND:
                continue
            slot, subnet, attester = int(r["slot"]), int(r["subnet"]), int(r["attester"])
            node = int(r["node"])
            key = (slot, subnet, attester)
            origin = origin_of.get(key, -1)
            counts[(node, slot, subnet, attester, origin)] += 1
            received.setdefault(key, set()).add(node)
            voted[key] = int(r["voted_origin"]) >= 0
            delays_ms.append(float(r["delay_ms"]))
            if node not in subscribers.get(subnet, set()):
                leaked.append((node, slot, subnet, attester, origin))

    missing: list[tuple[int, int, int, int, int]] = []
    expected = 0
    for (slot, subnet, attester), origin in origin_of.items():
        for node in subscribers.get(subnet, set()):
            if node == origin:
                continue
            expected += 1
            if node not in received.get((slot, subnet, attester), set()):
                missing.append((node, slot, subnet, attester, origin))
    duplicates = sorted(k for k, c in counts.items() if c > 1)
    block_votes = sum(1 for v in voted.values() if v)
    fraction = block_votes / len(voted) if voted else 0.0
    return AttestResult(
        sum(counts.values()), expected, sorted(missing), sorted(leaked), duplicates,
        sorted(delays_ms), fraction, len(origin_of),
    )


def load_run(run_dir: Path) -> tuple[dict[PubKey, tuple[int, int]], list[Arrival], set[int]]:
    """Read every host's stdout under run_dir/shadow.data/hosts/node*/."""
    all_lines, node_nums = _run_lines(run_dir)
    pubs, arrs = parse_events(all_lines)
    return pubs, arrs, node_nums


def _run_lines(run_dir: Path) -> tuple[list[str], set[int]]:
    hosts_dir = run_dir / "shadow.data" / "hosts"
    node_nums: set[int] = set()
    all_lines: list[str] = []
    for host in sorted(hosts_dir.glob("node*")):
        m = re.fullmatch(r"node(\d+)", host.name)
        if not m:
            continue
        node_nums.add(int(m.group(1)))
        for out in host.glob("slot-sim-node.*.stdout"):
            all_lines.extend(out.read_text().splitlines())
    return all_lines, node_nums


def _kind_report(
    label: str,
    plural: str,
    res,
    pubs: dict[PubKey, tuple[int, int]],
    arrs: list[Arrival],
    kind: int,
    published: int | None = None,
    voted: tuple[str, float] | None = None,
) -> dict:
    """Print one kind's section and return its JSON-ready summary: counts, headline +
    fine-grid CDFs, per-slot CDFs (the boundary-slot contention view), and both loss
    structures — publisher-side drops vs missing-by-receiver."""
    per_slot, drops = delay_details(pubs, arrs, kind)
    if published is None:
        published = getattr(res, "published", 0)
    leaked = getattr(res, "leaked", [])
    missing_by_node = Counter(m[0] for m in res.missing)
    rep = {
        "published": published,
        "arrivals": res.arrivals,
        "expected": res.expected,
        "missing": len(res.missing),
        "leaked": len(leaked),
        "duplicates": len(res.duplicates),
        "publisher_drops": len(drops),
        "ok": res.ok,
        "cdf_ms": cdf(res.delays_ms),
        "percentiles_ms": percentile_grid(res.delays_ms),
        "per_slot": {str(slot): cdf(d) for slot, d in sorted(per_slot.items())},
        "missing_by_node": {str(n): c for n, c in missing_by_node.most_common(20)},
        "missing_examples": [list(m) for m in res.missing[:20]],
        "leaked_examples": [list(m) for m in leaked[:20]],
        "drop_examples": [list(d) for d in drops[:20]],
    }
    if voted is not None:
        rep[voted[0]] = voted[1]

    def fmt(c: dict[str, float]) -> str:
        return f"p50={c['p50']:.1f} p90={c['p90']:.1f} p99={c['p99']:.1f} p100={c['p100']:.1f}"

    print(f"{plural} published: {published}")
    print(f"{label} arrivals: {res.arrivals} (expected {res.expected})")
    print(
        f"  missing: {len(res.missing)}  leaked: {len(leaked)}  "
        f"duplicates: {len(res.duplicates)}  publisher drops: {len(drops)}"
    )
    if res.delays_ms:
        print(f"  {label} CDF (ms): {fmt(rep['cdf_ms'])}")
    if len(per_slot) > 1:
        print("  per-slot CDF (ms):")
        for slot, c in rep["per_slot"].items():
            print(f"    slot {slot}: n={c['count']} {fmt(c)}")
    if missing_by_node:
        top = "  ".join(f"node {n}: {c}" for n, c in missing_by_node.most_common(10))
        print(f"  top missing receivers: {top}")
    if drops:
        print(f"  publisher drops (kind,slot,subnet,attester,origin): {drops[:10]}")
    if leaked:
        print(f"  leaked (first 10): {leaked[:10]}")
    if voted is not None:
        print(f"  {voted[0].replace('_', ' ')}: {voted[1]:.3f}")
    return rep


def build_report(run_dir: Path) -> dict:
    """Analyze a Shadow run dir: print the human summary AND write the full
    machine-readable report to <run_dir>/analysis.json. The JSON carries everything the
    run comparisons need — per-kind/per-slot CDFs, loss structure, validator skew — so a
    question about an old run never requires re-parsing its shadow.data."""
    lines, node_nums = _run_lines(run_dir)
    pubs, arrs = parse_events(lines)
    report: dict = {"run_dir": str(run_dir), "nodes": len(node_nums), "kinds": {}}
    kinds = report["kinds"]
    schedule_path = run_dir / "schedule.json"
    schedule_data = json.loads(schedule_path.read_text()) if schedule_path.exists() else None
    # A kind's section runs when its plan data is present AND its stage is on the wire.
    wire = on_wire(schedule_data)

    print(f"nodes: {len(node_nums)}")
    ok = True
    # ePBS (present when any consensus block was published) replaces the block: both halves
    # are block-shaped (every node != origin receives once), plus the payload-lag headline —
    # the extra wait the payload reveal costs each node beyond its consensus-block arrival.
    n_cb = sum(1 for k, *_ in pubs if k == CONSENSUS_BLOCK_KIND)
    if wire.blocks and not n_cb:
        res = analyze(pubs, arrs, node_nums)
        ok = res.ok
        n_blocks = sum(1 for k, *_ in pubs if k == BLOCK_KIND)
        kinds["blocks"] = _kind_report(
            "block", "blocks", res, pubs, arrs, BLOCK_KIND, published=n_blocks
        )
    elif wire.blocks:
        cres = analyze(pubs, arrs, node_nums, kind=CONSENSUS_BLOCK_KIND)
        ok = ok and cres.ok
        kinds["consensus_blocks"] = _kind_report(
            "consensus block", "consensus blocks", cres, pubs, arrs,
            CONSENSUS_BLOCK_KIND, published=n_cb,
        )
        pres = analyze(pubs, arrs, node_nums, kind=EXECUTION_PAYLOAD_KIND)
        ok = ok and pres.ok
        n_ep = sum(1 for k, *_ in pubs if k == EXECUTION_PAYLOAD_KIND)
        kinds["execution_payloads"] = _kind_report(
            "execution payload", "execution payloads", pres, pubs, arrs,
            EXECUTION_PAYLOAD_KIND, published=n_ep,
        )
        lag = payload_lag(arrs)
        lag_cdf = cdf(lag)
        kinds["execution_payloads"]["payload_lag_ms"] = lag_cdf
        if lag:
            print(
                f"  payload lag CDF (ms): p50={lag_cdf['p50']:.1f} p90={lag_cdf['p90']:.1f} "
                f"p99={lag_cdf['p99']:.1f} p100={lag_cdf['p100']:.1f}"
            )

    if schedule_data is not None:
        pq = superset_on(schedule_data)
        agg_bits: Bits = parse_inclusion_events(lines)[1] if pq else {}

        # PTC votes (ePBS family; present when the schedule draws ptc_voters): the AC-vote
        # coverage shape, headline = the payload-present fraction over the scheduled votes.
        if wire.blocks and schedule_data["slots"] and schedule_data["slots"][0].get("ptc_voters"):
            pvres = analyze_ptc_votes(pubs, arrs, schedule_data)
            ok = ok and pvres.ok
            kinds["ptc_votes"] = _kind_report(
                "PTC vote", "PTC votes", pvres, pubs, arrs, PTC_VOTE_KIND,
                voted=("fraction_payload_present", pvres.fraction_voted_block),
            )

        # A full run keeps the section with no legacy plan (decoupled: nothing published).
        if wire.attestations and (wire.full or schedule_data["subnet_subscribers"]):
            subscribers = {s: set(m) for s, m in enumerate(schedule_data["subnet_subscribers"])}
            ares = analyze_attestations(pubs, arrs, subscribers)
            ok = ok and ares.ok
            kinds["attestations"] = _kind_report(
                "attestation", "attestations", ares, pubs, arrs, ATTEST_KIND,
                voted=("fraction_voted_block", ares.fraction_voted_block),
            )

        if (wire.aggregates and schedule_data["slots"]
                and schedule_data["slots"][0].get("aggregators")):
            gres = analyze_aggregates(pubs, arrs, schedule_data)
            kinds["aggregates"] = _kind_report(
                "aggregate", "aggregates (distinct)", gres, pubs, arrs, AGGREGATE_KIND
            )
            k_ok = gres.ok
            if pq:
                k_ok = _best_kind("aggregate", AGGREGATE_KIND, kinds["aggregates"],
                                  schedule_data["params"]["n"], pubs, arrs, agg_bits)
            ok = ok and k_ok

        if wire.blocks and schedule_data.get("column_subscribers"):
            custodiers = {col: set(m) for col, m in enumerate(schedule_data["column_subscribers"])}
            cres = analyze_columns(pubs, arrs, custodiers)
            ok = ok and cres.ok
            kinds["columns"] = _kind_report(
                "column", "columns (distinct)", cres, pubs, arrs, COLUMN_KIND
            )

        if wire.blocks and schedule_data.get("sync_subscribers"):
            sync_subs = {i: set(m) for i, m in enumerate(schedule_data["sync_subscribers"])}
            smres = analyze_sync_messages(pubs, arrs, sync_subs)
            ok = ok and smres.ok
            kinds["sync_messages"] = _kind_report(
                "sync message", "sync messages", smres, pubs, arrs, SYNC_MESSAGE_KIND,
                voted=("fraction_voted_head", smres.fraction_voted_head),
            )

            if schedule_data["slots"] and schedule_data["slots"][0].get("sync_aggregators"):
                scres = analyze_sync_contributions(pubs, arrs, schedule_data)
                ok = ok and scres.ok
                kinds["sync_contributions"] = _kind_report(
                    "sync contribution", "sync contributions (distinct)",
                    scres, pubs, arrs, SYNC_CONTRIBUTION_KIND,
                )

        if schedule_data.get("finality_subscribers"):
            if (wire.blocks and schedule_data["slots"]
                    and schedule_data["slots"][0].get("ac_voters")):
                avres = analyze_ac_votes(pubs, arrs, schedule_data)
                ok = ok and avres.ok
                kinds["ac_votes"] = _kind_report(
                    "AC vote", "AC votes", avres, pubs, arrs, AC_VOTE_KIND,
                    voted=("fraction_voted_block", avres.fraction_voted_block),
                )

            if wire.attestations:
                fattres = analyze_finality_attestations(pubs, arrs, schedule_data)
                ok = ok and fattres.ok
                kinds["finality_attestations"] = _kind_report(
                    "finality attestation", "finality attestations",
                    fattres, pubs, arrs, FINALITY_ATTESTATION_KIND,
                )

            # Every slot carries an aggregator draw.
            fc_aggregators = any(sp.get("finality_aggregators") for sp in schedule_data["slots"])
            if wire.aggregates and fc_aggregators:
                fares = analyze_finality_aggregates(pubs, arrs, schedule_data)
                kinds["finality_aggregates"] = _kind_report(
                    "finality aggregate", "finality aggregates (distinct)",
                    fares, pubs, arrs, FINALITY_AGGREGATE_KIND,
                )
                k_ok = fares.ok
                if pq:
                    k_ok = _best_kind("finality aggregate", FINALITY_AGGREGATE_KIND,
                                      kinds["finality_aggregates"], schedule_data["params"]["n"],
                                      pubs, arrs, agg_bits)
                ok = ok and k_ok
            # Coverage at the aggregation deadline: a headline metric (per AC slot — k points
            # per fslot), not a pass/fail invariant.
            if wire.attestations and fc_aggregators:
                cov = finality_coverage_at_deadline(pubs, arrs, schedule_data)
                if cov:
                    _print_coverage_at_deadline(kinds, cov, schedule_data)

        if wire.blocks and any(sp.get("proof_aggregators") for sp in schedule_data["slots"]):
            mares = analyze_merged_aggregates(pubs, arrs, schedule_data)
            ok = ok and mares.ok
            kinds["merged_aggregates"] = _kind_report(
                "merged aggregate", "merged aggregates (distinct)",
                mares, pubs, arrs, MERGED_AGGREGATE_KIND,
            )

        counts = schedule_data.get("validator_counts")
        if counts:
            top = sorted(enumerate(counts), key=lambda x: -x[1])[:10]
            report["validators"] = {
                "v": sum(counts),
                "max_per_node": max(counts),
                "top_hosts": [[n, c] for n, c in top],
                "counts_per_node": counts,
            }
            print(
                f"validators: V={sum(counts)} max/node={max(counts)} "
                "top hosts: " + " ".join(f"{n}={c}" for n, c in top[:5])
            )

    if wire.blocks:
        mode = merge_mode(schedule_data) if schedule_data is not None else None
        merges = parse_merges(lines)
        if merges or mode:
            report["merges"] = merge_report(merges, mode)

    if schedule_data is not None and wire.attestations:
        votes, bits, inclusions, merge_inputs = parse_inclusion_events(lines)
        if bits or inclusions:
            report["inclusion"] = inclusion_report(
                schedule_data, votes, bits, inclusions, merge_inputs)

    proposers = load_proposers(run_dir)
    supernodes = load_supernodes(run_dir)
    if proposers is not None and supernodes is not None:
        problems = check_proposers(proposers, supernodes, block_origins(pubs))
        ok = ok and not problems
        report["proposer_guard"] = {"ok": not problems, "problems": problems[:20]}
        print(f"proposer guard: {'OK' if not problems else 'FAIL'} (all proposers are supernodes)")
        for p in problems[:10]:
            print("  ", p)

    report["result"] = "OK" if ok else "FAIL"
    (run_dir / "analysis.json").write_text(json.dumps(report, indent=2) + "\n")
    print("RESULT:", report["result"])
    return report


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Verify message receipt for a Shadow run.")
    parser.add_argument("run_dir", type=Path)
    parser.add_argument(
        "--raw",
        action="store_true",
        help="re-parse the raw slog text (the stdlib reference path) instead of the "
        "parquet event tables",
    )
    args = parser.parse_args(argv[1:])
    if args.raw:
        report = build_report(args.run_dir)
        return 0 if report["result"] == "OK" else 1
    try:
        from analysis import duck_report, to_parquet
    except ImportError:  # invoked as a script: the repo root is not on sys.path
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        from analysis import duck_report, to_parquet
    parquet_dir = args.run_dir / "parquet"
    tables = [parquet_dir / "arrivals.parquet", parquet_dir / "publishes.parquet",
              parquet_dir / "meta.json"]
    if not all(p.exists() for p in tables):
        to_parquet.convert(args.run_dir)  # first use: build them from the slog logs
    report = duck_report.build_report(args.run_dir, parquet_dir)
    return 0 if report["result"] == "OK" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
