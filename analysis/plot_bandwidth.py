"""Plot one slot's GossipSub bandwidth per node, stacked by topic and by message kind.

Reads <run-dir>/parquet/bandwidth.parquet (analysis/to_parquet.py; converted from the slog
logs on first use) of a run with gossipsub_bandwidth_log on. Each node gets one column: the
top panel stacks its rate by topic family (subnets collapsed into `_*`), the bottom one by
message kind; recv sits above zero, send is mirrored below. The x axis is ms from the slot
start (Shadow epoch + startup_seconds + slot × slot_duration_seconds). Without --node it
plots the median home node and the median supernode, ranked by the bytes they move in the
slot.

The tracer logs 100 ms windows. Each window is a step of rate bytes / interval_ms, and the
steps are smoothed by a Gaussian kernel: the curve stays non-negative and keeps each
window's bytes as its area. --smooth-ms 0 draws the raw steps. A table of the slot's bytes
goes to stdout. Send counts an RPC when its stream write returns (queue, when GossipSub
enqueues it); the transport can still buffer it, so a burst can top the uplink.

Usage: uv run python analysis/plot_bandwidth.py <run-dir> --slot S [--node N ...]
                                                [--out PNG] [--smooth-ms MS]
"""

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np

try:
    from analysis import check_arrivals, to_parquet
except ImportError:  # invoked as a script: the repo root is not on sys.path
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from analysis import check_arrivals, to_parquet

SHADOW_EPOCH_NS = 946_684_800 * 10**9  # Shadow's clock starts at 2000-01-01T00:00:00Z
PAD_MS = 500  # read past the slot edges so the kernel sees the neighbouring windows

FAMILY_SQL = (
    "regexp_replace(regexp_replace(regexp_replace(topic, '^/eth2/[^/]+/', ''), "
    "'/ssz_snappy$', ''), '_[0-9]+$', '_*')"
)
UNATTRIBUTED = "(unattributed)"
OTHER_TOPICS = "(other topics)"

# Stack order, bottom up: bulk payloads first. Families absent from a run take no slot.
TOPIC_ORDER = (
    "data_column_sidecar_*", "execution_payload", "beacon_block", "consensus_block",
    "beacon_attestation_*", "availability_vote", "beacon_aggregate_and_proof",
    "finality_attestation_*", "finality_aggregate_and_proof", "sync_committee_*",
    "sync_committee_contribution_and_proof", "payload_attestation_message",
)
KIND_GROUPS = {
    "publish": "publish (msg)", "partial": "partial", "partial_message": "partial",
    "partial_metadata": "partial", "idontwant": "idontwant", "ihave": "ihave",
    "iwant": "iwant", "graft": "graft", "prune": "prune", "subscribe": "sub/unsub",
    "unsubscribe": "sub/unsub", "other": "other (ext)", "overhead": "overhead",
}
KIND_SQL = "CASE kind {} ELSE kind END".format(
    " ".join(f"WHEN '{k}' THEN '{g}'" for k, g in KIND_GROUPS.items()))

# dataviz reference palette (light), slot order = adjacency-validated stack order.
SERIES = ("#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#4a3aa7", "#e34948")
NEUTRAL = "#898781"
NEUTRAL_LIGHT = "#c3c2b7"
SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"

BLOCK_MARKS = {1: "block", 10: "consensus block", 11: "payload"}


@dataclass(frozen=True)
class Window:
    start_ns: int
    slot_ms: int
    proposer: int | None = None


def slot_window(run_dir: Path, slot: int) -> Window:
    """The slot's wall-clock window. Shadow starts every host at sim time 0, which reads as
    the Shadow epoch, and RunNode starts slot 0 startup_seconds later."""
    doc = json.loads((run_dir / "schedule.json").read_text())
    run = doc["run"]
    if not 0 <= slot < len(doc["slots"]):
        raise ValueError(f"slot {slot} outside the run's {len(doc['slots'])} slots")
    slot_ms = run["slot_duration_seconds"] * 1000
    start = SHADOW_EPOCH_NS + (run["startup_seconds"] * 1000 + slot * slot_ms) * 10**6
    return Window(start, slot_ms, doc["slots"][slot].get("proposer"))


def _overlaps(w: Window, pad_ms: int = 0) -> str:
    lo = w.start_ns - pad_ms * 10**6
    hi = w.start_ns + (w.slot_ms + pad_ms) * 10**6
    return f"t_ns > {lo} AND t_ns - interval_ms * 1e6 < {hi}"


def node_totals(con: duckdb.DuckDBPyConnection, path: Path, w: Window) -> dict[int, int]:
    """Bytes each node received + sent in windows that overlap the slot."""
    rows = con.execute(
        f"""SELECT node, sum(bytes) FROM '{path}'
            WHERE event IN ('recv', 'send') AND {_overlaps(w)} GROUP BY node"""
    ).fetchall()
    return {n: int(b) for n, b in rows}


def representatives(
    totals: dict[int, int], supernodes: set[int] | None, proposer: int | None = None
) -> list[int]:
    """The median home node, then the median supernode (lower median, ties by node id). The
    slot's proposer is an outlier, so it is picked only when its class has no other node."""
    classes = [list(totals)] if not supernodes else [
        [n for n in totals if n not in supernodes],
        [n for n in totals if n in supernodes],
    ]
    picks = []
    for nodes in classes:
        nodes = [n for n in nodes if n != proposer] or nodes
        if nodes:
            ranked = sorted(nodes, key=lambda n: (totals[n], n))
            picks.append(ranked[(len(ranked) - 1) // 2])
    return picks


def topic_families(con: duckdb.DuckDBPyConnection, path: Path) -> list[str]:
    """Every topic family the run logged, in stack order: TOPIC_ORDER, then unknown families
    by name, then the unattributed bytes. One list per run, so colours never depend on the
    slot or the node."""
    fams = {f for (f,) in con.execute(f"SELECT DISTINCT {FAMILY_SQL} FROM '{path}'").fetchall()}
    known = [f for f in TOPIC_ORDER if f in fams]
    unknown = sorted(fams - set(TOPIC_ORDER) - {""})
    return known + unknown + ([UNATTRIBUTED] if "" in fams else [])


def colours(groups: list[str]) -> dict[str, str]:
    """Categorical slots in group order; neutrals for the unattributed bytes, the overhead
    and any group past the eighth slot (see fold_topics)."""
    out = {}
    slots = iter(SERIES)
    for g in groups:
        if g in (UNATTRIBUTED, "overhead"):
            out[g] = NEUTRAL
        else:
            out[g] = next(slots, NEUTRAL_LIGHT)
    return out


def fold_topics(families: list[str]) -> dict[str, str]:
    named = [f for f in families if f != UNATTRIBUTED]
    keep = set(named[: len(SERIES)])
    return {f: f if f in keep or f == UNATTRIBUTED else OTHER_TOPICS for f in families}


def series(
    con: duckdb.DuckDBPyConnection, path: Path, node: int, w: Window, by: str
) -> list[tuple[float, float, str, str, int]]:
    """(window end ms from slot start, interval_ms, group, event, bytes) for one node, recv
    and send only, summed over the topics or kinds that share a group. by is 'topic' (the
    family) or 'kind'."""
    group = FAMILY_SQL if by == "topic" else KIND_SQL
    rows = con.execute(
        f"""SELECT (t_ns - {w.start_ns}) / 1e6, interval_ms, {group} AS g, event, sum(bytes)
            FROM '{path}'
            WHERE node = {node} AND event IN ('recv', 'send') AND interval_ms > 0
              AND {_overlaps(w, PAD_MS)}
            GROUP BY ALL ORDER BY 1, 3, 4"""
    ).fetchall()
    return [(t, i, g or UNATTRIBUTED, e, int(b)) for t, i, g, e, b in rows]


def rate_curves(
    rows: list[tuple[float, float, str, str, int]], slot_ms: int, smooth_ms: float,
    remap: dict[str, str] | None = None,
) -> tuple[np.ndarray, dict[tuple[str, str], np.ndarray]]:
    """Mbit/s on a 1 ms grid over [0, slot_ms) per (group, event): each window's bytes spread
    evenly over its interval, then convolved with a unit-area Gaussian of sd smooth_ms."""
    x = np.arange(-PAD_MS, slot_ms + PAD_MS, dtype=float)
    curves: dict[tuple[str, str], np.ndarray] = {}
    for t_end, interval, g, event, b in rows:
        key = ((remap or {}).get(g, g), event)
        arr = curves.setdefault(key, np.zeros_like(x))
        i0 = max(round(t_end - interval) + PAD_MS, 0)
        i1 = min(round(t_end) + PAD_MS, len(x))
        if i1 > i0:
            arr[i0:i1] += b * 8 / (interval * 1e3)
    if smooth_ms > 0:
        half = int(4 * smooth_ms)
        k = np.exp(-0.5 * (np.arange(-half, half + 1) / smooth_ms) ** 2)
        k /= k.sum()
        curves = {key: np.convolve(arr, k, mode="same") for key, arr in curves.items()}
    keep = (x >= 0) & (x < slot_ms)
    return x[keep], {key: arr[keep] for key, arr in curves.items()}


def block_marks(
    con: duckdb.DuckDBPyConnection, run_dir: Path, slot: int, w: Window
) -> list[tuple[float, str]]:
    """First publish of the slot's block-shaped kinds, in ms from the slot start."""
    path = run_dir / "parquet" / "publishes.parquet"
    if not path.exists():
        return []
    rows = con.execute(
        f"""SELECT kind, min(t_ns) FROM '{path}'
            WHERE slot = {slot} AND kind IN ({", ".join(map(str, BLOCK_MARKS))})
            GROUP BY kind ORDER BY 2"""
    ).fetchall()
    return [((t - w.start_ns) / 1e6, BLOCK_MARKS[k]) for k, t in rows]


def _uplinks(run_dir: Path) -> dict[int, int]:
    path = run_dir / "topology.json"
    if not path.exists():
        return {}
    return {n["num"]: n["upload_bw_mbps"] for n in json.loads(path.read_text())["nodes"]}


def _mb(b: float) -> str:
    return f"{b / 1e6:.2f} MB"


def _print_table(node: int, label: str, rows, by: str, remap: dict[str, str] | None) -> None:
    tot: dict[str, dict[str, int]] = {}
    for _t, _i, g, e, b in rows:
        g = (remap or {}).get(g, g)
        tot.setdefault(g, {"recv": 0, "send": 0})[e] += b
    print(f"node {node} ({label}) by {by}:")
    for g, v in sorted(tot.items(), key=lambda kv: -sum(kv[1].values())):
        print(f"  {g:<40} recv {_mb(v['recv']):>10}  send {_mb(v['send']):>10}")


def _panel(ax, x, curves, order, cmap) -> None:
    for event, sign in (("recv", 1.0), ("send", -1.0)):
        groups = [g for g in order if (g, event) in curves]
        if not groups:
            continue
        ys = [sign * curves[(g, event)] for g in groups]
        ax.stackplot(x, ys, colors=[cmap[g] for g in groups], edgecolor=SURFACE,
                     linewidth=0.6, alpha=0.92)


def _style(ax, slot_ms: int, marks: list[tuple[float, str]], labels: bool) -> None:
    ax.set_facecolor(SURFACE)
    ax.set_xlim(0, slot_ms)
    ax.axhline(0, color=AXIS, linewidth=1.0, zorder=3)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=MUTED, labelcolor=INK_2, labelsize=8)
    ax.set_xticks(range(0, slot_ms + 1, 1000))
    ax.yaxis.set_major_formatter(lambda v, _pos: f"{abs(v):g}")
    y, last = 0.98, None
    for t, name in marks:
        if not 0 <= t < slot_ms:
            continue
        ax.axvline(t, color=MUTED, linewidth=0.8, zorder=4)
        if labels:
            y = y - 0.06 if last is not None and t - last < slot_ms * 0.12 else 0.98
            ax.text(t + slot_ms * 0.004, y, name, transform=ax.get_xaxis_transform(),
                    color=INK_2, fontsize=7, va="top")
            last = t
    ax.text(0.995, 0.98, "recv", transform=ax.transAxes, color=INK_2, fontsize=8, va="top",
            ha="right")
    ax.text(0.995, 0.02, "send", transform=ax.transAxes, color=INK_2, fontsize=8, ha="right")


def _legend(ax, order, cmap, present) -> None:
    import matplotlib.patches as mpatches

    handles = [mpatches.Patch(color=cmap[g], label=g) for g in reversed(order) if g in present]
    ax.legend(handles=handles, loc="upper left", bbox_to_anchor=(1.02, 1.0), frameon=False,
              fontsize=8, labelcolor=INK_2, handlelength=1.2, borderaxespad=0)


def render(run_dir: Path, slot: int, nodes: list[int] | None, out: Path,
           smooth_ms: float = 30.0) -> Path:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    path = run_dir / "parquet" / "bandwidth.parquet"
    if not path.exists() and (run_dir / "shadow.data").is_dir():
        to_parquet.convert(run_dir)
    if not path.exists():
        raise FileNotFoundError(f"no {path}: was the run's gossipsub_bandwidth_log on?")
    w = slot_window(run_dir, slot)
    con = duckdb.connect()
    supernodes = check_arrivals.load_supernodes(run_dir)
    if not nodes:
        nodes = representatives(node_totals(con, path, w), supernodes, w.proposer)
        if not nodes:
            raise ValueError(f"no bandwidth rows in slot {slot}")
    families = topic_families(con, path)
    fold = fold_topics(families)
    topic_order = list(dict.fromkeys(fold[f] for f in families))
    kind_order = list(dict.fromkeys(KIND_GROUPS.values()))
    topic_cmap, kind_cmap = colours(topic_order), colours(kind_order)
    marks = block_marks(con, run_dir, slot, w)
    uplinks = _uplinks(run_dir)

    fig, axes = plt.subplots(2, len(nodes), figsize=(6.2 * len(nodes) + 2.6, 7.6),
                             sharex=True, sharey="col", squeeze=False, layout="constrained")
    fig.patch.set_facecolor(SURFACE)
    present: dict[str, set[str]] = {"topic": set(), "kind": set()}
    for col, node in enumerate(nodes):
        label = "node" if supernodes is None else ("super" if node in supernodes else "home")
        total = {"recv": 0, "send": 0}
        for row, (by, order, cmap, remap) in enumerate((
            ("topic", topic_order, topic_cmap, fold),
            ("kind", kind_order, kind_cmap, None),
        )):
            rows = series(con, path, node, w, by)
            in_slot = [r for r in rows if r[0] > 0 and r[0] - r[1] < w.slot_ms]
            _print_table(node, label, in_slot, by, remap)
            x, curves = rate_curves(rows, w.slot_ms, smooth_ms, remap)
            present[by] |= {g for g, _e in curves}
            ax = axes[row][col]
            _panel(ax, x, curves, order, cmap)
            if by == "kind":
                for _t, _i, _g, e, b in in_slot:
                    total[e] += b
        up = f" · {uplinks[node]} Mbit/s up" if node in uplinks else ""
        axes[0][col].set_title(
            f"{label} node {node}{up}\nrecv {_mb(total['recv'])} · send {_mb(total['send'])}",
            color=INK, fontsize=10, loc="left")
        axes[1][col].set_xlabel(f"ms from slot {slot} start", color=INK_2, fontsize=9)
    for row, axs in enumerate(axes):
        for ax in axs:
            _style(ax, w.slot_ms, marks, labels=row == 0)
    for row, by in enumerate(("topic", "kind")):
        axes[row][0].set_ylabel(f"Mbit/s by {by}", color=INK_2, fontsize=9)
    _legend(axes[0][-1], topic_order, topic_cmap, present["topic"])
    _legend(axes[1][-1], kind_order, kind_cmap, present["kind"])
    smooth = f"Gaussian sd {smooth_ms:g} ms" if smooth_ms > 0 else "unsmoothed"
    fig.suptitle(f"GossipSub bandwidth · {run_dir.name} · slot {slot}\n"
                 f"100 ms tracer windows, {smooth}; recv above zero, send (enqueued) below",
                 color=INK, fontsize=11, x=0.01, ha="left")
    fig.savefig(out, dpi=150, facecolor=SURFACE)
    plt.close(fig)
    con.close()
    return out


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--slot", type=int, required=True)
    parser.add_argument("--node", type=int, nargs="+", help="nodes to plot (default: the "
                        "median home node and the median supernode)")
    parser.add_argument("--out", type=Path, help="PNG path (default "
                        "<run-dir>/bandwidth-slot<S>.png)")
    parser.add_argument("--smooth-ms", type=float, default=30.0,
                        help="Gaussian kernel sd in ms; 0 draws the raw 100 ms steps")
    args = parser.parse_args(argv[1:])
    out = args.out or args.run_dir / f"bandwidth-slot{args.slot}.png"
    print(render(args.run_dir, args.slot, args.node, out, args.smooth_ms))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
