#!/usr/bin/env python3
"""Slide graphs for one slot of an eth-slot-sim run, in the style of dc-networking-presentation.

Usage: make_graphs.py <run-dir> [--slot 3] [--out-dir DIR] [--template <deck>/slides/template.html]

Writes standalone SVGs and preview.html (the deck template with one slide per graph) to --out-dir
(default: next to this script). Colors and chart shapes follow dc-networking-presentation's
build_slides.py and slot_bw.py. The data-usage graphs need parquet/bandwidth.parquet (a run with
gossipsub_bandwidth_log on).
"""
import argparse
import html
import io
import json
import os
from collections import defaultdict

import duckdb
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
DECK_TEMPLATE = os.path.join(HERE, "..", "..", "..", "dc-networking-presentation", "slides",
                             "template.html")
KIND = {"Block": 10, "Payload": 11, "Data columns": 4, "Goldfish votes": 7, "FFG votes": 8,
        "FFG aggregates": 9, "PTC votes": 12}
COLOR = {"Block": "#F0E442", "Payload": "#009E73", "Data columns": "#56B4E9",
         "Goldfish votes": "#E69F00", "FFG votes": "#0072B2", "FFG aggregates": "#4a3aa7",
         "PTC votes": "#D55E00"}
QS = [0.05, 0.25, 0.5, 0.75, 0.95]
SLOT_MS = 12000
# Data usage, as in the deck's slot_bw.py: hue is the object (topic), lightness the kind. A partial
# message's header counts as data; a bandwidth.parquet without the split (kind partial) has its
# parts metadata in data too.
BW_TOPICS = [("FFG votes", "finality_vote_*"), ("Goldfish votes", "availability_vote"),
             ("Payload", "execution_payload"), ("PTC votes", "payload_attestation_message"),
             ("Data columns", "data_column_sidecar_*"), ("Block", "consensus_block"),
             ("FFG aggregates", "finality_aggregate_and_proof")]
BW_KINDS = [("data", "data (publish / partial message)", 0.0), ("metadata", "parts metadata", 0.3),
            ("ihave", "IHAVE", 0.55), ("iwant", "IWANT", 0.8)]
BW_KIND_OF = {"publish": "data", "partial": "data", "partial_message": "data",
              "partial_metadata": "metadata", "ihave": "ihave", "iwant": "iwant"}
BW_OTHER = ("Other topics and control", "#999999")
BW_BUCKET_MS, BW_SIGMA = 100, 1.5
FAMILY_SQL = ("regexp_replace(regexp_replace(regexp_replace(topic, '^/eth2/[^/]+/', ''), "
              "'/ssz_snappy$', ''), '_[0-9]+$', '_*')")
STYLE = (
    "<style>.grid{stroke:#e1e0d9;stroke-width:1}"
    ".tick{fill:#898781;font-size:17px;font-variant-numeric:tabular-nums}"
    ".axis-title{fill:#898781;font-size:17px}.row-label{fill:#0b0b0b;font-size:21px}"
    ".whisker{stroke-width:2;stroke-linecap:round}"
    ".box{stroke-width:2}.median{stroke:#0b0b0b;stroke-width:2}"
    'svg text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif}</style>')


def esc(s):
    return html.escape(str(s), quote=True)


def fmt_ms(v):
    return f"{v / 1000:.2f} s" if abs(v) >= 1000 else f"{v:.0f} ms"


def mix(hex_color, other, t):
    a = [int(hex_color[i:i + 2], 16) for i in (1, 3, 5)]
    b = [int(other[i:i + 2], 16) for i in (1, 3, 5)]
    return "#" + "".join(f"{round(x + (y - x) * t):02x}" for x, y in zip(a, b))


def svg_open(width, height, label):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" class="chart" '
            f'role="img" aria-label="{esc(label)}">{STYLE}')


# ---------- data ----------

class Run:
    def __init__(self, run_dir, slot):
        self.slot = slot
        self.sd = json.load(open(os.path.join(run_dir, "schedule.json")))
        self.con = duckdb.connect()
        pq = os.path.join(run_dir, "parquet")
        self.bw = os.path.join(pq, "bandwidth.parquet")
        self.con.execute(f"CREATE VIEW a AS SELECT * FROM '{pq}/arrivals.parquet' WHERE slot = {slot}")
        self.con.execute(f"CREATE VIEW p AS SELECT * FROM '{pq}/publishes.parquet' WHERE slot = {slot}")
        self.con.execute("CREATE TABLE sup AS SELECT unnest(?::BIGINT[]) AS node", [self.sd["full_custody"]])
        # FFG votes count only at their required receivers: subnet members and the slot's aggregators.
        # The next slot's aggregators join the subnet a slot early and hear its tail late.
        subnets = len(self.sd["finality_subscribers"])
        req = {(i, n) for i, m in enumerate(self.sd["finality_subscribers"]) for n in m}
        req |= {(c % subnets, r["node"])
                for c, refs in enumerate(self.sd["slots"][slot]["finality_aggregators"]) for r in refs}
        self.con.execute("CREATE TABLE req AS SELECT unnest(?::BIGINT[]) AS subnet, unnest(?::BIGINT[]) AS node",
                         [[r[0] for r in req], [r[1] for r in req]])
        self.con.execute(f"""CREATE VIEW ar AS SELECT * FROM a WHERE kind <> {KIND['FFG votes']}
            OR EXISTS (SELECT 1 FROM req WHERE req.subnet = a.subnet AND req.node = a.node)""")
        self.t0 = self.con.execute(f"SELECT min(t_ns) FROM p WHERE kind = {KIND['Block']}").fetchone()[0]

    def q(self, sql):
        return self.con.execute(sql).fetchall()

    def publish_window(self, obj):
        (qs,) = self.q(f"SELECT quantile_cont((t_ns - {self.t0}) / 1e6, [0.05, 0.5, 0.95]) "
                       f"FROM p WHERE kind = {KIND[obj]}")[0]
        return qs

    def arrival_quantiles(self):
        """(obj, is_super) → p5..p95 of arrival time after slot start, ms."""
        names = {v: k for k, v in KIND.items()}
        rows = self.q(f"""SELECT kind, node IN (SELECT node FROM sup) AS s, count(*),
            quantile_cont((t_ns - {self.t0}) / 1e6, {QS}) FROM ar
            WHERE kind IN ({', '.join(map(str, KIND.values()))}) GROUP BY ALL""")
        return {(names[k], s): (n, qs) for k, s, n, qs in rows}

    def bw_nodes(self):
        """The median super and median home node by bytes moved in the slot."""
        rows = self.q(f"""SELECT node, node IN (SELECT node FROM sup) AS s, sum(bytes) AS b
            FROM '{self.bw}' WHERE t_ns > {self.t0} AND t_ns <= {self.t0 + SLOT_MS * 1_000_000}
            GROUP BY ALL ORDER BY b""")
        pick = {}
        for want in (True, False):
            group = [r for r in rows if r[1] == want]
            pick[want] = group[len(group) // 2][0]
        return pick

    def bw_buckets(self, node):
        """(event, (object, kind), 100 ms bucket) → KB, each window spread over the buckets it covers."""
        family = {f: name for name, f in BW_TOPICS}
        rows = self.q(f"""SELECT {FAMILY_SQL} AS fam, event, kind, (t_ns - {self.t0}) / 1e6 AS hi,
            interval_ms, bytes FROM '{self.bw}' WHERE node = {node} AND event IN ('send', 'recv')
            AND t_ns BETWEEN {self.t0 - 2_000_000_000} AND {self.t0 + 14_000_000_000}""")
        kb, n = defaultdict(float), SLOT_MS // BW_BUCKET_MS
        for fam, event, kind, hi, interval, nbytes in rows:
            lo = hi - interval
            if hi <= 0 or lo >= SLOT_MS:
                continue
            k = BW_KIND_OF.get(kind)
            layer = (family[fam], k) if fam in family and k else (BW_OTHER[0], None)
            for b in range(max(0, int(lo // BW_BUCKET_MS)), min(n, int(hi // BW_BUCKET_MS) + 1)):
                overlap = min(hi, (b + 1) * BW_BUCKET_MS) - max(lo, b * BW_BUCKET_MS)
                if overlap > 0:
                    kb[event, layer, b] += nbytes / 1000 * overlap / (hi - lo)
        return kb


# ---------- charts ----------

def slot_structure(run, width=1440, height=500):
    left, right, top = 300, 40, 20
    pw = width - left - right
    x = lambda ms: left + ms / SLOT_MS * pw
    gf, ptc = run.publish_window("Goldfish votes"), run.publish_window("PTC votes")
    lanes = [
        ("Block", [(0, 0, "consensus block at slot start")]),
        ("Payload", [(0, 0, "execution payload (128 KiB) sent with the block")]),
        ("Data columns", [(0, 0, "3 blobs, sent with the payload")]),
        ("Goldfish votes", [(gf[1], gf[1], f"512 committee members, once they have the block and their "
                                          f"columns: median {fmt_ms(gf[1])}, p5–p95 "
                                          f"{fmt_ms(gf[0])}–{fmt_ms(gf[2])}")]),
        ("FFG votes", [(g * 1000, g * 1000, f"group {g + 1} of 7 votes at {g} s") for g in range(7)]),
        ("FFG aggregates", [(9000, 9000, "16 aggregators per subnet, 64 subnets: due at 9 s")]),
        ("PTC votes", [(ptc[1], ptc[1], f"once the payload and columns arrive (deadline 9 s): median "
                                        f"{fmt_ms(ptc[1])}, p5–p95 {fmt_ms(ptc[0])}–{fmt_ms(ptc[2])}")]),
    ]
    lane_h = (height - top - 60) / len(lanes)
    out = [svg_open(width, height, "Slot structure")]
    for s in range(13):
        out.append(f'<line x1="{x(s * 1000):.1f}" x2="{x(s * 1000):.1f}" y1="{top}" y2="{height - 60}" '
                   f'class="grid"/>')
        out.append(f'<text x="{x(s * 1000):.1f}" y="{height - 34}" class="tick" text-anchor="middle">'
                   f'{s} s</text>')
    for i, (name, marks) in enumerate(lanes):
        yc = top + i * lane_h + lane_h / 2
        color, stroke = COLOR[name], mix(COLOR[name], "#000000", 0.25)
        out.append(f'<text x="{left - 20}" y="{yc + 7:.1f}" class="row-label" text-anchor="end">'
                   f'{esc(name)}</text>')
        for a, b, tip in marks:
            if name == "FFG votes":
                out.append(f'<rect x="{x(a) - 4:.1f}" y="{yc - 13:.1f}" width="8" height="26" rx="3" '
                           f'fill="{color}" data-tip="{esc(tip)}"/>')
            elif name == "FFG aggregates":
                out.append(f'<path d="M{x(a):.1f},{yc - 15:.1f} l9,15 l-9,15 l-9,-15 z" fill="{color}" '
                           f'data-tip="{esc(tip)}"/>')
            else:
                out.append(f'<circle cx="{x(a):.1f}" cy="{yc:.1f}" r="9" fill="{color}" stroke="{stroke}" '
                           f'stroke-width="1.5" data-tip="{esc(tip)}"/>')
    out.append("</svg>")
    return "\n".join(out)


def boxplot(stats, is_super, label, width=1440, height=600):
    objects = list(KIND)
    left, right, top, bottom = 260, 40, 20, 60
    pw, row_h = width - left - right, (height - top - bottom) / len(objects)
    x = lambda ms: left + max(0, min(SLOT_MS, ms)) / SLOT_MS * pw
    out = [svg_open(width, height, label)]
    for s in range(13):
        xx = x(s * 1000)
        out.append(f'<line x1="{xx:.1f}" x2="{xx:.1f}" y1="{top}" y2="{height - bottom}" class="grid"/>')
        out.append(f'<text x="{xx:.1f}" y="{height - bottom + 26}" class="tick" text-anchor="middle">'
                   f'{s} s</text>')
    out.append(f'<text x="{left + pw / 2}" y="{height - 6}" class="axis-title" text-anchor="middle">'
               f'arrival time after slot start</text>')
    for i, label_ in enumerate(objects):
        yc = top + i * row_h + row_h / 2
        color = COLOR[label_]
        stroke = mix(color, "#000000", 0.25)
        out.append(f'<rect x="{left - 250}" y="{yc - 8:.1f}" width="16" height="16" rx="3" fill="{color}"/>')
        out.append(f'<text x="{left - 226}" y="{yc + 7:.1f}" class="row-label">{esc(label_)}</text>')
        r = stats.get((label_, is_super))
        if not r:
            continue
        n, (p5, p25, p50, p75, p95) = r
        tip = (f"{label_}: {n:,} arrivals<br>p5 {fmt_ms(p5)} · p25 {fmt_ms(p25)} · median {fmt_ms(p50)} · "
               f"p75 {fmt_ms(p75)} · p95 {fmt_ms(p95)}")
        bh = min(28, row_h * 0.55)
        out.append(f'<g class="hit" data-tip="{esc(tip)}">')
        out.append(f'<rect x="{x(p5) - 4:.1f}" y="{yc - row_h / 2:.1f}" width="{x(p95) - x(p5) + 8:.1f}" '
                   f'height="{row_h:.1f}" fill="transparent"/>')
        out.append(f'<line x1="{x(p5):.1f}" x2="{x(p95):.1f}" y1="{yc:.1f}" y2="{yc:.1f}" stroke="{stroke}" '
                   f'class="whisker"/>')
        for v in (p5, p95):
            out.append(f'<line x1="{x(v):.1f}" x2="{x(v):.1f}" y1="{yc - 8:.1f}" y2="{yc + 8:.1f}" '
                       f'stroke="{stroke}" class="whisker"/>')
        out.append(f'<rect x="{x(p25):.1f}" y="{yc - bh / 2:.1f}" width="{max(3, x(p75) - x(p25)):.1f}" '
                   f'height="{bh:.1f}" rx="4" fill="{mix(color, "#fcfcfb", 0.35)}" stroke="{stroke}" '
                   f'class="box"/>')
        out.append(f'<line x1="{x(p50):.1f}" x2="{x(p50):.1f}" y1="{yc - bh / 2:.1f}" y2="{yc + bh / 2:.1f}" '
                   f'class="median"/>')
        out.append("</g>")
    out.append("</svg>")
    return "\n".join(out)


def bw_shade(hex_color, t):
    from matplotlib.colors import to_rgb
    c, s = to_rgb(hex_color), to_rgb("#fcfcfb")
    return tuple(a + (b - a) * t for a, b in zip(c, s))


def bw_rates(kb, event, layer, k):
    n = SLOT_MS // BW_BUCKET_MS
    h = np.array([kb[event, layer, b] for b in range(n)])
    return np.convolve(h * 1000 / BW_BUCKET_MS, k, mode="same")


def bw_kernel():
    k = np.exp(-0.5 * (np.arange(-6, 7) / BW_SIGMA) ** 2)
    return k / k.sum()


def bw_svg(kb, title, width=14.2, height=5.6):
    """The deck's stacked data-usage chart: send above zero, receive below, MB/s, smoothed."""
    import matplotlib
    matplotlib.use("svg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter
    text, muted, grid, surface = "#0b0b0b", "#52514e", "#e4e3df", "#fcfcfb"
    layers = [((name, k), bw_shade(COLOR[name], t), COLOR[name]) for name, _ in BW_TOPICS
              for k, _, t in BW_KINDS]
    layers.append(((BW_OTHER[0], None), BW_OTHER[1], BW_OTHER[1]))
    plt.rcParams.update({"font.size": 11, "axes.edgecolor": grid, "axes.labelcolor": muted,
                         "xtick.color": muted, "ytick.color": muted, "text.color": text,
                         "font.family": "sans-serif", "svg.fonttype": "none"})
    n, k = SLOT_MS // BW_BUCKET_MS, bw_kernel()
    x = np.arange(n) * BW_BUCKET_MS + BW_BUCKET_MS / 2
    fig, ax = plt.subplots(figsize=(width, height), facecolor=surface)
    ax.set_facecolor(surface)
    peak = 0.0
    for event, sign in (("send", 1), ("recv", -1)):
        base = np.zeros(n)
        for key, color, edge in layers:
            r = bw_rates(kb, event, key, k)
            if not r.any():
                continue
            top = base + sign * r
            ax.fill_between(x, base, top, facecolor=color, edgecolor=edge, linewidth=0)
            ax.plot(x, top, color=surface, linewidth=0.6)
            base = top
        peak = max(peak, np.abs(base).max())
    total = {e: sum(v for (ev, _, _), v in kb.items() if ev == e) / 1000 for e in ("send", "recv")}
    ax.set_ylim(-peak * 1.15, peak * 1.15)
    ax.axhline(0, color=muted, linewidth=0.8)
    ax.text(0.01, 0.97, f"sent ↑  {total['send']:,.1f} MB in slot", transform=ax.transAxes, va="top",
            color=muted)
    ax.text(0.01, 0.03, f"received ↓  {total['recv']:,.1f} MB in slot", transform=ax.transAxes,
            va="bottom", color=muted)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.set_xlim(0, SLOT_MS)
    ax.set_xticks(range(0, SLOT_MS + 1, 2000))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:.0f} s"))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{abs(v) / 1000:,.1f}"))
    ax.set_ylabel("MB/s")
    ax.set_title(title, loc="left", fontsize=13, color=text, fontweight="semibold")
    fig.tight_layout()
    buf = io.StringIO()
    fig.savefig(buf, format="svg", facecolor=surface)
    plt.close(fig)
    out = buf.getvalue()
    return out[out.index("<svg"):]


def bw_legend_html():
    def sw(rgb):
        c = rgb if isinstance(rgb, str) else "rgb(" + ",".join(str(round(v * 255)) for v in rgb) + ")"
        return f'<i class="sw" style="background:{c}"></i>'
    topics = "".join(f"<span>{sw(COLOR[n])}{n}</span>" for n, _ in BW_TOPICS)
    topics += f"<span>{sw(BW_OTHER[1])}{BW_OTHER[0]}</span>"
    kinds = "".join(f"<span>{sw(bw_shade(COLOR['FFG votes'], t))}{lab}</span>" for _, lab, t in BW_KINDS)
    return f'<div class="bw-legend"><div><b>object</b>{topics}</div><div><b>kind</b>{kinds}</div></div>'


# ---------- page ----------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("run")
    ap.add_argument("--slot", type=int, default=3)
    ap.add_argument("--template", default=DECK_TEMPLATE)
    ap.add_argument("--out-dir", default=HERE)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    run = Run(args.run, args.slot)

    stats = run.arrival_quantiles()
    graphs = {"slot_structure": slot_structure(run),
              "arrivals_super": boxplot(stats, True, "Arrival time after slot start, super nodes"),
              "arrivals_home": boxplot(stats, False, "Arrival time after slot start, home nodes")}
    bw_slides = []
    if os.path.exists(run.bw):
        for is_super, kind in run.bw_nodes().items():
            key = "data_usage_" + ("super" if is_super else "home")
            label = f"{'super' if is_super else 'home'} node {kind} (median)"
            graphs[key] = bw_svg(run.bw_buckets(kind), f"slot {args.slot}, {label}")
            bw_slides.append(f'<section><h2>Data usage: {"super" if is_super else "home"} node</h2>'
                             f'{bw_legend_html()}<div class="bw-one">{graphs[key]}</div></section>')
    for name, svg in graphs.items():
        with open(os.path.join(args.out_dir, f"{name}.svg"), "w") as fh:
            fh.write(svg + "\n")

    setup = (f'<p class="sub">eth-slot-sim on Shadow · 1,000 nodes (200 super, 800 home) · 1M validators · '
             f'64 FFG subnets · partial messages · slot {args.slot}</p>')
    slides = [
        f'<section><h2>Our simulation: slot structure</h2>{setup}{graphs["slot_structure"]}</section>',
        f'<section><h2>Arrival times: super nodes</h2>{setup}{graphs["arrivals_super"]}</section>',
        f'<section><h2>Arrival times: home nodes</h2>{setup}{graphs["arrivals_home"]}</section>',
    ] + bw_slides
    with open(args.template) as fh:
        page = fh.read().replace("<!--SLIDES-->", "\n".join(slides))
    with open(os.path.join(args.out_dir, "preview.html"), "w") as fh:
        fh.write(page)
    print("wrote", ", ".join(f"{n}.svg" for n in graphs), "and preview.html in", args.out_dir)


if __name__ == "__main__":
    main()
