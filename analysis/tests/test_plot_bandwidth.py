"""Bandwidth plot tests: synthetic tracer lines → bandwidth.parquet → per-node SQL series
(analysis/plot_bandwidth.py), and one end-to-end render."""

import json
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from analysis import check_arrivals as ca
from analysis import plot_bandwidth as pb
from analysis import to_parquet

COL = "/eth2/00000000/data_column_sidecar_{}/ssz_snappy"
AV = "/eth2/00000000/availability_vote/ssz_snappy"
FV = "/eth2/00000000/finality_attestation_5/ssz_snappy"
EPOCH = datetime(2000, 1, 1, tzinfo=UTC)


def _ts(ms):
    """slog's RFC3339Nano: trailing fraction zeros trimmed."""
    t = EPOCH + timedelta(milliseconds=ms)
    frac = f".{t.microsecond:06d}".rstrip("0") if t.microsecond else ""
    return t.strftime("%Y-%m-%dT%H:%M:%S") + frac + "Z"


def _bw(node, end_ms, topic, event, interval=100.0, **kinds):
    total = sum(kinds.values())
    rate = total / (interval / 1e3) if interval else "!ERROR:json: unsupported value: +Inf"
    return json.dumps(
        {"time": _ts(end_ms), "level": "INFO", "msg": "gossipsub topic bandwidth",
         "node": node, "topic": topic, "event": event, "interval_ms": interval,
         **{f"{k}_bytes": v for k, v in kinds.items()}, "bytes": total, "bytes_per_second": rate}
    )


# Slot s starts at startup + s * slot = 1000 + s * 1000 ms after the Shadow epoch.
_LINES = {
    0: [
        _bw(0, 2100, COL.format(3), "recv", publish=1000, idontwant=24),
        _bw(0, 2100, COL.format(7), "recv", publish=500),
        _bw(0, 2100, AV, "send", publish=300, ihave=40),
        _bw(0, 2100, "", "send", overhead=10, iwant=5),
        _bw(0, 2200, COL.format(3), "drop", publish=999),  # neither recv nor send
        _bw(0, 2200, AV, "send", subscribe=7, unsubscribe=3),
        _bw(0, 5000, AV, "recv", publish=123),  # past the slot and its pad
        _bw(0, 5000, AV, "send", interval=0.0, prune=50),  # final zero-length window
    ],
    1: [_bw(1, 2100, AV, "recv", publish=40_000)],
    2: [_bw(2, 2100, AV, "recv", publish=20_000)],
    3: [_bw(3, 2100, AV, "recv", publish=100), _bw(3, 2500, AV, "send", publish=100)],
}


def _run(tmp_path, proposer=1, lines_by_node=None):
    lines_by_node = lines_by_node or _LINES
    hosts = tmp_path / "shadow.data" / "hosts"
    for node, lines in lines_by_node.items():
        (hosts / f"node{node}").mkdir(parents=True)
        (hosts / f"node{node}" / f"slot-sim-node.{1000 + node}.stdout").write_text(
            "\n".join(lines) + "\n")
    schedule = {
        "run": {"startup_seconds": 1, "slot_duration_seconds": 1,
                "gossipsub_bandwidth_log": True},
        "slots": [{"proposer": proposer}, {"proposer": proposer}],
    }
    (tmp_path / "schedule.json").write_text(json.dumps(schedule))
    nodes = [{"num": n, "upload_bw_mbps": 1024 if n in (1, 2) else 25} for n in lines_by_node]
    (tmp_path / "topology.json").write_text(json.dumps({"nodes": nodes}))
    to_parquet.convert(tmp_path)
    return tmp_path, tmp_path / "parquet" / "bandwidth.parquet"


def test_bandwidth_table_keeps_zero_length_final_window(tmp_path):
    _, path = _run(tmp_path)
    rows = duckdb.connect().execute(
        f"SELECT node, t_ns, interval_ms, kind, bytes FROM '{path}' WHERE kind = 'prune'"
    ).fetchall()
    assert rows == [(0, ca.SHADOW_EPOCH_NS + 5000 * 10**6, 0.0, "prune", 50)]


def test_slot_window(tmp_path):
    run_dir, _ = _run(tmp_path)
    assert pb.slot_window(run_dir, 1) == pb.Window(ca.SHADOW_EPOCH_NS + 2000 * 10**6, 1000, 1)
    with pytest.raises(ValueError):
        pb.slot_window(run_dir, 2)


def test_series_by_topic_collapses_subnets(tmp_path):
    run_dir, path = _run(tmp_path)
    w = pb.slot_window(run_dir, 1)
    rows = pb.series(duckdb.connect(), path, 0, w, "topic")
    assert rows == [
        (100.0, 100.0, pb.UNATTRIBUTED, "send", 15),
        (100.0, 100.0, "availability_vote", "send", 340),
        (100.0, 100.0, "data_column_sidecar_*", "recv", 1524),
        (200.0, 100.0, "availability_vote", "send", 10),
    ]


def test_series_by_kind_groups_subscriptions(tmp_path):
    run_dir, path = _run(tmp_path)
    w = pb.slot_window(run_dir, 1)
    rows = pb.series(duckdb.connect(), path, 0, w, "kind")
    assert sorted(rows) == sorted([
        (100.0, 100.0, "publish (msg)", "recv", 1500),
        (100.0, 100.0, "idontwant", "recv", 24),
        (100.0, 100.0, "publish (msg)", "send", 300),
        (100.0, 100.0, "ihave", "send", 40),
        (100.0, 100.0, "overhead", "send", 10),
        (100.0, 100.0, "iwant", "send", 5),
        (200.0, 100.0, "sub/unsub", "send", 10),
    ])


def test_representatives_take_class_medians_and_skip_the_proposer(tmp_path):
    run_dir, path = _run(tmp_path)
    w = pb.slot_window(run_dir, 1)
    totals = pb.node_totals(duckdb.connect(), path, w)
    assert totals == {0: 1889, 1: 40_000, 2: 20_000, 3: 200}
    assert pb.representatives(totals, {1, 2}) == [3, 2]  # lower medians
    assert pb.representatives(totals, {1, 2}, proposer=2) == [3, 1]
    assert pb.representatives({1: 5}, {1}, proposer=1) == [1]  # no other supernode
    assert pb.representatives(totals, None) == [0]


def test_topic_families_and_colours_are_fixed_per_run(tmp_path):
    _, path = _run(tmp_path)
    fams = pb.topic_families(duckdb.connect(), path)
    assert fams == ["data_column_sidecar_*", "availability_vote", pb.UNATTRIBUTED]
    cmap = pb.colours(fams)
    assert cmap == {"data_column_sidecar_*": pb.SERIES[0], "availability_vote": pb.SERIES[1],
                    pb.UNATTRIBUTED: pb.NEUTRAL}
    many = [f"t{i}" for i in range(10)] + [pb.UNATTRIBUTED]
    fold = pb.fold_topics(many)
    assert fold["t7"] == "t7" and fold["t8"] == fold["t9"] == pb.OTHER_TOPICS
    assert fold[pb.UNATTRIBUTED] == pb.UNATTRIBUTED


@pytest.mark.parametrize("smooth_ms", [0.0, 30.0])
def test_rate_curves_keep_each_windows_bytes(smooth_ms):
    rows = [(400.0, 100.0, "g", "recv", 125_000), (500.0, 100.0, "g", "send", 50_000)]
    x, curves = pb.rate_curves(rows, 1000, smooth_ms)
    assert x[0] == 0 and x[-1] == 999 and len(x) == 1000
    for (g, event), b in ((("g", "recv"), 125_000), (("g", "send"), 50_000)):
        arr = curves[(g, event)]
        assert arr.min() >= 0
        assert arr.sum() * 1e-3 * 1e6 / 8 == pytest.approx(b)  # Mbit/s over 1 ms steps
    if smooth_ms == 0:
        assert curves[("g", "recv")][350] == pytest.approx(10.0)  # 125 kB / 100 ms
        assert curves[("g", "recv")][299] == 0


def test_render_writes_png(tmp_path, capsys):
    run_dir, _ = _run(tmp_path, proposer=0)
    out = pb.render(run_dir, 1, None, tmp_path / "bw.png")
    assert out.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    printed = capsys.readouterr().out
    assert "node 3 (home) by topic" in printed and "node 2 (super) by kind" in printed


def test_only_run_has_no_proposer_or_block_mark(tmp_path):
    """run.only keeps the blocks off the wire: no block publish to mark, and the planned proposer
    is no outlier, so the medians keep it (supernode 2 here; [3, 1] with it skipped)."""
    run_dir, path = _run(tmp_path, proposer=2)
    doc = json.loads((run_dir / "schedule.json").read_text())
    doc["run"]["only"] = ["attestations"]
    (run_dir / "schedule.json").write_text(json.dumps(doc))
    w = pb.slot_window(run_dir, 1)
    assert w == pb.Window(ca.SHADOW_EPOCH_NS + 2000 * 10**6, 1000, None)
    con = duckdb.connect()
    assert pb.block_marks(con, run_dir, 1, w) == []
    assert pb.representatives(pb.node_totals(con, path, w), {1, 2}, w.proposer) == [3, 2]
