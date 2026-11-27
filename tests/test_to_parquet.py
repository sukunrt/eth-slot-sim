"""Converter tests: slog stdout files → parquet event tables (analysis/to_parquet.py)."""

import json

import duckdb
import pytest

from analysis import to_parquet

MS = 1_000_000  # ns per ms


def _pub(kind, slot, subnet, attester, origin, t_ms, voted=False):
    return json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "publish", "kind": kind,
         "slot": slot, "subnet": subnet, "attester": attester, "origin": origin,
         "voted_block": voted, "t_ns": t_ms * MS}
    )


def _arr(node, kind, slot, subnet, attester, origin, t_ms):
    return json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "arrival", "node": node,
         "kind": kind, "slot": slot, "subnet": subnet, "attester": attester,
         "origin": origin, "t_ns": t_ms * MS}
    )


# A gossipsub_bandwidth_log window as a node logs it (trimmed): JSON, but no event.
_BANDWIDTH = [
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "gossipsub bandwidth",
         "node": 0, "interval_ms": 36.4, "final": True, "send_bytes": 4372, "send_rpcs": 6,
         "send_publish_bytes": 4145, "send_ihave_bytes": 0}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "gossipsub topic bandwidth",
         "node": 0, "topic": "/eth2/00000000/beacon_block/ssz_snappy", "event": "send",
         "interval_ms": 36.4, "publish_bytes": 4145, "bytes": 4237, "final": True}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "gossipsub topic bandwidth",
         "node": 0, "topic": "/eth2/00000000/finality_attestation_0/ssz_snappy", "event": "queue",
         "interval_ms": 36.4, "partial_bytes": 900, "bytes": 905, "final": True}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "gossipsub topic bandwidth",
         "node": 0, "topic": "/eth2/00000000/finality_attestation_1/ssz_snappy", "event": "recv",
         "interval_ms": 36.4, "partial_bytes": 800, "pm_total_bytes": 800,
         "pm_message_bytes": 560, "pm_metadata_bytes": 200, "pm_header_bytes": 30, "bytes": 805,
         "final": True}
    ),
]


def _mini_run(tmp_path):
    """3 hosts; node2 wrote no stdout at all but must still appear in meta."""
    hosts = tmp_path / "shadow.data" / "hosts"
    (hosts / "node0").mkdir(parents=True)
    (hosts / "node1").mkdir()
    (hosts / "node2").mkdir()
    (hosts / "node0" / "slot-sim-node.1000.stdout").write_text(
        "\n".join(
            [
                _pub(1, 0, -1, -1, 0, 0),
                "time=x level=DEBUG msg=rpc non-json noise",  # RPC text logs are skipped
                '{"msg":"peers connected","node":0}',  # JSON but neither event: no t_ns row
                json.dumps({"msg": "merge", "node": 0, "slot": 3, "committees": 15, "total": 16,
                            "round_start_ns": 36_000 * MS, "start_ns": 46_000 * MS,
                            "end_ns": 47_250 * MS, "due_ns": 0}),
                *_BANDWIDTH,
            ]
        )
        + "\n"
    )
    (hosts / "node1" / "slot-sim-node.1001.stdout").write_text(
        _arr(1, 1, 0, -1, -1, 0, 500) + "\n" + _arr(1, 2, 0, 3, 7, 0, 600) + "\n"
    )
    return tmp_path


def test_convert_writes_tables_and_meta(tmp_path):
    out = to_parquet.convert(_mini_run(tmp_path))
    assert out == tmp_path / "parquet"
    con = duckdb.connect()
    pubs = con.execute(f"SELECT * FROM '{out / 'publishes.parquet'}' ORDER BY ALL").fetchall()
    arrs = con.execute(f"SELECT * FROM '{out / 'arrivals.parquet'}' ORDER BY ALL").fetchall()
    assert pubs == [(1, 0, -1, -1, 0, False, 0)]
    assert arrs == [(1, 1, 0, -1, -1, 0, 500 * MS), (1, 2, 0, 3, 7, 0, 600 * MS)]
    assert json.loads((out / "meta.json").read_text()) == {"nodes": [0, 1, 2]}
    merges = con.execute(f"SELECT * FROM '{out / 'merges.parquet'}'").fetchall()
    assert merges == [(0, 3, 15, 16, 36_000 * MS, 46_000 * MS, 47_250 * MS, 0)]


def test_convert_is_idempotent_unless_forced(tmp_path):
    out = to_parquet.convert(_mini_run(tmp_path))
    marker = out / "arrivals.parquet"
    before = marker.stat().st_mtime_ns
    assert to_parquet.convert(tmp_path) == out  # second call: no rewrite
    assert marker.stat().st_mtime_ns == before
    to_parquet.convert(tmp_path, force=True)
    assert marker.stat().st_mtime_ns > before


def test_convert_requires_run_dir(tmp_path):
    with pytest.raises(FileNotFoundError):
        to_parquet.convert(tmp_path)


def test_convert_skips_bandwidth_unless_logged(tmp_path):
    out = to_parquet.convert(_mini_run(tmp_path))  # bandwidth lines, but no knob in schedule
    assert not (out / "bandwidth.parquet").exists()
    (tmp_path / "schedule.json").write_text(json.dumps({"run": {"gossipsub_bandwidth_log": False}}))
    to_parquet.convert(tmp_path, force=True)
    assert not (out / "bandwidth.parquet").exists()


def test_convert_adds_bandwidth_table_without_rewriting_events(tmp_path):
    out = to_parquet.convert(_mini_run(tmp_path))
    before = (out / "arrivals.parquet").stat().st_mtime_ns
    (tmp_path / "schedule.json").write_text(json.dumps({"run": {"gossipsub_bandwidth_log": True}}))
    assert to_parquet.convert(tmp_path) == out
    assert (out / "arrivals.parquet").stat().st_mtime_ns == before
    rows = duckdb.connect().execute(
        f"SELECT * FROM '{out / 'bandwidth.parquet'}' ORDER BY ALL").fetchall()
    t_ns = 1_767_225_600 * 10**9  # 2026-01-01T00:00:00Z
    block, attestation, split = (
        f"/eth2/00000000/{t}/ssz_snappy"
        for t in ("beacon_block", "finality_attestation_0", "finality_attestation_1"))
    assert rows == [  # totals line: no rows; a split line's partial parts sum to partial_bytes
        (0, t_ns, 36.4, block, "send", "publish", 4145),
        (0, t_ns, 36.4, attestation, "queue", "partial", 900),
        (0, t_ns, 36.4, split, "recv", "partial_message", 600),
        (0, t_ns, 36.4, split, "recv", "partial_metadata", 200),
    ]
