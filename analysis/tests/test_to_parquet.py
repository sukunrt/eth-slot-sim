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
         "voted_origin": 0 if voted else -1, "t_ns": t_ms * MS}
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
         "interval_ms": 36.4, "publish_bytes": 900, "iwant_bytes": 20, "bytes": 925,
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
                            "end_ns": 47_250 * MS, "due_ns": 0, "inputs": [[0, 4], [2, 1]]}),
                json.dumps({"msg": "publish", "kind": 9, "slot": 1, "subnet": 3, "attester": 5,
                            "origin": -1, "voted_origin": -1, "t_ns": 9000 * MS,
                            "bits": "BQ=="}),
                json.dumps({"msg": "include", "node": 0, "slot": 2, "kind": 9, "agg_slot": 1,
                            "subnet": 3, "attester": 5, "origin": -1}),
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
    assert pubs == [(1, 0, -1, -1, 0, -1, 0, None), (9, 1, 3, 5, -1, -1, 9000 * MS, "BQ==")]
    assert arrs == [(1, 1, 0, -1, -1, 0, 500 * MS), (1, 2, 0, 3, 7, 0, 600 * MS)]
    assert json.loads((out / "meta.json").read_text()) == {"nodes": [0, 1, 2]}
    merges = con.execute(f"SELECT * FROM '{out / 'merges.parquet'}'").fetchall()
    assert merges == [(0, 3, 15, 16, 36_000 * MS, 46_000 * MS, 47_250 * MS, 0, [[0, 4], [2, 1]])]
    incs = con.execute(f"SELECT * FROM '{out / 'inclusions.parquet'}'").fetchall()
    assert incs == [(0, 2, 9, 1, 3, 5, -1)]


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
    block, attestation = (
        f"/eth2/00000000/{t}/ssz_snappy" for t in ("beacon_block", "finality_attestation_0"))
    assert rows == [  # totals line: no rows; one row per non-zero kind of a topic line
        (0, t_ns, 36.4, block, "send", "publish", 4145),
        (0, t_ns, 36.4, attestation, "queue", "iwant", 20),
        (0, t_ns, 36.4, attestation, "queue", "publish", 900),
    ]


def test_convert_without_block_merge_or_include_events(tmp_path):
    """A run.only run logs no block publish, merge or include: their tables still exist, typed and
    empty, for the parquet report path."""
    hosts = tmp_path / "shadow.data" / "hosts"
    (hosts / "node0").mkdir(parents=True)
    (hosts / "node1").mkdir()
    (hosts / "node0" / "slot-sim-node.1000.stdout").write_text(_pub(8, 0, 0, 0, 0, 0) + "\n")
    (hosts / "node1" / "slot-sim-node.1001.stdout").write_text(_arr(1, 8, 0, 0, 0, 0, 9) + "\n")
    out = to_parquet.convert(tmp_path)
    con = duckdb.connect()
    for name, cols in (
        ("merges", ["node", "slot", "committees", "total", "round_start_ns", "start_ns", "end_ns",
                    "due_ns", "inputs"]),
        ("inclusions", ["node", "slot", "kind", "agg_slot", "subnet", "attester", "origin"]),
    ):
        rel = con.execute(f"SELECT * FROM '{out / f'{name}.parquet'}'")
        assert [d[0] for d in rel.description] == cols and rel.fetchall() == []
    assert con.execute(f"SELECT kind FROM '{out / 'publishes.parquet'}'").fetchall() == [(8,)]


_POLLINATE = [
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "pollinate topic bandwidth",
         "node": 0, "topic": "/eth2/00000000/beacon_attestation_0/ssz_snappy", "event": "send",
         "interval_ms": 100, "available_bytes": 40, "pieces_bytes": 2412, "bytes": 2452}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "pollinate topic bandwidth",
         "node": 0, "topic": "/eth2/00000000/beacon_attestation_0/ssz_snappy", "event": "recv",
         "interval_ms": 100, "requests_bytes": 12, "sync_bytes": 18, "bytes": 30, "final": True}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "pollinate stats", "node": 0,
         "topic": "/eth2/00000000/beacon_attestation_0/ssz_snappy", "duplicates": 3,
         "duplicate_bytes": 7236, "requests_sent": 5, "request_expiries": 1, "pieces_sent": 9,
         "pieces_received": 8, "pieces_forwarded": 2, "pieces_published": 4, "invalid": 0}
    ),
]


def _pollinate_run(tmp_path, transport):
    run = _mini_run(tmp_path)
    with open(run / "shadow.data" / "hosts" / "node0" / "slot-sim-node.1000.stdout", "a") as f:
        f.write("\n".join(_POLLINATE) + "\n")
    (run / "schedule.json").write_text(json.dumps(
        {"run": {"gossipsub_bandwidth_log": True, "attestation": {"transport": transport}}}))
    return run


def test_convert_adds_pollinate_bandwidth_and_stats(tmp_path):
    out = to_parquet.convert(_pollinate_run(tmp_path, "pollinate"))
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT * FROM '{out / 'bandwidth.parquet'}' WHERE topic LIKE '%beacon_attestation_0/%' "
        "ORDER BY ALL").fetchall()
    t_ns = 1_767_225_600 * 10**9
    att = "/eth2/00000000/beacon_attestation_0/ssz_snappy"
    assert rows == [
        (0, t_ns, 100.0, att, "recv", "requests", 12),
        (0, t_ns, 100.0, att, "recv", "sync", 18),
        (0, t_ns, 100.0, att, "send", "available", 40),
        (0, t_ns, 100.0, att, "send", "pieces", 2412),
    ]
    rel = con.execute(f"SELECT * FROM '{out / 'pollinate_stats.parquet'}'")
    assert [d[0] for d in rel.description] == ["node", "topic", *to_parquet.POLLINATE_STATS]
    assert rel.fetchall() == [(0, att, 3, 7236, 5, 1, 9, 8, 2, 4, 0)]
    # The gossipsub rows are unchanged.
    assert con.execute(f"SELECT count(*) FROM '{out / 'bandwidth.parquet'}'").fetchone() == (7,)


def test_convert_writes_pollinate_stats_only_for_pollinate(tmp_path):
    out = to_parquet.convert(_pollinate_run(tmp_path, "gossipsub"))
    assert (out / "bandwidth.parquet").exists()
    assert not (out / "pollinate_stats.parquet").exists()


_AGG = "/eth2/00000000/beacon_aggregate_and_proof/ssz_snappy"
_WOOF_COUNTS = dict(zip(to_parquet.WOOF_STATS, range(1, len(to_parquet.WOOF_STATS) + 1)))
_WOOF = [
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "woof topic bandwidth",
         "node": 0, "topic": _AGG, "event": "send", "interval_ms": 100, "chunk_bytes": 4700,
         "header_chunk_bytes": 900, "metadata_bytes": 30, "bytes": 5630}
    ),
    json.dumps(
        {"time": "2026-01-01T00:00:00Z", "level": "INFO", "msg": "woof stats", "node": 0,
         "topic": _AGG, **_WOOF_COUNTS}
    ),
]


def _woof_run(tmp_path, aggregate_transport):
    run = _mini_run(tmp_path)
    with open(run / "shadow.data" / "hosts" / "node0" / "slot-sim-node.1000.stdout", "a") as f:
        f.write("\n".join(_WOOF) + "\n")
    (run / "schedule.json").write_text(json.dumps(
        {"run": {"gossipsub_bandwidth_log": True,
                 "pq": {"aggregate_transport": aggregate_transport}}}))
    return run


def test_convert_adds_woof_bandwidth_and_stats(tmp_path):
    out = to_parquet.convert(_woof_run(tmp_path, "woof"))
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT * FROM '{out / 'bandwidth.parquet'}' WHERE topic = '{_AGG}' "
        "ORDER BY ALL").fetchall()
    t_ns = 1_767_225_600 * 10**9
    assert rows == [
        (0, t_ns, 100.0, _AGG, "send", "chunk", 4700),
        (0, t_ns, 100.0, _AGG, "send", "header_chunk", 900),
        (0, t_ns, 100.0, _AGG, "send", "metadata", 30),
    ]
    rel = con.execute(f"SELECT * FROM '{out / 'woof_stats.parquet'}'")
    assert [d[0] for d in rel.description] == ["node", "topic", *to_parquet.WOOF_STATS]
    assert rel.fetchall() == [(0, _AGG, *_WOOF_COUNTS.values())]
    assert not (out / "pollinate_stats.parquet").exists()


def test_convert_writes_woof_stats_only_for_woof(tmp_path):
    out = to_parquet.convert(_woof_run(tmp_path, "gossipsub"))
    assert (out / "bandwidth.parquet").exists()
    assert not (out / "woof_stats.parquet").exists()
