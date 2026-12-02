"""Transport summary tests (analysis/transport_summary.py)."""

import json
import shutil

from analysis import transport_summary

MS = 1_000_000
ATT = "/eth2/00000000/beacon_attestation_0/ssz_snappy"


def _line(**kw):
    return json.dumps({"time": "2026-01-01T00:00:00Z", "level": "INFO", **kw})


def _pub(attester, origin, t_ms):
    return _line(msg="publish", kind=2, slot=0, subnet=0, attester=attester, origin=origin,
                 voted_origin=-1, t_ns=t_ms * MS)


def _arr(node, attester, origin, t_ms):
    return _line(msg="arrival", node=node, kind=2, slot=0, subnet=0, attester=attester,
                 origin=origin, t_ns=t_ms * MS)


def _run(tmp_path, transport, logs):
    """3 subscribers of subnet 0. Node 0's attestation reaches nodes 1 and 2 after 100 and 300
    ms, node 1's reaches node 0 after 200 ms and never node 2."""
    hosts = tmp_path / "shadow.data" / "hosts"
    events = {
        0: [_pub(5, 0, 0), _arr(0, 6, 1, 200)],
        1: [_pub(6, 1, 0), _arr(1, 5, 0, 100)],
        2: [_arr(2, 5, 0, 300)],
    }
    for node, lines in events.items():
        (hosts / f"node{node}").mkdir(parents=True)
        out = hosts / f"node{node}" / f"slot-sim-node.{1000 + node}.stdout"
        out.write_text("\n".join(lines + logs.get(node, [])) + "\n")
    run = {"gossipsub_bandwidth_log": True, "only": ["attestations"]}
    if transport:
        run["attestation"] = {"transport": transport}
    (tmp_path / "schedule.json").write_text(json.dumps(
        {"params": {"n": 3}, "subnet_subscribers": [[0, 1, 2]], "slots": [], "run": run}))
    return tmp_path


def _bw(node, msg, event, topic=ATT, **kinds):
    return _line(msg=msg, node=node, topic=topic, event=event, interval_ms=100, **kinds,
                 bytes=sum(kinds.values()))


POLLINATE_LOGS = {
    0: [_bw(0, "pollinate topic bandwidth", "send", pieces_bytes=1000, available_bytes=50),
        _bw(0, "pollinate topic bandwidth", "recv", pieces_bytes=400),
        _line(msg="pollinate stats", node=0, topic=ATT, duplicates=3, duplicate_bytes=7236,
              requests_sent=4, request_expiries=1, pieces_sent=5, pieces_received=6,
              pieces_forwarded=1, pieces_published=1, invalid=0)],
    1: [_bw(1, "pollinate topic bandwidth", "send", pieces_bytes=500, requests_bytes=20,
            sync_bytes=10),
        _bw(1, "gossipsub topic bandwidth", "send", topic="/eth2/00000000/beacon_block/ssz_snappy",
            publish_bytes=999),
        _line(msg="pollinate stats", node=1, topic=ATT, duplicates=2, duplicate_bytes=4824,
              requests_sent=0, request_expiries=0, pieces_sent=5, pieces_received=2,
              pieces_forwarded=0, pieces_published=1, invalid=0)],
}


def test_pollinate_row(tmp_path):
    row = transport_summary.summarize(_run(tmp_path, "pollinate", POLLINATE_LOGS))
    assert (row.transport, row.expected, row.missing) == ("pollinate", 4, 1)
    assert row.delay_ms == {"p50": 200.0, "p90": 300.0, "p99": 300.0, "p100": 300.0}
    # Sent on the attestation topic only: node 0 1050, node 1 530, node 2 nothing.
    assert (row.payload_bytes, row.control_bytes) == (1500, 80)
    assert (row.node_p50_bytes, row.node_max_bytes) == (530, 1050)
    assert (row.duplicates, row.expiries) == (3 + 2, 1)


def test_gossipsub_row_has_no_duplicates(tmp_path):
    logs = {0: [_bw(0, "gossipsub topic bandwidth", "send", publish_bytes=700, ihave_bytes=30),
                _bw(0, "gossipsub topic bandwidth", "queue", publish_bytes=700)]}
    row = transport_summary.summarize(_run(tmp_path, None, logs))
    assert (row.transport, row.expected, row.missing) == ("gossipsub", 4, 1)
    assert (row.payload_bytes, row.control_bytes) == (700, 30)
    assert (row.node_p50_bytes, row.node_max_bytes) == (0, 730)
    assert (row.duplicates, row.expiries) == (None, None)


def test_parquet_only_run_dir(tmp_path):
    """A remote run's -parquet tarball has parquet/ and schedule.json, no shadow.data."""
    full = _run(tmp_path / "full", "pollinate", POLLINATE_LOGS)
    want = transport_summary.summarize(full)
    small = tmp_path / "small"
    small.mkdir()
    shutil.copytree(full / "parquet", small / "parquet")
    shutil.copy(full / "schedule.json", small / "schedule.json")
    got = transport_summary.summarize(small)
    got.run = want.run
    assert got == want


def test_main_prints_one_row_per_run(tmp_path, capsys):
    a = _run(tmp_path / "a", "pollinate", POLLINATE_LOGS)
    b = _run(tmp_path / "b", None, {})
    assert transport_summary.main(["x", str(a), str(b)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split()[:2] == ["run", "transport"]
    assert lines[1].split()[:4] == ["a", "pollinate", "4", "1"]
    assert lines[2].split()[:4] == ["b", "gossipsub", "4", "1"]
