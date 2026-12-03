"""Convert a Shadow run's slog stdout logs into parquet event tables.

A Shadow run leaves one JSON-lines stdout file per host (see metrics.SlogTracer for the
schema). Re-parsing tens of GB of JSON on every analysis pass is the bottleneck, so this
converts a run dir ONCE into <run-dir>/parquet/:

  arrivals.parquet   node, kind, slot, subnet, attester, origin, t_ns
  publishes.parquet  kind, slot, subnet, attester, origin, voted_origin, t_ns, bits — voted_origin
                     is the voted block's origin, -1 for the prior head or a kind without a
                     vote; bits is an aggregate's aggregation bits (base64), NULL otherwise
  merges.parquet     node, slot, committees, total, round_start_ns, start_ns, end_ns, due_ns,
                     inputs — one row per pq merge (slot = the round; inputs the merged
                     [committee, aggregator] pairs); empty without pq
  inclusions.parquet node, slot, kind, agg_slot, subnet, attester, origin — one row per aggregate
                     a block includes: the block's proposer and slot, the aggregate's identity
  meta.json          {"nodes": [...]} — every host dir, so a node that received NOTHING
                     still counts in coverage checks (it appears in no parquet row)
  bandwidth.parquet  node, t_ns, interval_ms, topic, event, kind, bytes — only when
                     schedule.json's run sets gossipsub_bandwidth_log: one row per non-zero
                     (window, topic, event, kind) of the "gossipsub topic bandwidth" lines.
                     t_ns is the window END (slog time, µs precision); topic "" holds the
                     unattributed bytes. Event tables never depend on it. With
                     attestation.transport pollinate it also holds the "pollinate topic
                     bandwidth" lines: event send|recv, kind available|requests|sync|pieces.
                     With pq.aggregate_transport woof it also holds the "woof topic bandwidth"
                     lines: event send|recv, kind metadata|chunk|header_chunk.
  pollinate_stats.parquet  node, topic, duplicates, duplicate_bytes, requests_sent,
                     request_expiries, pieces_sent, pieces_received, pieces_forwarded,
                     pieces_published, invalid — one row per node and Pollinate topic (the
                     counters at close); only with bandwidth.parquet and transport pollinate.
  woof_stats.parquet node, topic, chunks_received, duplicate_chunks, duplicate_chunk_bytes,
                     duplicate_headers, header_checks, pushed, served, requests_sent,
                     requests_ignored, request_expiries, completed, invalid, rejects, ignores —
                     one row per node and woof topic (the counters at close); only with
                     bandwidth.parquet and pq.aggregate_transport woof.

The conversion is additive: raw logs are never touched, and re-running is a no-op unless
--force. DuckDB does the heavy lifting (parallel NDJSON scan over the host glob); non-event
lines (RPC text logs, startup noise) are skipped by ignore_errors + the msg filter. Rows
are sorted by (kind, slot, subnet, attester) so per-kind analysis queries prune row groups.

Usage: uv run python analysis/to_parquet.py <run-dir> [--force]
"""

import argparse
import json
import re
import sys
from pathlib import Path

import duckdb

# Every field either event carries; absent fields read as NULL (e.g. voted_origin on
# arrivals). slog's own time/level fields are simply not extracted.
_COLUMNS = (
    "{msg: 'VARCHAR', node: 'BIGINT', kind: 'BIGINT', slot: 'BIGINT', subnet: 'BIGINT', "
    "attester: 'BIGINT', origin: 'BIGINT', voted_origin: 'BIGINT', t_ns: 'BIGINT', "
    "committees: 'BIGINT', total: 'BIGINT', round_start_ns: 'BIGINT', start_ns: 'BIGINT', "
    "end_ns: 'BIGINT', due_ns: 'BIGINT', agg_slot: 'BIGINT', bits: 'VARCHAR', "
    "inputs: 'BIGINT[][]'}"
)

# go-gossipsub-trace's per-kind byte fields (<kind>_bytes); a topic line carries only the
# non-zero ones. bytes_per_second is never read: a zero-length final window logs it as an
# error string, which would make ignore_errors drop the whole line.
BANDWIDTH_KINDS = (
    "publish", "subscribe", "unsubscribe", "ihave", "iwant", "idontwant", "graft", "prune",
    "overhead", "other",
)
# Pollinate's per-kind byte fields (node/pollinate.go). The names do not clash with gossipsub's.
POLLINATE_KINDS = ("available", "requests", "sync", "pieces")
# Woof's per-kind byte fields (node/traffic.go).
WOOF_KINDS = ("metadata", "chunk", "header_chunk")
WAGGLE_KINDS = POLLINATE_KINDS + WOOF_KINDS
_BANDWIDTH_COLUMNS = (
    "{msg: 'VARCHAR', time: 'VARCHAR', node: 'BIGINT', topic: 'VARCHAR', event: 'VARCHAR', "
    "interval_ms: 'DOUBLE', "
    + ", ".join(f"{k}_bytes: 'BIGINT'" for k in BANDWIDTH_KINDS + WAGGLE_KINDS) + "}"
)
# The "pollinate stats" counters, one line per node and topic at close.
POLLINATE_STATS = (
    "duplicates", "duplicate_bytes", "requests_sent", "request_expiries", "pieces_sent",
    "pieces_received", "pieces_forwarded", "pieces_published", "invalid",
)
# The "woof stats" counters, one line per node and topic at close (node/woof.go).
WOOF_STATS = (
    "chunks_received", "duplicate_chunks", "duplicate_chunk_bytes", "duplicate_headers",
    "header_checks", "pushed", "served", "requests_sent", "requests_ignored",
    "request_expiries", "completed", "invalid", "rejects", "ignores",
)


def run_section(run_dir: Path) -> dict:
    """schedule.json's run section; empty without schedule.json."""
    path = run_dir / "schedule.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text()).get("run") or {}


def transport(run: dict) -> str:
    """The attestation transport of a run section: gossipsub unless it names another."""
    return (run.get("attestation") or {}).get("transport") or "gossipsub"


def aggregate_transport(run: dict) -> str:
    """The pq aggregate transport of a run section: gossipsub unless it names another."""
    return (run.get("pq") or {}).get("aggregate_transport") or "gossipsub"


def bandwidth_logged(run_dir: Path) -> bool:
    """True when the run set gossipsub_bandwidth_log (schedule.json's run section)."""
    return bool(run_section(run_dir).get("gossipsub_bandwidth_log"))


def convert(run_dir: Path, force: bool = False) -> Path:
    """Convert run_dir's slog stdout files into run_dir/parquet/; returns the parquet dir.
    Idempotent: skips each output that already exists (unless force), so an older parquet
    dir only gains bandwidth.parquet."""
    hosts_dir = run_dir / "shadow.data" / "hosts"
    if not hosts_dir.is_dir():
        raise FileNotFoundError(f"no shadow.data/hosts under {run_dir}")
    out_dir = run_dir / "parquet"
    outputs = [
        out_dir / "arrivals.parquet", out_dir / "publishes.parquet", out_dir / "merges.parquet",
        out_dir / "inclusions.parquet", out_dir / "meta.json",
    ]
    events = force or not all(p.exists() for p in outputs)
    run = run_section(run_dir)
    logged = bool(run.get("gossipsub_bandwidth_log"))
    bandwidth = out_dir / "bandwidth.parquet"
    bandwidth_todo = logged and (force or not bandwidth.exists())
    stats = [
        (out_dir / "pollinate_stats.parquet", "pollinate stats", POLLINATE_STATS,
         transport(run) == "pollinate"),
        (out_dir / "woof_stats.parquet", "woof stats", WOOF_STATS,
         aggregate_transport(run) == "woof"),
    ]
    stats_todo = [(out, msg, cols) for out, msg, cols, on in stats
                  if logged and on and (force or not out.exists())]
    if not events and not bandwidth_todo and not stats_todo:
        return out_dir

    nodes = sorted(
        int(m.group(1))
        for host in hosts_dir.iterdir()
        if (m := re.fullmatch(r"node(\d+)", host.name))
    )
    if not nodes:
        raise FileNotFoundError(f"no node* host dirs under {hosts_dir}")

    out_dir.mkdir(exist_ok=True)
    glob = str(hosts_dir / "node*" / "slot-sim-node.*.stdout")
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")  # cuts sort memory on big runs
    if events:
        _convert_events(con, glob, out_dir)
        (out_dir / "meta.json").write_text(json.dumps({"nodes": nodes}) + "\n")
    if bandwidth_todo:
        _convert_bandwidth(con, glob, bandwidth)
    for out, msg, cols in stats_todo:
        _convert_stats(con, glob, out, msg, cols)
    con.close()
    return out_dir


def _convert_events(con: duckdb.DuckDBPyConnection, glob: str, out_dir: Path) -> None:
    src = f"read_ndjson('{glob}', columns={_COLUMNS}, ignore_errors=true)"
    con.execute(
        f"""COPY (SELECT node, kind, slot, subnet, attester, origin, t_ns
                  FROM {src}
                  WHERE msg = 'arrival' AND t_ns IS NOT NULL
                  ORDER BY kind, slot, subnet, attester)
            TO '{out_dir / "arrivals.parquet"}' (FORMAT parquet, COMPRESSION zstd)"""
    )
    con.execute(
        f"""COPY (SELECT kind, slot, subnet, attester, origin,
                         voted_origin, t_ns, bits
                  FROM {src}
                  WHERE msg = 'publish' AND t_ns IS NOT NULL
                  ORDER BY kind, slot, subnet, attester)
            TO '{out_dir / "publishes.parquet"}' (FORMAT parquet, COMPRESSION zstd)"""
    )
    con.execute(
        f"""COPY (SELECT node, slot, committees, total, round_start_ns, start_ns, end_ns, due_ns,
                         inputs
                  FROM {src}
                  WHERE msg = 'merge' AND end_ns IS NOT NULL
                  ORDER BY slot, node)
            TO '{out_dir / "merges.parquet"}' (FORMAT parquet, COMPRESSION zstd)"""
    )
    con.execute(
        f"""COPY (SELECT node, slot, kind, agg_slot, subnet, attester, origin
                  FROM {src}
                  WHERE msg = 'include' AND agg_slot IS NOT NULL
                  ORDER BY slot, kind, agg_slot, subnet, attester)
            TO '{out_dir / "inclusions.parquet"}' (FORMAT parquet, COMPRESSION zstd)"""
    )


def _convert_bandwidth(con: duckdb.DuckDBPyConnection, glob: str, out: Path) -> None:
    src = f"read_ndjson('{glob}', columns={_BANDWIDTH_COLUMNS}, ignore_errors=true)"
    kinds = ", ".join(f"{k}_bytes AS {k}" for k in BANDWIDTH_KINDS + WAGGLE_KINDS)
    unpivot = ", ".join(BANDWIDTH_KINDS + WAGGLE_KINDS)
    con.execute(
        f"""COPY (SELECT node, t_ns, interval_ms, topic, event, kind, bytes
                  FROM (SELECT node, epoch_us(CAST(time AS TIMESTAMPTZ)) * 1000 AS t_ns,
                               interval_ms, topic, event, {kinds}
                        FROM {src}
                        WHERE msg IN ('gossipsub topic bandwidth',
                                      'pollinate topic bandwidth',
                                      'woof topic bandwidth'))
                  UNPIVOT (bytes FOR kind IN ({unpivot}))
                  WHERE bytes > 0
                  ORDER BY node, t_ns)
            TO '{out}' (FORMAT parquet, COMPRESSION zstd)"""
    )


def _convert_stats(con: duckdb.DuckDBPyConnection, glob: str, out: Path, msg: str,
                   counters: tuple[str, ...]) -> None:
    columns = ("{msg: 'VARCHAR', node: 'BIGINT', topic: 'VARCHAR', "
               + ", ".join(f"{k}: 'BIGINT'" for k in counters) + "}")
    src = f"read_ndjson('{glob}', columns={columns}, ignore_errors=true)"
    con.execute(
        f"""COPY (SELECT node, topic, {", ".join(counters)} FROM {src}
                  WHERE msg = '{msg}' ORDER BY node, topic)
            TO '{out}' (FORMAT parquet, COMPRESSION zstd)"""
    )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--force", action="store_true", help="re-convert even if outputs exist")
    args = parser.parse_args(argv[1:])
    out = convert(args.run_dir, force=args.force)
    for f in sorted(out.iterdir()):
        print(f"{f}  {f.stat().st_size:,} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
