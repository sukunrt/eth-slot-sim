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
                     unattributed bytes. Event tables never depend on it.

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
_BANDWIDTH_COLUMNS = (
    "{msg: 'VARCHAR', time: 'VARCHAR', node: 'BIGINT', topic: 'VARCHAR', event: 'VARCHAR', "
    "interval_ms: 'DOUBLE', "
    + ", ".join(f"{k}_bytes: 'BIGINT'" for k in BANDWIDTH_KINDS) + "}"
)


def bandwidth_logged(run_dir: Path) -> bool:
    """True when the run set gossipsub_bandwidth_log (schedule.json's run section)."""
    path = run_dir / "schedule.json"
    if not path.exists():
        return False
    return bool(json.loads(path.read_text()).get("run", {}).get("gossipsub_bandwidth_log"))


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
    bandwidth = out_dir / "bandwidth.parquet"
    bandwidth_todo = bandwidth_logged(run_dir) and (force or not bandwidth.exists())
    if not events and not bandwidth_todo:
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
    kinds = ", ".join(f"{k}_bytes AS {k}" for k in BANDWIDTH_KINDS)
    unpivot = ", ".join(BANDWIDTH_KINDS)
    con.execute(
        f"""COPY (SELECT node, t_ns, interval_ms, topic, event, kind, bytes
                  FROM (SELECT node, epoch_us(CAST(time AS TIMESTAMPTZ)) * 1000 AS t_ns,
                               interval_ms, topic, event, {kinds}
                        FROM {src}
                        WHERE msg = 'gossipsub topic bandwidth')
                  UNPIVOT (bytes FOR kind IN ({unpivot}))
                  WHERE bytes > 0
                  ORDER BY node, t_ns)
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
