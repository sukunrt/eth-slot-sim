"""Compare attestation transports: print one row per run dir.

Each row: the transport (schedule.json run.attestation.transport), the attestation arrivals
expected and missing and the arrival delay percentiles (duck_report's attestation section, the
check_arrivals definition: arrival minus publish), the bytes the nodes sent on the attestation
topics split into payload (gossipsub publish, Pollinate pieces) and control (all other kinds),
the bytes sent per node (p50, max), and the Pollinate duplicates and request expiries.

A run dir needs schedule.json and parquet/ (the -parquet tarball of a remote run), or
shadow.data to convert. The bytes need gossipsub_bandwidth_log. Gossipsub has no duplicate count:
its tracer logs bytes, not messages.

Usage: uv run python analysis/transport_summary.py <run-dir> [<run-dir> ...]
"""

import contextlib
import io
import json
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb

try:
    from analysis import check_arrivals, duck_report, to_parquet
except ImportError:  # invoked as a script: the repo root is not on sys.path
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from analysis import check_arrivals, duck_report, to_parquet

PAYLOAD_KINDS = ("publish", "pieces")
ATTESTATION_TOPIC = "/beacon_attestation_[0-9]+/"


@dataclass
class Row:
    run: str
    transport: str
    expected: int
    missing: int
    delay_ms: dict[str, float]
    payload_bytes: int | None = None
    control_bytes: int | None = None
    node_p50_bytes: float | None = None
    node_max_bytes: float | None = None
    duplicates: int | None = None
    expiries: int | None = None


def summarize(run_dir: Path) -> Row:
    schedule = json.loads((run_dir / "schedule.json").read_text())
    run = schedule.get("run") or {}
    parquet = run_dir / "parquet"
    tables = [parquet / "arrivals.parquet", parquet / "publishes.parquet", parquet / "meta.json"]
    if not all(p.exists() for p in tables):
        to_parquet.convert(run_dir)
    con = duck_report.open_events(parquet)
    with contextlib.redirect_stdout(io.StringIO()):
        rep, _ = duck_report.attestations_report(con, schedule)
    cdf = rep["cdf_ms"]
    row = Row(run_dir.name, to_parquet.transport(run), rep["expected"], rep["missing"],
              {p: cdf[p] for p in ("p50", "p90", "p99", "p100")})
    nodes = json.loads((parquet / "meta.json").read_text())["nodes"]
    _bytes(con, parquet / "bandwidth.parquet", nodes, row)
    _stats(con, parquet / "pollinate_stats.parquet", row)
    con.close()
    return row


def _bytes(con: duckdb.DuckDBPyConnection, path: Path, nodes: list[int], row: Row) -> None:
    if not path.exists():
        return
    payload = ", ".join(f"'{k}'" for k in PAYLOAD_KINDS)
    per_node = dict(con.execute(
        f"""SELECT node, sum(bytes) FROM read_parquet(?)
            WHERE event = 'send' AND regexp_matches(topic, '{ATTESTATION_TOPIC}')
            GROUP BY node""", [str(path)]).fetchall())
    split = con.execute(
        f"""SELECT coalesce(sum(bytes) FILTER (WHERE kind IN ({payload})), 0),
                   coalesce(sum(bytes) FILTER (WHERE kind NOT IN ({payload})), 0)
            FROM read_parquet(?)
            WHERE event = 'send' AND regexp_matches(topic, '{ATTESTATION_TOPIC}')""",
        [str(path)]).fetchone()
    row.payload_bytes, row.control_bytes = int(split[0]), int(split[1])
    totals = [float(per_node.get(n, 0)) for n in nodes]
    row.node_p50_bytes = check_arrivals.percentile(totals, 50)
    row.node_max_bytes = check_arrivals.percentile(totals, 100)


def _stats(con: duckdb.DuckDBPyConnection, path: Path, row: Row) -> None:
    if not path.exists():
        return
    dups, exp = con.execute(
        f"""SELECT coalesce(sum(duplicates), 0), coalesce(sum(request_expiries), 0)
            FROM read_parquet(?) WHERE regexp_matches(topic, '{ATTESTATION_TOPIC}')""",
        [str(path)]).fetchone()
    row.duplicates, row.expiries = int(dups), int(exp)


def _mb(b: float | None) -> str:
    return "" if b is None else f"{b / 1e6:.2f}"


def _int(v: int | None) -> str:
    return "" if v is None else str(v)


HEADER = ("run", "transport", "expected", "missing", "p50_ms", "p90_ms", "p99_ms", "max_ms",
          "payload_MB", "control_MB", "node_p50_MB", "node_max_MB", "duplicates", "expiries")


def table(rows: list[Row]) -> str:
    cells = [HEADER] + [
        (r.run, r.transport, str(r.expected), str(r.missing),
         *(f"{r.delay_ms[p]:.1f}" for p in ("p50", "p90", "p99", "p100")),
         _mb(r.payload_bytes), _mb(r.control_bytes), _mb(r.node_p50_bytes),
         _mb(r.node_max_bytes), _int(r.duplicates), _int(r.expiries))
        for r in rows
    ]
    widths = [max(len(c[i]) for c in cells) for i in range(len(HEADER))]
    return "\n".join(
        "  ".join(c.ljust(w) if i < 2 else c.rjust(w) for i, (c, w) in enumerate(zip(row, widths)))
        for row in cells
    )


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 2
    rows = [summarize(Path(d)) for d in argv[1:]]
    print(table(rows))
    print("Bytes: sent on the attestation topics (bandwidth.parquet, event send); empty without "
          "gossipsub_bandwidth_log. Duplicates and expiries: Pollinate only.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
