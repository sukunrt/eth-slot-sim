"""Shadow-vs-simnet comparison (analysis/compare.py) under run.only: the block-shaped tables and the
stages off the wire are skipped."""

import json

import pytest

from analysis import compare
from analysis.tests import test_duck_report as fx


def _simnet_csv(run_dir, lines):
    """The simnet twin of the fixture's arrivals (Recorder.WriteCSV: no origin column)."""
    events = [json.loads(line) for line in lines]
    pub_t = {(e["kind"], e["slot"], e["subnet"], e["attester"], e["origin"]): e["t_ns"]
             for e in events if e["msg"] == "publish"}
    rows = ["node,slot,kind,subnet,attester,delay_ms,voted_origin"]
    for e in events:
        if e["msg"] == "arrival":
            t = pub_t[(e["kind"], e["slot"], e["subnet"], e["attester"], e["origin"])]
            rows.append(f"{e['node']},{e['slot']},{e['kind']},{e['subnet']},{e['attester']},"
                        f"{(e['t_ns'] - t) / 1e6},-1")
    (run_dir / "simnet_arrivals.csv").write_text("\n".join(rows) + "\n")


@pytest.mark.parametrize("only", fx.ONLY_FORMS)
def test_compare_only_decoupled(tmp_path, capsys, only):
    sched = fx._decoupled_only_schedule(only)
    sched["run"].update({"attestation": {"enabled": False}, "epbs": {"enabled": True},
                         "data_columns": {"enabled": False}, "sync": {"enabled": False}})
    lines = fx._decoupled_only_lines(only)
    run = fx._write_run(tmp_path, 4, lines, schedule=sched, supernodes={0})
    _simnet_csv(run, lines)
    result = compare.compare(run)
    on = {"attestations": "finality_attestations", "aggregations": "finality_aggregates"}
    assert set(result) == {"run_dir", "proposers_are_supernodes"} | {on[o] for o in only}
    for o in only:
        r = result[on[o]]
        assert r["shadow"]["missing"] == r["simnet"]["missing"] == 0
        assert r["shadow"]["cdf_ms"] == r["simnet"]["cdf_ms"]
    compare.print_comparison(result)
    assert "block" not in capsys.readouterr().out
