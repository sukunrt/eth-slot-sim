"""CLI entry point for eth-slot-sim block-dissemination Shadow runs."""

from pathlib import Path

import click

from . import config as cfgmod
from . import remote, runner


@click.group()
def cli() -> None:
    """simctl: run block-dissemination simulations on Shadow."""


# EX_TEMPFAIL: the remote run is not confirmed done, so nothing was tarred or removed.
UNCONFIRMED_EXIT = 75

_run_name_option = click.option("--run-name", default=None, hidden=True)


def _run_remote(
    remote_host: str,
    command: str,
    config_path: str,
    output_dir: str,
    run_name: str | None,
    dry_run: bool,
) -> None:
    """Sync the repo to the remote, run `simctl <command>` there exactly as locally,
    then tar this run's dir and remove it. The run name is fixed here, so only this run
    is touched. Raises SystemExit on any non-zero step."""
    run_name = run_name or runner.new_run_name(cfgmod.load_config(Path(config_path)))
    simctl_args = [command, "--config", config_path, "--output-dir", output_dir,
                   "--run-name", run_name]
    r = remote.Runner(dry_run=dry_run)

    click.echo(f"Syncing to {remote_host}...")
    sync_res, remote_cwd = r.sync_to_remote(remote_host, runner.get_root())
    if sync_res.returncode != 0:
        raise SystemExit(sync_res.returncode)

    click.echo(f"Running {run_name} on {remote_host}:{remote_cwd}...")
    exit_code = r.run_remote_simctl(remote_host, remote_cwd, simctl_args)
    if exit_code is None:
        run_dir = remote.run_path(remote_cwd, output_dir, run_name)
        click.echo(f"Remote run state unknown. Nothing tarred or removed. Run dir: {run_dir}")
        raise SystemExit(UNCONFIRMED_EXIT)
    tar_rc = r.tar_and_cleanup(remote_host, remote_cwd, output_dir, run_name)
    rc = exit_code or tar_rc
    if rc != 0:
        raise SystemExit(rc)


@cli.command()
@click.option(
    "--config",
    "config_path",
    required=True,
    type=click.Path(exists=True),
    help="Path to the run config YAML.",
)
@click.option("--output-dir", default="./runs", help="Parent directory for the run output.")
@click.option("--remote", "remote_host", default=None, help="Run on a remote host (user@hostname).")
@click.option(
    "--dry-run",
    is_flag=True,
    help="With --remote, print the rsync/ssh commands without executing. Otherwise "
    "generate the run dir + shadow.yaml without building or running shadow.",
)
@_run_name_option
def run(
    config_path: str, output_dir: str, remote_host: str | None, dry_run: bool,
    run_name: str | None,
) -> None:
    """Run one block-dissemination simulation on Shadow."""
    if remote_host:
        _run_remote(remote_host, "run", config_path, output_dir, run_name, dry_run)
        return
    cfg = cfgmod.load_config(Path(config_path))
    if dry_run:
        run_dir = runner.prepare_run_dir(cfg, Path(output_dir), run_name)
        click.echo(f"[dry-run] wrote {run_dir}/shadow.yaml (binary not built, shadow not run)")
        return
    _, result = runner.run_simulation(cfg, Path(output_dir), run_name)
    if result.returncode != 0:
        raise SystemExit(result.returncode)


@cli.command()
@click.option(
    "--config",
    "config_path",
    required=True,
    type=click.Path(exists=True),
    help="Path to the run config YAML.",
)
@click.option("--output-dir", default="./runs", help="Parent directory for the run output.")
@click.option("--remote", "remote_host", default=None, help="Run on a remote host (user@hostname).")
@click.option(
    "--dry-run",
    is_flag=True,
    help="With --remote, print the rsync/ssh commands without executing.",
)
@_run_name_option
def compare(
    config_path: str, output_dir: str, remote_host: str | None, dry_run: bool,
    run_name: str | None,
) -> None:
    """Run the same topology on both Shadow and simnet and print the arrival-CDF
    comparison (one topology.json feeds both backends)."""
    if remote_host:
        _run_remote(remote_host, "compare", config_path, output_dir, run_name, dry_run)
        return
    cfg = cfgmod.load_config(Path(config_path))
    result = runner.run_comparison(cfg, Path(output_dir), run_name)
    _print_comparison(result)


def _print_comparison(result: dict) -> None:
    """Render run_comparison's dict as a side-by-side CDF table."""
    click.echo(f"\nrun dir: {result['run_dir']}")
    _print_block_shaped("block", result)
    if result.get("execution_payloads"):
        _print_block_shaped("execution payload", result["execution_payloads"])
    if result.get("attestations"):
        _print_attestations(result["attestations"])


def _print_block_shaped(label: str, r: dict) -> None:
    shadow, simnet = r["shadow"], r["simnet"]
    click.echo(f"\n{label}: expected arrivals {r['expected_arrivals']}")
    click.echo(
        f"shadow: {shadow['arrivals']} arrivals "
        f"(missing {shadow['missing']}, duplicates {shadow['duplicates']})"
    )
    click.echo(f"simnet: {simnet['arrivals']} arrivals")
    click.echo("arrival-delay CDF (ms):")
    _print_cdf_table(shadow["cdf_ms"], simnet["cdf_ms"])


def _print_cdf_table(shadow_cdf: dict, simnet_cdf: dict) -> None:
    """Side-by-side shadow/simnet percentile table with the simnet delta."""
    click.echo(f"  {'pct':<5}{'shadow':>11}{'simnet':>11}{'Δ%':>9}")
    for p in ("p50", "p90", "p99", "p100"):
        s, m = shadow_cdf[p], simnet_cdf[p]
        delta = (m - s) / s * 100 if s else 0.0
        click.echo(f"  {p:<5}{s:>11.1f}{m:>11.1f}{delta:>8.1f}%")


def _print_attestations(att: dict) -> None:
    """Render the attestation coverage + CDF for both backends."""
    shadow, simnet = att["shadow"], att["simnet"]
    click.echo(f"\nattestations (expected {att['expected']}):")
    for name, r in (("shadow", shadow), ("simnet", simnet)):
        click.echo(
            f"  {name}: {r['arrivals']} arrivals "
            f"(missing {r['missing']}, leaked {r['leaked']}, dup {r['duplicates']}), "
            f"voted-block {r['fraction_voted_block']:.3f}"
        )
    click.echo("  attestation CDF (ms):")
    _print_cdf_table(shadow["cdf_ms"], simnet["cdf_ms"])


if __name__ == "__main__":
    cli()
