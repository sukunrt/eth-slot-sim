# eth-slot-sim

eth-slot-sim is a network simulator for Ethereum slot-level messages. It simulates blocks,
attestations, aggregates, data columns, sync-committee messages, and the decoupled-consensus
design. Each run makes arrival-delay data. The Python tools change this data into coverage
reports and delay CDFs.

## How the simulator operates

The simulator has two backends. Both backends read the same `schedule.json` file. Thus you can
compare their results directly.

1. **Simnet**. This backend runs all nodes in one Go process. The Go tests use it.
2. **Shadow**. This backend runs one process for each node under the Shadow virtual clock.
   The `simctl` tool (`cmd/simctl`) makes the plan, builds the node binary, and runs
   Shadow.

## Structure of the repository

- Go packages: `pb` (wire messages), `validator` (message builders), `node` (libp2p and
  gossipsub), `config` (run configuration), `rng` (seeded draws), `topology` (network graph),
  `schedule` (cross-checks, the schedule draw and its reader), `shadow` (Shadow config), `metrics`
  (event tracing), `driver` (slot clock and node runner), `netsim` (in-process network),
  `cmd/slot-sim-node` (Shadow binary), `cmd/simctl` (command-line tool).
- Python: `analysis` (report tools), `analysis/tests` (pytest suite).

See `AGENTS.md` for the full package map.

## Before you start

Make sure that you have Go and `uv`. For Shadow runs, you must also have Shadow.

## Run the tests

1. Run the Go tests: `go test ./...`
2. Run the Python tests: `uv run pytest`

## Configuration

A run configuration is one YAML file. The schema is in `config/config.go`. The schema
rejects unknown keys. The top-level sections are:

- `topology` — node count, peer degree, seed, latency, supernode fraction.
- `gossipsub` — mesh parameters d, d_low, d_high.
- `attestation` — validator count, committees, subnets and deadlines.
- `data_columns` — column count, blob count, custody, and verify parallelism.
- `sync` — sync-committee size, subnets, and aggregators.
- `decoupled_consensus` — availability votes, finality subnets, rounds, and aggregators. This
  phase replaces attestations.
- `epbs` — the two-phase block send and the PTC. It is on by default.
- `pq` — post-quantum signatures, aggregate proofs and their merge. It applies to
  attestations or to decoupled consensus.
- `validator_distribution` — how validators map to nodes: `uniform`, `tiered`, or `explicit`.
- Top-level values — slot count, slot length, block size, jitter, and seeds.

Each phase section is optional. A phase runs only when its section is present and enabled.
`cmd/simctl/testdata/smoke.yaml` is a minimal example.

## Do a Shadow run

1. Write a configuration file, for example `configs/<x>.yaml`.
2. Run this command: `go run ./cmd/simctl run --config configs/<x>.yaml`
3. To run on the remote host, add `--remote sukun@ethp2p`.

A remote run writes two tarballs to `~/eth-slot-sim/runs/` on the remote host. Pull the
`<name>-parquet.tar.gz` file for analysis.

To run the same plan on Shadow and simnet and compare the arrival CDFs, use
`go run ./cmd/simctl compare --config configs/<x>.yaml`.

## Analyze a run

Run this command: `uv run python analysis/check_arrivals.py <run-dir>`

The tool prints coverage and delay CDFs for each message kind.
