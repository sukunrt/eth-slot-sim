# eth-slot-sim

Network simulator for Ethereum slot-level message dissemination: blocks, attestations +
aggregates, data columns (DA), sync committee, and the decoupled-consensus design
(availability chain + finality chain). The output of every run is arrival-delay data —
who received which message when — analyzed into CDFs/coverage by the Python side.

## Code Conventions
- Keep comments to a minimum.
- Don't comment private methods and don't write comments describing what the line does.  

## Architecture (Go)

Layering, bottom-up. Each package has a doc comment worth reading; this is the map.

- `pb/` — generated protobuf wire messages. Regenerate: `go generate ./pb` (needs protoc;
  edit the `.proto`, never the `.pb.go`).
- `validator/` — the message-creating half: topic constants, `Make*` payload builders
  (size-realistic filler), per-slot proposer duties. One file per message family.
- `node/` — the passive half: libp2p host, gossipsub, join/subscribe/publish, receive →
  decode → `OnReceive`. **`node/registry.go` is the per-kind message table**: topic match,
  verify-queue routing, decode + identity/origin extraction. Adding a message kind =
  proto + `validator.Make*` + one registry entry (+ a Python analyzer). Verification is
  modeled as sleep: fixed per-hop (block), width-P semaphore (columns), batched
  single-server queues (floods). `attestation.transport: pollinate` moves the attestation
  subnet topics to Pollinate over waggle (`node/pollinate.go`: the sim-only field mapping, the
  verify queue, slot pruning, the byte log). `pq.aggregate_transport: woof` moves the aggregate,
  finality aggregate and merged aggregate topics to woof over waggle (`node/woof.go`: the
  sim-only header/proof split, the verify queue, the byte log). Every other topic stays on
  gossipsub.
- `config/` — the run config, and nothing else: structs, defaults, strict YAML decode
  (unknown keys fail). Every block is a value; an absent block is its defaults with
  `enabled: false`. No cross-checks, no draws, no imports from this repo.
- `topology/` — `topology.json`: countries (embedded `data/`), bandwidths, latency with
  `latency_multiple` baked in, and the peer graph. `Draw(Params, Groups, rand)` takes plain
  node groups (connected, publish-into, dense) and the caller's generator; it does not know
  the schedule. No imports from this repo.
- `schedule/` — the planner and `schedule.json`. `Validate(c)` holds every config
  cross-check. `Generate(c)` draws the schedule (validators → nodes →
  committees/subnets/custody/sync/finality membership, drawn once, always: there is no
  block-only schedule) and the topology from the config, the draw reading the config
  directly. Each draw has its own generator, `newRand(seed, key...)`, with the keys named
  in `generate.go`. The file carries `run` (the `config.Config` itself) and `peers` (each
  node's long-lived neighbours), so it is the ONLY input either backend needs. The rest is
  the nodes' reader and per-node accessors (`View`).
- `shadow/` — `shadow.yaml` and its inline GML network, plus a GML parser (`ParseGML`,
  `ParseGMLGraph`): the round-trip test reads the graph in `shadow.yaml` back and checks it
  equals the topology.
- `metrics/` — `Tracer` (publish/receive/merge/include events), `MsgID` = Kind + `node.Identity`
  (identity policy lives on the registry entries; `tracer_test.go` pins publish vs
  receive sides), in-memory `Recorder` for tests, `SlogTracer` for Shadow runs, CSV dump.
- `driver/` — orchestration: slot clock, `NodeRunner` per node (block→vote coupling, DA
  gate, deadlines, finality timers). **`driver/fromschedule.go` is the one config seam**:
  `NewNodeFromSchedule` turns the schedule's `run` (a `config.Config`) into node + runner
  knobs. It trusts the schedule: `schedule.Generate` is the one writer. `RunNode` is the
  whole node lifecycle — build, dial, join, settle, run, drain — which BOTH backends call,
  so they cannot drift.
- `netsim/` — in-process fabric implementing `driver.Backend`: `New(topology)` builds the
  hosts, links and peer graph from a `topology.Topology`. It draws nothing itself.
- `cmd/slot-sim-node/` — the one-process-per-node binary for Shadow runs; two flags only
  (`-node-num`, `-schedule`) plus the QUIC/DNS Shadow backend, then one `RunNode` call.
- `cmd/simctl/` — the run tool (`go run ./cmd/simctl run|compare --config X`): writes the
  run dir, builds `slot-sim-node`, runs Shadow (and, for `compare`, simnet), then calls the
  Python analysis (`analysis.to_parquet`, `analysis.compare`). `--remote` goes through
  `remote/` (rsync, nohup'd remote simctl, poll, tar).
- `simnetrun/` — sized in-process comparison run, build-tagged: compiled only with
  `-tags simnetrun` (driven by `simctl compare`, not by the normal test suite). Its params
  are three paths (topology, schedule, csv); the scenario rides schedule.json. Uses
  `testing/synctest`.

Configs live in `configs/*.yaml`. A knob has one name everywhere: snake_case in the config
and JSON, CamelCase in Go. Adding a knob = `config` field + default + its use (`schedule` for a
draw or a cross-check, `fromschedule.go` for the nodes).

## Python side (analysis only)

- `analysis/check_arrivals.py` — parses Shadow slog output / simnet CSV into coverage +
  delay CDFs per message kind. **Contract with Go**: kind ints 1..13 and the MsgID field
  encoding (pinned by `node/registry_test.go` + `metrics/tracer_test.go`); don't
  renumber kinds or reshape the CSV/slog fields without updating this file.
- `analysis/to_parquet.py` + `analysis/duck_report.py` — the DuckDB fast path and the
  DEFAULT: `check_arrivals.py <run>` converts the run's slog logs to parquet event tables
  on first use, then analyzes them in SQL (`--raw` re-parses the slog text instead).
  check_arrivals stays the stdlib-only REFERENCE implementation;
  the two paths are pinned to identical reports by `analysis/tests/test_duck_report.py` — extend
  both together.
- `analysis/transport_summary.py <run> [<run> ...]` — one row per run: transport, attestation
  arrivals and delays, bytes sent on the attestation topics, Pollinate duplicates and expiries.
  Works on a parquet-only run dir.
- `analysis/compare.py <run>` — `simctl compare`'s Shadow-vs-simnet table and
  `compare.json`.
- Inclusion report (`analysis.json` `inclusion`): per vote chain and slot, published →
  aggregated → included attestations. `check_arrivals.inclusion_report` is shared; each path
  only extracts its inputs (votes, aggregate bits, `include` lines, merge inputs).
- `analysis/plot_bandwidth.py <run> --slot S` — one slot's GossipSub rate per node (median
  home + median supernode by default), stacked by topic and by kind. Reads
  `parquet/bandwidth.parquet`, which `to_parquet.py` writes only when the run set
  `gossipsub_bandwidth_log`.
- `analysis/tests/` — pytest suite for the Python side.

## Two backends, one plan

1. **Simnet (in-process)**: `driver` + `netsim`, used by the Go tests (incl. e2e full-run
   tests in `driver/runner_test.go` and `driver/pq_test.go`) and by `simnetrun` for sized
   comparisons.
2. **Shadow**: `go run ./cmd/simctl run --config configs/<x>.yaml [--remote sukun@ethp2p]`
   builds `cmd/slot-sim-node`, writes `schedule.json` + `topology.json` + `shadow.yaml`, runs
   one process per node under Shadow's virtual clock, then converts the logs to parquet. A
   `--remote` run is nohup'd on the remote and leaves two tarballs in `~/eth-slot-sim/runs/`:
   `<name>.tar.gz` (raw slog, the durable artifact) and `<name>-parquet.tar.gz` (small; pull
   this one and run `analysis/check_arrivals.py <run-dir>`).

Both read the same `schedule.json`, so results are comparable by construction.

## Commands

```bash
go test ./...        # full Go suite (e2e full-runs included, ~25s)
go vet ./...
uv run pytest        # Python suite
go run ./cmd/simctl run --config configs/<x>.yaml   # Shadow run (add --remote sukun@ethp2p)
go generate ./pb     # after editing .proto files
```

## Conventions

- jj (Jujutsu) for VCS; atomic commits, linear history.
- 100-char lines; `go vet` + modernize clean (generated `pb/*.pb.go` exempt).
- Comment style is deliberately dense: invariants and "why", at the declaration site.
- Feature phases are opt-in and layered: blocks alone → +columns → +attestations/aggregates →
  +sync → decoupled (which replaces attestation emit). Mutual exclusion is enforced in
  `schedule.Validate`, once, for both backends. ePBS is a send-path mode, not a
  phase: ON by default, it splits the block into consensus block + execution payload
  (columns ride the payload; votes gate on the consensus block alone) and composes with
  every phase.
- PQ (`pq:` block) is a mode on legacy attestations or decoupled consensus: XMSS-sized
  signed messages and STARK-proof aggregates (attestation or FC) proved after their
  deadline. Round n is slot n's committees (legacy) or FC committees. `merge_mode`
  (no default) picks who merges them: per-round proof aggregators that gossip a merged
  aggregate (kind 13), or the proposer of slot n + `inclusion_delay_slots` into its
  block (consensus-specs pq). Either way, the block of slot n + `inclusion_delay_slots`
  (no default) includes round n. Each node has one prover; every merge is traced. Sync
  members send XMSS messages; nobody aggregates them (`sync.target_aggregators` is 0).
- `only: [attestations]`, `[aggregations]` or both puts only those stages on the wire, on the
  full scenario's plan (the draw does not read `only`). The block pipeline is off: no block,
  payload, column, AC/PTC/sync vote, merge or inclusion, and a node joins no topic whose kind is
  off the wire. Legacy attestations fire at `attestation_due_ms` and vote prior head; FC
  attestations keep their schedule, meshes and dials. Aggregates without attestations carry the
  first round(`assumed_participation` × population) bits. The seams: `RunnerConfig.Only`
  (driver), `on_wire` (analysis: a kind's section needs its plan data and its stage on the wire).
- Votes reach blocks through aggregates with real bits: an aggregator collects the
  attestations it holds before its deadline (all votes, its own validators included); a
  block includes the aggregate with the most bits per committee (BLS legacy: slot n − 1; BLS
  FC: round n − 1; PQ as above). Every inclusion is traced (`include`, `inclusions.parquet`).
  FC attestations of finality slot f vote for the block of slot f·k − 1.

The design/results markdowns (`*-spec.md`, `improvements.md`, `run.md`) were removed once
their content was implemented or superseded; see the repo history.
