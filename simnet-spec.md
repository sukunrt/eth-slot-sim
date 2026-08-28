# Unify the config plumbing and the node executor across simnet and Shadow

## Problem

Each scenario knob exists in five locations:

- `simctl/runner.py:_host_args` writes ~50 CLI flags.
- `simctl/runner.py:_simnet_params` writes `simnet_params.json`.
- `cmd/slot-sim-node/main.go` reads the flags into `driver.RunnerConfig`.
- `simnetrun/run_test.go` reads the JSON into `driver.Config`.
- `simctl/config.py` holds the source values.

To add one knob, you must change five files.

The node lifecycle exists two times:

- `main.go` does: start, staggered dial, staggered join, Prepare, settle, Run, drain,
  Close.
- `driver.Driver.BringUp/Run` does the same steps. But it is fleet-phased, its settles
  are a fixed 1 s, and its drain is one slot.

## Target

- schedule.json holds all the scenario knobs. The two backends read this file.
- The Shadow binary gets only `-node-num` (per host) and `-schedule` (same for all
  hosts).
- The Shadow main function and the simnet per-node goroutine call the same
  `driver.RunNode` function.
- The migration is a break. The old flags, the `simnet_params` scenario fields, and
  `driver.Config`/`Driver`/`Fabric`/`BringUp` are removed. There is no compatibility
  layer.

## Design

### 1. schedule.json: new `run` and `peers` sections

`params` does not change. `num_slots` and `seed` stay in `params` — the analysis code
and its tests read `params`, and the generator uses both.

Add a top-level `"run"` object with these fields (durations are ms integers, the
simnet-params convention):

- Block: `slot_ms`, `block_size`, `verify_ms`, `offset_ms`, `jitter_ms`.
- Gossipsub: `d`, `dlo`, `dhi`.
- Cadence: `startup_ms`, `dial_stagger_ms`, `mesh_join_stagger_ms`, `drain_ms`.
- Debug: `rpc_log_node`. The off value is `-1`, not 0 (0 names node 0). Each producer
  must always write this key, and Go test fixtures must set `-1` explicitly — an
  omitted key unmarshals to 0 and silently turns RPC logging on for node 0.
- ePBS: `epbs` (bool), `consensus_block_size`, `payload_offset_ms`,
  `payload_jitter_ms`, `ptc_due_ms`.
- Attestation phase: `attest` (bool), `att_due_ms`, `agg_due_ms`, `prep_ms`,
  `att_verify_ms`, `att_per_item_ms` (float), `att_batch_window_ms`, `att_batch_max`.
- Sync phase: `sync` (bool).
- Decoupled phase: `decoupled` (bool), `k`, `fc_vote_offset_ms`, `fc_agg_fraction`,
  `fc_segregated` (bool), `fc_round_agg_fraction`.
- Columns: `col_verify_service_ms`, `col_verify_super`, `col_verify_regular`.
- Transport: `transport` ("classic" | "partial"), `partial_publish_interval_ms`,
  `partial_max_peers_per_attestation`, `partial_max_iwant_per_position`,
  `partial_attestation_data_size`, `partial_signature_size`,
  `partial_disable_metadata_gossip` (bool).

`run` is a TOTAL object: Python writes every key on every run, with explicit values
for inert knobs. Go's `schedule.Run` has no per-field defaults — an omitted key
unmarshals to the zero value, which for fields such as `col_verify_regular` or
`partial_signature_size` is a wrong value, not a default. Do not use the old
"omit the group when the phase is off" style of `_simnet_params`.

Units: the `SimConfig` fields for slot, startup, the staggers, and drain are in
seconds. `_run_section` must multiply by 1000. A missed conversion is a silent 1000×
scenario change that no type catches — the contract pytest must use values where this
is visible.

Add a top-level `"peers"` array: `peers[i]` is the sorted neighbor list of node i,
from the topology. This replaces `-peer-nums` and `driver.Fabric.Peers`.

Generate schedule.json for each run, also for block-only runs (no `attestation:`
config block). A block-only schedule.json has: `params` with only `n`, `seed`, and
`num_slots`; `run`; `peers`; and an empty `slots` list. `params.n` is required — it
feeds `RunnerConfig.NumNodes` for the cyclic slot%N proposer fallback.

### 2. Go: `schedule.Run` and one config builder

- `schedule/schedule.go`: add `type Run struct` with the fields above and json tags.
  Add `Run Run` and `Peers [][]int` (json `peers,omitempty`) to `Assignment`.
- Add `func (a *Assignment) PeersOf(node int) []int`. For a node outside `len(Peers)`
  it returns nil (the node dials nothing) — it must not panic, because hand-built test
  assignments leave `Peers` nil.
- New file `driver/fromschedule.go`:
  `func NewNodeFromSchedule(a *schedule.Assignment, nodeNum int, h host.Host, network
  node.Network, tracer metrics.Tracer) (*node.Node, *NodeRunner, error)`.
  It does what main.go and run_test.go each do today:
  - Make the `node.Node` (verify delays, batch knobs, D/Dlo/Dhi, column-verifier
    sizing from the node's `View`, `RPCLogger` when `rpc_log_node == nodeNum`,
    `Partial` options when `transport == "partial"`).
  - Make the `RunnerConfig` (all fields, `DecoupledParams`, `EPBSParams`,
    `PartialParams`), call `NewRunner`, and `Attach`. Set `RunnerConfig.Seed =
    a.Params.Seed`, `RunnerConfig.NumNodes = a.Params.N` — the old `-seed` and
    `-num-nodes` flags dissolve into `params`.
  - Empty `a.Slots` ⇒ force `attest` and `sync` off, silently. This reproduces the old
    `sched == nil` guard in main.go; without it `setupSlot` indexes
    `view.AttestDuties[slot]` and panics at slot 0.
  - Do the other cross-checks one time, as errors: decoupled needs a plan (non-empty
    finality sections), `fc_segregated == a.Segregated()`, partial needs attest or
    decoupled, epbs sizes, `startup_ms > mesh_join_stagger_ms`. The `NewRunner`
    panics stay panics.
- `NewNodeFromSchedule` stays exported and callable on its own (not only through
  `RunNode`). The tests that assert the `NewRunner` panic contracts (for example
  `TestAggregatorsWithoutDeadlinePanic` in `driver/aggregate_test.go`) call it
  directly — a panic inside a `RunNode` goroutine is invisible to `recover()` in a
  test body.

### 3. Go: `driver.RunNode`

```go
type Backend interface {
    node.Network
    Host(n int) host.Host
}

func RunNode(ctx context.Context, be Backend, tracer metrics.Tracer,
    a *schedule.Assignment, nodeNum int, programStart time.Time) error
```

The body is the tail of main.go today, with the cadence values from `a.Run`:

1. `NewNodeFromSchedule`.
2. `nd.Start(ctx)`.
3. Sleep up to `dial_stagger` (a helper that returns at once for a zero or negative
   duration — `rand.N` panics on 0). Determinism under synctest is not a goal; keep
   the global `rand`.
4. `nd.ConnectToPeers(a.PeersOf(nodeNum))`. Do not keep main.go's
   `slog.Info("peers connected")` — inside `RunNode` it would fire from every simnet
   goroutine and pollute test output.
5. Sleep up to `mesh_join_stagger`.
6. `nd.JoinTopics(ctx)`; `runner.Prepare()`.
7. Sleep until `runStart := programStart + startup`.
8. `runner.Run(ctx, runStart, a.Params.NumSlots)`.
9. Sleep `drain`; `nd.Close()`.

`Backend` has no `Len()`. Call sites get the fleet size from `a.Params.N`.

Remove `driver.Driver`, `driver.Config`, `driver.Fabric`, and `BringUp`. The seeded
runner draws (block jitter, dial picks) do not change.

`runStart` is internal to `RunNode`. Tests that assert exact publish instants must
recompute it as `programStart + a.Run.StartupMs`; give the test helper that starts a
fleet a `runStart` return value.

### 4. Shadow binary

`cmd/slot-sim-node/main.go` keeps only: the two flags, `schedule.Load`, the Shadow
backend, a `SlogTracer` on stdout, and one `RunNode` call with
`programStart = time.Now()`.

- Add a small adapter, for example `type shadowBackend struct { shadowNetwork;
  h host.Host }` with `Host(int) host.Host { return b.h }`. A Shadow process has one
  local host; the argument is deliberately ignored.
- The QUIC plumbing (`newShadowHost`, `shadowUDPConn`, `sourceIPSelector`,
  `quicWithPacketConn`) does not change.
- Delete `cmd/slot-sim-node/main_test.go`. It tests `parseIntList` (dead with
  `-peer-nums`) and `settleWindow` (dead with the constants). The
  `startup_ms > mesh_join_stagger_ms` error in `NewNodeFromSchedule` replaces the
  settle assertion; cover it in `driver/fromschedule_test.go`.

### 5. Simnet backend

`simnetrun/run_test.go`:

- `params` becomes `{topology, schedule, csv}`.
- Body: load topology, `netsim.NewFromTopology`, `schedule.Load`, then under
  `synctest.Test`: `programStart := time.Now()`, start `RunNode` in one goroutine per
  node for `a.Params.N` nodes (the netsim is the `Backend`; `metrics.Recorder` is the
  tracer), wait for all, write the CSV.
- Remove the latency-multiple scaling here (see §6).

`netsim.Netsim` already has `Host` and `PeerAddr`; it satisfies `Backend`. Keep its
`Peers` and `Len` methods for netsim's own tests.

### 6. Python

- `config.py`: add cadence fields with the current constants as defaults:
  `dial_stagger_seconds: int = 1`, `mesh_join_stagger_seconds: int = 30`,
  `drain_seconds: int = 30`. Validate `startup_seconds > mesh_join_stagger_seconds`.
- `runner.py`:
  - New `_run_section(config) -> dict` builds the total `run` object from the
    validated `SimConfig` (see §1: every key, explicit values, seconds → ms).
  - New `build_schedule_doc(config, assignment, topology) -> dict` merges the
    assignment dict (or the minimal block-only `{params: {n, seed, num_slots},
    slots: []}` when `assignment is None`) with `{"run": ..., "peers": ...}`. Name
    this function — `prepare_run_dir` and the golden-fixture pytest both call it, so
    the fixture pins the real merge, not a copy.
  - `prepare_run_dir`: always write schedule.json, via `build_schedule_doc`. Order:
    draw the assignment, build the topology, compute `peer_lists`, then write.
  - `_host_args` becomes `-node-num=N -schedule=<abs path>`.
  - `_simnet_params` becomes `_simnet_params(run_dir: Path) -> dict` returning
    `{topology, schedule, csv}` — with no knobs left, the config argument is unused
    and all three values are per-run paths (`run_simnet` used to append them).
  - `generate_shadow_yaml(config, topology, schedule_path, binary_path=...)` — the
    `peer_lists` argument is dead, and `schedule_path` is always non-empty. This is a
    signature break; `tests/test_runner.py` passes `peer_lists` positionally today.
  - `_schedule_assignment` still returns `Assignment | None` — a block-only config
    has no V/C/s_c to draw with. What always exists is the schedule.json FILE, not
    the Python `Assignment` object. `_build_topology` keeps branching on
    `config.attestation is not None`.
  - `_stop_time_minutes`: use `config.drain_seconds` for the drain term (today it
    hard-codes one slot). A drain longer than a slot must not make Shadow stop
    mid-drain.
- `topology.py`: apply `latency_multiple` at generation. Latency is computed in three
  places (`_edges_from_adjacency`, the fanout loop in `generate_random_topology`, the
  ring path) — add one shared latency helper with a `latency_multiple` parameter,
  threaded through the three `generate_*` functions from `_build_topology`. Remove
  the multiplication from `generate_gml` and from run_test.go. Note the ordering
  change: the multiple now applies before the `min_node_to_node_latency_ms` floor
  (before, Shadow scaled after the floor). This order is more sensible; accept it.
- `schedule.py`: no change to the draw. The merge lives in runner.py, so the
  generator and its tests stay draw-only.

### 7. Analysis

No code changes. `check_arrivals.py`, `to_parquet.py`, and `duck_report.py` read
`params`, the duty sections, and the log/CSV formats — all unchanged. The new `run`
and `peers` keys are additive.

One behavior shift: schedule.json now exists for block-only runs, so
`load_proposers(run_dir)` returns `[]` where it used to return `None`, and
`run_comparison` sets `proposers_are_supernodes: True` vacuously on block-only runs.
Harmless; do not read that flag as meaningful for block-only.

## Test plan

- No change: `node/registry_test.go`, `metrics/roundtrip_test.go`, the runner unit
  tests, the analysis tests.
- Port these Go tests from `driver.New`/`BringUp` to `RunNode` (or to
  `NewNodeFromSchedule` for the panic tests): `driver/driver_test.go`,
  `blockonly_test.go`, `proposer_test.go`, `aggregate_test.go`, `shared_test.go`,
  `sync_fullrun_test.go`, `sync_contribution_test.go`.
- `driver/scenario_test.go` STAYS as-is. Its `scenario` helper installs a per-node
  `OnReceive` filter (`suppressBlock`) that `RunNode` has no hook for; the
  `*_fullrun_test.go` files ride it, not `driver.New`.
- Test cadence values: the constraint is `startup − mesh_join_stagger` must exceed a
  few gossipsub heartbeats (700 ms each), or a late joiner has no settle before
  slot 0. Known-good values: `startup_ms: 3000`, `dial_stagger_ms: 1000`,
  `mesh_join_stagger_ms: 1000`, `drain_ms: 12000`. Test fixtures must also set
  `rpc_log_node: -1` (§1).
- New Go test (`schedule/run_test.go`): parse a golden schedule.json in
  `schedule/testdata`, generated by Python, and assert the `Run` fields. This pins
  the Python↔Go field contract and replaces the flag-mirror convention.
- New pytest, two halves sharing one fixture-config function (the pattern of
  `tests/test_schedule.py::test_committed_*_fixture_is_current`):
  (a) a `_run_section` contract test — every optional block enabled, non-default
  values, each knob lands in `run` with the right value, and `_host_args` is exactly
  the two flags; (b) a freshness guard that regenerates the Go golden via
  `build_schedule_doc` and asserts it equals the committed file — without it the
  golden rots silently.
- Run: `go build ./...`, `go vet ./...` (also with `-tags simnetrun`),
  `go test ./...` (~25 s), `go test -tags simnetrun ./simnetrun` (compiles, skips),
  `uv run pytest`.
- End check (no Shadow needed): `prepare_run_dir` + `run_simnet` on
  `configs/smoke.yaml` and a decoupled config — full coverage, no leaks, and
  `shadow.yaml` host args exactly `-node-num=N -schedule=<abs>`.
- Manual, after merge: `uv run simctl compare --config configs/<x>.yaml` — Shadow
  and simnet CDFs must agree.

## Implementation notes

- Suggested order: §2 (schedule.Run + builder) → §3 (RunNode) → port the Go tests →
  §4/§5 (binaries) → §6 (Python) → the golden-file tests.
- Update the architecture notes in CLAUDE.md/AGENTS.md (driver/cmd/simnetrun/simctl
  entries, and the stale `~10s` test-time note — the suite is ~25 s).
- Keep commits atomic per section (jj, linear history).
