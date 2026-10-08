# Redesign plan

Goal: clear seams. `config → plan → core → executor → network`. Go owns everything up to the
run output. Python only analyzes.

## Layers

### Config (Go)
- YAML, strict decoding, defaults and validation in one place.
- Cost knobs are flat, with the kind as prefix: `block_verify_delay_ms`,
  `attestation_verify_delay_ms`, `column_verify_service_ms`, `block_processing_ms`,
  `payload_processing_ms`, ... Which kinds share a verify queue stays in code.

### Plan (Go)
- The draw (validators → nodes → committees, subnets, custody, finality), the topology and
  the peer graph.
- Per node: **duties** (roles and data), not ops. Examples: "slot 5: committee member, subnet
  3, val 812, position 4", "round 2: aggregator on finality subnet 6", "stable: att subnets
  {1, 3}, custody columns {...}".
- All policy that needs randomness: a duty that needs extra connections carries its chosen
  peers (seeded draws in the planner). The core has no RNG.
- Written to the run dir. The analysis reads it.

### Core
- `core(plan, in <-chan Input) <-chan Op`.
- Owns time with the `time` package: Shadow's virtual clock in runs, the `synctest` bubble in
  tests. A slot ticker comes from the plan.
- Expands duties into ops. All protocol rules live here: couplings, processing order, vote
  content (voted origin, position), join + connect for a non-member subnet, aggregator
  windows.
- Acts on events in the order it handles them. An arrival and a deadline at the same instant
  can go either way; test setups avoid that tie (no block at the deadline).
- Its own publishes are its own facts (the proposer "sees" its block without a loopback).

**Inputs**
- `Validated{msg, verdict, t}`, verdict = accept | reject | ignore. Facts only on accept.
- `BlockProcessed`, `PayloadProcessed`.
- `ConnectDone`.

**Ops** (one method per family)
- Connections: `ConnectPeers`, `DisconnectPeers`.
- Interest: `SubscribeAttNet` / `UnsubscribeAttNet`, `SubscribeSyncNet`, `SubscribeColumn`,
  `SubscribeFinalityNet`, `JoinAttNet` (fanout, no mesh), ...
- Publish: `PublishBlock`, `PublishConsensusBlock`, `PublishExecutionPayload`,
  `PublishColumns`, `PublishAttestations`, `PublishAggregate`, `PublishSyncMessage`,
  `PublishACVote`, `PublishPTCVote`, `PublishFinalityVotes`, `PublishFinalityAggregate`, ...
  Vote ops take the whole group that fired together.
- Processing: `ProcessBlock`, `ProcessPayload`.
- `CloseVoteRound(kind, group)`: partial seals and prunes; classic does nothing.

### Executor and adapter
- Built from config + plan. Owns the validation and processing pipelines.
- Maps each op to network primitives: topic name, classic or partial, encoding (`validator/`
  builds the message from the core's content), tracing (one place for both backends).
- May dispatch ops on many goroutines. Keeps the order where it changes results: join before
  publish, block before its columns, seal after the votes it closes.
- Slow ops (connect) report completion as an input.

### Validation pipeline
- `gossipsub hook | partial manager → per-kind queue → verdict`.
- Queue shapes: fixed delay, width-P semaphore (P from the plan: full custody or not),
  batched single-server queue per class.
- The verdict goes to gossipsub (forward, reject → peer score, ignore) or the partial
  manager, and to the core. The core is not consulted.
- Own publishes skip validation.

### Processing
- Not validation. It does not gate forwarding.
- `core ← Validated(block) → ProcessBlock → executor pipeline → BlockProcessed → core`.
- ePBS: `ProcessPayload` only after `BlockProcessed` and the payload is accepted.
- The proposer's own block and payload count as processed at publish.
- PTC votes "payload present" iff, by the PTC deadline, the payload was processed and all
  custody columns were seen.

### Network
- Primitives only: `Connect`, `Disconnect`, `Subscribe`, `Unsubscribe`, `Join`, `Publish`.
  Partial: `PublishPartial`, `Seal`, `Prune`.
- Arrivals go to the validation pipeline.
- No slots, duties, stable peers or reasons.

### Messages
- The per-kind wire messages stay.

## Backends
- Both stay: simnet (in-process) and Shadow. Same core, executor and adapter; only the
  network under the primitives differs.
- Both write the same NDJSON event stream.
- `compare` stays: one config, both backends, side by side. Its analysis uses the DuckDB
  path. The simnet run stays a test binary (`synctest` needs a `*testing.T`).

## Analysis (Python)
- DuckDB + parquet only. Remove the stdlib slog parser, `--raw`, the parity tests and the
  CSV path.
- NDJSON → parquet with DuckDB. On the remote, the DuckDB CLI does it, so the remote needs no
  Python.
- Tables: `publishes`, `arrivals`, `bandwidth`, `nodes`, `subscriptions`.
- `subscriptions` comes from the plan (details open). Expected receivers = one SQL join of
  publishes to subscriptions on topic and time. Kind-specific code only for headline flags.

## Tests
- Plan: config → duties.
- Core: duties + timed inputs → op trace (golden or property tests).
- Executor and adapter: op → primitive calls on a fake network.
- Network: primitives on netsim.
- End to end: a few full runs on netsim.
- Replay: `core(plan, recorded inputs)` must equal the recorded publishes of a node.

## Rules for every step
- A refactor step must not change arrivals: the `synctest` arrival sets (classic and
  partial) before and after must be equal.
- A behavior change is its own step.

Known behavior changes:
- The Go draw uses a different RNG than Python: same seed, different draw.
- Block validation vs block processing split (same for the payload).
- The new PTC rule.

## Steps
1. **Remove the Python runner.** Go owns config, draw, topology, peer graph, Shadow files,
   build, local and remote runs, and `compare`. `simctl/` and its tests go; `analysis/`
   stays. The run dir keeps today's file shapes, so the rest of Go does not change.
2. Analysis: DuckDB only.
3. Network primitives + adapter. Dials, joins and drops leave `runner.go`.
4. Core as `core(plan, in) <-chan Op` over a plan of duties; executor.
5. Validation pipeline out of `Node`; verdicts to the core.
6. Behavior: processing split, PTC rule.
7. Config knob names.

Steps 2-7 are a proposed order.

## Open
- Duty types in the plan.
- The `subscriptions` table: shape and windows.
- Config schema.
- Go CLI name (keep `simctl`?).
