// Package driver is the orchestration half of the simulator: it owns the slot clock and
// runs one stateful NodeRunner per node. The runner consults the schedule for its duties
// (proposing, attesting, custody, ...), issues publishes, and is the node's OnReceive sink —
// so it sees both the block arriving and the duty firing, the seam the block→attestation
// coupling needs. Node stays pure.
//
// RunNode is the single node lifecycle both backends execute: the Shadow binary calls it
// once per process, the in-process fleet once per goroutine, over the same schedule.json.
// Everything it needs — the plan, the scenario knobs (Assignment.Run) and the peer graph
// (Assignment.Peers) — comes from that one file, so the two backends cannot drift.
package driver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"time"

	"github.com/libp2p/go-libp2p/core/host"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

// Backend is the per-node substrate RunNode builds on: peer-address resolution
// (node.Network) plus the node's host. *netsim.Netsim is the in-process one; the Shadow
// binary wraps its single real host. It has no Len — the fleet size is Params.N.
type Backend interface {
	node.Network
	Host(n int) host.Host
}

func ms(v int) time.Duration { return time.Duration(v) * time.Millisecond }

// NewNodeFromSchedule builds node nodeNum's passive Node and its attached NodeRunner from
// the plan alone — the one place the schedule's run section becomes driver knobs, shared by
// the Shadow binary and the in-process fleet. Cross-checks that would otherwise fail
// silently (a variant mismatch, a transport with no flood to carry) are errors here; the
// NewRunner invariants stay panics.
func NewNodeFromSchedule(a *schedule.Assignment, nodeNum int, h host.Host,
	network node.Network, tracer metrics.Tracer) (*node.Node, *NodeRunner, error) {
	run := a.Run
	if run.StartupMs <= run.MeshJoinStaggerMs {
		return nil, nil, fmt.Errorf("startup_ms %d must exceed mesh_join_stagger_ms %d",
			run.StartupMs, run.MeshJoinStaggerMs)
	}
	view := a.Node(nodeNum)

	// An empty plan is block-only: there are no duties to read, so forcing the emit flags
	// off replaces indexing a zero view (which panics at slot 0).
	attest, syncEmit := run.Attest, run.Sync
	if len(a.Slots) == 0 {
		attest, syncEmit = false, false
	}

	var dc *DecoupledParams
	if run.Decoupled {
		if len(a.FinalitySubscribers) == 0 || len(a.FinalitySubnetOf) == 0 {
			return nil, nil, errors.New("decoupled=true but the schedule carries no finality chain")
		}
		// The variant must agree with the plan's shape: a segregated plan run in base mode
		// (or the reverse) would silently measure the wrong thing.
		if run.FCSegregated != a.Segregated() {
			return nil, nil, fmt.Errorf("fc_segregated=%v but schedule segregated=%v",
				run.FCSegregated, a.Segregated())
		}
		attest, syncEmit = false, false // the AC vote replaces attestations + sync
		dc = &DecoupledParams{K: run.K, FCVoteOffset: ms(run.FCVoteOffsetMs),
			FCAggFraction: run.FCAggFraction, Segregated: run.FCSegregated,
			RoundAggFraction: run.FCRoundAggFraction}
	} else if run.FCSegregated {
		return nil, nil, errors.New("fc_segregated=true needs decoupled=true")
	}

	var ep *EPBSParams
	if run.EPBS {
		if run.ConsensusBlockSize <= 0 {
			return nil, nil, errors.New("epbs=true but consensus_block_size is unset")
		}
		ep = &EPBSParams{ConsensusBlockSize: run.ConsensusBlockSize,
			PayloadOffset: ms(run.PayloadOffsetMs), PayloadJitter: ms(run.PayloadJitterMs),
			PTCDue: ms(run.PTCDueMs)}
	}

	nd := &node.Node{
		Num: nodeNum, Host: h, Network: network,
		VerifyDelay:       func() time.Duration { return ms(run.VerifyMs) },
		AttestVerifyDelay: func() time.Duration { return ms(run.AttVerifyMs) },
		AttestPerItem:     time.Duration(run.AttPerItemMs * float64(time.Millisecond)),
		AttestBatchWindow: ms(run.AttBatchWindowMs),
		AttestBatchMax:    run.AttBatchMax,
		D:                 run.D, Dlo: run.Dlo, Dhi: run.Dhi,
	}
	if view.NumColumns > 0 { // size the column verifier from this node's custody role
		nd.ColVerifyService = func() time.Duration { return ms(run.ColVerifyServiceMs) }
		nd.ColVerifyParallelism = run.ColVerifyRegular
		if view.FullCustody {
			nd.ColVerifyParallelism = run.ColVerifySuper
		}
	}
	if run.RPCLogNode == nodeNum {
		nd.RPCLogger = slog.New(slog.NewTextHandler(os.Stdout,
			&slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if run.GossipsubBandwidthLog { // JSON on stdout, beside the SlogTracer events
		nd.BandwidthLogger = slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("node", nodeNum)
	}

	// The partial transport is a transport, not a phase: it needs a flood to carry.
	var pp *PartialParams
	switch run.Transport {
	case "", "classic":
	case "partial":
		if !attest && dc == nil {
			return nil, nil, errors.New("transport=partial needs attest or decoupled")
		}
		pp = &PartialParams{
			PublishInterval:        ms(run.PartialPublishIntervalMs),
			MaxPeersPerAttestation: run.PartialMaxPeersPerAttestation,
			MaxIWantPerPosition:    run.PartialMaxIWantPerPosition,
			AttestationDataSize:    run.PartialAttestationDataSize,
			SignatureSize:          run.PartialSignatureSize,
			DisableMetadataGossip:  run.PartialDisableMetadataGossip,
		}
		nd.Partial = pp.NodeOpts(a.Params.Seed, NewPartialResolver(a))
	default:
		return nil, nil, fmt.Errorf("transport=%q, want classic or partial", run.Transport)
	}

	r := NewRunner(nd, view, a.PeersOf(nodeNum), tracer, RunnerConfig{
		Attest: attest, Sync: syncEmit,
		NumNodes: a.Params.N, BlockSize: run.BlockSize, Blobs: &run.Blobs,
		Offset: ms(run.OffsetMs), Jitter: ms(run.JitterMs),
		SlotDuration: ms(run.SlotMs), AttestationDue: ms(run.AttDueMs),
		AggregateDue: ms(run.AggDueMs), Prep: ms(run.PrepMs), Seed: a.Params.Seed,
		Decoupled: dc, Partial: pp, EPBS: ep,
	})
	r.Attach() // sets nd.OnReceive before JoinTopics
	return nd, r, nil
}

// RunNode is the whole life of one node: build, start, dial, join, settle, run the slots,
// drain, close. Both backends call it — the Shadow binary once per process, the in-process
// fleet once per goroutine — so the two run the identical cadence. programStart is the
// shared origin: runStart = programStart + startup_ms must be the same instant on every
// node, which holds because Shadow starts all hosts at sim-time 0.
func RunNode(ctx context.Context, be Backend, tracer metrics.Tracer,
	a *schedule.Assignment, nodeNum int, programStart time.Time) error {
	nd, runner, err := NewNodeFromSchedule(a, nodeNum, be.Host(nodeNum), be, tracer)
	if err != nil {
		return err
	}
	if err := nd.Start(ctx); err != nil {
		return fmt.Errorf("start node %d: %w", nodeNum, err)
	}
	// Stagger the dial and the join so a large fleet doesn't connect then GRAFT in
	// lockstep; the startup window then lets every node settle and mesh before slot 0.
	sleepUpTo(ms(a.Run.DialStaggerMs))
	nd.ConnectToPeers(a.PeersOf(nodeNum))
	sleepUpTo(ms(a.Run.MeshJoinStaggerMs))
	if err := nd.JoinTopics(ctx); err != nil {
		return fmt.Errorf("join topics on node %d: %w", nodeNum, err)
	}
	runner.Prepare() // subscribe this node's own subnets, before the settle

	runStart := programStart.Add(ms(a.Run.StartupMs))
	time.Sleep(time.Until(runStart))
	runner.Run(ctx, runStart, a.Params.NumSlots)
	time.Sleep(ms(a.Run.DrainMs)) // capture the last block's dissemination tail
	nd.Close()
	return nil
}

// sleepUpTo sleeps a uniform draw in [0, d); rand.N panics on a non-positive bound, so a
// disabled stagger returns at once.
func sleepUpTo(d time.Duration) {
	if d <= 0 {
		return
	}
	time.Sleep(rand.N(d))
}
