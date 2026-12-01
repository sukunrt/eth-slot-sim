// Package driver is the orchestration half of the simulator: it owns the slot clock and
// runs one stateful NodeRunner per node. The runner consults the schedule for its duties
// (proposing, attesting, custody, ...), issues publishes, and is the node's OnReceive sink —
// so it sees both the block arriving and the duty firing, the seam the block→attestation
// coupling needs. Node stays pure.
//
// RunNode is the single node lifecycle both backends execute: the Shadow binary calls it
// once per process, the in-process fleet once per goroutine, over the same schedule.json.
// Everything it needs — the plan, the config (Assignment.Run) and the peer graph
// (Assignment.Peers) — comes from that one file, so the two backends cannot drift.
package driver

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/sukunrt/go-waggle/pollinate"
	"github.com/sukunrt/go-waggle/woof"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
)

// Backend is the per-node substrate RunNode builds on: peer-address resolution
// (node.Network) plus the node's host. *netsim.Netsim is the in-process one; the Shadow
// binary wraps its single real host. It has no Len — the fleet size is Params.N.
type Backend interface {
	node.Network
	Host(n int) host.Host
}

func ms(v int) time.Duration { return time.Duration(v) * time.Millisecond }

func fms(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }

func seconds(v int) time.Duration { return time.Duration(v) * time.Second }

// NewNodeFromSchedule builds node nodeNum's passive Node and its attached NodeRunner from
// the schedule alone — the one place its run section becomes driver knobs, shared by the
// Shadow binary and the in-process fleet. It trusts the schedule: schedule.Generate is the
// one writer, and it validates the config and draws from it, so the run section and the draw
// agree.
func NewNodeFromSchedule(a *schedule.Assignment, nodeNum int, h host.Host,
	network node.Network, tracer metrics.Tracer) (*node.Node, *NodeRunner) {
	run := a.Run
	view := a.Node(nodeNum)

	// An empty plan has no duties to read, so forcing the emit flags off replaces indexing
	// a zero view (which panics at slot 0).
	attest, syncEmit := run.Attestation.Enabled, run.Sync.Enabled
	if len(a.Slots) == 0 {
		attest, syncEmit = false, false
	}

	var dc *DecoupledParams
	if dcc := run.DecoupledConsensus; dcc.Enabled {
		attest = false // the AC vote replaces attestations
		dc = &DecoupledParams{AcSlotsPerFinalitySlot: a.Params.AcSlotsPerFinalitySlot,
			FCAttestationOffset:      ms(dcc.FCAttestationOffsetMs),
			RoundAggregationFraction: dcc.RoundAggregationFraction}
		if dcc.FCCommitteesPerSubnetPerSlot > 1 {
			dc.FCCommittees = dcc.FCCommitteesPerSubnetPerSlot
		}
		if dcc.FCAttestationStagger {
			dc.FCAttestationStaggerStep = ms(dcc.FCAttestationStaggerStepMs)
		}
	}

	var ep *EPBSParams
	if e := run.EPBS; e.Enabled {
		ep = &EPBSParams{ConsensusBlockSize: e.ConsensusBlockSize,
			PayloadOffset: ms(e.PayloadOffsetMs), PayloadJitter: ms(e.PayloadJitterMs),
			PTCDue: ms(e.PTCDueMs)}
	}

	var sizes *validator.Sizes
	var pq *PQParams
	if q := run.PQ; q.Enabled {
		mode := MergeProofAggregators
		if q.MergeMode == config.PQMergeProposer {
			mode = MergeProposer
		}
		s := validator.PQSizes(q.SignatureSize, q.ProofSize)
		sizes = &s
		pq = &PQParams{MergeMode: mode, ProvePerSignature: fms(q.ProveMsPerSignature),
			MergePerProof: fms(q.MergeMsPerProof), MergeFanIn: q.MergeFanIn,
			MergeDue: ms(q.MergeDueMs), InclusionDelay: q.InclusionDelaySlots}
	}

	var only *OnlyParams
	if len(run.Only) > 0 {
		only = &OnlyParams{Attestations: slices.Contains(run.Only, config.OnlyAttestations),
			Aggregates:           slices.Contains(run.Only, config.OnlyAggregations),
			AssumedParticipation: run.AssumedParticipation}
	}

	att, cols, verify := run.Attestation, run.DataColumns, ms(run.VerifyDelayMs)
	nd := &node.Node{
		Num: nodeNum, Host: h, Network: network,
		VerifyDelay:              func() time.Duration { return verify },
		AttestationVerifyDelay:   func() time.Duration { return ms(att.VerifyDelayMs) },
		AttestationPerItem:       fms(att.PerItemMs),
		AttestationBatchWindow:   ms(att.BatchWindowMs),
		AttestationBatchMaxItems: att.BatchMaxItems,
		NoBlockTopics:            only != nil,
		D:                        run.Gossipsub.D, DLow: run.Gossipsub.DLow, DHigh: run.Gossipsub.DHigh,
	}
	if q := run.PQ; q.Enabled {
		nd.SupersetAggregates = q.SupersetAggregates
		xmss := fms(q.XMSSVerifyMs)
		agg := fms(q.AggregateVerifyMs)
		nd.PerItem = map[node.Kind]time.Duration{
			node.KindAttestation: xmss, node.KindSyncMessage: xmss, node.KindACVote: xmss,
			node.KindFinalityAttestation: xmss, node.KindPTCVote: xmss,
			node.KindAggregate: agg, node.KindFinalityAggregate: agg,
			node.KindMergedAggregate: fms(q.MergedVerifyMs),
		}
	}
	if view.NumColumns > 0 { // size the column verifier from this node's custody role
		nd.DataColumnsVerifyService = func() time.Duration { return ms(cols.VerifyServiceMs) }
		nd.DataColumnsVerifyParallelism = cols.VerifyParallelismRegular
		if view.FullCustody {
			nd.DataColumnsVerifyParallelism = cols.VerifyParallelismSuper
		}
	}
	if run.RPCLogNode == nodeNum {
		nd.RPCLogger = slog.New(slog.NewTextHandler(os.Stdout,
			&slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if run.GossipsubBandwidthLog { // JSON on stdout, beside the SlogTracer events
		nd.BandwidthLogger = slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("node", nodeNum)
	}
	if att.Transport == config.TransportPollinate {
		pc, p := pollinate.DefaultConfig(), run.Pollinate
		pc.DMD, pc.MDTick, pc.DSync, pc.SyncTick = p.DMD, ms(p.MDTickMs), p.DSync, ms(p.SyncTickMs)
		pc.RequestTimeout, pc.DForward, pc.DPublish = ms(p.RequestTimeoutMs), p.DForward, p.DPublish
		pc.BatchSize = p.BatchSize
		// A piece is about the size of the gossipsub message; its first 4 bytes carry the origin.
		pc.SignatureSize = max(4, validator.BLSSizes.Attestation-8)
		if sizes != nil {
			pc.SignatureSize = max(4, run.PQ.SignatureSize)
		}
		nd.Pollinate = &node.PollinateConfig{Protocol: pc, CommitteeSize: a.Params.Sc,
			NumSlots: a.Params.NumSlots}
	}

	if q := run.PQ; q.Enabled && q.AggregateTransport == config.TransportWoof {
		wc, w := woof.DefaultConfig(), run.Woof
		wc.PushPeers, wc.PushPhase, wc.AnnounceInterval = w.PushPeers, ms(w.PushPhaseMs),
			ms(w.AnnounceIntervalMs)
		wc.MaxRequestsPerPeer, wc.RequestDelay = w.MaxRequestsPerPeer, ms(w.RequestDelayMs)
		wc.RequestTimeout = ms(w.RequestTimeoutMs)
		wc.RequestTimeoutPerByte = time.Duration(w.RequestTimeoutNsPerByte)
		wc.ServeLimit, wc.ClockDisparity = w.ServeLimit, ms(w.ClockDisparityMs)
		wc.SlotDuration = seconds(run.SlotDurationSeconds)
		wc.InclusionDelay = uint64(q.InclusionDelaySlots)
		// A header is an XMSS-signed object.
		nd.Woof = &node.WoofConfig{Protocol: wc, ProofSize: q.ProofSize,
			HeaderVerify: fms(q.XMSSVerifyMs), NumSlots: a.Params.NumSlots}
	}

	r := NewRunner(nd, view, a.PeersOf(nodeNum), tracer, RunnerConfig{
		Attest: attest, Sync: syncEmit,
		NumNodes: a.Params.N, BlockSize: run.BlockSize, Blobs: &cols.Blobs, Sizes: sizes,
		Offset: ms(run.OffsetMs), Jitter: ms(run.JitterMs),
		SlotDuration: seconds(run.SlotDurationSeconds), AttestationDue: ms(att.AttestationDueMs),
		AggregateDue: ms(att.AggregateDueMs), Prep: ms(att.PrepMs), Seed: a.Params.Seed,
		Decoupled: dc, EPBS: ep, PQ: pq, Only: only,
	})
	r.Attach() // sets nd.OnReceive before JoinTopics
	return nd, r
}

// RunNode is the whole life of one node: build, start, dial, join, settle, run the slots,
// drain, close. Both backends call it — the Shadow binary once per process, the in-process
// fleet once per goroutine — so the two run the identical cadence. programStart is the
// shared origin: runStart = programStart + startup_seconds must be the same instant on every
// node, which holds because Shadow starts all hosts at sim-time 0.
func RunNode(ctx context.Context, be Backend, tracer metrics.Tracer,
	a *schedule.Assignment, nodeNum int, programStart time.Time) error {
	nd, runner := NewNodeFromSchedule(a, nodeNum, be.Host(nodeNum), be, tracer)
	// The node keeps its own view, knobs and peers. The schedule of the other nodes is
	// garbage from here: a Shadow process must not hold it for the whole run.
	dial, join := seconds(a.Run.DialStaggerSeconds), seconds(a.Run.MeshJoinStaggerSeconds)
	startup, drain := seconds(a.Run.StartupSeconds), seconds(a.Run.DrainSeconds)
	peers, numSlots := a.PeersOf(nodeNum), a.Params.NumSlots
	a = nil
	runStart := programStart.Add(startup)
	if nd.Woof != nil {
		nd.Woof.Protocol.GenesisTime = runStart
	}
	if err := nd.Start(ctx); err != nil {
		return fmt.Errorf("start node %d: %w", nodeNum, err)
	}
	// Stagger the dial and the join so a large fleet doesn't connect then GRAFT in
	// lockstep; the startup window then lets every node settle and mesh before slot 0.
	sleepUpTo(dial)
	nd.ConnectToPeers(peers)
	sleepUpTo(join)
	if err := nd.JoinTopics(ctx); err != nil {
		return fmt.Errorf("join topics on node %d: %w", nodeNum, err)
	}
	runner.Prepare() // subscribe this node's own subnets, before the settle

	time.Sleep(time.Until(runStart))
	runner.Run(ctx, runStart, numSlots)
	time.Sleep(drain) // capture the last block's dissemination tail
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
