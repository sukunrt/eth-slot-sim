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
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"time"

	"github.com/libp2p/go-libp2p/core/host"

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
// the plan alone — the one place the schedule's run section becomes driver knobs, shared by
// the Shadow binary and the in-process fleet. Cross-checks that would otherwise fail
// silently (a plan without the phase's draw) are errors
// here; the NewRunner invariants stay panics.
func NewNodeFromSchedule(a *schedule.Assignment, nodeNum int, h host.Host,
	network node.Network, tracer metrics.Tracer) (*node.Node, *NodeRunner, error) {
	run := a.Run
	if run.StartupSeconds <= run.MeshJoinStaggerSeconds {
		return nil, nil, fmt.Errorf("startup_seconds %d must exceed mesh_join_stagger_seconds %d",
			run.StartupSeconds, run.MeshJoinStaggerSeconds)
	}
	view := a.Node(nodeNum)

	// An empty plan is block-only: there are no duties to read, so forcing the emit flags
	// off replaces indexing a zero view (which panics at slot 0).
	attest, syncEmit := run.Attestation.Enabled, run.Sync.Enabled
	if len(a.Slots) == 0 {
		attest, syncEmit = false, false
	}

	var dc *DecoupledParams
	if dcc := run.DecoupledConsensus; dcc.Enabled {
		if len(a.FinalitySubscribers) == 0 || len(a.FinalitySubnetOf) == 0 {
			return nil, nil, errors.New(
				"decoupled_consensus.enabled but the schedule carries no finality chain")
		}
		attest = false // the AC vote replaces attestations
		dc = &DecoupledParams{AcSlotsPerFinalitySlot: a.Params.AcSlotsPerFinalitySlot,
			FCAttestationOffset:      ms(dcc.FCAttestationOffsetMs),
			RoundAggregationFraction: dcc.RoundAggregationFraction}
		x := max(1, dcc.FCCommitteesPerSubnetPerSlot)
		if x != a.FinalityCommittees() {
			return nil, nil, fmt.Errorf("fc_committees_per_subnet_per_slot is %d but the plan "+
				"has %d", x, a.FinalityCommittees())
		}
		if want := dcc.FCAttestationStagger || x > 1; want != a.HasFinalityAttestationBuckets() {
			return nil, nil, fmt.Errorf("fc_attestation_stagger is %v and "+
				"fc_committees_per_subnet_per_slot is %d, but the plan's "+
				"finality_attestation_buckets say %v", dcc.FCAttestationStagger, x,
				a.HasFinalityAttestationBuckets())
		}
		if x > 1 {
			if err := checkFCCommittees(a, x, dcc.FCAttestationStagger); err != nil {
				return nil, nil, err
			}
			dc.FCCommittees = x
		}
		if dcc.FCAttestationStagger {
			step := ms(dcc.FCAttestationStaggerStepMs)
			if step <= 0 {
				return nil, nil, errors.New("fc_attestation_stagger but " +
					"fc_attestation_stagger_step_ms is unset")
			}
			slot := seconds(run.SlotDurationSeconds)
			due := time.Duration(dcc.RoundAggregationFraction) * slot / 100
			last := time.Duration(a.MaxFinalityAttestationBucket()) * step
			if end := due - ms(dcc.FCAttestationStaggerTailMs); last >= end {
				return nil, nil, fmt.Errorf("the last FC-attestation bucket publishes at %v, not "+
					"before %v (aggregation deadline − fc_attestation_stagger_tail_ms)", last, end)
			}
			dc.FCAttestationStaggerStep = step
		}
	}

	var ep *EPBSParams
	if e := run.EPBS; e.Enabled {
		if e.ConsensusBlockSize <= 0 {
			return nil, nil, errors.New("epbs.enabled but consensus_block_size is unset")
		}
		ep = &EPBSParams{ConsensusBlockSize: e.ConsensusBlockSize,
			PayloadOffset: ms(e.PayloadOffsetMs), PayloadJitter: ms(e.PayloadJitterMs),
			PTCDue: ms(e.PTCDueMs)}
	}

	var sizes *validator.Sizes
	var pq *PQParams
	if a.Params.ProofAggregators > 0 && !run.PQ.Enabled {
		return nil, nil, errors.New("the plan draws proof aggregators but pq is off")
	}
	if q := run.PQ; q.Enabled {
		if dc == nil && !attest {
			return nil, nil, errors.New("pq.enabled but the plan has no attestations and is not " +
				"decoupled")
		}
		if syncEmit && view.HasSyncAggregators {
			return nil, nil, errors.New("pq.enabled but the plan draws sync aggregators")
		}
		if q.InclusionDelaySlots < 1 {
			return nil, nil, errors.New("pq.inclusion_delay_slots < 1")
		}
		var mode MergeMode
		switch q.MergeMode {
		case config.PQMergeProofAggregators:
			mode = MergeProofAggregators
			if a.Params.ProofAggregators > 0 && q.MergeFanIn < 1 {
				return nil, nil, errors.New("the plan draws proof aggregators but merge_fan_in < 1")
			}
			if err := checkMergeBeforeBlock(&run); err != nil {
				return nil, nil, err
			}
		case config.PQMergeProposer:
			mode = MergeProposer
			if a.Params.ProofAggregators > 0 {
				return nil, nil, errors.New("pq.merge_mode is proposer but the plan draws proof " +
					"aggregators")
			}
			if q.MergeFanIn < 1 {
				return nil, nil, errors.New("pq.merge_mode is proposer but merge_fan_in < 1")
			}
		default:
			return nil, nil, fmt.Errorf("pq.merge_mode %q, want %s or %s", q.MergeMode,
				config.PQMergeProofAggregators, config.PQMergeProposer)
		}
		s := validator.PQSizes(q.SignatureSize, q.ProofSize)
		sizes = &s
		pq = &PQParams{MergeMode: mode, ProvePerSignature: fms(q.ProveMsPerSignature),
			MergePerProof: fms(q.MergeMsPerProof), MergeFanIn: q.MergeFanIn,
			MergeDue: ms(q.MergeDueMs), InclusionDelay: q.InclusionDelaySlots}
	}

	att, cols, verify := run.Attestation, run.DataColumns, ms(run.VerifyDelayMs)
	nd := &node.Node{
		Num: nodeNum, Host: h, Network: network,
		VerifyDelay:              func() time.Duration { return verify },
		AttestationVerifyDelay:   func() time.Duration { return ms(att.VerifyDelayMs) },
		AttestationPerItem:       fms(att.PerItemMs),
		AttestationBatchWindow:   ms(att.BatchWindowMs),
		AttestationBatchMaxItems: att.BatchMaxItems,
		D:                        run.Gossipsub.D, DLow: run.Gossipsub.DLow, DHigh: run.Gossipsub.DHigh,
	}
	if q := run.PQ; q.Enabled {
		nd.SupersetAggregates = true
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

	r := NewRunner(nd, view, a.PeersOf(nodeNum), tracer, RunnerConfig{
		Attest: attest, Sync: syncEmit,
		NumNodes: a.Params.N, BlockSize: run.BlockSize, Blobs: &cols.Blobs, Sizes: sizes,
		Offset: ms(run.OffsetMs), Jitter: ms(run.JitterMs),
		SlotDuration: seconds(run.SlotDurationSeconds), AttestationDue: ms(att.AttestationDueMs),
		AggregateDue: ms(att.AggregateDueMs), Prep: ms(att.PrepMs), Seed: a.Params.Seed,
		Decoupled: dc, EPBS: ep, PQ: pq,
	})
	r.Attach() // sets nd.OnReceive before JoinTopics
	return nd, r, nil
}

// checkMergeBeforeBlock rejects a proof-aggregator merge that ends, at the latest (the MergeDue
// merge of MergeFanIn inputs), at or after the block of slot n + inclusion_delay_slots: that
// block could never include it.
func checkMergeBeforeBlock(run *config.Config) error {
	q := run.PQ
	end := ms(q.MergeDueMs) + time.Duration(q.MergeFanIn)*fms(q.MergeMsPerProof)
	block := time.Duration(q.InclusionDelaySlots)*seconds(run.SlotDurationSeconds) +
		ms(run.OffsetMs)
	if end >= block {
		return fmt.Errorf("pq: the merge can end at %v into the round, not before the block of "+
			"slot n + inclusion_delay_slots (%v)", end, block)
	}
	return nil
}

func checkFCCommittees(a *schedule.Assignment, x int, stagger bool) error {
	if stagger {
		return errors.New("fc_committees_per_subnet_per_slot > 1 excludes fc_attestation_stagger")
	}
	if m := a.MaxFinalityAttestationBucket(); m >= x {
		return fmt.Errorf("the plan has committee position %d, want < %d", m, x)
	}
	want := x * len(a.FinalitySubscribers)
	for _, sp := range a.Slots {
		if got := len(sp.FinalityAggregators); got > 0 && got != want {
			return fmt.Errorf("slot %d has %d finality aggregator lists, want %d committees",
				sp.Slot, got, want)
		}
	}
	return nil
}

// RunNode is the whole life of one node: build, start, dial, join, settle, run the slots,
// drain, close. Both backends call it — the Shadow binary once per process, the in-process
// fleet once per goroutine — so the two run the identical cadence. programStart is the
// shared origin: runStart = programStart + startup_seconds must be the same instant on every
// node, which holds because Shadow starts all hosts at sim-time 0.
func RunNode(ctx context.Context, be Backend, tracer metrics.Tracer,
	a *schedule.Assignment, nodeNum int, programStart time.Time) error {
	nd, runner, err := NewNodeFromSchedule(a, nodeNum, be.Host(nodeNum), be, tracer)
	if err != nil {
		return err
	}
	// The node keeps its own view, knobs and peers. The schedule of the other nodes is
	// garbage from here: a Shadow process must not hold it for the whole run.
	dial, join := seconds(a.Run.DialStaggerSeconds), seconds(a.Run.MeshJoinStaggerSeconds)
	startup, drain := seconds(a.Run.StartupSeconds), seconds(a.Run.DrainSeconds)
	peers, numSlots := a.PeersOf(nodeNum), a.Params.NumSlots
	a = nil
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

	runStart := programStart.Add(startup)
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
