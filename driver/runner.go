package driver

import (
	"context"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/validator"
)

// DecoupledParams turns on the decoupled-consensus phase (nil ⇒ off). When set, the runner emits
// AC votes (column-gated, on one global topic) in place of attestations, and finality
// attestations plus a population-scaled aggregate per finality round; attestation and sync emit
// are off. The AC-vote deadline and Δ_prep reuse the attestation ones. A round is one AC slot:
// round s % AcSlotsPerFinalitySlot attests in slot s, FCAttestationOffset offsets into the AC
// slot, and aggregates publish at RoundAggregationFraction% of it. The round size comes from the
// plan. FCAttestationStaggerStep > 0 replaces the single burst: each attestation publishes at
// round start + its duty's Bucket × step. FCCommittees X > 1 splits each (subnet, round) cell
// into X committees: with D the aggregation
// deadline and B[i] = floor(i·D/X) ms, committee position i (the duty's Bucket) attests at B[i]
// and its aggregators publish at B[i+1].
type DecoupledParams struct {
	AcSlotsPerFinalitySlot   int           // a finality slot spans this many AC slots
	FCAttestationOffset      time.Duration // offset into the round for the burst
	RoundAggregationFraction int           // % of the AC slot
	FCAttestationStaggerStep time.Duration // 0 ⇒ off
	FCCommittees             int           // committees per subnet per round; ≤ 1 ⇒ one
}

// EPBSParams turns on the ePBS two-phase block send (nil ⇒ the legacy single Block). The
// proposer plays the builder: it publishes a ConsensusBlockSize-byte consensus block at the
// block instant, then the BlockSize-byte execution payload (and the column burst, a builder
// duty under Gloas) at + PayloadOffset + rand(0, PayloadJitter). Attestations and AC votes
// then gate on the consensus block alone — the column gate turns off, because columns ride
// the payload and can no longer make the attestation deadline (Gloas moves the DA check to
// the payload-timeliness committee, the PTC vote below). Composes with every phase.
type EPBSParams struct {
	ConsensusBlockSize int           // consensus-block payload bytes (the bid-only block)
	PayloadOffset      time.Duration // payload publish delay after the block instant
	PayloadJitter      time.Duration // payload lands in [offset, offset+jitter) after it
	// PTCDue is the payload-attestation deadline, offset into the slot (Gloas
	// PAYLOAD_ATTESTATION_DUE_BPS = 7500 ⇒ 9s at 12s slots). A hosted PTC member votes as soon
	// as the consensus block, the payload and all custody columns are in (payload_present);
	// PTCDue is the fallback: a member that has not voted by then votes what the node holds.
	// The plan decides who votes (schedule ptc_voters).
	PTCDue time.Duration
}

// OnlyParams puts only the named vote stages on the wire (nil ⇒ the full run); the plan stays
// the full run's. The block pipeline is off: no block, payload, column, AC, PTC or sync
// message, no merge, no inclusion. Attestations keep the full run's meshes and dials; with no
// block, a legacy attestation votes the prior head at its deadline and an FC attestation keeps
// its schedule. Aggregators publish at their deadline; without Attestations each aggregate
// carries its first round(AssumedParticipation × population) bits.
type OnlyParams struct {
	Attestations         bool
	Aggregates           bool
	AssumedParticipation float64 // in (0, 1]
}

// NodeRunner is one node's stateful per-slot orchestrator. It owns the slot loop AND
// is the node's OnReceive sink, so it can couple block arrival to attestation emit
// while keeping Node pure. RunNode builds one per node, on either backend.
type NodeRunner struct {
	num            int
	nd             *node.Node
	view           schedule.View // this node's slice of the plan; zero ⇒ block-only (Phase 1)
	numNodes       int           // fleet size (the cyclic proposer fallback when view is zero)
	blockSize      int           // proposed-block payload bytes
	blobs          int           // blobs per block; 0 ⇒ no columns are published or custodied
	sizes          validator.Sizes
	offset         time.Duration // block publish offset into the slot
	jitter         time.Duration // block publish lands in [offset, offset+jitter)
	chain          voteChain     // the vote phase (with a view set but none ⇒ columns-only)
	only           *OnlyParams   // the stages on the wire (nil ⇒ the full run)
	sync           bool          // emit sync-committee messages + contributions (members only)
	epbs           *EPBSParams   // ePBS two-phase block send (nil ⇒ the legacy single Block)
	pq             *PQParams     // post-quantum prove/merge compute (nil ⇒ off)
	tracer         metrics.Tracer
	slotDuration   time.Duration
	attestationDue time.Duration // attestation / AC-vote deadline, offset into the slot
	aggregateDue   time.Duration // aggregates + sync contributions publish here (~2/3 slot)
	prep           time.Duration // Δ_prep before emitting on block receipt
	seed           uint64        // seeds the per-slot subnet-peer dial choice
	stablePeers    map[int]bool  // the node's long-lived peers (so we know which dials are extra)

	// Decoupled finality-chain knobs (set when decoupled).
	acSlotsPerFinalitySlot   int           // ac_slots_per_finality_slot (k: AC slots per fslot)
	fcAttestationOffset      time.Duration // offset into the round for the FC attestation burst
	fcAttestationStaggerStep time.Duration // > 0 ⇒ FC attestations publish at bucket × step
	fcCommittees             int           // X committees per subnet per round (1 ⇒ one)
	finalityAggDue           time.Duration // offset into the round of the aggregation deadline

	runCtx context.Context // set at Run; used by emit/publish
	// Round 0's finality warm-up runs off the slot path (round0Warmup): round0Once makes the first
	// caller — Prepare's bring-up goroutine, or slot 0's own setup if it wins the race — SPAWN the
	// pre-join, and round0Ready (closed when its dials are up) is the wait every caller then parks
	// on, so the attestation timer is never armed before round 0's joins exist. round0Ready is a
	// channel rather than sync.Once's own wait deliberately: the pre-join ends in a Dial (a
	// time-blocking handshake), and synctest advances its fake clock while a goroutine waits on a
	// channel but NOT while it waits on sync.Once's internal mutex — so blocking a second caller in
	// Once.Do across the dial would wedge the in-process tests behind that dial. Created only when
	// decoupled.
	round0Once  sync.Once
	round0Ready chan struct{}
	mu          sync.Mutex
	slots       map[int]*slotState
	// finals holds the decoupled finality state, keyed by AC slot (a round spans 2: pre-join at
	// s−1, the rest in s).
	finals map[int]*finalityState
	// PQ: when the node's prover frees up, and each round's merge collection; rounds below
	// mergesFloor are pruned.
	proverFree  time.Time
	merges      map[int]*mergeState
	mergesFloor int
	// The attestations each aggregate this node owes collects, by bit; slots below votesFloor are
	// pruned. blockOrigin is each recent slot's processed block, for the finality vote.
	votes       map[voteKey]map[int]time.Time
	votesFloor  int
	blockOrigin map[int]int
	// The aggregates this node's blocks may include, best per committee; slots below inclFloor
	// are pruned.
	candidates map[inclKey]map[int]candidate
	inclFloor  int
}

// voteChain is the vote phase: legacy attestations, or decoupled consensus (AC votes + the
// finality chain). Exclusive: decoupled replaces attestation emit.
type voteChain int

const (
	chainNone voteChain = iota
	chainLegacy
	chainFinality
)

func chainOf(cfg RunnerConfig) voteChain {
	switch {
	case cfg.Decoupled != nil:
		return chainFinality
	case cfg.Attest:
		return chainLegacy
	}
	return chainNone
}

func (r *NodeRunner) blocksOn() bool { return r.only == nil }

func (r *NodeRunner) attestationsOn() bool { return r.only == nil || r.only.Attestations }

func (r *NodeRunner) aggregatesOn() bool { return r.only == nil || r.only.Aggregates }

func (r *NodeRunner) gatedVoteOn() bool {
	switch r.chain {
	case chainLegacy:
		return r.attestationsOn()
	case chainFinality:
		return r.blocksOn()
	}
	return false
}

// finalityState is the per-(node, round) state of the finality chain. Every AC slot is a round:
// set up at the previous slot, drained inside its own, reaped at its endSlot, keyed by the AC
// slot.
type finalityState struct {
	duties            []schedule.AttestDuty // hosted validators × their drawn subnets (one each)
	attestationDialed []int                 // fan-out dials into non-member duty subnets (pre-join)
	attestationTimers []*time.Timer         // one per publish instant: offset or stagger bucket

	// Aggregation state (set at the pre-join). aggregateCommittees = the committees this node
	// aggregates (validator-sampled from the ENTIRE set, so their subnets are generally
	// foreign); aggregateSubscribed = the topics it Subscribe'd for the duty (the foreign ones);
	// aggregateDialed = the subnet peers dialed so those meshes have somewhere to graft. All of
	// it is torn down at the aggregation deadline.
	aggregateCommittees []int
	aggregateSubscribed []string
	aggregateDialed     []int
	aggregateTimers     []*time.Timer // one per publish instant: the deadline, or each B[i+1]
	dropTimer           *time.Timer   // tears the pre-join state down at the deadline
	dropOnce            sync.Once     // teardown: at the drop deadline, or reap as the fallback
}

// slotState is the per-(node, slot) coupling holder.
type slotState struct {
	deadline time.Time
	// attestationDuties: this slot's attest duties (attest path); acVoteDuties: the AC-vote duties
	// (decoupled path) — mutually exclusive. attestationSubnetsSubscribed: the node's stable member
	// subnets.
	attestationDuties            []schedule.AttestDuty
	acVoteDuties                 []schedule.ACVoteDuty
	attestationSubnetsSubscribed map[int]bool

	dialed       []int         // extra peers dialed this slot (off-path), dropped towards slot end
	dialReady    chan struct{} // closed when the async dial finishes; emit waits before fan-out
	dialTimer    *time.Timer   // drops the dials towards slot end (off endSlot's path)
	dropDialOnce sync.Once     // the dialTimer and endSlot share one disconnect
	timer        *time.Timer

	blockSeen       bool
	blockSeenAt     time.Time
	blockSeenOrigin int

	// ePBS payload arrival (recorded once, post-verify). The PTC deadline reads it: a hosted
	// PTC member votes payload_present only if the payload was in by then.
	payloadSeen bool

	// The slot's single attestation/AC vote: claimed atomically (under r.mu) by whichever path
	// fires first — the early block vote on readiness, or the deadline's prior-head fallback.
	// alreadyVoted is the claim guard; votedForSlotBlock records whether it was for the slot's
	// block (else the prior head), which the emit reads to set votedOrigin.
	alreadyVoted      bool
	votedForSlotBlock bool

	// Sync-committee membership this slot (set in setupSlot from view.SyncSubnet). A member
	// emits one message on syncSubnet at min(block_seen, deadline); a non-member emits none.
	// syncAlreadyVoted / syncVotedForSlotBlock are the sync vote's claim + decision (the sync
	// twin of alreadyVoted; sync votes head un-gated by columns).
	syncSubnet            int
	syncMember            bool
	syncAlreadyVoted      bool
	syncVotedForSlotBlock bool

	// Column custody gate (active when custody is non-empty). columnsComplete starts true
	// when there's nothing to wait for (columns off ⇒ empty custody), so the gate is a no-op.
	custody           []int        // this node's custody columns this slot
	haveColumn        map[int]bool // custody columns received (post-verify); nil when none
	columnsComplete   bool         // all custody columns in (or none to wait for)
	columnsCompleteAt time.Time    // when custody completed (the gate's emit input)

	aggSubnets  []int // subnets this node aggregates this slot (publishes M aggregates on each)
	aggTimer    *time.Timer
	aggEmitOnce sync.Once

	// Sync contribution phase (fixed deadline, no coupling). syncAggSubnets = the sync subnets
	// this node aggregates this slot; it publishes one contribution on each (global topic).
	syncAggSubnets  []int
	syncAggTimer    *time.Timer
	syncAggEmitOnce sync.Once

	// ePBS PTC phase. ptcDuties = the hosted PTC members this slot. They vote once the block,
	// the payload and all custody columns are in (tryPTCEmit), else at PTCDue (the timer).
	// ptcVoted claims the slot's one PTC burst, under r.mu.
	ptcDuties []schedule.PTCDuty
	ptcTimer  *time.Timer
	ptcVoted  bool
}

// RunnerConfig is the run-wide half of a runner's construction — identical for every node in a
// run (the per-node half — num, node, proposer, basePeers — stays positional on NewRunner).
// NewNodeFromSchedule fills it from the config; the zero value is a block-only runner.
type RunnerConfig struct {
	Attest bool // emit attestations; a view set with Attest false ⇒ columns-only
	Sync   bool // emit sync-committee messages + contributions (members only)

	// Block proposal: the view's per-slot proposer (cyclic slot%NumNodes when the view is
	// zero) publishes a BlockSize-byte block at Offset + rand(0, Jitter) into the slot.
	NumNodes  int
	BlockSize int
	Blobs     *int // blobs per block; nil ⇒ validator.DefaultBlobs; 0 ⇒ no columns, no custody
	Offset    time.Duration
	Jitter    time.Duration

	Sizes *validator.Sizes // signed-message wire sizes; nil ⇒ validator.BLSSizes

	SlotDuration   time.Duration
	AttestationDue time.Duration // attestation / AC-vote deadline, offset into the slot

	// AggregateDue is the aggregation deadline (~2/3 slot), shared by attestation aggregates
	// and sync contributions (mainnet has both due at the same instant). Whether anyone
	// aggregates is the plan's business (the view's aggregator duties), not a knob's.
	AggregateDue time.Duration

	Prep time.Duration // Δ_prep before emitting on block receipt
	Seed uint64        // seeds the per-slot subnet-peer dial choice + the block jitter

	// Decoupled (nil ⇒ off) turns on the decoupled-consensus phase, which suppresses
	// attestation emit (the AC vote replaces attestations).
	Decoupled *DecoupledParams

	// EPBS (nil ⇒ legacy single Block) switches the proposer to the two-phase ePBS send:
	// consensus block at the block instant, payload (+ columns) 0.5-1s later, votes gated on
	// the consensus block alone. Orthogonal to every phase — no mutual exclusions.
	EPBS *EPBSParams

	// PQ (nil ⇒ off) adds the post-quantum compute and the proof-aggregation stage, on
	// attestations or on decoupled consensus.
	PQ *PQParams

	// Only (nil ⇒ the full run) puts only some vote stages on the wire.
	Only *OnlyParams
}

// NewRunner builds a runner for one node: nd identifies it, view is its slice of the plan
// (injected, so the runner can only ever ask about its own duties; zero ⇒ block-only),
// basePeers is its long-lived peer set (so per-slot subnet dials added on top can be
// dropped), and cfg carries the run-wide knobs shared by every runner in the run.
func NewRunner(nd *node.Node, view schedule.View, basePeers []int,
	tracer metrics.Tracer, cfg RunnerConfig) *NodeRunner {
	base := make(map[int]bool, len(basePeers))
	for _, p := range basePeers {
		base[p] = true
	}
	blobs := validator.DefaultBlobs
	if cfg.Blobs != nil {
		blobs = *cfg.Blobs
	}
	sizes := validator.BLSSizes
	if cfg.Sizes != nil {
		sizes = *cfg.Sizes
	}
	r := &NodeRunner{
		num:            nd.Num,
		nd:             nd,
		view:           view,
		numNodes:       cfg.NumNodes,
		blockSize:      cfg.BlockSize,
		blobs:          blobs,
		sizes:          sizes,
		offset:         cfg.Offset,
		jitter:         cfg.Jitter,
		chain:          chainOf(cfg),
		only:           cfg.Only,
		sync:           cfg.Sync,
		tracer:         tracer,
		slotDuration:   cfg.SlotDuration,
		attestationDue: cfg.AttestationDue,
		aggregateDue:   cfg.AggregateDue,
		prep:           cfg.Prep,
		seed:           cfg.Seed,
		stablePeers:    base,
		slots:          make(map[int]*slotState),
		epbs:           cfg.EPBS,
		pq:             cfg.PQ,
		merges:         map[int]*mergeState{},
		votes:          map[voteKey]map[int]time.Time{},
		blockOrigin:    map[int]int{},
		candidates:     map[inclKey]map[int]candidate{},
	}
	// The consensus block is the vote trigger under ePBS; a zero size would publish an
	// empty-payload message and silently distort the timing it exists to measure.
	if ep := cfg.EPBS; ep != nil && ep.ConsensusBlockSize <= 0 {
		panic("driver: epbs on but ConsensusBlockSize is unset")
	}
	// The plan decides who PTC-votes; ePBS + PTCDue only say how and when. A plan that draws
	// PTC voters without them would silently never vote — refuse instead. The same holds for
	// every plan check below, for the stages on the wire only: the plan is the full run's.
	if r.blocksOn() &&
		slices.ContainsFunc(view.PTCDuties, func(d []schedule.PTCDuty) bool { return len(d) > 0 }) {
		if cfg.EPBS == nil {
			panic("driver: the plan draws PTC voters but ePBS is off")
		}
		if cfg.EPBS.PTCDue <= 0 {
			panic("driver: the plan draws PTC voters but PTCDue is unset")
		}
	}
	if r.blocksOn() && view.HasProofAggregators &&
		(cfg.PQ == nil || cfg.PQ.MergeMode != MergeProofAggregators) {
		panic("driver: the plan draws proof aggregators but pq is off or merges at the proposer")
	}
	if q := cfg.PQ; q != nil {
		if cfg.Decoupled == nil && !cfg.Attest {
			panic("driver: pq needs attestations or decoupled consensus")
		}
		if q.MergeMode != MergeProofAggregators && q.MergeMode != MergeProposer {
			panic("driver: pq without a merge mode")
		}
		if q.InclusionDelay < 1 {
			panic("driver: pq InclusionDelay < 1")
		}
		if r.blocksOn() && (view.HasProofAggregators || q.MergeMode == MergeProposer) &&
			q.MergeFanIn < 1 {
			panic("driver: pq merges but MergeFanIn < 1")
		}
	}
	if dc := cfg.Decoupled; dc != nil {
		k := dc.AcSlotsPerFinalitySlot
		r.acSlotsPerFinalitySlot, r.fcAttestationOffset = k, dc.FCAttestationOffset
		r.fcAttestationStaggerStep = dc.FCAttestationStaggerStep
		r.fcCommittees = max(1, dc.FCCommittees)
		r.finalityAggDue = time.Duration(dc.RoundAggregationFraction) * r.slotDuration / 100
		r.finals = make(map[int]*finalityState)
		r.round0Ready = make(chan struct{})
	}
	// The plan decides who aggregates; the deadline only says when. A plan that draws
	// aggregators with no deadline set would silently never publish them — refuse instead.
	if cfg.AggregateDue <= 0 {
		if cfg.Attest && r.aggregatesOn() && view.HasAggregators {
			panic("driver: the plan draws aggregators but AggregateDue is unset")
		}
		if cfg.Sync && r.blocksOn() && view.HasSyncAggregators {
			panic("driver: the plan draws sync aggregators but AggregateDue is unset")
		}
	}
	// Same rule for the finality chain: the plan decides who aggregates, the fraction only
	// says when. Aggregators drawn with no valid fraction would publish at slot start and tear
	// the pre-join down before the attestation burst — refuse instead.
	if dc := cfg.Decoupled; dc != nil && view.HasFinalityAggregators {
		if frac := dc.RoundAggregationFraction; frac <= 0 || frac >= 100 {
			panic("driver: the plan draws finality aggregators but the aggregation fraction is not in (0,100)")
		}
	}
	return r
}

// Attach wires the runner as the node's receive sink. Call before JoinTopics.
func (r *NodeRunner) Attach() { r.nd.OnReceive = r.onReceive }

// Prepare subscribes the node's own subnets (its long-lived meshes). Call during bring-up,
// before the settle, so the meshes form before slot 0.
func (r *NodeRunner) Prepare() {
	legacy, finality := r.chain == chainLegacy, r.chain == chainFinality
	if legacy && r.aggregatesOn() {
		r.subscribeAggregateTopic()
	}
	if legacy && r.attestationsOn() {
		r.subscribeAttestationSubnets()
	}
	if r.blocksOn() && r.view.NumColumns > 0 {
		r.subscribeColumns()
	}
	if r.blocksOn() && r.sync {
		r.subscribeSync()
	}
	if r.blocksOn() && r.epbs != nil {
		r.subscribePTCVotes()
	}
	if r.blocksOn() && r.pq != nil && r.pq.MergeMode == MergeProofAggregators {
		r.subscribeMergedAggregates()
	}
	if finality {
		// Every node downloads all AC votes and FC aggregates (global topics, like aggregates), and
		// persistently meshes its finality subnets (the stable receiver core; its validators'
		// attestations ride their own drawn subnets, fanning out where the node isn't a member).
		if r.blocksOn() {
			r.subscribeACVotes()
		}
		if r.aggregatesOn() {
			r.subscribeFinalityAggregates()
		}
		if r.attestationsOn() {
			r.subscribeFinalitySubnets()
		}
		// Round 0's finality warm-up belongs to bring-up: kicked here it runs during the settle
		// window (in Shadow each host reaches Prepare at its own mesh-join stagger, so the fleet's
		// dial barriers spread out over a quiet ~3 minutes), and slot 0's setup finds it long done.
		// Kicking it from Run instead would fire it AT runStart — Run is only invoked at slot 0 —
		// recreating the very race the warm-up exists to avoid.
		go r.round0Warmup()
	}
}

func (r *NodeRunner) subscribeAggregateTopic() {
	if !r.view.HasAggregators {
		return
	}
	// Every node joins the global aggregate mesh: it downloads all aggregates.
	if err := r.nd.Subscribe(validator.AggregateTopic); err != nil {
		slog.Error("subscribe aggregate topic failed", "node", r.num, "err", err)
	}
}

func (r *NodeRunner) subscribeAttestationSubnets() {
	for _, s := range r.view.SubscribedSubnets {
		if err := r.nd.Subscribe(validator.AttestationTopic(s)); err != nil {
			slog.Error("subscribe subnet failed", "node", r.num, "subnet", s, "err", err)
		}
	}
}

func (r *NodeRunner) subscribeColumns() {
	for _, c := range r.view.CustodyColumns {
		if err := r.nd.Subscribe(validator.ColumnTopic(c)); err != nil {
			slog.Error("subscribe column failed", "node", r.num, "column", c, "err", err)
		}
	}
	// Without a full-custody backbone a proposer publishes the columns it does not custody
	// by fanout, over the links the plan gave it into each column group.
	if !slices.Contains(r.view.Proposes, true) {
		return
	}
	for c := range r.view.NumColumns {
		if slices.Contains(r.view.CustodyColumns, c) {
			continue
		}
		if err := r.nd.Join(validator.ColumnTopic(c)); err != nil {
			slog.Error("join column failed", "node", r.num, "column", c, "err", err)
		}
	}
}

func (r *NodeRunner) subscribeSync() {
	// Every node downloads all contributions (the global topic, like aggregates); a member
	// also meshes its one sync subnet (no backbone, no per-slot dial).
	if err := r.nd.Subscribe(validator.SyncContributionTopic); err != nil {
		slog.Error("subscribe sync contribution topic failed", "node", r.num, "err", err)
	}
	if !r.view.SyncMember {
		return
	}
	if err := r.nd.Subscribe(validator.SyncMessageTopic(r.view.SyncSubnet)); err != nil {
		slog.Error("subscribe sync subnet failed",
			"node", r.num, "subnet", r.view.SyncSubnet, "err", err)
	}
}

func (r *NodeRunner) subscribePTCVotes() {
	// Every node downloads all PTC votes (a global topic, like aggregates); whether anyone
	// publishes is the plan's business (ptc_voters in the schedule).
	if err := r.nd.Subscribe(validator.PTCVoteTopic); err != nil {
		slog.Error("subscribe ptc vote topic failed", "node", r.num, "err", err)
	}
}

func (r *NodeRunner) subscribeMergedAggregates() {
	if err := r.nd.Subscribe(validator.MergedAggregateTopic); err != nil {
		slog.Error("subscribe merged aggregate topic failed", "node", r.num, "err", err)
	}
}

func (r *NodeRunner) subscribeACVotes() {
	if err := r.nd.Subscribe(validator.AvailabilityVoteTopic); err != nil {
		slog.Error("subscribe availability vote topic failed", "node", r.num, "err", err)
	}
}

func (r *NodeRunner) subscribeFinalityAggregates() {
	if err := r.nd.Subscribe(validator.FinalityAggregateTopic); err != nil {
		slog.Error("subscribe finality aggregate topic failed", "node", r.num, "err", err)
	}
}

func (r *NodeRunner) subscribeFinalitySubnets() {
	for _, subnet := range r.view.FinalitySubnets {
		if err := r.nd.Subscribe(validator.FinalityAttestationTopic(subnet)); err != nil {
			slog.Error("subscribe finality subnet failed",
				"node", r.num, "subnet", subnet, "err", err)
		}
	}
}

// Run paces one setup per slot start from runStart. beginSlot is non-blocking — every slot's work
// (dials, emits, the finality pre-join, cleanup) runs in goroutines and timers — so the loop never
// drifts off the slot clock. Round 0's finality warm-up already ran off Prepare (bring-up); slot
// 0's setup joins it through round0Warmup. It returns at the last slot's end; RunNode then
// drains in-flight receives.
func (r *NodeRunner) Run(ctx context.Context, runStart time.Time, numSlots int) {
	r.runCtx = ctx
	for slot := range numSlots {
		slotStart := runStart.Add(time.Duration(slot) * r.slotDuration)
		time.Sleep(time.Until(slotStart))
		r.beginSlot(slot, slotStart)
	}
	time.Sleep(time.Until(runStart.Add(time.Duration(numSlots) * r.slotDuration)))
}

// beginSlot kicks this slot's setup OFF the Run loop and returns at once: it MUST NOT block. All of
// setupSlot — schedule reads, the fan-out dials, timer arming, the finality pre-join, the block
// publishes — runs in its own goroutine (and the timers it arms), so a slow handshake or a heavy
// schedule read never stalls the slot clock or the next slot's start.
func (r *NodeRunner) beginSlot(slot int, slotStart time.Time) {
	go r.setupSlot(slot, slotStart)
}

// setupSlot runs every slot's lifecycle: build the slot state, fill the active phases' duties
// (kicking the fan-out dials off-path — emit awaits them), register it, arm the timers — all
// before the block publishes so a proposer that also votes can self-vote — and finally arm the
// slot-end cleanup. Every slot gets the same lifecycle; a block-only slot just carries no duties.
func (r *NodeRunner) setupSlot(slot int, slotStart time.Time) {
	ss := &slotState{deadline: slotStart.Add(r.attestationDue)}
	switch r.chain {
	case chainLegacy:
		if r.attestationsOn() {
			r.setupAttestations(slot, slotStart, ss)
		}
		if r.aggregatesOn() {
			r.setupAggregates(slot, slotStart, ss)
		}
		if r.blocksOn() {
			r.armMerge(slot, slotStart)
		}
	case chainFinality:
		if r.blocksOn() {
			r.setupACVotes(slot, ss)
		}
		r.armFinality(slot, slotStart)
	}
	r.setupCustody(ss)
	if r.blocksOn() && r.epbs != nil {
		r.setupPTC(slot, slotStart, ss)
	}
	if r.blocksOn() && r.sync {
		r.setupSync(slot, slotStart, ss)
	}

	r.mu.Lock()
	r.slots[slot] = ss
	r.mu.Unlock()
	// The deadline dispatches per phase inside onBlockDeadline; with no vote phase on it no-ops.
	ss.timer = time.AfterFunc(time.Until(ss.deadline), func() { r.onBlockDeadline(slot, ss) })
	if r.blocksOn() && r.proposes(slot) {
		r.startProposal(slot, slotStart)
	}
	// Slot-end cleanup runs off a timer, not the Run loop (which has moved on).
	time.AfterFunc(time.Until(slotStart.Add(r.slotDuration)), func() { r.endSlot(slot, ss) })
}

func (r *NodeRunner) setupAttestations(slot int, slotStart time.Time, ss *slotState) {
	ss.attestationDuties = r.view.AttestDuties[slot]
	subscribed := map[int]bool{}
	for _, s := range r.view.SubscribedSubnets {
		subscribed[s] = true
	}
	ss.attestationSubnetsSubscribed = subscribed
	if !slices.ContainsFunc(ss.attestationDuties,
		func(d schedule.AttestDuty) bool { return !subscribed[d.Subnet] }) {
		return
	}
	ss.dialReady = make(chan struct{})
	go r.dialDuties(slot, ss)
	ss.dialTimer = time.AfterFunc(time.Until(slotStart.Add(r.slotDuration)),
		func() { r.dropDials(ss) })
}

func (r *NodeRunner) setupAggregates(slot int, slotStart time.Time, ss *slotState) {
	ss.aggSubnets = r.view.AggregateSubnets[slot]
	if len(ss.aggSubnets) == 0 {
		return
	}
	ss.aggTimer = time.AfterFunc(time.Until(slotStart.Add(r.aggregateDue)), func() {
		r.emitAggregate(slot, ss)
	})
}

func (r *NodeRunner) setupACVotes(slot int, ss *slotState) {
	// The AC vote is the column-gated attestation, retargeted: duties come from the per-slot
	// VRF draw, the vote rides the global topic (subscribed in Prepare — no per-subnet dial),
	// and columns gate it exactly as for attestations.
	ss.acVoteDuties = r.view.ACVoteDuties[slot]
}

func (r *NodeRunner) setupCustody(ss *slotState) {
	// The DA gate: this node's custody columns (empty ⇒ gate trivially complete). Only the
	// vote paths wait on it — the attestation and the AC vote emit block only once all
	// custody is in (tryEarlyEmit); sync votes head un-gated by design, isolating the DA
	// gate's effect. Under ePBS the gate starts complete: columns ride the payload reveal (a
	// builder duty) and can no longer make the vote deadline — votes gate on the consensus
	// block alone, and the DA check moves to the payload-timeliness committee (the PTC vote;
	// haveColumn keeps counting so its deadline can read real custody state).
	ss.custody = r.view.CustodyColumns
	if r.blobs == 0 {
		ss.custody = nil
	}
	ss.columnsComplete = len(ss.custody) == 0 || r.epbs != nil
	ss.haveColumn = make(map[int]bool, len(ss.custody))
}

func (r *NodeRunner) setupPTC(slot int, slotStart time.Time, ss *slotState) {
	if slot >= len(r.view.PTCDuties) {
		return
	}
	ss.ptcDuties = r.view.PTCDuties[slot]
	if len(ss.ptcDuties) == 0 {
		return
	}
	// The payload-attestation deadline is the fallback for members that did not vote on
	// payload arrival (tryPTCEmit); the emit reads what the node holds by then.
	ss.ptcTimer = time.AfterFunc(time.Until(slotStart.Add(r.epbs.PTCDue)), func() {
		r.onPTCDue(slot, ss)
	})
}

func (r *NodeRunner) setupSync(slot int, slotStart time.Time, ss *slotState) {
	ss.syncSubnet, ss.syncMember = r.view.SyncSubnet, r.view.SyncMember
	ss.syncAggSubnets = r.view.SyncAggregateSubnets[slot]
	if len(ss.syncAggSubnets) == 0 {
		return
	}
	ss.syncAggTimer = time.AfterFunc(time.Until(slotStart.Add(r.aggregateDue)), func() {
		r.emitSyncContribution(slot, ss)
	})
}

func (r *NodeRunner) startProposal(slot int, slotStart time.Time) {
	if r.epbs == nil {
		go r.publishBlock(slotStart.Add(r.blockPublishAt(slot)), slot)
		return
	}
	go r.publishConsensusBlock(slotStart.Add(r.blockPublishAt(slot)), slot)
	go r.publishExecutionPayload(slotStart.Add(r.payloadPublishAt(slot)), slot)
}

// proposes reports whether this node publishes slot's block: the plan's per-slot proposer
// when the plan names proposers, else the cyclic slot%N rule (block-only runs).
func (r *NodeRunner) proposes(slot int) bool {
	if len(r.view.Proposes) > 0 {
		return r.view.Proposes[slot]
	}
	return slot%r.numNodes == r.num
}

// Stream keys for the runner's per-purpose PCG draws: PCG takes one uint64 stream, so the
// purpose salt keeps the three families of draws disjoint and the shift packs the two (small)
// identifiers injectively. Every draw is a pure function of (run seed, purpose, identity) —
// independent of goroutine interleaving and identical across both backends.
const (
	jitterStream              = 1 << 60 // block publish jitter, |num<<32|slot
	dialStream                = 2 << 60 // attestation fan-out dial order, |slot<<32|subnet
	finalityDialStream        = 3 << 60 // finality pre-join dial order, |round<<32|subnet
	payloadJitterStream       = 4 << 60 // ePBS payload publish jitter, |num<<32|slot
	fcAttestationJitterStream = 5 << 60 // staggered FC attestation jitter, |num<<32|slot
)

// FCAttestationJitter matches Prysm's --decoupled-ffg-vote-jitter default: each staggered FC
// attestation publishes at its bucket plus U(0, 200 ms).
const FCAttestationJitter = 200 * time.Millisecond

// blockPublishAt draws the block's publish instant, offset + rand(0, jitter) into the slot.
func (r *NodeRunner) blockPublishAt(slot int) time.Duration {
	at := r.offset
	if r.jitter > 0 {
		rng := rand.New(rand.NewPCG(r.seed, jitterStream|uint64(r.num)<<32|uint64(slot)))
		at += time.Duration(rng.Int64N(int64(r.jitter)))
	}
	return at
}

// payloadPublishAt draws the ePBS payload's publish instant: the consensus block's instant
// plus PayloadOffset + rand(0, PayloadJitter) — the builder's reveal delay after its block.
func (r *NodeRunner) payloadPublishAt(slot int) time.Duration {
	at := r.blockPublishAt(slot) + r.epbs.PayloadOffset
	if r.epbs.PayloadJitter > 0 {
		rng := rand.New(rand.NewPCG(r.seed, payloadJitterStream|uint64(r.num)<<32|uint64(slot)))
		at += time.Duration(rng.Int64N(int64(r.epbs.PayloadJitter)))
	}
	return at
}

// dialDuties joins each non-member duty subnet and dials 2 of its subscribers, so a fan-out
// attestation publish has somewhere to land. It runs off the slot path (r.nd.Dial is a synchronous
// handshake barrier); it records the dialed peers under the lock — before dialing, so a racing
// disconnect still sees the full set — then closes ss.dialReady, which emit's fan-out waits on.
// Subnets are walked in duty order (the seeded peer pick stays reproducible across runs/backends).
func (r *NodeRunner) dialDuties(slot int, ss *slotState) {
	defer close(ss.dialReady)
	var dialed []int
	picked, seen := map[int]bool{}, map[int]bool{}
	for _, d := range ss.attestationDuties {
		if ss.attestationSubnetsSubscribed[d.Subnet] || seen[d.Subnet] {
			continue
		}
		seen[d.Subnet] = true
		if err := r.nd.Join(validator.AttestationTopic(d.Subnet)); err != nil {
			slog.Error("join duty subnet failed", "node", r.num, "subnet", d.Subnet, "err", err)
		}
		dialed = append(dialed,
			r.pickFresh(r.view.Subscribers[d.Subnet], dialStream, slot, d.Subnet, picked)...)
	}
	r.mu.Lock()
	ss.dialed = dialed
	r.mu.Unlock()
	r.nd.Dial(dialed) // synchronous handshakes, but off the slot path
}

// dropDials disconnects this slot's fan-out dials, once. The dialTimer fires it towards slot end;
// endSlot calls it as the backstop. Once-guarded so the two never double-close, reading ss.dialed
// under the lock so it sees whatever dialDuties recorded.
func (r *NodeRunner) dropDials(ss *slotState) {
	ss.dropDialOnce.Do(func() {
		r.mu.Lock()
		dialed := ss.dialed
		r.mu.Unlock()
		r.nd.Disconnect(dialed)
	})
}

// awaitDials blocks until this slot's fan-out dials are up (dialDuties closed ss.dialReady), so a
// fan-out publish lands on a formed mesh. A nil channel (no dials needed this slot) returns at once.
// Callers must run off the receive loop — emit reaches it only via a goroutine or a timer.
func (r *NodeRunner) awaitDials(ss *slotState) {
	if ss.dialReady != nil {
		<-ss.dialReady
	}
}

// endSlot stops the deadline timer, disconnects this slot's extra dials, and prunes the
// slot state so connections and state don't leak across a multi-slot run.
func (r *NodeRunner) endSlot(slot int, ss *slotState) {
	ss.timer.Stop()
	if ss.dialTimer != nil {
		ss.dialTimer.Stop()
	}
	if ss.aggTimer != nil {
		ss.aggTimer.Stop()
	}
	if ss.syncAggTimer != nil {
		ss.syncAggTimer.Stop()
	}
	if ss.ptcTimer != nil {
		ss.ptcTimer.Stop()
	}
	r.dropDials(ss) // backstop: drop the fan-out dials if the dialTimer hasn't already
	r.mu.Lock()
	delete(r.slots, slot)
	r.mu.Unlock()
	r.pruneVotes(slot)
	r.pruneBlocks(slot)
	r.pruneInclusions(slot)
	r.nd.PruneAttestations(slot - 1) // Pollinate keeps this slot and the previous one
	if r.chain == chainFinality {
		r.reapFinality(slot)
	}
	if r.pq != nil {
		r.pruneMerges(slot)
	}
}

// armFinality drives the finality chain at each AC slot, a round keyed by the slot. The AC slot
// before a round warms it up off the slot path; the round's slot arms this node's attestation
// burst and the aggregation deadline.
func (r *NodeRunner) armFinality(slot int, slotStart time.Time) {
	fs := r.warmFinality(slot)
	if fs == nil {
		return
	}
	if r.attestationsOn() {
		r.armFinalityAttestations(slot, slotStart, fs)
	}
	if r.aggregatesOn() {
		r.armFinalityAggregates(slot, slotStart, fs)
	}
	if r.blocksOn() {
		r.armMerge(slot, slotStart)
	}
	r.armFinalityDrop(slotStart, fs)
}

func (r *NodeRunner) warmFinality(slot int) *finalityState {
	if slot == 0 {
		r.round0Warmup()
	}
	go r.prejoinFinality(slot + 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.finals[slot]
}

func (r *NodeRunner) armFinalityAttestations(n int, roundStart time.Time, fs *finalityState) {
	bursts := r.attestationBursts(n, fs.duties)
	for _, at := range slices.Sorted(maps.Keys(bursts)) {
		duties := bursts[at]
		t := time.AfterFunc(time.Until(roundStart.Add(at)), func() {
			r.emitFinalityAttestations(n, fs, duties)
		})
		fs.attestationTimers = append(fs.attestationTimers, t)
	}
}

func (r *NodeRunner) armFinalityAggregates(n int, roundStart time.Time, fs *finalityState) {
	aggs := r.aggregateBursts(fs.aggregateCommittees)
	for _, at := range slices.Sorted(maps.Keys(aggs)) {
		committees := aggs[at]
		fs.aggregateTimers = append(fs.aggregateTimers,
			time.AfterFunc(time.Until(roundStart.Add(at)), func() {
				r.emitFinalityAggregates(n, committees)
			}))
	}
}

func (r *NodeRunner) armFinalityDrop(roundStart time.Time, fs *finalityState) {
	// At the aggregation deadline every node that pre-joined drops its extra network state.
	// With no aggregation phase, reapFinality tears down instead.
	if !r.view.HasFinalityAggregators || !fs.hasPrejoinState() {
		return
	}
	fs.dropTimer = time.AfterFunc(time.Until(roundStart.Add(r.finalityAggDue)), func() {
		r.dropFinality(fs)
	})
}

func (r *NodeRunner) attestationBursts(
	n int, duties []schedule.AttestDuty) map[time.Duration][]schedule.AttestDuty {
	if r.fcAttestationStaggerStep == 0 && r.fcCommittees == 1 {
		return map[time.Duration][]schedule.AttestDuty{r.fcAttestationOffset: duties}
	}
	rng := rand.New(rand.NewPCG(r.seed, fcAttestationJitterStream|uint64(r.num)<<32|uint64(n)))
	bursts := map[time.Duration][]schedule.AttestDuty{}
	for _, d := range duties {
		at := time.Duration(d.Bucket) * r.fcAttestationStaggerStep
		if r.fcCommittees > 1 {
			at = r.committeeAt(d.Bucket)
		} else {
			at += time.Duration(rng.Int64N(int64(FCAttestationJitter)))
		}
		bursts[at] = append(bursts[at], d)
	}
	return bursts
}

func (r *NodeRunner) aggregateBursts(committees []int) map[time.Duration][]int {
	bursts := map[time.Duration][]int{}
	for _, c := range committees {
		at := r.finalityAggDue
		if r.fcCommittees > 1 {
			at = r.committeeAt(c/len(r.view.FinalitySubscribers) + 1)
		}
		bursts[at] = append(bursts[at], c)
	}
	return bursts
}

func (r *NodeRunner) committeeAt(i int) time.Duration {
	dueMs := r.finalityAggDue.Milliseconds()
	return time.Duration(int64(i)*dueMs/int64(r.fcCommittees)) * time.Millisecond
}

// round0Warmup runs round 0's finality pre-join exactly once, OFF every slot path, and blocks the
// caller until its dials are up. round0Once makes the first caller (Prepare's bring-up goroutine,
// or slot 0's setup if it arrives first) SPAWN the pre-join and return at once — the dial never runs
// under the Once's lock — and round0Ready, closed when the pre-join finishes, is the wait each
// caller then parks on (a channel, so synctest still advances the fake clock while a caller waits;
// see the round0Ready field). A no-op receive once closed, so repeat callers pass straight through.
func (r *NodeRunner) round0Warmup() {
	r.round0Once.Do(func() {
		go func() { r.prejoinFinality(0); close(r.round0Ready) }()
	})
	<-r.round0Ready
}

// prejoinFinality warms up round n (the AC slot) at the previous AC slot, so connections exist
// when the slot arrives and the attestation burst pushes straight through. Round 0 has no
// previous slot, so round0Warmup runs it off the slot path (kicked at bring-up from Prepare, or by
// slot 0's setup if that wins the race). The warm-up:
//
// - attestation fan-out: for each duty subnet the node is NOT a member of (its validators' draws),
// it Joins the topic and dials 2 of the subnet's stable members — the attestation publish path, on
// the finality clock; - aggregation: for each subnet it aggregates (a validator sampled from the
// ENTIRE set lives here, so the node generally has no connection to the subnet at all), it dials 2
// members and then Subscribes — a real mesh join, because collecting the subnet's attestations is
// the duty. A stable member of the subnet skips the subscribe (Prepare already did it).
//
// Everything set up here is dropped at the aggregation deadline (or reap). A no-op when the node
// is not a finality member (phase off / partial assignment), or when n is past the run's last
// round.
func (r *NodeRunner) prejoinFinality(n int) {
	if !r.view.FinalityMember || n >= len(r.view.FinalityAttestationDuties) {
		return
	}
	fs := &finalityState{duties: r.view.FinalityAttestationDuties[n],
		aggregateCommittees: r.view.FinalityAggregations[n]}
	// Without attestations on the wire there is nothing to carry or collect. The fan-out picks
	// first, so the aggregation picks skip the peers it took.
	var dutySubnets []int
	if r.attestationsOn() {
		picked := map[int]bool{}
		dutySubnets = r.prejoinFanout(n, fs, picked)
		r.prejoinAggregation(n, fs, picked)
	}

	// Register the state BEFORE the network ops: the previous finality slot's teardown (its
	// aggregation deadline) can land on this very instant (k=2 at 50% puts it on the pre-join
	// slot), and dropFinality spares whatever a live state lists — in either firing order the
	// idempotent Join/Subscribe below then leaves this slot warmed up.
	r.mu.Lock()
	r.finals[n] = fs
	r.mu.Unlock()

	for _, subnet := range dutySubnets {
		if err := r.nd.Join(validator.FinalityAttestationTopic(subnet)); err != nil {
			slog.Error("join finality duty subnet failed",
				"node", r.num, "subnet", subnet, "err", err)
		}
	}
	// One dial for both halves: a synchronous barrier, up before the boundary.
	r.nd.Dial(slices.Concat(fs.attestationDialed, fs.aggregateDialed))
	for _, topic := range fs.aggregateSubscribed {
		if err := r.nd.Subscribe(topic); err != nil {
			slog.Error("subscribe aggregation subnet failed",
				"node", r.num, "topic", topic, "err", err)
		}
	}
}

func (r *NodeRunner) prejoinFanout(n int, fs *finalityState, picked map[int]bool) []int {
	var dutySubnets []int
	for _, d := range fs.duties {
		if !slices.Contains(r.view.FinalitySubnets, d.Subnet) &&
			!slices.Contains(dutySubnets, d.Subnet) {
			dutySubnets = append(dutySubnets, d.Subnet)
		}
	}
	for _, subnet := range dutySubnets {
		fs.attestationDialed = append(fs.attestationDialed, r.pickFresh(
			r.view.FinalitySubscribers[subnet], finalityDialStream, n, subnet, picked)...)
	}
	return dutySubnets
}

func (r *NodeRunner) prejoinAggregation(n int, fs *finalityState, picked map[int]bool) {
	var aggSubnets []int
	for _, c := range fs.aggregateCommittees {
		if subnet := c % len(r.view.FinalitySubscribers); !slices.Contains(aggSubnets, subnet) {
			aggSubnets = append(aggSubnets, subnet)
		}
	}
	for _, subnet := range aggSubnets {
		fs.aggregateDialed = append(fs.aggregateDialed, r.pickFresh(
			r.view.FinalitySubscribers[subnet], finalityDialStream, n, subnet, picked)...)
		// A stable member already subscribes (Prepare); keep it.
		if !slices.Contains(r.view.FinalitySubnets, subnet) {
			fs.aggregateSubscribed = append(fs.aggregateSubscribed,
				validator.FinalityAttestationTopic(subnet))
		}
	}
}

func (r *NodeRunner) pickFresh(members []int, stream uint64, key, subnet int,
	picked map[int]bool) []int {
	order := slices.Clone(members)
	rng := rand.New(rand.NewPCG(r.seed, stream|uint64(key)<<32|uint64(subnet)))
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	var fresh []int
	for _, peer := range order {
		if len(fresh) >= 2 {
			break
		}
		if peer == r.num || r.stablePeers[peer] || picked[peer] {
			continue
		}
		picked[peer] = true
		fresh = append(fresh, peer)
	}
	return fresh
}

// aggregatePopulation is the attesting population behind one aggregate of committee c, carried
// in schedule.json — it sizes the population-scaled aggregate: the (round, subnet) cell of the two
// independent draws, round = n % k (n is the AC slot). FC committees: the committee's share of
// that cell. c == subnet unless FC committees are on. 0 if out of range. Legacy: the committee
// size.
func (r *NodeRunner) aggregatePopulation(n, c int) int {
	if r.chain != chainFinality {
		return r.view.CommitteeSize
	}
	if r.fcCommittees > 1 {
		sizes := r.view.FinalityCommitteeSizes
		if n < 0 || n >= len(sizes) || c < 0 || c >= len(sizes[n]) {
			return 0
		}
		return sizes[n][c]
	}
	round := n % r.acSlotsPerFinalitySlot
	perRound := r.view.ValidatorsPerRoundSubnet
	if round < 0 || round >= len(perRound) || c < 0 || c >= len(perRound[round]) {
		return 0
	}
	return perRound[round][c]
}

// emitFinalityAttestations publishes one finality attestation per given duty, each on ITS
// validator's drawn subnet — the whole round's duties in one burst, or one stagger bucket's. The
// attestation is fixed-time and un-gated; it votes for the block of the finality slot's boundary
// (finalityVote). The node's own subnet is subscribed in Prepare; foreign duty subnets were Joined
// + dialed at the pre-join slot, so the non-member publish lands via gossipsub fan-out.
func (r *NodeRunner) emitFinalityAttestations(n int, fs *finalityState,
	duties []schedule.AttestDuty) {
	at := time.Now()
	voted := r.finalityVote(n)
	for _, d := range duties {
		msg := validator.MakeFinalityAttestation(n, d.Subnet, d.Val, r.num, d.Committee, d.Index,
			voted, r.sizes.FinalityAttestation)
		id := metrics.FinalityAttestationID(n, d.Subnet, d.Val, r.num)
		r.tracer.OnPublish(metrics.Vote(id, at, voted))
		if r.aggregatesCommittee(n, d.Committee) {
			r.recordVote(voteKey{finality: true, slot: n, committee: d.Committee}, d.Index, at)
		}
		err := r.nd.Publish(r.runCtx, validator.FinalityAttestationTopic(d.Subnet), msg.Payload)
		if err != nil {
			slog.Error("publish finality attestation failed",
				"node", r.num, "finality_slot", n, "val", d.Val, "err", err)
		}
	}
}

// emitFinalityAggregates publishes one aggregate per given committee on the global topic, at the
// aggregation deadline: its bits are the attestations held by now. Its size derives from the
// schedule's population counts (aggregatePopulation). Under pq the aggregator proves first. n is
// the round key, the AC slot. Teardown of the pre-join state is the separate dropTimer, not here.
func (r *NodeRunner) emitFinalityAggregates(n int, committees []int) {
	at := time.Now()
	for _, c := range committees {
		pop := r.aggregatePopulation(n, c)
		bits := r.aggregateBits(voteKey{finality: true, slot: n, committee: c}, pop, at)
		if r.pq != nil {
			r.proveAggregate(n, c, bits, func(at time.Time) {
				r.publishFinalityAggregate(n, c, pop, bits, at)
			})
			continue
		}
		r.publishFinalityAggregate(n, c, pop, bits, at)
	}
}

func (r *NodeRunner) publishFinalityAggregate(n, c, pop int, bits []byte, at time.Time) {
	msg := validator.MakeFinalityAggregate(n, c, r.num, pop, r.sizes.Proof, bits)
	r.tracer.OnPublish(metrics.Agg(metrics.FinalityAggregateID(n, c, r.num), at, bits))
	r.offerInclusion(node.KindFinalityAggregate, n, c, candidate{heldAgg: heldAgg{
		aggregator: r.num, bits: bits, at: at}})
	if err := r.nd.Publish(r.runCtx, validator.FinalityAggregateTopic, msg.Payload); err != nil {
		slog.Error("publish finality aggregate failed",
			"node", r.num, "finality_slot", n, "committee", c, "err", err)
	}
}

// hasPrejoinState reports whether prejoinFinality set up any network state for this round (fan-out
// dials, aggregation dials, or foreign aggregation subscribes) that dropFinality must release.
func (fs *finalityState) hasPrejoinState() bool {
	return len(fs.attestationDialed) > 0 || len(fs.aggregateDialed) > 0 ||
		len(fs.aggregateSubscribed) > 0
}

// dropFinality tears down a finality slot's pre-join state: unsubscribes the aggregation-only
// (foreign) subnets and disconnects both dial sets — sparing whatever another LIVE finality
// state still lists. The sparing matters because the deadline can coincide with the next
// finality slot's pre-join (k=2 at 50% lands exactly on it), and a node aggregating the same
// subnet — or dialing the same peers — twice in a row must not lose what it just set up. Fired by
// the dropTimer at the aggregation deadline; reapFinality is the fallback when no dropTimer was
// armed (agg phase off).
func (r *NodeRunner) dropFinality(fs *finalityState) {
	fs.dropOnce.Do(func() {
		keepTopic, keepPeer := map[string]bool{}, map[int]bool{}
		r.mu.Lock()
		for _, live := range r.finals {
			if live == fs {
				continue
			}
			for _, topic := range live.aggregateSubscribed {
				keepTopic[topic] = true
			}
			for _, p := range slices.Concat(live.attestationDialed, live.aggregateDialed) {
				keepPeer[p] = true
			}
		}
		r.mu.Unlock()
		for _, topic := range fs.aggregateSubscribed {
			if !keepTopic[topic] {
				r.nd.Unsubscribe(topic)
			}
		}
		var drop []int
		for _, p := range slices.Concat(fs.attestationDialed, fs.aggregateDialed) {
			if !keepPeer[p] {
				drop = append(drop, p)
			}
		}
		r.nd.Disconnect(drop)
	})
}

// reapFinality prunes the round's finality state at its slot end (finals[slot+1], pre-joined this
// slot, survives). By then the attestation timers and the aggregation deadline have fired, so the
// stops and the teardown are defensive (the teardown is load-bearing only when no deadline timer
// was armed). This is the only place r.finals is pruned.
func (r *NodeRunner) reapFinality(slot int) {
	key := slot
	r.mu.Lock()
	fs := r.finals[key]
	delete(r.finals, key)
	r.mu.Unlock()
	if fs == nil {
		return
	}
	for _, t := range fs.attestationTimers {
		t.Stop()
	}
	for _, t := range fs.aggregateTimers {
		t.Stop()
	}
	if fs.dropTimer != nil {
		fs.dropTimer.Stop()
	}
	r.dropFinality(fs)
}

// publishBlock waits until when, records the publish, then publishes the block and (when the
// column phase is on) bursts one DataColumnSidecar on each column subnet — back-to-back, at
// the block's instant, on meshes the proposer (a full-custody node) already joined at
// bring-up. A proposer that also attests this slot votes for its own block (block_processed =
// now); loopback is not routed through the tracer, so this is the only place self-block-seen
// is set.
func (r *NodeRunner) publishBlock(when time.Time, slot int) {
	time.Sleep(time.Until(when))
	extra := r.awaitBlockMerge(slot)
	now := time.Now()
	extra += r.includeInBlock(slot, now)
	msg := validator.MakeBlock(slot, r.num, r.blockSize+extra)
	r.tracer.OnPublish(metrics.Pub(metrics.BlockID(slot, r.num), now))
	if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
		slog.Error("publish block failed", "node", r.num, "slot", slot, "err", err)
	}
	if r.view.NumColumns > 0 && r.blobs > 0 {
		r.publishColumns(slot, now)
		// The proposer holds every column it just made; mark custody complete so it can
		// self-vote block immediately (it never self-receives — loopback is skipped).
		r.markColumnsComplete(slot, now)
	}
	r.onBlockProcessed(slot, r.num, now)
}

// publishConsensusBlock is publishBlock's ePBS first phase: the small consensus block at the
// block instant. The proposer's own vote path fires here (block_processed = now, no loopback),
// exactly as for the legacy block — under ePBS the vote gates on this message alone.
func (r *NodeRunner) publishConsensusBlock(when time.Time, slot int) {
	time.Sleep(time.Until(when))
	extra := r.awaitBlockMerge(slot)
	now := time.Now()
	extra += r.includeInBlock(slot, now)
	msg := validator.MakeConsensusBlock(slot, r.num, r.epbs.ConsensusBlockSize+extra)
	r.tracer.OnPublish(metrics.Pub(metrics.ConsensusBlockID(slot, r.num), now))
	if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
		slog.Error("publish consensus block failed", "node", r.num, "slot", slot, "err", err)
	}
	r.onBlockProcessed(slot, r.num, now)
}

// publishExecutionPayload is publishBlock's ePBS second phase, 0.5-1s after the consensus
// block: the payload reveal plus the column burst (a builder duty under Gloas), back-to-back
// at the payload's instant. No markColumnsComplete — the gate starts complete under ePBS
// (see setupSlot). The proposer records its own payload-seen and custody (it never
// self-receives, but it holds everything it just published), so its PTC members vote present.
func (r *NodeRunner) publishExecutionPayload(when time.Time, slot int) {
	time.Sleep(time.Until(when))
	now := time.Now()
	msg := validator.MakeExecutionPayload(slot, r.num, r.blockSize)
	r.tracer.OnPublish(metrics.Pub(metrics.ExecutionPayloadID(slot, r.num), now))
	if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
		slog.Error("publish execution payload failed", "node", r.num, "slot", slot, "err", err)
	}
	if r.blobs > 0 {
		r.publishColumns(slot, now)
	}
	r.markCustodyHeld(slot) // before payload-seen, so the PTC trigger sees custody complete
	r.onPayloadProcessed(slot)
}

// onReceive routes a decoded receipt: skip the node's own loopback (Received.Origin is the
// publisher for every kind, even where the identity drops it), record the arrival, and feed
// blocks and columns into the coupling.
func (r *NodeRunner) onReceive(rec node.Received) {
	if rec.Origin == r.num {
		return
	}
	r.tracer.OnReceive(r.num, metrics.MsgID{Kind: rec.Kind, Identity: rec.ID}, rec.At)
	switch rec.Kind {
	case node.KindBlock, node.KindConsensusBlock:
		r.onBlockProcessed(rec.ID.Slot, rec.ID.Origin, rec.At)
	case node.KindColumn:
		r.onColumnProcessed(rec.ID.Slot, rec.ID.Subnet, rec.At) // the column index rides Subnet
	case node.KindExecutionPayload:
		r.onPayloadProcessed(rec.ID.Slot)
	case node.KindAttestation:
		r.onAttestation(rec)
	case node.KindFinalityAttestation:
		r.onFinalityAttestation(rec)
	case node.KindAggregate:
		if agg, ok := rec.Obj.(*pb.Aggregate); ok {
			h := heldAgg{aggregator: rec.ID.Attester, bits: agg.Bits, at: rec.At}
			r.collectAggregate(rec.ID.Slot, rec.ID.Subnet, h)
			r.offerInclusion(rec.Kind, rec.ID.Slot, rec.ID.Subnet, candidate{heldAgg: h})
		}
	case node.KindFinalityAggregate:
		if fa, ok := rec.Obj.(*pb.FinalityAggregate); ok { // the committee rides Subnet
			h := heldAgg{aggregator: rec.ID.Attester, bits: fa.Bits, at: rec.At}
			r.collectAggregate(rec.ID.Slot, rec.ID.Subnet, h)
			r.offerInclusion(rec.Kind, rec.ID.Slot, rec.ID.Subnet, candidate{heldAgg: h})
		}
	case node.KindMergedAggregate:
		if ma, ok := rec.Obj.(*pb.MergedAggregate); ok {
			r.offerInclusion(rec.Kind, rec.ID.Slot, 0, candidate{heldAgg: heldAgg{
				aggregator: rec.ID.Attester, bits: slices.Concat(ma.Bits...), at: rec.At},
				size: proto.Size(ma)})
		}
	}
}

// onBlockProcessed is the causal edge: the slot's block was processed at `at`. It records
// block-seen once, then attempts the early vote (which the gate also conditions on all custody
// columns; see tryEarlyEmit). A late block/column is left to the deadline timer (which votes
// prior). emitOnce guarantees a single emission no matter which path fires first.
func (r *NodeRunner) onBlockProcessed(slot, origin int, at time.Time) {
	r.mu.Lock()
	if _, seen := r.blockOrigin[slot]; !seen {
		r.blockOrigin[slot] = origin
	}
	ss, ok := r.slots[slot]
	if !ok { // no attest duties this slot (or already pruned)
		r.mu.Unlock()
		return
	}
	if !ss.blockSeen {
		ss.blockSeen, ss.blockSeenAt, ss.blockSeenOrigin = true, at, origin
	}
	r.mu.Unlock()
	r.tryEarlyEmit(slot, ss)
	r.trySyncEmit(slot, ss) // sync votes head on block-seen alone (no column gate)
	r.tryPTCEmit(slot, ss)
}

// onColumnProcessed records a custody column's arrival (post-verify, so consistent with
// block-seen). haveColumn counts even once the vote gate is satisfied — under ePBS the gate
// starts complete but the PTC deadline reads real custody state. When the count completes an
// unsatisfied gate it attempts the early vote — a late-completing column can unblock a block
// vote that was waiting on custody.
func (r *NodeRunner) onColumnProcessed(slot, col int, at time.Time) {
	r.mu.Lock()
	ss, ok := r.slots[slot]
	if !ok || ss.haveColumn[col] {
		r.mu.Unlock()
		return
	}
	ss.haveColumn[col] = true
	if ss.columnsComplete { // gate already satisfied (columns off, proposer, or ePBS)
		r.mu.Unlock()
		r.tryPTCEmit(slot, ss)
		return
	}
	complete := len(ss.haveColumn) == len(ss.custody)
	if complete {
		ss.columnsComplete, ss.columnsCompleteAt = true, at
	}
	r.mu.Unlock()
	if complete {
		r.tryEarlyEmit(slot, ss)
	}
	r.tryPTCEmit(slot, ss)
}

func (r *NodeRunner) publishColumns(slot int, now time.Time) {
	for col := range r.view.NumColumns {
		msg := validator.MakeColumn(slot, col, r.num, r.blobs)
		r.tracer.OnPublish(metrics.Pub(metrics.ColumnID(slot, col, r.num), now))
		if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
			slog.Error("publish column failed", "node", r.num, "slot", slot, "column", col,
				"err", err)
		}
	}
}

func (r *NodeRunner) onPayloadProcessed(slot int) {
	r.mu.Lock()
	ss, ok := r.slots[slot]
	if ok {
		ss.payloadSeen = true
	}
	r.mu.Unlock()
	if ok {
		r.tryPTCEmit(slot, ss)
	}
}

func (r *NodeRunner) tryPTCEmit(slot int, ss *slotState) {
	r.mu.Lock()
	ready := len(ss.ptcDuties) > 0 && !ss.ptcVoted && ss.blockSeen && ss.payloadSeen &&
		len(ss.haveColumn) == len(ss.custody)
	if ready {
		ss.ptcVoted = true
	}
	r.mu.Unlock()
	if ready {
		go r.emitPTCVote(slot, ss) // off the receive loop
	}
}

func (r *NodeRunner) onPTCDue(slot int, ss *slotState) {
	r.mu.Lock()
	claimed := !ss.ptcVoted
	ss.ptcVoted = true
	r.mu.Unlock()
	if claimed {
		r.emitPTCVote(slot, ss)
	}
}

// markColumnsComplete records custody completion at `at` without a per-column count — used by
// the proposer, which holds every column it just published (it never self-receives).
func (r *NodeRunner) markColumnsComplete(slot int, at time.Time) {
	r.mu.Lock()
	if ss, ok := r.slots[slot]; ok && !ss.columnsComplete {
		ss.columnsComplete, ss.columnsCompleteAt = true, at
	}
	r.mu.Unlock()
}

// markCustodyHeld fills the ePBS proposer's per-column count: it holds every custody column
// it just published (it never self-receives), so its PTC deadline reads custody complete.
func (r *NodeRunner) markCustodyHeld(slot int) {
	r.mu.Lock()
	if ss, ok := r.slots[slot]; ok {
		for _, c := range ss.custody {
			ss.haveColumn[c] = true
		}
	}
	r.mu.Unlock()
}

// tryEarlyEmit attempts this node's early block vote. The gate: vote block only once the block is
// processed AND all custody columns are in, emitted at max(block, columns_complete)+Δ_prep and only
// if that lands by the deadline. If so it claims the slot's vote here, atomically — so the deadline
// just votes prior head when nothing was claimed. Called on every block/column event; the first one
// that finds the node ready-in-time wins the claim, the rest no-op.
func (r *NodeRunner) tryEarlyEmit(slot int, ss *slotState) {
	if !r.gatedVoteOn() { // a sync-only run has a slotState but no column-gated vote
		return
	}
	r.mu.Lock()
	if ss.alreadyVoted { // claimed by an earlier event or the deadline
		r.mu.Unlock()
		return
	}
	ready := ss.blockSeen && ss.columnsComplete
	processed := laterOf(ss.blockSeenAt, ss.columnsCompleteAt)
	emitAt, voteBlock := emitDecision(ready, processed, ss.deadline, r.prep)
	if !voteBlock { // not ready in time — leave the vote for the deadline (prior head)
		r.mu.Unlock()
		return
	}
	ss.alreadyVoted, ss.votedForSlotBlock = true, true
	r.mu.Unlock()

	if d := time.Until(emitAt); d > 0 { // honor Δ_prep before emitting
		time.AfterFunc(d, func() { r.emitGated(slot, ss) })
	} else {
		go r.emitGated(slot, ss) // off the receive loop: emit may await the dials
	}
}

// emitGated dispatches the claimed vote to the active phase's emitter: the AC vote (one global
// topic) under decoupled, else the per-subnet attestation. The decision (block vs prior head) was
// recorded in ss by the claim, so the emitter reads it.
func (r *NodeRunner) emitGated(slot int, ss *slotState) {
	if r.chain == chainFinality {
		r.emitACVote(slot, ss)
		return
	}
	r.emit(slot, ss)
}

// trySyncEmit attempts this member's sync-committee message — the head vote, emitted at
// min(block_processed+Δ_prep, deadline) and only if that lands by the deadline (else the deadline
// timer votes prior head). Unlike the attestation vote it is UN-GATED by data availability: it
// feeds emitDecision the raw block-seen state, not the column-gated readiness — so a node with the
// block but a missing custody column votes head on sync yet prior on its attestation, isolating the
// DA gate's effect. A no-op for a non-member or when sync is off; syncEmitOnce collapses the racing
// block/deadline attempts into one emission.
func (r *NodeRunner) trySyncEmit(slot int, ss *slotState) {
	if !r.sync || !ss.syncMember {
		return
	}
	r.mu.Lock()
	if ss.syncAlreadyVoted {
		r.mu.Unlock()
		return
	}
	emitAt, voteHead := emitDecision(ss.blockSeen, ss.blockSeenAt, ss.deadline, r.prep)
	if !voteHead { // not in time — leave the sync vote for the deadline (prior head)
		r.mu.Unlock()
		return
	}
	ss.syncAlreadyVoted, ss.syncVotedForSlotBlock = true, true
	r.mu.Unlock()

	if d := time.Until(emitAt); d > 0 { // honor Δ_prep before emitting
		time.AfterFunc(d, func() { r.emitSyncMessage(slot, ss) })
	} else {
		r.emitSyncMessage(slot, ss)
	}
}

// onBlockDeadline casts this slot's vote for the prior head if the early path never claimed a block
// vote — the column phase's measurable effect: a node with the block but a missing custody column
// reaches here unclaimed and votes prior. If the early path already claimed (block), this no-ops.
// The claim is atomic (under r.mu), so the deadline and the early path never both emit.
func (r *NodeRunner) onBlockDeadline(slot int, ss *slotState) {
	if r.gatedVoteOn() {
		r.mu.Lock()
		voteParent := !ss.alreadyVoted
		if voteParent { // claim the prior-head vote; leave an early block claim untouched
			ss.alreadyVoted, ss.votedForSlotBlock = true, false
		}
		r.mu.Unlock()
		if voteParent {
			r.emitGated(slot, ss)
		}
	}
	if r.sync && ss.syncMember { // sync votes head on block-seen alone (un-gated by columns)
		r.mu.Lock()
		voteParent := !ss.syncAlreadyVoted
		if voteParent {
			ss.syncAlreadyVoted, ss.syncVotedForSlotBlock = true, false
		}
		r.mu.Unlock()
		if voteParent {
			r.emitSyncMessage(slot, ss)
		}
	}
}

// laterOf returns the later of two times (the gate emits at max(block, columns_complete)).
func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// emit publishes one attestation per duty. The claim (tryEarlyEmit / onBlockDeadline) already
// guaranteed it runs at most once, so there's no emit-once guard here — it reads the recorded
// decision: votedForSlotBlock ⇒ the block's origin, else -1 for the prior head.
func (r *NodeRunner) emit(slot int, ss *slotState) {
	r.awaitDials(ss) // the fan-out needs the warm-up dials up (see setupSlot/dialDuties)
	at := time.Now()
	votedOrigin := r.votedOrigin(ss)
	for _, d := range ss.attestationDuties {
		topic := validator.AttestationTopic(d.Subnet)
		if err := r.nd.Join(topic); err != nil {
			slog.Error("join subnet failed", "node", r.num, "subnet", d.Subnet, "err", err)
			continue
		}
		msg := validator.MakeAttestation(slot, d.Subnet, d.Val, r.num, d.Position, votedOrigin,
			r.sizes.Attestation)
		if r.aggregatesSubnet(slot, d.Subnet) {
			r.recordVote(voteKey{slot: slot, committee: d.Subnet}, d.Position, at)
		}
		r.tracer.OnPublish(metrics.Vote(metrics.AttestID(slot, d.Subnet, d.Val, r.num), at,
			votedOrigin))
		if err := r.nd.Publish(r.runCtx, topic, msg.Payload); err != nil {
			slog.Error("publish attestation failed", "node", r.num, "slot", slot, "subnet", d.Subnet, "err", err)
		}
	}
}

// votedOrigin maps the recorded attestation/AC vote decision to a wire origin: the block's origin
// when the slot voted block, else -1 (the prior head).
func (r *NodeRunner) votedOrigin(ss *slotState) int {
	if ss.votedForSlotBlock {
		return ss.blockSeenOrigin
	}
	return -1
}

// emitACVote publishes one AC vote per duty on the single global availability-vote topic — the
// no-aggregation, no-subnet twin of emit (the AC vote is the column-gated attestation, retargeted).
// The claim guaranteed a single emission; it reads the recorded decision (see votedOrigin).
func (r *NodeRunner) emitACVote(slot int, ss *slotState) {
	at := time.Now()
	votedOrigin := r.votedOrigin(ss)
	for _, d := range ss.acVoteDuties {
		msg := validator.MakeACVote(slot, d.Val, r.num, votedOrigin, r.sizes.ACVote)
		r.tracer.OnPublish(metrics.Vote(metrics.ACVoteID(slot, d.Val, r.num), at, votedOrigin))
		if err := r.nd.Publish(r.runCtx, validator.AvailabilityVoteTopic, msg.Payload); err != nil {
			slog.Error("publish AC vote failed", "node", r.num, "slot", slot, "val", d.Val, "err", err)
		}
	}
}

// emitPTCVote publishes one PTC vote per hosted member (ePBS): payload_present = the payload
// AND all custody columns arrived by now — the DA check that ePBS removed from the
// attestation, relocated here. The caller claimed the slot's one burst (ptcVoted): on payload
// arrival, or at the deadline. No consensus block seen ⇒ no votes at all (spec: nothing to
// attest to).
func (r *NodeRunner) emitPTCVote(slot int, ss *slotState) {
	r.mu.Lock()
	blockSeen := ss.blockSeen
	present := ss.payloadSeen && len(ss.haveColumn) == len(ss.custody)
	payloadOrigin := -1 // the proposer plays the builder
	if present {
		payloadOrigin = ss.blockSeenOrigin
	}
	r.mu.Unlock()
	if !blockSeen {
		return
	}
	at := time.Now()
	for _, d := range ss.ptcDuties {
		msg := validator.MakePTCVote(slot, d.Val, r.num, present, r.sizes.PTCVote)
		r.tracer.OnPublish(metrics.Vote(metrics.PTCVoteID(slot, d.Val, r.num), at, payloadOrigin))
		if err := r.nd.Publish(r.runCtx, validator.PTCVoteTopic, msg.Payload); err != nil {
			slog.Error("publish ptc vote failed",
				"node", r.num, "slot", slot, "val", d.Val, "err", err)
		}
	}
}

// emitSyncMessage publishes this member's one sync-committee message on its subnet. The claim
// (trySyncEmit / onBlockDeadline) already guaranteed a single emission, so there's no guard here;
// it reads syncVotedForSlotBlock — head ⇒ the block's origin, else -1 for the prior head.
func (r *NodeRunner) emitSyncMessage(slot int, ss *slotState) {
	voteHead := ss.syncVotedForSlotBlock
	votedOrigin := -1
	if voteHead {
		votedOrigin = ss.blockSeenOrigin
	}
	at := time.Now()
	topic := validator.SyncMessageTopic(ss.syncSubnet)
	if err := r.nd.Join(topic); err != nil { // already subscribed at bring-up; idempotent
		slog.Error("join sync subnet failed", "node", r.num, "subnet", ss.syncSubnet, "err", err)
		return
	}
	msg := validator.MakeSyncMessage(slot, ss.syncSubnet, r.num, votedOrigin, r.sizes.SyncMessage)
	r.tracer.OnPublish(metrics.Vote(metrics.SyncMessageID(slot, ss.syncSubnet, r.num), at,
		votedOrigin))
	if err := r.nd.Publish(r.runCtx, topic, msg.Payload); err != nil {
		slog.Error("publish sync message failed", "node", r.num, "slot", slot, "subnet", ss.syncSubnet, "err", err)
	}
}

// emitAggregate publishes one aggregate for each committee this node aggregates this slot, on
// the global aggregate topic, at most once per slot. The aggregate carries this node as its
// origin (standing in for the aggregator's signature), so each aggregator's aggregate is
// distinct and gossipsub does not dedup them. Under pq the aggregator proves first.
func (r *NodeRunner) emitAggregate(slot int, ss *slotState) {
	ss.aggEmitOnce.Do(func() {
		at := time.Now()
		for _, subnet := range ss.aggSubnets {
			bits := r.aggregateBits(voteKey{slot: slot, committee: subnet}, r.view.CommitteeSize,
				at)
			if r.pq != nil {
				r.proveAggregate(slot, subnet, bits, func(at time.Time) {
					r.publishAggregate(slot, subnet, bits, at)
				})
				continue
			}
			r.publishAggregate(slot, subnet, bits, at)
		}
	})
}

func (r *NodeRunner) publishAggregate(slot, subnet int, bits []byte, at time.Time) {
	msg := validator.MakeAggregate(slot, subnet, r.num, bits,
		r.sizes.Aggregate(r.view.CommitteeSize))
	r.tracer.OnPublish(metrics.Agg(metrics.AggregateID(slot, subnet, r.num), at, bits))
	r.offerInclusion(node.KindAggregate, slot, subnet, candidate{heldAgg: heldAgg{
		aggregator: r.num, bits: bits, at: at}})
	if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
		slog.Error("publish aggregate failed", "node", r.num, "slot", slot, "subnet", subnet,
			"err", err)
	}
}

// emitSyncContribution publishes one contribution for each sync subnet this node aggregates this
// slot, on the global contribution topic, at most once per slot — the sync twin of emitAggregate.
// The contribution carries this node as its origin (the aggregator's signature stand-in), so each
// aggregator's contribution is distinct and gossipsub does not dedup them.
func (r *NodeRunner) emitSyncContribution(slot int, ss *slotState) {
	ss.syncAggEmitOnce.Do(func() {
		at := time.Now()
		for _, subnet := range ss.syncAggSubnets {
			msg := validator.MakeSyncContribution(slot, subnet, r.num)
			r.tracer.OnPublish(metrics.Pub(metrics.SyncContributionID(slot, subnet, r.num), at))
			if err := r.nd.Publish(r.runCtx, msg.Topic, msg.Payload); err != nil {
				slog.Error("publish sync contribution failed", "node", r.num, "slot", slot, "subnet", subnet, "err", err)
			}
		}
	})
}
