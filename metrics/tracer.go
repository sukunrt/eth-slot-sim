// Package metrics records message-arrival times and summarizes them as a CDF.
// A Driver calls a Tracer on each publish/receive; the in-process Recorder keeps
// everything in memory so tests assert on it directly and the binary dumps it to CSV.
package metrics

import (
	"cmp"
	"encoding/base64"
	"encoding/csv"
	"io"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ethp2p/slot-sim/node"
)

// MsgID identifies one disseminated message: a Kind plus its node.Identity tuple, unique per
// message so arrival delay is recv - publish. The per-kind encoding policy (what rides
// Subnet/Attester/Origin, and why -1 where it does) lives on the registry entries in
// node/registry.go; the constructors below are their publish-side twins, and
// roundtrip_test.go pins the two against each other.
type MsgID struct {
	Kind node.Kind
	node.Identity
}

// BlockID is the MsgID for a block published by origin in slot.
func BlockID(slot, origin int) MsgID {
	return MsgID{node.KindBlock, node.Identity{Slot: slot, Subnet: -1, Attester: -1, Origin: origin}}
}

// ConsensusBlockID is the MsgID for the ePBS consensus block published by origin in slot.
func ConsensusBlockID(slot, origin int) MsgID {
	return MsgID{node.KindConsensusBlock,
		node.Identity{Slot: slot, Subnet: -1, Attester: -1, Origin: origin}}
}

// ExecutionPayloadID is the MsgID for the ePBS payload reveal published by origin
// (the proposer-as-builder) in slot.
func ExecutionPayloadID(slot, origin int) MsgID {
	return MsgID{node.KindExecutionPayload,
		node.Identity{Slot: slot, Subnet: -1, Attester: -1, Origin: origin}}
}

// PTCVoteID is the MsgID for the PTC vote by validator val, published by origin in slot on
// the single global topic. The payload-present bool rides OnPublish's votedBlock slot.
func PTCVoteID(slot, val, origin int) MsgID {
	return MsgID{node.KindPTCVote, node.Identity{Slot: slot, Subnet: -1, Attester: val, Origin: origin}}
}

// AttestID is the MsgID for one attestation (validator attester on subnet, published by
// origin) in slot.
func AttestID(slot, subnet, attester, origin int) MsgID {
	return MsgID{node.KindAttestation,
		node.Identity{Slot: slot, Subnet: subnet, Attester: attester, Origin: origin}}
}

// AggregateID is the MsgID for the one distinct aggregate published by aggregator (a node)
// for subnet's committee in slot.
func AggregateID(slot, subnet, aggregator int) MsgID {
	return MsgID{node.KindAggregate,
		node.Identity{Slot: slot, Subnet: subnet, Attester: aggregator, Origin: -1}}
}

// ColumnID is the MsgID for the data column (index riding Subnet) published by origin (the
// proposer) in slot.
func ColumnID(slot, column, origin int) MsgID {
	return MsgID{node.KindColumn, node.Identity{Slot: slot, Subnet: column, Attester: -1, Origin: origin}}
}

// SyncMessageID is the MsgID for member's one sync-committee message on subnet in slot. It
// carries the head-vote bool via OnPublish, the sync analogue of an attestation's block vote.
func SyncMessageID(slot, subnet, member int) MsgID {
	return MsgID{node.KindSyncMessage,
		node.Identity{Slot: slot, Subnet: subnet, Attester: member, Origin: -1}}
}

// SyncContributionID is the MsgID for the one distinct contribution published by aggregator
// (a node) for sync subnet's subcommittee in slot, on the global contribution topic.
func SyncContributionID(slot, subnet, aggregator int) MsgID {
	return MsgID{node.KindSyncContribution,
		node.Identity{Slot: slot, Subnet: subnet, Attester: aggregator, Origin: -1}}
}

// ACVoteID is the MsgID for the availability-chain vote by validator val, published by origin
// in slot on the single global topic. It carries the voted-block bool via OnPublish, like an
// attestation.
func ACVoteID(slot, val, origin int) MsgID {
	return MsgID{node.KindACVote, node.Identity{Slot: slot, Subnet: -1, Attester: val, Origin: origin}}
}

// FinalityAttestationID is the MsgID for the finality-chain attestation by validator val on subnet
// in AC slot `slot` (its round), published by origin.
func FinalityAttestationID(slot, subnet, val, origin int) MsgID {
	return MsgID{node.KindFinalityAttestation,
		node.Identity{Slot: slot, Subnet: subnet, Attester: val, Origin: origin}}
}

// FinalityAggregateID is the MsgID for the one distinct aggregate published by aggregator (a
// node) for finality committee c in AC slot `slot`, on the global topic. c rides Subnet:
// committee c is subnet c % S at committee position c / S, so c is the subnet with one committee
// per subnet.
func FinalityAggregateID(slot, c, aggregator int) MsgID {
	return MsgID{node.KindFinalityAggregate,
		node.Identity{Slot: slot, Subnet: c, Attester: aggregator, Origin: -1}}
}

// MergedAggregateID is the MsgID for the one merged aggregate a proof aggregator publishes per
// round, keyed by the AC slot.
func MergedAggregateID(slot, aggregator int) MsgID {
	return MsgID{node.KindMergedAggregate,
		node.Identity{Slot: slot, Subnet: -1, Attester: aggregator, Origin: -1}}
}

// Tracer receives app-level events. The receive side recovers a message's content by joining
// to its publish record, so OnReceive needs only the identity.
type Tracer interface {
	OnPublish(p Publish)
	OnReceive(rcv int, id MsgID, at time.Time)
	OnMerge(m Merge)
	OnInclude(in Inclusion)
}

// Publish is one published message. VotedOrigin is a vote's block: the voted block's origin (its
// proposer node), or -1 for the prior head or no block. It is -1 for the kinds that do not vote.
// Bits is an aggregate's aggregation bits (SSZ order); nil for the other kinds.
type Publish struct {
	ID          MsgID
	At          time.Time
	VotedOrigin int
	Bits        []byte
}

// Pub is the Publish of a message that does not vote.
func Pub(id MsgID, at time.Time) Publish { return Publish{ID: id, At: at, VotedOrigin: -1} }

// Vote is the Publish of a vote for votedOrigin's block (-1: the prior head or no block).
func Vote(id MsgID, at time.Time, votedOrigin int) Publish {
	return Publish{ID: id, At: at, VotedOrigin: votedOrigin}
}

// Agg is the Publish of an aggregate with its aggregation bits.
func Agg(id MsgID, at time.Time, bits []byte) Publish {
	return Publish{ID: id, At: at, VotedOrigin: -1, Bits: bits}
}

// Inclusion is one aggregate (ID) that the block of Slot, proposed by Node, includes.
type Inclusion struct {
	Node, Slot int
	ID         MsgID
}

// Merge is one merge of a round's aggregate proofs (PQ), by a proof aggregator or by the
// proposer of the round's inclusion slot. Start and End are the prover's: Start is after any
// earlier job. Due is the proposer's block instant, which the merge must end by; zero for a
// proof aggregator. RoundStart is the start of the round's slot, the origin of the others. Inputs
// are the merged aggregates (attestation or FC), one per committee, by committee.
type Merge struct {
	Node, Round                 int
	Committees, Total           int // merged, and in the round
	RoundStart, Start, End, Due time.Time
	Inputs                      []MergeInput
}

// MergeInput is one merged aggregate: its committee and its aggregator node.
type MergeInput struct{ Committee, Aggregator int }

// SlogTracer is a Tracer that emits one structured slog record per event. A Shadow run
// is one process per node, all sharing Shadow's virtual clock, so a run is reassembled
// from per-host logs by joining on (slot, subnet, attester, origin) with absolute
// UnixNano timestamps. The publish carries the vote.
type SlogTracer struct{ log *slog.Logger }

// NewSlogTracer returns a SlogTracer writing through h.
func NewSlogTracer(h slog.Handler) *SlogTracer { return &SlogTracer{log: slog.New(h)} }

func (t *SlogTracer) OnPublish(p Publish) {
	id := p.ID
	attrs := []any{"kind", int(id.Kind), "slot", id.Slot, "subnet", id.Subnet,
		"attester", id.Attester, "origin", id.Origin, "voted_origin", p.VotedOrigin,
		"t_ns", p.At.UnixNano()}
	if p.Bits != nil {
		attrs = append(attrs, "bits", base64.StdEncoding.EncodeToString(p.Bits))
	}
	t.log.Info("publish", attrs...)
}

func (t *SlogTracer) OnInclude(in Inclusion) {
	id := in.ID
	t.log.Info("include", "node", in.Node, "slot", in.Slot, "kind", int(id.Kind),
		"agg_slot", id.Slot, "subnet", id.Subnet, "attester", id.Attester, "origin", id.Origin)
}

func (t *SlogTracer) OnMerge(m Merge) {
	due := int64(0)
	if !m.Due.IsZero() {
		due = m.Due.UnixNano()
	}
	inputs := make([][2]int, len(m.Inputs))
	for i, in := range m.Inputs {
		inputs[i] = [2]int{in.Committee, in.Aggregator}
	}
	t.log.Info("merge", "node", m.Node, "slot", m.Round, "committees", m.Committees,
		"total", m.Total, "round_start_ns", m.RoundStart.UnixNano(),
		"start_ns", m.Start.UnixNano(), "end_ns", m.End.UnixNano(), "due_ns", due,
		"inputs", inputs)
}

func (t *SlogTracer) OnReceive(rcv int, id MsgID, at time.Time) {
	t.log.Info("arrival", "node", rcv, "kind", int(id.Kind), "slot", id.Slot, "subnet", id.Subnet,
		"attester", id.Attester, "origin", id.Origin, "t_ns", at.UnixNano())
}

// Arrival is one node's receipt of one message. VotedOrigin is joined from the publish record.
type Arrival struct {
	Node        int
	ID          MsgID
	Delay       time.Duration // recv_time - publish_time
	VotedOrigin int
}

// VotedBlock reports whether the arrival's vote is for a block (not the prior head).
func (a Arrival) VotedBlock() bool { return a.VotedOrigin >= 0 }

type pubRec struct {
	at          time.Time
	votedOrigin int
	bits        []byte
}

// Recorder is an in-memory, concurrency-safe Tracer keyed on MsgID.
type Recorder struct {
	mu         sync.Mutex
	pub        map[MsgID]pubRec
	arrivals   []Arrival
	orphans    int
	merges     []Merge
	inclusions []Inclusion
}

func NewRecorder() *Recorder {
	return &Recorder{pub: make(map[MsgID]pubRec)}
}

func (r *Recorder) OnPublish(p Publish) {
	r.mu.Lock()
	r.pub[p.ID] = pubRec{at: p.At, votedOrigin: p.VotedOrigin, bits: p.Bits}
	r.mu.Unlock()
}

func (r *Recorder) OnReceive(rcv int, id MsgID, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pub[id]
	if !ok {
		r.orphans++ // count it (drops / late publishes) rather than hide the data
		return
	}
	r.arrivals = append(r.arrivals,
		Arrival{Node: rcv, ID: id, Delay: at.Sub(p.at), VotedOrigin: p.votedOrigin})
}

func (r *Recorder) OnMerge(m Merge) {
	r.mu.Lock()
	r.merges = append(r.merges, m)
	r.mu.Unlock()
}

func (r *Recorder) OnInclude(in Inclusion) {
	r.mu.Lock()
	r.inclusions = append(r.inclusions, in)
	r.mu.Unlock()
}

// Inclusions returns a copy of the recorded inclusions.
func (r *Recorder) Inclusions() []Inclusion {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.inclusions)
}

// Merges returns a copy of the recorded merges.
func (r *Recorder) Merges() []Merge {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.merges)
}

// Arrivals returns a copy of the recorded arrivals.
func (r *Recorder) Arrivals() []Arrival {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.arrivals)
}

// Orphans is the count of receives with no recorded publish.
func (r *Recorder) Orphans() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.orphans
}

// FractionVotedBlock is the headline attestation metric: over a slot's published attestations, the
// fraction that voted for the block (vs. the prior head). 0 if none were published.
func (r *Recorder) FractionVotedBlock(slot int) float64 {
	return r.fractionVoted(slot, node.KindAttestation)
}

// FractionVotedHead is the sync analogue: over a slot's published sync messages, the fraction that
// voted the head block. Reported next to FractionVotedBlock — sync is un-gated by data
// availability, so their difference isolates the column gate's effect on the head vote.
func (r *Recorder) FractionVotedHead(slot int) float64 {
	return r.fractionVoted(slot, node.KindSyncMessage)
}

// FractionVotedACVote is the availability-chain analogue of FractionVotedBlock: over a slot's
// published AC votes, the fraction that voted for the block (vs. the prior head). The AC vote is
// the column-gated attestation retargeted, so this is its headline data-availability metric.
func (r *Recorder) FractionVotedACVote(slot int) float64 {
	return r.fractionVoted(slot, node.KindACVote)
}

// FractionVotedPTC is the ePBS payload-timeliness headline: over a slot's published PTC votes, the
// fraction that saw the payload (and their custody columns) by the PTC deadline.
func (r *Recorder) FractionVotedPTC(slot int) float64 {
	return r.fractionVoted(slot, node.KindPTCVote)
}

// fractionVoted is the shared core of the FractionVoted* metrics above: over
// a slot's published messages of the given kind, the fraction whose publish recorded a vote. 0 if none.
func (r *Recorder) fractionVoted(slot int, kind node.Kind) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total, voted int
	for id, p := range r.pub {
		if id.Kind != kind || id.Slot != slot {
			continue
		}
		total++
		if p.votedOrigin >= 0 {
			voted++
		}
	}
	if total == 0 {
		return 0
	}
	return float64(voted) / float64(total)
}

// CustodyCompleteRate is the gate's companion to FractionVotedBlock: over a slot's custodiers,
// the share that had ALL their custody columns by the deadline `due`. Together they attribute a
// prior-head vote to a missing column (rate < 1) vs. a missing block. custody[node] is the
// node's custody column set (from schedule.View.CustodyColumns); the Recorder lacks the
// custody sets and the deadline, so they're passed in. The proposer (the slot's block origin)
// holds every column it made and counts complete without arrivals. 0 if no custodiers.
func (r *Recorder) CustodyCompleteRate(slot int, custody map[int][]int, due time.Duration) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	proposer := -1
	for id := range r.pub {
		if id.Kind == node.KindBlock && id.Slot == slot {
			proposer = id.Origin
			break
		}
	}
	arrived := map[int]map[int]bool{} // node → columns received by the deadline
	for _, a := range r.arrivals {
		if a.ID.Kind != node.KindColumn || a.ID.Slot != slot || a.Delay > due {
			continue
		}
		if arrived[a.Node] == nil {
			arrived[a.Node] = map[int]bool{}
		}
		arrived[a.Node][a.ID.Subnet] = true
	}
	var total, complete int
	for nd, cols := range custody {
		if len(cols) == 0 {
			continue
		}
		total++
		if nd == proposer {
			complete++
			continue
		}
		got := arrived[nd]
		if slices.IndexFunc(cols, func(c int) bool { return !got[c] }) < 0 {
			complete++
		}
	}
	if total == 0 {
		return 0
	}
	return float64(complete) / float64(total)
}

// FinalityCoverageAtDeadline is the finality-chain companion to CustodyCompleteRate: over a
// finality subnet's published attestations paired with its aggregators (an attestation is not
// expected back at its own publisher), the share that reached the aggregator by the aggregation
// deadline `due`. It answers "how many of the subnet's attestations does each aggregate capture?" —
// the aggregators come from the schedule (the Recorder lacks membership), so they're passed in. 0
// if the subnet had no attestations. Call it per AC slot (fslot carries the AC slot; the slot's own
// aggregator hosts and the round's deadline) — the denominator is the actual published count, so
// the round's cell size is implicit.
func (r *Recorder) FinalityCoverageAtDeadline(fslot, subnet int, aggregators []int, due time.Duration) float64 {
	return r.FinalityCommitteeCoverageAtDeadline(fslot, subnet, nil, aggregators, due)
}

// FinalityCommitteeCoverageAtDeadline is FinalityCoverageAtDeadline over one committee: only the
// attestations of validators in member count. A nil member counts every attestation of the subnet.
func (r *Recorder) FinalityCommitteeCoverageAtDeadline(fslot, subnet int, member func(val int) bool,
	aggregators []int, due time.Duration) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	type voteKey struct{ val, origin, agg int }
	var attestations []MsgID
	for id := range r.pub {
		if id.Kind == node.KindFinalityAttestation && id.Slot == fslot && id.Subnet == subnet &&
			(member == nil || member(id.Attester)) {
			attestations = append(attestations, id)
		}
	}
	arrived := map[voteKey]bool{}
	aggSet := map[int]bool{}
	for _, a := range aggregators {
		aggSet[a] = true
	}
	for _, a := range r.arrivals {
		if a.ID.Kind != node.KindFinalityAttestation || a.ID.Slot != fslot ||
			a.ID.Subnet != subnet {
			continue
		}
		if aggSet[a.Node] && a.Delay <= due {
			arrived[voteKey{a.ID.Attester, a.ID.Origin, a.Node}] = true
		}
	}
	var total, covered int
	for _, v := range attestations {
		for _, agg := range aggregators {
			if agg == v.Origin {
				continue // an aggregator doesn't receive its own attestation (loopback)
			}
			total++
			if arrived[voteKey{v.Attester, v.Origin, agg}] {
				covered++
			}
		}
	}
	if total == 0 {
		return 0
	}
	return float64(covered) / float64(total)
}

// WriteCSV dumps every arrival as node,slot,kind,subnet,attester,delay_ms,voted_origin.
func (r *Recorder) WriteCSV(w io.Writer) error {
	cw := csv.NewWriter(w)
	if err := cw.Write([]string{"node", "slot", "kind", "subnet", "attester", "delay_ms",
		"voted_origin"}); err != nil {
		return err
	}
	for _, a := range r.Arrivals() {
		row := []string{
			strconv.Itoa(a.Node), strconv.Itoa(a.ID.Slot), strconv.Itoa(int(a.ID.Kind)),
			strconv.Itoa(a.ID.Subnet), strconv.Itoa(a.ID.Attester),
			strconv.FormatInt(a.Delay.Milliseconds(), 10), strconv.Itoa(a.VotedOrigin),
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// Publishes returns every recorded publish, in MsgID order.
func (r *Recorder) Publishes() []Publish {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Publish, 0, len(r.pub))
	for _, id := range slices.SortedFunc(maps.Keys(r.pub), compareMsgID) {
		p := r.pub[id]
		out = append(out, Publish{ID: id, At: p.at, VotedOrigin: p.votedOrigin, Bits: p.bits})
	}
	return out
}

// Bits returns the aggregation bits of the published aggregate id; nil if none.
func (r *Recorder) Bits(id MsgID) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pub[id].bits
}

// WritePublishCSV dumps every publish as kind,slot,subnet,attester,origin,voted_origin,t_ns,bits
// (base64; empty for the kinds without), in MsgID order.
func (r *Recorder) WritePublishCSV(w io.Writer) error {
	r.mu.Lock()
	ids := slices.SortedFunc(maps.Keys(r.pub), compareMsgID)
	rows := make([][]string, len(ids))
	for i, id := range ids {
		p := r.pub[id]
		rows[i] = []string{strconv.Itoa(int(id.Kind)), strconv.Itoa(id.Slot),
			strconv.Itoa(id.Subnet), strconv.Itoa(id.Attester), strconv.Itoa(id.Origin),
			strconv.Itoa(p.votedOrigin), strconv.FormatInt(p.at.UnixNano(), 10),
			base64.StdEncoding.EncodeToString(p.bits)}
	}
	r.mu.Unlock()
	return writeRows(w, []string{"kind", "slot", "subnet", "attester", "origin", "voted_origin",
		"t_ns", "bits"}, rows)
}

// WriteInclusionCSV dumps every inclusion as node,slot,kind,agg_slot,subnet,attester,origin: the
// block's proposer and slot, then the included aggregate's MsgID.
func (r *Recorder) WriteInclusionCSV(w io.Writer) error {
	var rows [][]string
	for _, in := range r.Inclusions() {
		id := in.ID
		rows = append(rows, []string{strconv.Itoa(in.Node), strconv.Itoa(in.Slot),
			strconv.Itoa(int(id.Kind)), strconv.Itoa(id.Slot), strconv.Itoa(id.Subnet),
			strconv.Itoa(id.Attester), strconv.Itoa(id.Origin)})
	}
	return writeRows(w, []string{"node", "slot", "kind", "agg_slot", "subnet", "attester",
		"origin"}, rows)
}

func writeRows(w io.Writer, header []string, rows [][]string) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(header); err != nil {
		return err
	}
	if err := cw.WriteAll(rows); err != nil {
		return err
	}
	return cw.Error()
}

func compareMsgID(a, b MsgID) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Slot, b.Slot),
		cmp.Compare(a.Subnet, b.Subnet), cmp.Compare(a.Attester, b.Attester),
		cmp.Compare(a.Origin, b.Origin))
}

// Summary holds the headline arrival percentiles. p99–p100 is the number that
// matters for slot-timing decisions.
type Summary struct {
	Count               int
	P50, P90, P99, P100 time.Duration
}

// Summarize computes p50/p90/p99/p100 over the delays.
func Summarize(delays []time.Duration) Summary {
	sorted := slices.Clone(delays)
	slices.Sort(sorted)
	return Summary{
		Count: len(sorted),
		P50:   percentile(sorted, 50),
		P90:   percentile(sorted, 90),
		P99:   percentile(sorted, 99),
		P100:  percentile(sorted, 100),
	}
}

// percentile returns the p-th percentile of an already-sorted slice using the
// nearest-rank method: rank = ceil(p/100 * n), 1-indexed.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := max(int(math.Ceil(p/100*float64(len(sorted)))), 1)
	return sorted[rank-1]
}
