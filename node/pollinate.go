package node

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	wagglelibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pollinate"
	"github.com/sukunrt/go-waggle/waggle"
	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/validator"
)

// PollinateConfig moves the attestation subnet topics from gossipsub to Pollinate on waggle.
// The node sets Protocol.OnMessage itself. Objects of slots >= NumSlots are refused.
type PollinateConfig struct {
	Protocol      pollinate.Config
	CommitteeSize int
	NumSlots      int
}

// pollinateTopic is one attestation subnet on Pollinate, and its pollinate.App.
type pollinateTopic struct {
	n          *Node
	topic      string
	subnet     uint64
	wt         *waggle.Topic
	p          *pollinate.Pollinate
	verifier   *batchVerifier
	subscribed atomic.Bool

	mu    sync.Mutex
	floor uint64
	ids   map[pollinate.ObjectID]bool
}

func (n *Node) pollinates(topic string) bool {
	if n.Pollinate == nil {
		return false
	}
	d := descriptorFor(topic)
	return d != nil && d.kind == KindAttestation
}

func (n *Node) startWaggle() error {
	n.waggle = waggle.NewWaggle()
	n.waggle.Start()
	stop, err := wagglelibp2p.ConfigureHost(n.waggle, n.Host)
	if err != nil {
		n.waggle.Close()
		return err
	}
	n.stopWaggle = stop
	if n.BandwidthLogger != nil {
		n.traffic = newPollinateTraffic(n.BandwidthLogger)
	}
	return nil
}

func (n *Node) joinPollinateLocked(topic string) error {
	if _, ok := n.pollinate[topic]; ok {
		return nil
	}
	var subnet uint64
	if _, err := fmt.Sscanf(strings.TrimPrefix(topic, validator.AttestationTopicPrefix),
		"%d/", &subnet); err != nil {
		return fmt.Errorf("pollinate topic %q: %w", topic, err)
	}
	pt := &pollinateTopic{n: n, topic: topic, subnet: subnet,
		verifier: n.batchVerifierFor(string(verifyClassFor(topic))),
		ids:      map[pollinate.ObjectID]bool{}}
	cfg := n.Pollinate.Protocol
	if n.traffic != nil {
		cfg.OnMessage = n.traffic.counter(topic)
	}
	var pl *pollinate.Pollinate
	wt, err := n.waggle.NewTopic(topic, pollinate.SendQueueSize,
		func(ctx context.Context, p peer.ID) { pl.OnSendComplete(ctx, p) })
	if err != nil {
		return err
	}
	pl = pollinate.New(wt, cfg, pt)
	pt.wt, pt.p = wt, pl
	pl.Start()
	n.pollinate[topic] = pt
	return nil
}

func (pt *pollinateTopic) subscribe() error {
	if pt.subscribed.Swap(true) {
		return nil
	}
	if err := pt.wt.Subscribe(); err != nil {
		pt.subscribed.Store(false)
		return err
	}
	return nil
}

func (pt *pollinateTopic) unsubscribe() {
	if pt.subscribed.Swap(false) {
		pt.wt.Unsubscribe()
	}
}

func (pt *pollinateTopic) publish(payload []byte) error {
	var att pb.Attestation
	if err := proto.Unmarshal(payload, &att); err != nil {
		return err
	}
	id, pos, piece := pollinateObject(&att, pt.n.Pollinate.Protocol.SignatureSize)
	pt.p.Publish(id, pos, piece)
	return nil
}

// CommitteeSize refuses other subnets, slots past the run and pruned slots.
func (pt *pollinateTopic) CommitteeSize(id pollinate.ObjectID) (int, bool) {
	c := pt.n.Pollinate
	if id.CommitteeIndex != pt.subnet || (c.NumSlots > 0 && id.Data.Slot >= uint64(c.NumSlots)) {
		return 0, false
	}
	pt.mu.Lock()
	defer pt.mu.Unlock()
	if id.Data.Slot < pt.floor {
		return 0, false
	}
	pt.ids[id] = true
	return c.CommitteeSize, true
}

func (pt *pollinateTopic) Position(_ pollinate.ObjectID, attester uint64) (int, bool) {
	pos := attester >> 32
	return int(pos), pos < uint64(pt.n.Pollinate.CommitteeSize)
}

// Validate verifies in the gossipsub hook's queue, off the Pollinate loop, then accepts and
// delivers. At is the time after the verification, as with gossipsub.
func (pt *pollinateTopic) Validate(_ peer.ID, id pollinate.ObjectID, pos int,
	piece pollinate.Piece) {
	n := pt.n
	n.wg.Go(func() {
		pt.verifier.submitAndWait(1)
		pt.p.Accept(id, pos)
		if !pt.subscribed.Load() || n.OnReceive == nil || n.rctx.Err() != nil {
			return
		}
		data, err := proto.Marshal(pollinateAttestation(id, pos, piece))
		if err == nil {
			var rec Received
			if rec, err = Decode(pt.topic, data, time.Now()); err == nil {
				n.OnReceive(rec)
				return
			}
		}
		slog.Error("pollinate decode failed", "node", n.Num, "err", err)
	})
}

func (pt *pollinateTopic) prune(floor uint64) {
	pt.mu.Lock()
	pt.floor = max(pt.floor, floor)
	var old []pollinate.ObjectID
	for id := range pt.ids {
		if id.Data.Slot < pt.floor {
			old = append(old, id)
			delete(pt.ids, id)
		}
	}
	pt.mu.Unlock()
	for _, id := range old {
		pt.p.RemoveObject(id)
	}
}

// PruneAttestations drops the Pollinate state of the attestation slots below slot and refuses
// them from then on. A no-op on gossipsub.
func (n *Node) PruneAttestations(slot int) {
	n.mu.Lock()
	topics := slices.Collect(maps.Values(n.pollinate))
	n.mu.Unlock()
	for _, pt := range topics {
		pt.prune(uint64(max(slot, 0)))
	}
}

func (n *Node) closePollinate() {
	n.mu.Lock()
	topics := slices.Sorted(maps.Keys(n.pollinate))
	pts := make([]*pollinateTopic, len(topics))
	for i, t := range topics {
		pts[i] = n.pollinate[t]
	}
	n.mu.Unlock()
	for _, pt := range pts {
		pt.p.Close()
		if n.BandwidthLogger == nil {
			continue
		}
		s := pt.p.Stats()
		n.BandwidthLogger.Info("pollinate stats", "topic", pt.topic,
			"duplicates", s.Duplicates, "duplicate_bytes", s.DuplicateBytes,
			"requests_sent", s.RequestsSent, "request_expiries", s.RequestExpiries,
			"pieces_sent", s.PiecesSent, "pieces_received", s.PiecesReceived,
			"pieces_forwarded", s.PiecesForwarded, "pieces_published", s.PiecesPublished,
			"invalid", s.Invalid)
	}
}

func (n *Node) closeWaggle() {
	if n.traffic != nil {
		n.traffic.close()
	}
	if n.stopWaggle != nil {
		n.stopWaggle()
		n.waggle.Close()
	}
}

// Sim-only encodings: the block root starts with the voted origin, the attester index is
// position<<32 | validator, and the signature filler starts with the publishing node.
func pollinateObject(att *pb.Attestation, sigSize int) (pollinate.ObjectID, int, pollinate.Piece) {
	id := pollinate.ObjectID{CommitteeIndex: uint64(att.Subnet)}
	id.Data.Slot = uint64(att.Slot)
	binary.LittleEndian.PutUint32(id.Data.BeaconBlockRoot[:], att.VotedOrigin)
	sig := make([]byte, sigSize)
	for i := range sig {
		sig[i] = 1
	}
	binary.LittleEndian.PutUint32(sig, att.Origin)
	return id, int(att.Position), pollinate.Piece{
		AttesterIndex: uint64(att.Position)<<32 | uint64(att.Val), Signature: sig}
}

func pollinateAttestation(id pollinate.ObjectID, pos int, piece pollinate.Piece) *pb.Attestation {
	return &pb.Attestation{
		Slot: uint32(id.Data.Slot), Subnet: uint32(id.CommitteeIndex),
		Val: uint32(piece.AttesterIndex), Origin: binary.LittleEndian.Uint32(piece.Signature),
		Position:    uint32(pos),
		VotedOrigin: binary.LittleEndian.Uint32(id.Data.BeaconBlockRoot[:]),
	}
}

// pollinateTraffic logs the Pollinate bytes by topic, direction and kind every 100 ms, in
// the shape of the gossipsub topic bandwidth lines.
type pollinateTraffic struct {
	log  *slog.Logger
	stop chan struct{}
	done chan struct{}

	mu   sync.Mutex
	win  map[trafficKey]*[pollinate.NumKinds]int64
	last time.Time
}

type trafficKey struct {
	topic string
	sent  bool
}

func newPollinateTraffic(log *slog.Logger) *pollinateTraffic {
	t := &pollinateTraffic{log: log, stop: make(chan struct{}), done: make(chan struct{}),
		win: map[trafficKey]*[pollinate.NumKinds]int64{}, last: time.Now()}
	go t.run()
	return t
}

func (t *pollinateTraffic) counter(topic string) func(bool, peer.ID, pollinate.Kind, int) {
	return func(sent bool, _ peer.ID, kind pollinate.Kind, size int) {
		k := trafficKey{topic, sent}
		t.mu.Lock()
		w := t.win[k]
		if w == nil {
			w = new([pollinate.NumKinds]int64)
			t.win[k] = w
		}
		w[kind] += int64(size)
		t.mu.Unlock()
	}
}

func (t *pollinateTraffic) run() {
	defer close(t.done)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			t.flush(false)
		case <-t.stop:
			t.flush(true)
			return
		}
	}
}

func (t *pollinateTraffic) close() {
	close(t.stop)
	<-t.done
}

func (t *pollinateTraffic) flush(final bool) {
	t.mu.Lock()
	win := t.win
	t.win = map[trafficKey]*[pollinate.NumKinds]int64{}
	now := time.Now()
	elapsed := now.Sub(t.last)
	t.last = now
	t.mu.Unlock()
	keys := slices.SortedFunc(maps.Keys(win), func(a, b trafficKey) int {
		if c := strings.Compare(a.topic, b.topic); c != 0 {
			return c
		}
		return boolInt(a.sent) - boolInt(b.sent)
	})
	for _, k := range keys {
		event := "recv"
		if k.sent {
			event = "send"
		}
		attrs := []slog.Attr{slog.String("topic", k.topic), slog.String("event", event),
			slog.Float64("interval_ms", float64(elapsed)/float64(time.Millisecond))}
		var total int64
		for kind, b := range win[k] {
			if b != 0 {
				attrs = append(attrs, slog.Int64(pollinate.Kind(kind).String()+"_bytes", b))
				total += b
			}
		}
		attrs = append(attrs, slog.Int64("bytes", total))
		if final {
			attrs = append(attrs, slog.Bool("final", true))
		}
		t.log.LogAttrs(context.Background(), slog.LevelInfo, "pollinate topic bandwidth",
			attrs...)
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
