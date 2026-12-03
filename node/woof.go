package node

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/woof"
	"google.golang.org/protobuf/proto"

	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/validator"
)

// WoofConfig moves the aggregate, finality aggregate and merged aggregate topics from gossipsub
// to woof on waggle. The node sets Protocol.OnMessage itself; the caller sets
// Protocol.GenesisTime to the start of slot 0. Aggregates of slots >= NumSlots are refused.
type WoofConfig struct {
	Protocol woof.Config
	// ProofSize is the part of each aggregate that woof sends as the proof. The rest is the header.
	ProofSize int
	// HeaderVerify is the time to check a header.
	HeaderVerify time.Duration
	NumSlots     int
}

// woofTopic is one aggregate topic on woof, and its woof.App.
type woofTopic struct {
	n          *Node
	topic      string
	w          *woof.Woof
	verifier   *batchVerifier
	superset   bool
	subscribed atomic.Bool
}

// woofMessage is an aggregate kind that woof can carry.
type woofMessage interface {
	proto.Message
	GetSlot() uint32
	GetOrigin() uint32
}

func newWoofMessage(topic string) woofMessage {
	switch topic {
	case validator.AggregateTopic:
		return &pb.Aggregate{}
	case validator.FinalityAggregateTopic:
		return &pb.FinalityAggregate{}
	case validator.MergedAggregateTopic:
		return &pb.MergedAggregate{}
	}
	return nil
}

func (n *Node) woofs(topic string) bool {
	return n.Woof != nil && newWoofMessage(topic) != nil
}

func (n *Node) joinWoofLocked(topic string) error {
	if _, ok := n.woof[topic]; ok {
		return nil
	}
	wt := &woofTopic{n: n, topic: topic,
		verifier: n.batchVerifierFor(string(verifyClassFor(topic))),
		superset: n.SupersetAggregates && isAggregateTopic(topic)}
	cfg := n.Woof.Protocol
	if n.traffic != nil {
		cfg.OnMessage = n.traffic.woofCounter(topic)
	}
	var w *woof.Woof
	t, err := n.waggle.NewTopic(topic, woof.SendQueueSize,
		func(ctx context.Context, p peer.ID) { w.OnSendComplete(ctx, p) })
	if err != nil {
		return err
	}
	w = woof.New(t, cfg, wt)
	wt.w = w
	if err := t.Subscribe(); err != nil {
		w.Close()
		return err
	}
	w.Start()
	n.woof[topic] = wt
	return nil
}

func (wt *woofTopic) publish(payload []byte) error {
	id, header, proof, err := woofObject(wt.topic, payload, wt.n.Woof.ProofSize)
	if err != nil {
		return err
	}
	if wt.superset {
		wt.mark(header)
	}
	return wt.w.Publish(id, header, proof)
}

func (wt *woofTopic) mark(header []byte) {
	if key, bits, err := decodeAggregateBits(wt.topic, header[len(woof.Root{}):]); err == nil {
		wt.n.markAggregate(key, bits)
	}
}

func (wt *woofTopic) CheckID(id woof.AggregateID) woof.Result {
	if n := wt.n.Woof.NumSlots; n > 0 && id.Slot >= uint64(n) {
		return woof.Ignore
	}
	return woof.Accept
}

func (wt *woofTopic) VerifyHeader(req woof.HeaderRequest) {
	wt.n.wg.Go(func() {
		time.Sleep(wt.n.Woof.HeaderVerify)
		res, root := wt.checkHeader(req.ID, req.Header)
		wt.w.HeaderResult(req, res, root)
	})
}

// checkHeader checks the header against the id, then applies the pq superset rule.
func (wt *woofTopic) checkHeader(id woof.AggregateID, header []byte) (woof.Result, woof.Root) {
	n := len(woof.Root{})
	if len(header) < n || sha256.Sum256(header) != id.HeaderRoot {
		return woof.Reject, woof.Root{}
	}
	m := newWoofMessage(wt.topic)
	if proto.Unmarshal(header[n:], m) != nil || uint64(m.GetSlot()) != id.Slot ||
		woofAggregator(m) != id.AggregatorIndex {
		return woof.Reject, woof.Root{}
	}
	if wt.superset {
		key, bits, err := decodeAggregateBits(wt.topic, header[n:])
		if err != nil {
			return woof.Reject, woof.Root{}
		}
		if wt.n.aggregateSeen(key, bits) {
			return woof.Ignore, woof.Root{}
		}
	}
	return woof.Accept, woof.Root(header[:n])
}

// VerifyAggregate verifies in the gossipsub hook's queue, then accepts and delivers. At is the
// time after the verification, as with gossipsub.
func (wt *woofTopic) VerifyAggregate(req woof.AggregateRequest) {
	n := wt.n
	n.wg.Go(func() {
		wt.verifier.submitAndWait(1)
		wt.w.AggregateResult(req, true)
		if wt.superset {
			wt.mark(req.Header)
		}
		if !wt.subscribed.Load() || n.OnReceive == nil || n.rctx.Err() != nil {
			return
		}
		rec, err := Decode(wt.topic, req.Header[len(woof.Root{}):], time.Now())
		if err != nil {
			slog.Error("woof decode failed", "node", n.Num, "err", err)
			return
		}
		n.OnReceive(rec)
	})
}

func (n *Node) closeWoof() {
	n.mu.Lock()
	topics := slices.Sorted(maps.Keys(n.woof))
	wts := make([]*woofTopic, len(topics))
	for i, t := range topics {
		wts[i] = n.woof[t]
	}
	n.mu.Unlock()
	for _, wt := range wts {
		wt.w.Close()
		if n.BandwidthLogger == nil {
			continue
		}
		s := wt.w.Stats()
		var rejects, ignores int64
		for i := range s.Rejects {
			rejects += s.Rejects[i]
			ignores += s.Ignores[i]
		}
		n.BandwidthLogger.Info("woof stats", "topic", wt.topic,
			"chunks_received", s.ChunksReceived, "duplicate_chunks", s.DuplicateChunks,
			"duplicate_chunk_bytes", s.DuplicateChunkBytes, "duplicate_headers", s.DuplicateHeaders,
			"header_checks", s.HeaderChecks, "pushed", s.Pushed, "served", s.Served,
			"requests_sent", s.RequestsSent, "requests_ignored", s.RequestsIgnored,
			"request_expiries", s.RequestExpiries, "completed", s.Completed, "invalid", s.Invalid,
			"rejects", rejects, "ignores", ignores)
	}
}

// Sim-only encoding: the header is the proof_chunks_root, then the gossipsub message with its
// filler shortened by the proof size. The aggregator index is origin<<32 | committee. The
// fillers are random, so the snappy compression of woof does not shrink them.
func woofObject(topic string, payload []byte, proofSize int) (woof.AggregateID, []byte, []byte,
	error) {
	m := newWoofMessage(topic)
	if err := proto.Unmarshal(payload, m); err != nil {
		return woof.AggregateID{}, nil, nil, err
	}
	rng := rand.NewChaCha8(sha256.Sum256(payload))
	proof := make([]byte, proofSize)
	_, _ = rng.Read(proof)
	setWoofPayload(m, nil)
	room := len(payload) - proofSize - len(woof.Root{}) - proto.Size(m) - 4
	fill := make([]byte, max(room, 0))
	_, _ = rng.Read(fill)
	setWoofPayload(m, fill)
	body, err := proto.Marshal(m)
	if err != nil {
		return woof.AggregateID{}, nil, nil, err
	}
	root := woof.ComputeProofChunksRoot(proof)
	header := append(root[:], body...)
	return woof.AggregateID{Slot: uint64(m.GetSlot()), AggregatorIndex: woofAggregator(m),
		HeaderRoot: sha256.Sum256(header)}, header, proof, nil
}

func woofAggregator(m woofMessage) uint64 {
	var committee uint32
	if c, ok := m.(interface{ GetSubnet() uint32 }); ok {
		committee = c.GetSubnet()
	}
	return uint64(m.GetOrigin())<<32 | uint64(committee)
}

func setWoofPayload(m woofMessage, b []byte) {
	switch m := m.(type) {
	case *pb.Aggregate:
		m.Payload = b
	case *pb.FinalityAggregate:
		m.Payload = b
	case *pb.MergedAggregate:
		m.Payload = b
	}
}
