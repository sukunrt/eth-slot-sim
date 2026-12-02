package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/slot-sim/netsim"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/topology"
	"github.com/ethp2p/slot-sim/validator"
)

// newNetsim is a count-node network at peer degree k, with 5 ms on every link and home
// bandwidth on every node.
func newNetsim(t *testing.T, count, k int) *netsim.Netsim {
	t.Helper()
	nw, err := netsim.New(topology.Draw(topology.Params{
		NumNodes: count, Degree: k, MinLatencyMs: 5,
		Bandwidth: topology.Bandwidth{HomeUp: 25, HomeDown: 50, SuperUp: 1024, SuperDown: 1024},
	}, topology.Groups{}, rand.New(rand.NewPCG(1, 0))))
	if err != nil {
		t.Fatalf("netsim: %v", err)
	}
	t.Cleanup(nw.Close)
	return nw
}

// buildNodes wires count passive Node objects to a netsim. No validator, tracer,
// or slot clock — those belong to a Driver; these tests drive the node directly.
func buildNodes(nw *netsim.Netsim, count int) []*node.Node {
	nodes := make([]*node.Node, count)
	for i := range count {
		nodes[i] = &node.Node{
			Num: i, Host: nw.Host(i), Network: nw,
			VerifyDelay: func() time.Duration { return 10 * time.Millisecond },
			D:           8, DLow: 6, DHigh: 12,
		}
	}
	return nodes
}

// bringUp is the minimal start-up cadence a node test needs: start, settle, dial
// peers, join topics (starts receive loops), settle so the mesh forms.
func bringUp(t *testing.T, ctx context.Context, nodes []*node.Node, nw *netsim.Netsim) {
	t.Helper()
	for _, nd := range nodes {
		if err := nd.Start(ctx); err != nil {
			t.Fatalf("start %d: %v", nd.Num, err)
		}
	}
	time.Sleep(time.Second)
	for _, nd := range nodes {
		nd.ConnectToPeers(nw.Peers(nd.Num))
	}
	for _, nd := range nodes {
		if err := nd.JoinTopics(ctx); err != nil {
			t.Fatalf("join %d: %v", nd.Num, err)
		}
	}
	time.Sleep(time.Second)
}

// Unsubscribe is the inverse of Subscribe: the node leaves the topic's mesh and stops
// receiving, but the topic stays joined so it can still fan-out publish there (the finality
// aggregator's post-publish drop). Idempotent; a never-subscribed topic is a no-op.
func TestNodeUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 3, 2)

		nodes := buildNodes(nw, 3)
		got := make(chan node.Received, 8)
		nodes[1].OnReceive = func(r node.Received) { got <- r }
		// Set before bring-up: OnReceive must not be mutated once receive goroutines run.
		got2 := make(chan node.Received, 8)
		nodes[2].OnReceive = func(r node.Received) { got2 <- r }

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)
		defer func() {
			for _, nd := range nodes {
				nd.Close()
			}
		}()

		// Nodes 1 and 2 subscribe a finality subnet; node 0 is a fan-out publisher (Join only).
		topic := validator.FinalityAttestationTopic(3)
		for _, nd := range nodes[1:] {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
		}
		if err := nodes[0].Join(topic); err != nil {
			t.Fatalf("join: %v", err)
		}
		time.Sleep(time.Second) // mesh forms

		publish := func(val int) {
			t.Helper()
			size := validator.FinalityAttestationSize
			msg := validator.MakeFinalityAttestation(0, 3, val, 0, 3, 0, -1, size)
			if err := nodes[0].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
		publish(7)
		r := <-got
		if r.Kind != node.KindFinalityAttestation {
			t.Fatalf("kind = %d, want KindFinalityAttestation", r.Kind)
		}

		// After Unsubscribe (twice — idempotent), node 1 receives nothing further.
		nodes[1].Unsubscribe(topic)
		nodes[1].Unsubscribe(topic)
		nodes[1].Unsubscribe("/eth2/never/subscribed") // no-op
		time.Sleep(time.Second)                        // the leave propagates
		publish(8)
		time.Sleep(time.Second)
		select {
		case r := <-got:
			t.Fatalf("received %+v after Unsubscribe", r.ID)
		default:
		}

		// The topic stays joined: node 1 can still publish, and subscriber 2 receives it.
		for len(got2) > 0 { // drop node 2's copies of the earlier publishes
			<-got2
		}
		msg := validator.MakeFinalityAttestation(0, 3, 9, 1, 3, 0, -1,
			validator.FinalityAttestationSize)
		if err := nodes[1].Publish(ctx, topic, msg.Payload); err != nil {
			t.Fatalf("publish after unsubscribe: %v", err)
		}
		<-got2
	})
}

// A multi-key host's burst must not serialize through its OWN verify queue: gossipsub
// validates locally published messages too, and without a self-skip each Publish in an
// emit loop blocks one batch cycle — a 738-key host trickled its finality attestations
// out over 738 windows (a 37s tail observed in an n100 run). A node never re-verifies
// a signature it just produced, so own publishes bypass the hook; the receive side
// still pays its batched cost.
func TestPublishBurstNotSelfVerified(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 2, 1)

		nodes := buildNodes(nw, 2)
		const window = 500 * time.Millisecond
		for _, nd := range nodes {
			nd.AttestationVerifyDelay = func() time.Duration { return 10 * time.Millisecond }
			nd.AttestationBatchWindow = window
		}
		got := make(chan node.Received, 64)
		nodes[1].OnReceive = func(r node.Received) { got <- r }

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)
		defer func() {
			for _, nd := range nodes {
				nd.Close()
			}
		}()
		topic := validator.FinalityAttestationTopic(0)
		for _, nd := range nodes {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
		}
		time.Sleep(time.Second) // settle the subnet mesh

		const burst = 8
		start := time.Now()
		for v := range burst {
			msg := validator.MakeFinalityAttestation(0, 0, v, 0, 0, 0, -1,
				validator.FinalityAttestationSize)
			if err := nodes[0].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish %d: %v", v, err)
			}
		}
		if elapsed := time.Since(start); elapsed >= window {
			t.Fatalf("burst publish loop took %v — serialized through the publisher's own "+
				"verify queue (want < one %v window)", elapsed, window)
		}

		// The whole burst lands within ~one receive-side batch cycle (+ slack), not one
		// cycle per attestation.
		time.Sleep(2*window + time.Second)
		if n := len(got); n != burst {
			t.Fatalf("receiver got %d/%d attestations within 2 windows — burst still trickling",
				n, burst)
		}
	})
}

// gossipsub's PER-TOPIC validator concurrency cap (defaultValidateConcurrency = 1024,
// separate from the global throttle) silently and PERMANENTLY drops messages once 1024
// validations are in flight on one topic — markSeen runs before validation, so gossip
// recovery never re-delivers a throttled message. Validation-as-sleep parks the whole
// burst in the verifier, so a >1024 flood trips it (the n500 supernode 15% loss). Our
// registration must lift the cap: 1500 in-flight on one topic, none dropped.
func TestFloodBeyondTopicValidatorConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 2, 1)

		nodes := buildNodes(nw, 2)
		for _, nd := range nodes {
			// One long batch window so the whole burst is simultaneously in flight.
			nd.AttestationVerifyDelay = func() time.Duration { return 10 * time.Millisecond }
			nd.AttestationBatchWindow = 2 * time.Second
		}
		got := make(chan node.Received, 2048)
		nodes[1].OnReceive = func(r node.Received) { got <- r }

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)
		defer func() {
			for _, nd := range nodes {
				nd.Close()
			}
		}()
		topic := validator.FinalityAttestationTopic(0)
		for _, nd := range nodes {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
		}
		time.Sleep(time.Second)

		const burst = 1500 // > the library's per-topic 1024
		for v := range burst {
			msg := validator.MakeFinalityAttestation(0, 0, v, 0, 0, 0, -1,
				validator.FinalityAttestationSize)
			if err := nodes[0].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish %d: %v", v, err)
			}
		}
		time.Sleep(3 * 2 * time.Second) // a few windows: the whole backlog drains
		if n := len(got); n != burst {
			t.Fatalf("receiver got %d/%d — per-topic validator concurrency dropped the rest", n, burst)
		}
	})
}

// A BandwidthLogger installs the GossipSub bandwidth tracer: the node logs its RPC bytes per
// 100 ms window, by kind and by topic, and Close logs the last window.
func TestBandwidthLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 2, 1)

		nodes := buildNodes(nw, 2)
		var buf bytes.Buffer
		nodes[0].BandwidthLogger = slog.New(slog.NewJSONHandler(&buf, nil))
		got := make(chan node.Received, 1)
		nodes[1].OnReceive = func(r node.Received) { got <- r }

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)
		const size = 4096
		blk := validator.MakeBlock(0, 0, size)
		if err := nodes[0].Publish(ctx, blk.Topic, blk.Payload); err != nil {
			t.Fatalf("publish: %v", err)
		}
		<-got
		for _, nd := range nodes {
			nd.Close() // waits for the tracer's last write, so buf is safe to read
		}

		var windows int
		var sent, topicSent float64
		for line := range strings.Lines(buf.String()) {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("line %q: %v", line, err)
			}
			switch ev["msg"] {
			case "gossipsub bandwidth":
				windows++
				v, _ := ev["send_publish_bytes"].(float64)
				sent += v
			case "gossipsub topic bandwidth":
				if ev["topic"] == blk.Topic && ev["event"] == "send" {
					v, _ := ev["publish_bytes"].(float64)
					topicSent += v
				}
			}
		}
		if windows < 20 { // bringUp alone is 2 s
			t.Fatalf("%d bandwidth windows, want >= 20", windows)
		}
		if sent < size || topicSent < size {
			t.Fatalf("send publish bytes = %v, on %s = %v; want >= %d", sent, blk.Topic,
				topicSent, size)
		}
	})
}

// consensus-specs pq: a node ignores an aggregate whose bits an aggregate it has seen for the
// same (slot, committee) contains — a subset or an equal set — so it neither delivers nor
// forwards it. An aggregate with a bit no seen one holds passes, even if it is smaller, and so does
// one only the union of the seen ones covers.
func TestSupersetAggregatesIgnoresCoveredBits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 2, 1)
		nodes := buildNodes(nw, 2)
		nodes[1].SupersetAggregates = true
		got := make(chan node.Received, 8)
		nodes[1].OnReceive = func(r node.Received) { got <- r }
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)
		defer func() {
			for _, nd := range nodes {
				nd.Close()
			}
		}()
		topic := validator.FinalityAggregateTopic
		for _, nd := range nodes {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
		}
		time.Sleep(time.Second)

		for _, a := range []struct {
			origin int
			bits   byte
		}{{5, 0b0011}, {6, 0b0001}, {7, 0b0100}, {8, 0b0011}, {9, 0b0111}} {
			msg := validator.MakeFinalityAggregate(0, 1, a.origin, 8, 64, []byte{a.bits})
			if err := nodes[0].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish %d: %v", a.origin, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(time.Second)
		var origins []int
		for len(got) > 0 {
			origins = append(origins, (<-got).Origin)
		}
		if want := []int{5, 7, 9}; !slices.Equal(origins, want) {
			t.Fatalf("node 1 received aggregates from %v, want %v", origins, want)
		}
	})
}

func TestStartSmallD(t *testing.T) {
	for _, d := range [][3]int{{2, 2, 3}, {3, 2, 4}, {4, 3, 6}, {8, 6, 12}} {
		nw := newNetsim(t, 1, 0)
		nd := &node.Node{Num: 0, Host: nw.Host(0), Network: nw, D: d[0], DLow: d[1], DHigh: d[2]}
		if err := nd.Start(t.Context()); err != nil {
			t.Errorf("D=%d d_low=%d d_high=%d: %v", d[0], d[1], d[2], err)
		}
		nd.Close()
	}
}
