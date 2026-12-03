package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sukunrt/go-waggle/woof"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/validator"
)

// On woof an aggregate reaches the subscribers with its fields intact. The topic is not in
// gossipsub, the pq superset rule holds, a slot past the run is refused, and the node logs the
// woof bytes and counters.
func TestWoofAggregates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const proofSize = 4096
		nw := newNetsim(t, 3, 2)
		nodes := buildNodes(nw, 3)
		var logs syncBuffer
		got := make([]chan node.Received, 3)
		for i, nd := range nodes {
			cfg := woof.DefaultConfig()
			cfg.GenesisTime = time.Now()
			nd.Woof = &node.WoofConfig{Protocol: cfg, ProofSize: proofSize,
				HeaderVerify: time.Millisecond, NumSlots: 3}
			nd.SupersetAggregates = true
			nd.BandwidthLogger = slog.New(slog.NewJSONHandler(&logs, nil)).With("node", i)
			got[i] = make(chan node.Received, 8)
			nd.OnReceive = func(r node.Received) { got[i] <- r }
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)

		topic := validator.AggregateTopic
		for _, nd := range nodes {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
			if slices.Contains(node.GossipsubTopics(nd), topic) {
				t.Fatalf("node %d joined %s in gossipsub", nd.Num, topic)
			}
		}
		time.Sleep(time.Second)

		publish := func(from, slot int, bits byte) {
			t.Helper()
			msg := validator.MakeAggregate(slot, 1, from, []byte{bits}, proofSize+500)
			if err := nodes[from].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
		expect := func(to, slot, origin int, bits byte) {
			t.Helper()
			var r node.Received
			select {
			case r = <-got[to]:
			case <-time.After(30 * time.Second):
				for _, nd := range nodes {
					t.Logf("node %d: %s", nd.Num, node.WoofStats(nd, topic))
				}
				t.Fatalf("node %d got no aggregate", to)
			}
			a, _ := r.Obj.(*pb.Aggregate)
			if r.Kind != node.KindAggregate || a == nil ||
				r.ID != (node.Identity{Slot: slot, Subnet: 1, Attester: origin, Origin: -1}) ||
				r.Origin != origin || !bytes.Equal(a.Bits, []byte{bits}) {
				t.Fatalf("node %d got %+v %+v", to, r, a)
			}
		}
		quiet := func() {
			t.Helper()
			time.Sleep(2 * time.Second)
			for i, c := range got {
				if len(c) > 0 {
					t.Fatalf("node %d got %+v", i, <-c)
				}
			}
		}

		publish(0, 0, 0b0011)
		expect(1, 0, 0, 0b0011)
		expect(2, 0, 0, 0b0011)
		quiet()
		publish(1, 0, 0b0001) // a subset of the first
		quiet()
		publish(2, 0, 0b0100)
		expect(0, 0, 2, 0b0100)
		expect(1, 0, 2, 0b0100)
		publish(0, 3, 0b0001) // past the run
		quiet()

		for _, nd := range nodes {
			nd.Close()
		}
		var chunks, completed int
		for line := range strings.Lines(logs.buf.String()) {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("line %q: %v", line, err)
			}
			if ev["node"] != 0.0 || ev["topic"] != topic {
				continue
			}
			switch ev["msg"] {
			case "woof topic bandwidth":
				if ev["event"] == "send" {
					for _, k := range []string{"chunk_bytes", "header_chunk_bytes"} {
						v, _ := ev[k].(float64)
						chunks += int(v)
					}
				}
			case "woof stats":
				v, _ := ev["completed"].(float64)
				completed += int(v)
			}
		}
		if chunks < proofSize || completed != 1 {
			t.Fatalf("node 0 logged %d chunk bytes sent and %d aggregates completed", chunks,
				completed)
		}
	})
}
