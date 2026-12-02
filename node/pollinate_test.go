package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sukunrt/go-waggle/pollinate"

	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/pb"
	"github.com/ethp2p/slot-sim/validator"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// On Pollinate an attestation reaches the subscribers with its fields intact, also from a node
// that only joined the subnet. The topic is not in gossipsub, a pruned slot is refused, and the
// node logs the Pollinate bytes and counters.
func TestPollinateAttestations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 3, 2)
		nodes := buildNodes(nw, 3)
		var logs syncBuffer
		got := make([]chan node.Received, 3)
		for i, nd := range nodes {
			cfg := pollinate.DefaultConfig()
			cfg.SignatureSize = 64
			nd.Pollinate = &node.PollinateConfig{Protocol: cfg, CommitteeSize: 4, NumSlots: 3}
			nd.BandwidthLogger = slog.New(slog.NewJSONHandler(&logs, nil)).With("node", i)
			got[i] = make(chan node.Received, 8)
			nd.OnReceive = func(r node.Received) { got[i] <- r }
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		bringUp(t, ctx, nodes, nw)

		topic := validator.AttestationTopic(0)
		if err := nodes[0].Join(topic); err != nil {
			t.Fatalf("join: %v", err)
		}
		for _, nd := range nodes[1:] {
			if err := nd.Subscribe(topic); err != nil {
				t.Fatalf("subscribe %d: %v", nd.Num, err)
			}
		}
		for _, nd := range nodes {
			if slices.Contains(node.GossipsubTopics(nd), topic) {
				t.Fatalf("node %d joined %s in gossipsub", nd.Num, topic)
			}
		}
		time.Sleep(time.Second)

		publish := func(from, slot, val, pos, voted int) {
			t.Helper()
			msg := validator.MakeAttestation(slot, 0, val, from, pos, voted, 200)
			if err := nodes[from].Publish(ctx, topic, msg.Payload); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
		expect := func(to, slot, val, origin, pos int, voted uint32) {
			t.Helper()
			r := <-got[to]
			a, _ := r.Obj.(*pb.Attestation)
			if r.Kind != node.KindAttestation || a == nil ||
				r.ID != (node.Identity{Slot: slot, Subnet: 0, Attester: val, Origin: origin}) ||
				r.Origin != origin || a.Position != uint32(pos) || a.VotedOrigin != voted {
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

		publish(0, 1, 7, 3, 5)
		expect(1, 1, 7, 0, 3, 5)
		expect(2, 1, 7, 0, 3, 5)
		publish(1, 1, 9, 2, -1)
		expect(2, 1, 9, 1, 2, validator.PriorHead)
		quiet() // node 0 only joined

		for _, nd := range nodes {
			nd.PruneAttestations(2)
		}
		publish(0, 1, 8, 1, 5) // pruned
		publish(0, 3, 8, 1, 5) // past the run
		quiet()
		publish(0, 2, 8, 1, 5)
		expect(1, 2, 8, 0, 1, 5)
		expect(2, 2, 8, 0, 1, 5)

		for _, nd := range nodes {
			nd.Close()
		}
		var pieces, published int
		for line := range strings.Lines(logs.buf.String()) {
			var ev map[string]any
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("line %q: %v", line, err)
			}
			if ev["node"] != 0.0 || ev["topic"] != topic {
				continue
			}
			switch ev["msg"] {
			case "pollinate topic bandwidth":
				if ev["event"] == "send" {
					v, _ := ev["pieces_bytes"].(float64)
					pieces += int(v)
				}
			case "pollinate stats":
				v, _ := ev["pieces_published"].(float64)
				published += int(v)
			}
		}
		if pieces < 2*(8+64) || published < 2 {
			t.Fatalf("node 0 logged %d piece bytes sent and %d pieces published", pieces,
				published)
		}
	})
}
