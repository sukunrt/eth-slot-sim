package node_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	"github.com/sukunrt/go-waggle/waggle"
)

// Waggle runs on the netsim hosts: one ObjectPieces message goes from host 0 to host 1.
func TestWaggleOnNetsimHosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetsim(t, 2, 1)
		const topicID = "waggle-test"
		topics := make([]*waggle.Topic, 2)
		for i := range 2 {
			w := waggle.NewWaggle()
			stop, err := libp2p.ConfigureHost(w, nw.Host(i))
			if err != nil {
				t.Fatalf("configure host %d: %v", i, err)
			}
			topic, err := w.NewTopic(topicID, 0, nil)
			if err != nil {
				t.Fatalf("new topic %d: %v", i, err)
			}
			if err := topic.Subscribe(); err != nil {
				t.Fatalf("subscribe %d: %v", i, err)
			}
			topics[i] = topic
			t.Cleanup(func() {
				topic.Close()
				stop()
				w.Close()
			})
		}

		h0, h1 := nw.Host(0), nw.Host(1)
		ai := peer.AddrInfo{ID: h1.ID(), Addrs: h1.Addrs()}
		if err := h0.Connect(context.Background(), ai); err != nil {
			t.Fatalf("connect: %v", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for !slices.Contains(topics[0].PeersWithCapacity(), h1.ID()) {
			if time.Now().After(deadline) {
				t.Fatal("host 1 never opened a receive stream to host 0")
			}
			time.Sleep(10 * time.Millisecond)
		}

		want := &pb.ObjectPieces{ObjectID: []byte("obj"), Pieces: []byte("payload")}
		topics[0].SendMessage(h1.ID(), want)
		timeout := time.AfterFunc(5*time.Second, topics[1].Close)
		defer timeout.Stop()
		from, got := topics[1].ReceiveMessage()
		if got == nil {
			t.Fatal("no message")
		}
		if from != h0.ID() || !bytes.Equal(got.ObjectID, want.ObjectID) ||
			!bytes.Equal(got.Pieces, want.Pieces) {
			t.Fatalf("got %v from %s, want %v from %s", got, from, want, h0.ID())
		}
	})
}
