package node

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pollinate"
	"github.com/sukunrt/go-waggle/woof"
)

// waggleTraffic logs the waggle bytes by protocol, topic, direction and kind every 100 ms, in
// the shape of the gossipsub topic bandwidth lines: "pollinate topic bandwidth" and "woof topic
// bandwidth".
type waggleTraffic struct {
	log  *slog.Logger
	stop chan struct{}
	done chan struct{}

	mu   sync.Mutex
	win  map[trafficKey]map[string]int64
	last time.Time
}

type trafficKey struct {
	proto, topic string
	sent         bool
}

// woofKinds are the woof kinds as log fields.
var woofKinds = [woof.NumKinds]string{"metadata", "chunk", "header_chunk"}

func newWaggleTraffic(log *slog.Logger) *waggleTraffic {
	t := &waggleTraffic{log: log, stop: make(chan struct{}), done: make(chan struct{}),
		win: map[trafficKey]map[string]int64{}, last: time.Now()}
	go t.run()
	return t
}

func (t *waggleTraffic) add(k trafficKey, kind string, size int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	w := t.win[k]
	if w == nil {
		w = map[string]int64{}
		t.win[k] = w
	}
	w[kind] += int64(size)
}

func (t *waggleTraffic) pollinateCounter(topic string) func(bool, peer.ID, pollinate.Kind, int) {
	return func(sent bool, _ peer.ID, kind pollinate.Kind, size int) {
		t.add(trafficKey{"pollinate", topic, sent}, kind.String(), size)
	}
}

func (t *waggleTraffic) woofCounter(topic string) func(bool, peer.ID, woof.AggregateID,
	woof.Kind, int) {
	return func(sent bool, _ peer.ID, _ woof.AggregateID, kind woof.Kind, size int) {
		t.add(trafficKey{"woof", topic, sent}, woofKinds[kind], size)
	}
}

func (t *waggleTraffic) run() {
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

func (t *waggleTraffic) close() {
	close(t.stop)
	<-t.done
}

func (t *waggleTraffic) flush(final bool) {
	t.mu.Lock()
	win := t.win
	t.win = map[trafficKey]map[string]int64{}
	now := time.Now()
	elapsed := now.Sub(t.last)
	t.last = now
	t.mu.Unlock()
	keys := slices.SortedFunc(maps.Keys(win), func(a, b trafficKey) int {
		return cmp.Or(strings.Compare(a.proto, b.proto), strings.Compare(a.topic, b.topic),
			boolInt(a.sent)-boolInt(b.sent))
	})
	for _, k := range keys {
		event := "recv"
		if k.sent {
			event = "send"
		}
		attrs := []slog.Attr{slog.String("topic", k.topic), slog.String("event", event),
			slog.Float64("interval_ms", float64(elapsed)/float64(time.Millisecond))}
		var total int64
		for _, kind := range slices.Sorted(maps.Keys(win[k])) {
			b := win[k][kind]
			attrs = append(attrs, slog.Int64(kind+"_bytes", b))
			total += b
		}
		attrs = append(attrs, slog.Int64("bytes", total))
		if final {
			attrs = append(attrs, slog.Bool("final", true))
		}
		t.log.LogAttrs(context.Background(), slog.LevelInfo, k.proto+" topic bandwidth",
			attrs...)
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
