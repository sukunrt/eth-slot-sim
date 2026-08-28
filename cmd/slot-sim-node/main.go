// Command slot-sim-node is one beacon node for a Shadow run: a single real
// libp2p/QUIC host that dials the schedule's peer list, joins its topics, and runs its
// slot duties. Shadow launches N of these (one per host); all share Shadow's virtual
// clock, so each node logs publish/arrival events as JSON on stdout with absolute
// timestamps and the records are reassembled afterward by (slot, origin). The whole
// scenario rides schedule.json — the binary takes only its own node number and that file's
// path, and the node lifecycle itself is driver.RunNode, shared with the simnet backend.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/host"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/quic-go/quic-go"
	"go.uber.org/fx"

	"github.com/ethp2p/slot-sim/driver"
	"github.com/ethp2p/slot-sim/metrics"
	"github.com/ethp2p/slot-sim/node"
	"github.com/ethp2p/slot-sim/schedule"
)

const listenPort = 8000

func main() {
	// Capture the start instant first: runStart = programStart + startup must be
	// identical on every host, which holds because Shadow starts all hosts at
	// sim-time 0 (so time.Now() here is the same on each).
	programStart := time.Now()

	nodeNum := flag.Int("node-num", 0, "this node's number")
	schedulePath := flag.String("schedule", "", "path to schedule.json (the whole scenario)")
	flag.Parse()

	a, err := schedule.Load(*schedulePath)
	if err != nil {
		log.Fatalf("load schedule %s: %v", *schedulePath, err)
	}
	tracer := metrics.NewSlogTracer(slog.NewJSONHandler(os.Stdout, nil))
	be := &shadowBackend{h: newShadowHost(*nodeNum)}
	if err := driver.RunNode(context.Background(), be, tracer, a, *nodeNum, programStart); err != nil {
		log.Fatalf("run node %d: %v", *nodeNum, err)
	}
}

// shadowBackend adapts this process's one real host to driver.Backend. A Shadow process
// hosts exactly one node, so Host ignores its argument.
type shadowBackend struct {
	shadowNetwork
	h host.Host
}

func (b *shadowBackend) Host(int) host.Host { return b.h }

// shadowNetwork implements node.Network for Shadow: peer addresses are resolved
// by the "node<N>" hostname convention via DNS.
type shadowNetwork struct{}

func (s *shadowNetwork) PeerAddr(nodeNum int) ma.Multiaddr {
	hostname := fmt.Sprintf("node%d", nodeNum)
	addrs, err := net.LookupHost(hostname)
	if err != nil || len(addrs) == 0 {
		log.Fatalf("resolve %s: %v", hostname, err)
	}
	maddr, err := ma.NewMultiaddr(fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", addrs[0], listenPort))
	if err != nil {
		log.Fatalf("multiaddr for %s: %v", hostname, err)
	}
	return maddr
}

// newShadowHost builds a real libp2p/QUIC host bound to this host's IP, with the
// Shadow-specific packet-conn plumbing (serialized writes + source-IP override).
func newShadowHost(nodeNum int) host.Host {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: listenPort})
	if err != nil {
		log.Fatalf("listen udp: %v", err)
	}
	sconn := newShadowUDPConn(conn)
	maddr := ma.StringCast(fmt.Sprintf("/ip4/0.0.0.0/udp/%d/quic-v1", listenPort))
	h, err := libp2p.New(
		quicWithPacketConn(sconn),
		libp2p.Identity(node.NodePrivateKey(nodeNum)),
		libp2p.ListenAddrs(maddr),
		libp2p.Transport(libp2pquic.NewTransport),
		libp2p.ResourceManager(&libp2pnet.NullResourceManager{}),
		libp2p.ConnectionManager(&connmgr.NullConnMgr{}),
		libp2p.ForceReachabilityPublic(),
	)
	if err != nil {
		log.Fatalf("create host: %v", err)
	}
	return h
}

// shadowUDPConn serializes UDP writes, which Shadow's network stack requires.
type shadowUDPConn struct {
	net.PacketConn
	ch chan struct{}
}

func newShadowUDPConn(pc net.PacketConn) *shadowUDPConn {
	return &shadowUDPConn{PacketConn: pc, ch: make(chan struct{}, 1)}
}

func (s *shadowUDPConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	s.ch <- struct{}{}
	defer func() { <-s.ch }()
	return s.PacketConn.WriteTo(p, addr)
}

// sourceIPSelector pins QUIC's source IP to this host's address under Shadow.
type sourceIPSelector struct {
	ip atomic.Pointer[net.IP]
}

func (m *sourceIPSelector) PreferredSourceIPForDestination(_ *net.UDPAddr) (net.IP, error) {
	return *m.ip.Load(), nil
}

// quicWithPacketConn wires the pre-created Shadow packet conn into libp2p's QUIC
// reuse manager (Shadow won't let libp2p open its own UDP socket).
func quicWithPacketConn(conn net.PacketConn) libp2p.Option {
	ca := conn.LocalAddr().(*net.UDPAddr)
	sel := &sourceIPSelector{}
	sel.ip.Store(&ca.IP)
	reuseOpts := []quicreuse.Option{
		quicreuse.OverrideSourceIPSelector(func() (quicreuse.SourceIPSelector, error) {
			return sel, nil
		}),
		quicreuse.OverrideListenUDP(func(_ string, address *net.UDPAddr) (net.PacketConn, error) {
			if ca.IP.Equal(address.IP) && ca.Port == address.Port {
				return conn, nil
			}
			return nil, fmt.Errorf("invalid listen address: %s, wanted: %s", address, ca)
		}),
	}
	return libp2p.QUICReuse(
		func(l fx.Lifecycle, resetKey quic.StatelessResetKey, tokenKey quic.TokenGeneratorKey, opts ...quicreuse.Option) (*quicreuse.ConnManager, error) {
			cm, err := quicreuse.NewConnManager(resetKey, tokenKey, opts...)
			if err != nil {
				return nil, err
			}
			l.Append(fx.StopHook(func() error { return cm.Close() }))
			return cm, nil
		}, reuseOpts...)
}
