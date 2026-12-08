// A real network for Agora: each message is one UDP datagram between laptops. The protocol already
// copes with lost, duplicated and reordered packets, so plain UDP is all it needs.

package agoraudp

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/anish-jai/agora/agoranet"
)

// MaxMessage is the largest message sent, a bigger one is dropped and counted. One datagram must stay
// under UDP's 64 KB, and rosters and checkpoints carry whole files.
const MaxMessage = 60 << 10

// Endpoint is one node's UDP socket, its node id is the address it listens on.
type Endpoint struct {
	conn    *net.UDPConn
	peers   []string
	recv    chan agoranet.Packet
	mu      sync.Mutex
	addrs   map[string]*net.UDPAddr // resolved ids, so Send skips the lookup after the first time
	dropped atomic.Int64
	sent    atomic.Int64
}

// Listen opens a socket on addr, an "ip:port" the other laptops can reach, port 0 picking a free one.
// Broadcast goes to peers, the room's addresses, since UDP broadcast is often blocked on campus Wi-Fi.
func Listen(addr string, peers []string) (*Endpoint, error) {
	local, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", local)
	if err != nil {
		return nil, err
	}
	// macOS caps a datagram at the send buffer, about 9 KB unless raised
	conn.SetWriteBuffer(1 << 16)
	conn.SetReadBuffer(1 << 20)
	e := &Endpoint{conn: conn, peers: peers, recv: make(chan agoranet.Packet, 1024), addrs: make(map[string]*net.UDPAddr)}
	go e.readLoop()
	return e, nil
}

// ID returns the address this endpoint listens on, the id its node runs under.
func (e *Endpoint) ID() string {
	return e.conn.LocalAddr().String()
}

// Send fires data at the node with id to, and like any UDP send it may be lost.
func (e *Endpoint) Send(to string, data []byte) {
	addr := e.resolve(to)
	if addr == nil || len(data) > MaxMessage {
		e.dropped.Add(1)
		return
	}
	// a failed write is one more lost packet, the protocol resends what matters
	e.sent.Add(int64(len(data)))
	e.conn.WriteToUDP(data, addr)
}

// BytesSent returns how many bytes this endpoint has sent, counting each broadcast copy, lost or not.
func (e *Endpoint) BytesSent() int64 {
	return e.sent.Load()
}

// resolve turns a node id into its address, nil if it isn't one.
func (e *Endpoint) resolve(id string) *net.UDPAddr {
	e.mu.Lock()
	defer e.mu.Unlock()
	addr, ok := e.addrs[id]
	if !ok {
		addr, _ = net.ResolveUDPAddr("udp", id)
		e.addrs[id] = addr
	}
	return addr
}

// Broadcast sends data to every peer but us.
func (e *Endpoint) Broadcast(data []byte) {
	for _, p := range e.peers {
		if p != e.ID() {
			e.Send(p, data)
		}
	}
}

// Recv returns the channel of incoming packets, closed when the endpoint closes.
func (e *Endpoint) Recv() <-chan agoranet.Packet {
	return e.recv
}

// Close shuts the socket, which ends the read loop and closes Recv.
func (e *Endpoint) Close() {
	e.conn.Close()
}

// Dropped returns how many messages were too big, unaddressable or arrived faster than the node read them.
func (e *Endpoint) Dropped() int64 {
	return e.dropped.Load()
}

// readLoop hands each datagram to Recv until the socket closes.
func (e *Endpoint) readLoop() {
	defer close(e.recv)
	buf := make([]byte, 1<<16)
	for {
		n, from, err := e.conn.ReadFromUDP(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			continue
		}
		p := agoranet.Packet{From: from.String(), Data: append([]byte(nil), buf[:n]...)}
		select {
		case e.recv <- p:
		default:
			// a node that can't keep up loses packets rather than stalling the socket
			e.dropped.Add(1)
		}
	}
}
