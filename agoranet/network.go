// An in-memory lossy network for tests, with drop, duplicate, delay, partition and kill.

package agoranet

import (
	"math/rand/v2"
	"sync"
	"time"
)

// recvBuffer is large so a slow receiver drops packets instead of blocking senders.
const recvBuffer = 1024

// Packet is one datagram as seen by the receiver.
type Packet struct {
	From string
	Data []byte
}

// Network connects endpoints by id and applies the fault settings to every packet.
// Drop, duplicate and delay only affect packets sent after a change; Kill and Partition also catch packets in flight.
type Network struct {
	mu       sync.Mutex
	eps      map[string]*Endpoint
	dead     map[string]bool
	group    map[string]int // nil when not partitioned
	drop     int
	dup      int
	maxDelay time.Duration
	sent     int64 // bytes handed to send, before any faults
}

// Endpoint is one node's attachment to the network.
type Endpoint struct {
	net    *Network
	id     string
	ch     chan Packet
	closed bool // guarded by net.mu
}

// NewNetwork returns a network with no faults.
func NewNetwork() *Network {
	return &Network{eps: make(map[string]*Endpoint), dead: make(map[string]bool)}
}

// Endpoint attaches a new endpoint under id, replacing any earlier one.
func (n *Network) Endpoint(id string) *Endpoint {
	n.mu.Lock()
	defer n.mu.Unlock()
	if old := n.eps[id]; old != nil {
		old.closeLocked()
	}
	e := &Endpoint{net: n, id: id, ch: make(chan Packet, recvBuffer)}
	n.eps[id] = e
	return e
}

// SetDropPercent sets the chance that a packet is lost.
func (n *Network) SetDropPercent(p int) {
	n.mu.Lock()
	n.drop = p
	n.mu.Unlock()
}

// SetDuplicatePercent sets the chance that a packet is delivered twice.
func (n *Network) SetDuplicatePercent(p int) {
	n.mu.Lock()
	n.dup = p
	n.mu.Unlock()
}

// SetMaxDelay delays each packet by a random time up to d, which also reorders.
func (n *Network) SetMaxDelay(d time.Duration) {
	n.mu.Lock()
	n.maxDelay = d
	n.mu.Unlock()
}

// Partition lets packets flow only between ids in the same group; unlisted ids are isolated.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = make(map[string]int)
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i
		}
	}
}

// Heal removes any partition.
func (n *Network) Heal() {
	n.mu.Lock()
	n.group = nil
	n.mu.Unlock()
}

// BytesSent returns how many bytes endpoints have sent, counting each broadcast copy.
func (n *Network) BytesSent() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sent
}

// Kill drops everything to and from id until Revive.
func (n *Network) Kill(id string) {
	n.mu.Lock()
	n.dead[id] = true
	n.mu.Unlock()
}

// Revive undoes Kill.
func (n *Network) Revive(id string) {
	n.mu.Lock()
	delete(n.dead, id)
	n.mu.Unlock()
}

// connectedLocked reports whether a packet can currently go from one id to another.
func (n *Network) connectedLocked(from, to string) bool {
	if n.dead[from] || n.dead[to] {
		return false
	}
	if n.group == nil {
		return true
	}
	gf, okf := n.group[from]
	gt, okt := n.group[to]
	return okf && okt && gf == gt
}

// send rolls drop, duplicate and delay for one packet and schedules its delivery.
func (n *Network) send(from, to string, data []byte) {
	n.mu.Lock()
	drop, dup, maxDelay := n.drop, n.dup, n.maxDelay
	n.sent += int64(len(data))
	n.mu.Unlock()
	if rand.IntN(100) < drop {
		return
	}
	copies := 1
	if rand.IntN(100) < dup {
		copies = 2
	}
	for range copies {
		// copy per delivery so neither the sender nor another receiver can alias it
		p := Packet{From: from, Data: append([]byte(nil), data...)}
		if maxDelay <= 0 {
			n.deliver(to, p)
			continue
		}
		time.AfterFunc(rand.N(maxDelay), func() { n.deliver(to, p) })
	}
}

// deliver hands p to the receiver if the link is still up, dropping it if the buffer is full.
func (n *Network) deliver(to string, p Packet) {
	n.mu.Lock()
	defer n.mu.Unlock()
	e := n.eps[to]
	if e == nil || e.closed || !n.connectedLocked(p.From, to) {
		return
	}
	select {
	case e.ch <- p:
	default:
	}
}

// Send fires data at one endpoint with no guarantee it arrives, like UDP.
func (e *Endpoint) Send(to string, data []byte) {
	if e.isClosed() {
		return
	}
	e.net.send(e.id, to, data)
}

// Broadcast sends data to every other endpoint, each copy facing faults on its own.
func (e *Endpoint) Broadcast(data []byte) {
	if e.isClosed() {
		return
	}
	n := e.net
	n.mu.Lock()
	var ids []string
	for id := range n.eps {
		if id != e.id {
			ids = append(ids, id)
		}
	}
	n.mu.Unlock()
	for _, id := range ids {
		n.send(e.id, id, data)
	}
}

// Recv returns the channel of incoming packets, closed when the endpoint closes.
func (e *Endpoint) Recv() <-chan Packet {
	return e.ch
}

// Close detaches the endpoint so it neither sends nor receives.
func (e *Endpoint) Close() {
	e.net.mu.Lock()
	defer e.net.mu.Unlock()
	e.closeLocked()
	if e.net.eps[e.id] == e {
		delete(e.net.eps, e.id)
	}
}

// closeLocked closes the receive channel once.
func (e *Endpoint) closeLocked() {
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
}

// isClosed reports whether Close has been called.
func (e *Endpoint) isClosed() bool {
	e.net.mu.Lock()
	defer e.net.mu.Unlock()
	return e.closed
}
