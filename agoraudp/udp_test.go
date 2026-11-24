// The UDP transport: delivery with the sender's address, broadcast to peers, the size limit and closing.

package agoraudp

import (
	"bytes"
	"testing"
	"time"
)

// listen opens an endpoint on a free localhost port.
func listen(t *testing.T, peers []string) *Endpoint {
	t.Helper()
	e, err := Listen("127.0.0.1:0", peers)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(e.Close)
	return e
}

// expect waits for one packet on e and checks who sent it and what it says.
func expect(t *testing.T, e *Endpoint, from string, data []byte) {
	t.Helper()
	select {
	case p := <-e.Recv():
		if p.From != from || !bytes.Equal(p.Data, data) {
			t.Fatalf("got %d bytes from %s, want %d bytes from %s", len(p.Data), p.From, len(data), from)
		}
	case <-time.After(time.Second):
		t.Fatalf("nothing arrived from %s", from)
	}
}

// TestUDPSendAndBroadcast sends between two endpoints and broadcasts to two peers.
func TestUDPSendAndBroadcast(t *testing.T) {
	b, c := listen(t, nil), listen(t, nil)
	a := listen(t, []string{b.ID(), c.ID()})
	a.Send(b.ID(), []byte("hi b"))
	expect(t, b, a.ID(), []byte("hi b"))
	b.Send(a.ID(), []byte("hi a"))
	expect(t, a, b.ID(), []byte("hi a"))
	a.Broadcast([]byte("everyone"))
	expect(t, b, a.ID(), []byte("everyone"))
	expect(t, c, a.ID(), []byte("everyone"))
}

// TestUDPSizeLimit checks the largest message gets through and one byte more is dropped and counted.
func TestUDPSizeLimit(t *testing.T) {
	a, b := listen(t, nil), listen(t, nil)
	big := bytes.Repeat([]byte("x"), MaxMessage)
	a.Send(b.ID(), big)
	expect(t, b, a.ID(), big)

	a.Send(b.ID(), append(big, 'x'))
	a.Send("not an address", []byte("x"))
	if got := a.Dropped(); got != 2 {
		t.Fatalf("dropped %d messages, want 2", got)
	}
	select {
	case p := <-b.Recv():
		t.Fatalf("an oversized message arrived, %d bytes", len(p.Data))
	case <-time.After(100 * time.Millisecond):
	}
}

// TestUDPCloseEndsRecv checks closing the endpoint closes its packet channel.
func TestUDPCloseEndsRecv(t *testing.T) {
	a := listen(t, nil)
	a.Close()
	select {
	case _, open := <-a.Recv():
		if open {
			t.Fatalf("got a packet after close")
		}
	case <-time.After(time.Second):
		t.Fatalf("Recv still open after close")
	}
}
