// Sanity tests for the fault settings of the test network.

package agoranet

import (
	"testing"
	"time"
)

// expectNone fails if e receives anything within a short wait.
func expectNone(t *testing.T, e *Endpoint, what string) {
	select {
	case p := <-e.Recv():
		t.Fatalf("%s: got packet %q from %s, want none", what, p.Data, p.From)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestDropAll checks that a 100% drop rate delivers nothing.
func TestDropAll(t *testing.T) {
	n := NewNetwork()
	a, b := n.Endpoint("a"), n.Endpoint("b")
	n.SetDropPercent(100)
	for range 20 {
		a.Send("b", []byte("hi"))
	}
	expectNone(t, b, "drop 100")
}

// TestPartition checks that packets cross only inside a group and flow again after Heal.
func TestPartition(t *testing.T) {
	n := NewNetwork()
	a, b, c := n.Endpoint("a"), n.Endpoint("b"), n.Endpoint("c")
	n.Partition([]string{"a", "b"}, []string{"c"})
	a.Send("c", []byte("x"))
	expectNone(t, c, "cross-group send")
	a.Send("b", []byte("y"))
	if p := <-b.Recv(); string(p.Data) != "y" || p.From != "a" {
		t.Fatalf("same-group send: got %q from %s, want \"y\" from a", p.Data, p.From)
	}
	n.Heal()
	a.Send("c", []byte("z"))
	if p := <-c.Recv(); string(p.Data) != "z" {
		t.Fatalf("after heal: got %q, want \"z\"", p.Data)
	}
}

// TestKillDropsInFlight checks that packets still delayed when their receiver dies are lost, and Revive restores the link.
func TestKillDropsInFlight(t *testing.T) {
	n := NewNetwork()
	a, b := n.Endpoint("a"), n.Endpoint("b")
	n.SetMaxDelay(200 * time.Millisecond)
	for range 100 {
		a.Send("b", []byte("late"))
	}
	n.Kill("b")
	// short delays can land before Kill under load, but without the kill check all 100 would arrive
	time.Sleep(300 * time.Millisecond)
	if got := len(b.Recv()); got >= 50 {
		t.Fatalf("killed receiver: %d of 100 delayed packets arrived, want most dropped", got)
	}
	for len(b.Recv()) > 0 {
		<-b.Recv()
	}
	n.Revive("b")
	n.SetMaxDelay(0)
	a.Send("b", []byte("back"))
	if p := <-b.Recv(); string(p.Data) != "back" {
		t.Fatalf("after revive: got %q, want \"back\"", p.Data)
	}
}

// TestDuplicateAndDelay checks that 100% duplicates deliver every packet twice even with delay on.
func TestDuplicateAndDelay(t *testing.T) {
	n := NewNetwork()
	a, b := n.Endpoint("a"), n.Endpoint("b")
	n.SetDuplicatePercent(100)
	n.SetMaxDelay(10 * time.Millisecond)
	for range 5 {
		a.Send("b", []byte("x"))
	}
	for i := range 10 {
		select {
		case <-b.Recv():
		case <-time.After(time.Second):
			t.Fatalf("got %d packets, want 10", i)
		}
	}
	expectNone(t, b, "after all duplicates")
}

// TestBytesSent checks the byte count covers each send and each broadcast copy, lost or not.
func TestBytesSent(t *testing.T) {
	n := NewNetwork()
	a := n.Endpoint("a")
	n.Endpoint("b")
	n.Endpoint("c")
	n.SetDropPercent(100)
	a.Send("b", []byte("four"))
	a.Broadcast([]byte("hi"))
	if got := n.BytesSent(); got != 8 {
		t.Fatalf("bytes sent: got %d, want 8", got)
	}
}
