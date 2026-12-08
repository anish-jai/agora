// Property 1 and fencing: a partitioned owner stops writing before its file's new owner starts.

package agora

import (
	"fmt"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// TestPartitionedOwnerFenced cuts p2 off while it keeps editing, then lets the file's new owner edit it.
func TestPartitionedOwnerFenced(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	if err := r.editOnce("p2", path, "before\n"); err != nil {
		t.Fatalf("p2 edit before partition: %v", err)
	}

	r.net.Partition([]string{"o", "p1"}, []string{"p2"})
	fenced := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(fenced)
		for i := 0; ; i++ {
			select {
			case <-stop:
				t.Errorf("p2 was never fenced")
				return
			default:
			}
			err := r.editOnce("p2", path, fmt.Sprintf("stale %d\n", i))
			if err == errLeaseExpired {
				return
			}
			if err != nil {
				t.Errorf("p2 edit: %v", err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	var owner string
	waitFor(t, 2*time.Second, func() bool {
		owner = r.nodes["o"].Owner(path)
		return owner != "p2" && r.nodes[owner].Owner(path) == owner
	}, path+" reassigned away from p2")
	for i := range 5 {
		if err := r.editOnce(owner, path, fmt.Sprintf("fresh %d\n", i)); err != nil {
			t.Fatalf("new owner %s edit %d: %v", owner, i, err)
		}
	}
	close(stop)
	<-fenced
	// p2 still believes it owns the file, so every try after the lease must keep failing
	if err := r.nodes["p2"].BeginEdit(path); err != errLeaseExpired {
		t.Fatalf("p2 begin edit after fencing: got %v, want errLeaseExpired", err)
	}

	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("single writer: %v", err)
	}
	if err := r.wlog.CheckFenced(); err != nil {
		t.Fatalf("fenced: %v", err)
	}
	var lastOld, firstNew time.Time
	for _, rec := range r.wlog.snapshot() {
		if rec.Path != path {
			continue
		}
		if rec.Node == "p2" && rec.End.After(lastOld) {
			lastOld = rec.End
		}
		if rec.Node == owner && (firstNew.IsZero() || rec.Start.Before(firstNew)) {
			firstNew = rec.Start
		}
	}
	if !lastOld.Before(firstNew) {
		t.Fatalf("p2's last write ended at %v, not before %s's first write at %v", lastOld, owner, firstNew)
	}
}

// TestLeaseRenewsUnderLoss checks a healthy peer keeps editing across many lease periods on a lossy network.
func TestLeaseRenewsUnderLoss(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 1)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	net.SetDropPercent(10)
	net.SetDuplicatePercent(10)
	net.SetMaxDelay(10 * time.Millisecond)

	// about six lease periods
	deadline := time.Now().Add(time.Duration(6*r.params.LeaseMillis) * time.Millisecond)
	for i := 0; time.Now().Before(deadline); i++ {
		if err := r.editOnce("p1", path, fmt.Sprintf("edit %d\n", i)); err != nil {
			t.Fatalf("edit %d: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := r.wlog.CheckFenced(); err != nil {
		t.Fatalf("fenced: %v", err)
	}
}
