// Property 5: a read never sees a partially written file.

package agora

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// version returns edit i's file contents, big enough that a torn write would be easy to catch.
func version(i int) string {
	return strings.Repeat(fmt.Sprintf("v%05d\n", i), 4000)
}

// isWhole reports whether data is exactly one complete version or the seed.
func isWhole(data, seed string) bool {
	if data == seed {
		return true
	}
	var i int
	if _, err := fmt.Sscanf(data, "v%05d\n", &i); err != nil {
		return false
	}
	return data == version(i)
}

// ownedBy returns some path in roster that owner owns.
func ownedBy(t testing.TB, roster map[string]string, owner string) string {
	for path, o := range roster {
		if o == owner {
			return path
		}
	}
	t.Fatalf("%s owns nothing in %v", owner, roster)
	return ""
}

// TestReadNeverPartial has the owner rewrite a file in a tight loop while a remote and a local reader hammer it.
func TestReadNeverPartial(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 1)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	seed := seedFiles[path]
	owner := r.nodes["p1"]
	full := filepath.Join(r.dirs["p1"], filepath.FromSlash(path))

	const edits = 200
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range []string{"o", "p1"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for reads := 0; ; reads++ {
				select {
				case <-stop:
					if reads == 0 {
						t.Errorf("%s never read", id)
					}
					return
				default:
				}
				data, err := r.nodes[id].Read(path)
				if err != nil {
					t.Errorf("%s read %s: %v", id, path, err)
					return
				}
				if !isWhole(string(data), seed) {
					t.Errorf("%s read a partial file of %d bytes", id, len(data))
					return
				}
			}
		}()
	}
	for i := range edits {
		if err := owner.BeginEdit(path); err != nil {
			t.Fatalf("begin edit %d: %v", i, err)
		}
		if err := os.WriteFile(full, []byte(version(i)), 0644); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if err := owner.EndEdit(path); err != nil {
			t.Fatalf("end edit %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()

	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("write log: %v", err)
	}
	if got := len(r.wlog.snapshot()); got != edits {
		t.Fatalf("write log has %d records, want %d", got, edits)
	}
}

// TestRemoteReadLossy checks a remote read retries through loss and returns the owner's latest contents.
func TestRemoteReadLossy(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 2)
	_, roster := r.splitAndWait()
	net.SetDropPercent(20)
	net.SetDuplicatePercent(10)
	net.SetMaxDelay(10 * time.Millisecond)

	for path, owner := range roster {
		if owner == "p1" {
			continue
		}
		data, err := r.nodes["p1"].Read(path)
		if err != nil || string(data) != seedFiles[path] {
			t.Fatalf("p1 read %s from %s: got %q, %v, want %q", path, owner, data, err, seedFiles[path])
		}
	}
	path := ownedBy(t, roster, "p2")
	if err := r.editOnce("p2", path, "edited\n"); err != nil {
		t.Fatalf("p2 edit %s: %v", path, err)
	}
	if data, err := r.nodes["p1"].Read(path); err != nil || string(data) != "edited\n" {
		t.Fatalf("p1 read %s after edit: got %q, %v, want \"edited\\n\"", path, data, err)
	}
	if err := r.nodes["p1"].BeginEdit(path); err != errNotOwner {
		t.Fatalf("p1 begin edit on %s, which p2 owns: got %v, want errNotOwner", path, err)
	}
}

// TestReadCachedIsStale checks ReadCached returns the last fetched copy until the next live Read refreshes it.
func TestReadCachedIsStale(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 1)
	version, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	o := r.nodes["o"]
	if _, _, err := o.ReadCached(path); err == nil {
		t.Fatalf("ReadCached of %s before any Read: got no error, want one", path)
	}
	if _, err := o.Read(path); err != nil {
		t.Fatalf("Read %s: %v", path, err)
	}
	editFile(t, r, "p1", path, "edited\n")

	got, v, err := o.ReadCached(path)
	if err != nil || string(got) != seedFiles[path] || v != version {
		t.Fatalf("ReadCached after owner edit: got %q v%d %v, want stale %q v%d", got, v, err, seedFiles[path], version)
	}
	if got, err := o.Read(path); err != nil || string(got) != "edited\n" {
		t.Fatalf("live Read after edit: got %q %v, want \"edited\\n\"", got, err)
	}
	if got, _, _ := o.ReadCached(path); string(got) != "edited\n" {
		t.Fatalf("ReadCached after live Read: got %q, want the refreshed copy", got)
	}
	if got, _, err := r.nodes["p1"].ReadCached(path); err != nil || string(got) != "edited\n" {
		t.Fatalf("owner's ReadCached of its own file: got %q %v, want current contents", got, err)
	}
}
