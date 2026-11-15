// A shared log of every edit window in a test, and offline checks of the safety properties over it.

package agora

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// WriteRecord is one edit window on one file, as seen by the node that held it.
type WriteRecord struct {
	Node, Path, Req string
	Epoch, Version  int
	Start, End      time.Time // the edit window, begin to end
	LeaseUntil      time.Time // zero when there is no lease info
}

// WriteLog collects records from every node in a test so they all land on one clock.
type WriteLog struct {
	mu      sync.Mutex
	records []WriteRecord
}

// Add appends r, and does nothing on a nil log so production can pass nil.
func (l *WriteLog) Add(r WriteRecord) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.records = append(l.records, r)
	l.mu.Unlock()
}

// snapshot returns a copy of the records so checkers can run without holding the lock.
func (l *WriteLog) snapshot() []WriteRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]WriteRecord(nil), l.records...)
}

// CheckSingleWriter reports two different nodes whose edit windows on one path overlap.
func (l *WriteLog) CheckSingleWriter() error {
	byPath := make(map[string][]WriteRecord)
	for _, r := range l.snapshot() {
		byPath[r.Path] = append(byPath[r.Path], r)
	}
	for path, rs := range byPath {
		sort.Slice(rs, func(i, j int) bool { return rs[i].Start.Before(rs[j].Start) })
		for i, a := range rs {
			// sorted by start, so only later records that start before a ends can overlap it
			for _, b := range rs[i+1:] {
				if b.Start.After(a.End) {
					break
				}
				if a.Node != b.Node {
					return fmt.Errorf("two writers on %s: %s (req %q) and %s (req %q) overlap", path, a.Node, a.Req, b.Node, b.Req)
				}
			}
		}
	}
	return nil
}

// CheckFenced reports a write that started after its node's lease ran out.
func (l *WriteLog) CheckFenced() error {
	for _, r := range l.snapshot() {
		if !r.LeaseUntil.IsZero() && r.Start.After(r.LeaseUntil) {
			return fmt.Errorf("%s wrote %s (req %q) %v after its lease ended", r.Node, r.Path, r.Req, r.Start.Sub(r.LeaseUntil))
		}
	}
	return nil
}

// CheckExactlyOnce reports a request id that was applied more than once.
func (l *WriteLog) CheckExactlyOnce() error {
	seen := make(map[string]WriteRecord)
	for _, r := range l.snapshot() {
		if r.Req == "" {
			continue
		}
		if first, ok := seen[r.Req]; ok {
			return fmt.Errorf("req %q applied twice: by %s on %s and by %s on %s", r.Req, first.Node, first.Path, r.Node, r.Path)
		}
		seen[r.Req] = r
	}
	return nil
}
