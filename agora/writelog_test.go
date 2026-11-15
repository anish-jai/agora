// Tests for the write log property checkers on hand-built records.

package agora

import (
	"testing"
	"time"
)

// TestWriteLogCheckers runs each checker on one good and one bad log.
func TestWriteLogCheckers(t *testing.T) {
	t0 := time.Now()
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	tests := []struct {
		name    string
		records []WriteRecord
		check   func(*WriteLog) error
		wantErr bool
	}{
		{"handoff ok", []WriteRecord{
			{Node: "a", Path: "f", Start: at(0), End: at(10)},
			{Node: "b", Path: "f", Start: at(11), End: at(20)},
			{Node: "c", Path: "g", Start: at(5), End: at(15)},
		}, (*WriteLog).CheckSingleWriter, false},
		{"overlap", []WriteRecord{
			{Node: "a", Path: "f", Start: at(0), End: at(10)},
			{Node: "b", Path: "f", Start: at(5), End: at(20)},
		}, (*WriteLog).CheckSingleWriter, true},
		{"within lease", []WriteRecord{
			{Node: "a", Start: at(0), LeaseUntil: at(5)},
			{Node: "b", Start: at(9)},
		}, (*WriteLog).CheckFenced, false},
		{"after lease", []WriteRecord{
			{Node: "a", Start: at(6), LeaseUntil: at(5)},
		}, (*WriteLog).CheckFenced, true},
		{"distinct reqs", []WriteRecord{
			{Req: "a/1"}, {Req: "a/2"}, {}, {},
		}, (*WriteLog).CheckExactlyOnce, false},
		{"repeated req", []WriteRecord{
			{Req: "a/1"}, {Req: "a/1"},
		}, (*WriteLog).CheckExactlyOnce, true},
	}
	for _, tt := range tests {
		l := new(WriteLog)
		for _, r := range tt.records {
			l.Add(r)
		}
		if err := tt.check(l); (err != nil) != tt.wantErr {
			t.Fatalf("%s: got err %v, want error %v", tt.name, err, tt.wantErr)
		}
	}
	var nilLog *WriteLog
	nilLog.Add(WriteRecord{Node: "a"})
}
