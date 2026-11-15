// Timer settings for a room, all in milliseconds.

package agora

// Params holds the timers every node in a room runs on.
// The lease must end before the orchestrator can hand a file away, so LeaseMillis < DeadMillis + ReassignMillis.
type Params struct {
	// one per second keeps chatter low on a LAN and still notices a crash within a few seconds
	HeartbeatMillis int
	// three missed heartbeats, so a couple of drops in a row never mark a live peer dead
	DeadMillis int
	// wait this long after marking dead before reassigning, the peer may just be slow
	ReassignMillis int
	// a few heartbeats of slack so one lost ack doesn't stall edits, still under dead + reassign
	LeaseMillis int
	// long enough for a couple of retries on a lossy network before Read or RequestEdit gives up
	RequestMillis int
}

// NewParams returns a Params with the default timers.
func NewParams() *Params {
	return &Params{
		HeartbeatMillis: 1000,
		DeadMillis:      3000,
		ReassignMillis:  3000,
		LeaseMillis:     4000,
		RequestMillis:   2000,
	}
}
