// Wire format shared by every node in a room.

package agora

import "encoding/json"

// MsgType says which handler a message goes to.
type MsgType int

const (
	MsgHello MsgType = iota
	MsgJoin
	MsgWelcome
	MsgHeartbeat
	MsgHeartbeatAck
	MsgRoster
	MsgRead
	MsgReadReply
	MsgEdit
	MsgEditReply
	MsgCheckpoint
	MsgCheckpointAck
	MsgMirror
	MsgMirrorAck
	MsgTakeover
	MsgGrant
	MsgRelease
	MsgReleaseAck
	MsgHandover
	MsgNotice
	MsgNoticeAck
	MsgEscalate
)

// Message is the one flat packet type, each MsgType only fills the fields it needs.
type Message struct {
	Type        MsgType
	From        string
	Epoch       int               // orchestrator generation, an older orchestrator's messages are dropped
	Seq         int               // request id is (From, Seq), a takeover claim and its grants carry the claimed epoch
	Version     int               // roster version
	RosterEpoch int               // epoch a reported roster was published in, rosters order by epoch then version
	Roster      map[string]string // path -> owner
	Members     []string
	Cohort      []string // members at the first split
	Path        string
	Owner       string // whose checkpoint a mirror carries, or who a handover names as successor
	Data        []byte
	Files       map[string][]byte // roster handoff and checkpoints carry whole files
	Old         string            // exact patch: replace Old with New
	New         string
	Text        string // a notice
	OK          bool
	Reason      string
	LeaseMs     int // granted on MsgHeartbeatAck
}

// marshal converts a message to its wire representation.
func marshal(msg *Message) []byte {
	// a Message has no chans, funcs or non-string map keys, so encoding cannot fail
	buf, _ := json.Marshal(msg)
	return buf
}

// unmarshal parses a packet into a message.
func unmarshal(buf []byte) (*Message, error) {
	msg := new(Message)
	if err := json.Unmarshal(buf, msg); err != nil {
		return nil, err
	}
	return msg, nil
}
