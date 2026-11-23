// The default ownership policy: how files are split, edits reviewed and dead peers' files reassigned.

package agora

import (
	"slices"
	"strings"
)

// Policy holds the app's callbacks for the orchestrator's and owners' decisions.
type Policy struct {
	Split    func(files, members []string) map[string]string
	Review   func(path string, cur []byte, old, new string) bool
	Reassign func(path string, live []string) string
	// Shared lists files the split keeps on the orchestrator, like go.mod, for everyone to patch through it.
	Shared []string
}

// DefaultPolicy round-robins files, accepts any patch that still applies, and reassigns to the least loaded peer.
func DefaultPolicy() *Policy {
	return &Policy{
		Split: func(files, members []string) map[string]string {
			files, members = slices.Sorted(slices.Values(files)), slices.Sorted(slices.Values(members))
			roster := make(map[string]string)
			if len(members) == 0 {
				return roster
			}
			for i, f := range files {
				roster[f] = members[i%len(members)]
			}
			return roster
		},
		Review: func(path string, cur []byte, old, new string) bool {
			return strings.Contains(string(cur), old)
		},
		// the orchestrator passes live ordered by files owned, fewest first
		Reassign: func(path string, live []string) string {
			if len(live) == 0 {
				return ""
			}
			return live[0]
		},
	}
}
