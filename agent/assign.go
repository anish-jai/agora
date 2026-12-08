// The room's plan: who owns which files at the split, by task instead of round robin. The lead agent
// writes PLAN.md in the orchestrator's dir, prose telling each specialist its job and one fenced block
// the split reads:
//
//	```agora
//	10.0.0.2:9001  store*.go
//	10.0.0.3:9000  handlers*.go  api/
//	```
//
// Each block line is a node and its patterns, one ending in / taking a whole folder and any other a
// path.Match glob. The first matching line wins and files no line takes, PLAN.md too, stay with the
// orchestrator as shared files. The plan is read when the split runs, by whichever node orchestrates by
// then, and a dead node's files go back to the orchestrator, which holds the plan, not to a specialist.

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agorarun"
)

// planFile is the plan's name in the orchestrator's dir.
const planFile = "PLAN.md"

// rule is one plan line, an owner and the files it takes.
type rule struct {
	owner    string
	patterns []string
}

// readPlan returns the rules of dir's PLAN.md and whether there is one at all.
func readPlan(dir string, room []string) ([]rule, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, planFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	rules, err := parsePlan(string(data), room)
	return rules, true, err
}

// parsePlan reads the lines of plan's agora block, skipping blank lines and # comments. Owners resolve
// like -room and must be in room.
func parsePlan(plan string, room []string) ([]rule, error) {
	var rules []rule
	in, found := false, false
	for i, text := range strings.Split(plan, "\n") {
		trimmed := strings.TrimSpace(text)
		switch {
		case !in && strings.HasPrefix(trimmed, "```agora"):
			in, found = true, true
			continue
		case in && strings.HasPrefix(trimmed, "```"):
			in = false
			continue
		case !in:
			continue
		}
		body, _, _ := strings.Cut(trimmed, "#")
		fields := strings.Fields(body)
		if len(fields) == 0 {
			continue
		}
		owner, err := agorarun.ParseRoom(fields[0])
		if err != nil || len(owner) != 1 || !slices.Contains(room, owner[0]) {
			return nil, fmt.Errorf("%s:%d: %q is not one node of the room %v", planFile, i+1, fields[0], room)
		}
		if len(fields) < 2 {
			return nil, fmt.Errorf("%s:%d: %s takes no files", planFile, i+1, fields[0])
		}
		for _, p := range fields[1:] {
			if _, err := path.Match(p, ""); err != nil {
				return nil, fmt.Errorf("%s:%d: bad pattern %q", planFile, i+1, p)
			}
		}
		rules = append(rules, rule{owner[0], fields[1:]})
	}
	if !found {
		return nil, fmt.Errorf("%s has no ```agora block saying who owns which files", planFile)
	}
	return rules, nil
}

// roomPolicy splits by dir's PLAN.md, round robin without one, and gives a dead node's files to self,
// which is the orchestrator whenever the policy runs.
func roomPolicy(self, dir string, room []string) *agora.Policy {
	p := agora.DefaultPolicy()
	roundRobin := p.Split
	p.Split = func(files, members []string) map[string]string {
		files = slices.DeleteFunc(files, skipped)
		rules, planned, err := readPlan(dir, room)
		if err != nil {
			// the API checks the plan before splitting, one broken since keeps every file here
			log.Printf("split: %v", err)
		}
		if !planned {
			return roundRobin(files, members)
		}
		roster := make(map[string]string)
		for _, f := range files {
			roster[f] = self
			if i := slices.IndexFunc(rules, func(r rule) bool { return takes(r, f) }); i >= 0 && slices.Contains(members, rules[i].owner) {
				roster[f] = rules[i].owner
			}
		}
		return roster
	}
	p.Reassign = func(string, []string) string { return self }
	return p
}

// takes reports whether one of r's patterns matches file.
func takes(r rule, file string) bool {
	return slices.ContainsFunc(r.patterns, func(p string) bool {
		if strings.HasSuffix(p, "/") {
			return strings.HasPrefix(file, p)
		}
		ok, _ := path.Match(p, file)
		return ok
	})
}

// skipped are the agent's own files in a node's dir, its instructions and hidden settings, never split.
func skipped(file string) bool {
	return file == "AGENTS.md" || file == "CLAUDE.md" || strings.HasPrefix(file, ".") || strings.Contains(file, "/.")
}
