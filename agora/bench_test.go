// Read latency across room sizes: one live read of a 10 KB file owned by another node.

package agora

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cmu440/agoranet"
)

// BenchmarkRead times remote Reads in rooms of 2 to 8 nodes, clean and at 1% drop.
func BenchmarkRead(b *testing.B) {
	const path = "bench.txt"
	data := strings.Repeat("x", 10*1024)
	for _, drop := range []int{0, 1} {
		for size := 2; size <= 8; size++ {
			b.Run(fmt.Sprintf("drop=%d/size=%d", drop, size), func(b *testing.B) {
				r := newTestRoom(b, agoranet.NewNetwork(), size-1)
				if err := os.WriteFile(filepath.Join(r.dirs["o"], path), []byte(data), 0644); err != nil {
					b.Fatalf("seeding %s: %v", path, err)
				}
				_, roster := r.splitAndWait()
				reader := r.ids[0]
				if roster[path] == reader {
					reader = r.ids[1]
				}
				// faults go on after the split so setup time stays out of the numbers
				r.net.SetDropPercent(drop)
				n := r.nodes[reader]
				b.ResetTimer()
				for range b.N {
					got, err := n.Read(path)
					if err != nil || len(got) != len(data) {
						b.Fatalf("%s reading %s from %s: %d bytes, %v", reader, path, roster[path], len(got), err)
					}
				}
			})
		}
	}
}
