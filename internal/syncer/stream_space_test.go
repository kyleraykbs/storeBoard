package syncer

import (
	"testing"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

// The files of a streamed store are elsewhere: `df` must not show the disk
// below as used by it, once more for every store.
func TestStreamedStoreUsesOnlyWhatIsQueued(t *testing.T) {
	n := newNode(t, "a", "b", "127.0.0.1:1", "127.0.0.1:2", "", map[string]config.Store{"docs": {Group: "g", Sync: config.SyncStream}})
	t.Cleanup(n.eng.Close)
	fs := n.store("docs")
	if total, free := n.eng.streamSpace(fs); free == 0 || total != free {
		t.Fatalf("nothing queued: total %d, free %d, want the same", total, free)
	}
	fs.queueMu.Lock()
	fs.queuedBytes = 5 << 20
	fs.queueMu.Unlock()
	if total, free := n.eng.streamSpace(fs); total-free != 5<<20 {
		t.Fatalf("used = %d, want the 5 MiB queued", total-free)
	}
}
