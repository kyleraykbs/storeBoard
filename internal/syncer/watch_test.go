package syncer

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

func (fs *StoreState) lastScanTime() time.Time {
	fs.metaMu.Lock()
	defer fs.metaMu.Unlock()
	return fs.lastScan
}

// With polling effectively off, a watched store still picks a change up
// within seconds - and leaves a change under an ignored directory alone.
func TestWatchedStoreScansOnChange(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inotify is Linux's")
	}
	n := newNode(t, "b", "a", "127.0.0.1:1", "127.0.0.1:2", "", map[string]config.Store{
		"docs": {Group: "g", Ignore: []string{"target/"}},
	})
	n.eng.scanEvery = time.Hour
	n.eng.rescanEvery = time.Hour
	n.eng.watching = true
	n.prepareAll()
	fs := n.store("docs")
	if err := os.MkdirAll(filepath.Join(fs.root, "target"), 0o755); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		n.eng.scanLoop(ctx, fs, 0)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		n.eng.Close()
	})
	waitFor(t, 5*time.Second, "the first scan", func() bool { return !fs.lastScanTime().IsZero() })

	writeFile(t, filepath.Join(fs.root, "target", "x.o"), "object", time.Now().Add(-time.Minute))
	writeFile(t, filepath.Join(fs.root, "notes", "a.txt"), "hello", time.Now().Add(-time.Minute))
	waitFor(t, 10*time.Second, "the watched change to be indexed", func() bool { return fs.db.Get("notes/a.txt") != nil })
	if fs.db.Get("target/x.o") != nil {
		t.Fatal("a file under an ignored directory was indexed")
	}
}
