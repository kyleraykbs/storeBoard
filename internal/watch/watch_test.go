package watch

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func newTest(t *testing.T, root string, opt Options) *Watcher {
	t.Helper()
	if runtime.GOOS != "linux" && runtime.GOOS != "android" {
		t.Skip("inotify is Linux's")
	}
	if opt.Quiet == 0 {
		opt.Quiet = 50 * time.Millisecond
	}
	if opt.MaxDelay == 0 {
		opt.MaxDelay = 200 * time.Millisecond
	}
	w, err := New(root, opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

func fires(t *testing.T, w *Watcher, what string) {
	t.Helper()
	select {
	case <-w.C():
	case <-time.After(3 * time.Second):
		t.Fatalf("no signal after %s", what)
	}
}

func silent(t *testing.T, w *Watcher, what string) {
	t.Helper()
	select {
	case <-w.C():
		t.Fatalf("signalled after %s; want nothing", what)
	case <-time.After(400 * time.Millisecond):
	}
}

func TestSignalsChanges(t *testing.T) {
	root := t.TempDir()
	w := newTest(t, root, Options{})
	silent(t, w, "nothing happened")

	os.WriteFile(filepath.Join(root, "a.txt"), []byte("x"), 0o644)
	fires(t, w, "a create")

	// A new directory is watched, so a file made in it later still counts.
	os.MkdirAll(filepath.Join(root, "d", "e"), 0o755)
	fires(t, w, "a mkdir")
	os.WriteFile(filepath.Join(root, "d", "e", "deep.txt"), []byte("x"), 0o644)
	fires(t, w, "a write in a new directory")

	os.Rename(filepath.Join(root, "a.txt"), filepath.Join(root, "d", "b.txt"))
	fires(t, w, "a rename")
	os.Remove(filepath.Join(root, "d", "b.txt"))
	fires(t, w, "a delete")
	if !w.Healthy() {
		t.Fatalf("unhealthy: %v", w.Err())
	}
}

// A burst is one signal, not one per file.
func TestBurstIsOneSignal(t *testing.T) {
	root := t.TempDir()
	w := newTest(t, root, Options{})
	for i := range 200 {
		os.WriteFile(filepath.Join(root, "f"+string(rune('a'+i%26))+".txt"), []byte{byte(i)}, 0o644)
	}
	fires(t, w, "a burst")
	// On a machine too busy to write them in one go it may be a few.
	for n := 1; ; n++ {
		select {
		case <-w.C():
			if n == 10 {
				t.Fatal("200 files gave 10 signals or more")
			}
			continue
		case <-time.After(400 * time.Millisecond):
		}
		break
	}
}

func TestSkipped(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "target", "debug"), 0o755)
	w := newTest(t, root, Options{
		SkipDir:  func(rel string) bool { return filepath.Base(rel) == "target" },
		SkipName: func(name string) bool { return strings.HasPrefix(name, ".scratch") },
	})
	os.WriteFile(filepath.Join(root, "target", "debug", "x.o"), []byte("x"), 0o644)
	silent(t, w, "a write in a skipped directory")
	os.MkdirAll(filepath.Join(root, "sub", "target"), 0o755)
	fires(t, w, "making sub/")
	os.WriteFile(filepath.Join(root, "sub", "target", "y.o"), []byte("x"), 0o644)
	silent(t, w, "a write in a skipped directory made later")
	os.WriteFile(filepath.Join(root, ".scratch-1"), []byte("x"), 0o644)
	silent(t, w, "a skipped name")
}

// The root's own attributes change under every scan; that must not ask for
// another scan.
func TestRootAttributesAreNotAChange(t *testing.T) {
	root := t.TempDir()
	w := newTest(t, root, Options{})
	os.Chmod(root, 0o750)
	os.Chmod(root, 0o755)
	silent(t, w, "chmod of the root itself")
}

func TestClose(t *testing.T) {
	root := t.TempDir()
	w := newTest(t, root, Options{})
	if w.Watches() != 1 {
		t.Fatalf("watches = %d, want 1", w.Watches())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w.Close() // idempotent
}
