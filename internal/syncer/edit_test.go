package syncer

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

// The phone's file list edits a store by path, kept or streamed, and the
// other machine ends up with the same files.
func TestEditsByPathReachTheOtherMachine(t *testing.T) {
	old := scanInterval
	scanInterval = 50 * time.Millisecond
	defer func() { scanInterval = old }()

	for _, sync := range []string{"", config.SyncStream} {
		t.Run("sync="+sync, func(t *testing.T) {
			epA, epB := twoEndpoints(t)
			a := newNode(t, "a", "b", epA, epB, "", map[string]config.Store{"docs": {Group: "g"}})
			b := newNode(t, "b", "a", epB, epA, "", map[string]config.Store{"docs": {Group: "g", Sync: sync}})
			startNode(t, a)
			startNode(t, b)
			on := func(p string) string { return filepath.Join(a.root("docs"), p) }
			gone := func(p string) func() bool {
				return func() bool { _, err := os.Lstat(on(p)); return errors.Is(err, os.ErrNotExist) }
			}
			there := func(p string) func() bool { return func() bool { _, err := os.Lstat(on(p)); return err == nil } }

			for _, p := range []string{"one.txt", "Trip/a.jpg", "Trip/Day 1/b.jpg", "keep.txt"} {
				writeFile(t, on(p), "body of "+p, time.Now())
			}
			waitFor(t, testWait, "files on b", func() bool {
				for _, p := range []string{"one.txt", "Trip/a.jpg", "Trip/Day 1/b.jpg", "keep.txt"} {
					ent := b.store("docs").db.Get(p)
					if ent == nil || (sync == "" && !ent.Local) {
						return false
					}
				}
				return true
			})

			uid := os.Getuid()
			if err := b.eng.MakeDir("docs", uid, "New"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, testWait, "the new folder on a", there("New"))
			if err := b.eng.Move("docs", uid, "one.txt", "New/two.txt"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, testWait, "the renamed file on a", there("New/two.txt"))
			waitFor(t, testWait, "the old name gone on a", gone("one.txt"))
			if err := b.eng.Delete("docs", uid, "Trip"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, testWait, "the folder gone on a", gone("Trip"))
			if _, err := b.eng.Stat("docs", "Trip"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Trip on b after deleting it: %v", err)
			}
			if got, err := os.ReadFile(on("New/two.txt")); err != nil || string(got) != "body of one.txt" {
				t.Fatalf("moved file = %q, %v", got, err)
			}
			if !there("keep.txt")() {
				t.Fatal("a file nobody touched is gone")
			}

			if err := b.eng.Move("docs", uid, "keep.txt", "New/two.txt"); !errors.Is(err, os.ErrExist) {
				t.Fatalf("a rename onto a taken name = %v, want ErrExist", err)
			}
			for _, p := range []string{"", ".", "../x", "/etc/passwd", "New/../../x"} {
				if err := b.eng.Delete("docs", uid, p); err == nil {
					t.Fatalf("Delete(%q) was accepted", p)
				}
				if err := b.eng.MakeDir("docs", uid, p); err == nil {
					t.Fatalf("MakeDir(%q) was accepted", p)
				}
			}
		})
	}
}
