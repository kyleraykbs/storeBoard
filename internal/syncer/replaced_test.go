package syncer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/internal/store"
)

// By default a copy is kept when another machine's change is about to
// replace a file, and only then.

func replacedNode(t *testing.T) *node {
	t.Helper()
	noRecentBlobWindow(t)
	old := displacedGrace
	displacedGrace = 0
	t.Cleanup(func() { displacedGrace = old })
	n := mkBackupNode(t, config.SyncLocal, "")
	n.eng.Close()
	n.cfg.Backup.Own = false
	n.eng = newEngine(t, n.cfg, n.log)
	n.prepareAll()
	return n
}

// edit changes a file here, as its person does.
func edit(t *testing.T, n *node, path, content string) string {
	t.Helper()
	fs := n.store("docs")
	abs := filepath.Join(fs.root, path)
	writeFile(t, abs, content, time.Now())
	if _, err := n.eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	sum, err := store.SumFile(abs)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

// arrive lands a newer version from machine a.
func arrive(t *testing.T, n *node, path, content string) string {
	t.Helper()
	fs := n.store("docs")
	blob := storeBytes(t, n.eng, content)
	var vv map[string]uint64
	if loc := fs.db.Get(path); loc != nil {
		vv = loc.VV
	}
	ent := &Entry{Path: path, Blob: blob, Size: int64(len(content)), MTime: time.Now().UnixNano(), Mode: 0o644,
		VV: MergeVV(vv, map[string]uint64{"a": uint64(time.Now().UnixNano())})}
	if err := n.eng.applyEntry(fs, ent); err != nil {
		t.Fatal(err)
	}
	return blob
}

// kept is the content of every version a copy is kept of, newest first; and
// it checks that the copies are really there after a collection.
func kept(t *testing.T, n *node, path string) []string {
	t.Helper()
	n.eng.pruneOnce(time.Now())
	n.eng.Collect()
	out := []string{}
	for _, v := range n.store("docs").hist.Versions(path) {
		if v.Loose {
			continue
		}
		b, err := os.ReadFile(n.eng.store.BlobPath(v.Blob))
		if err != nil {
			t.Fatalf("%s: a kept version has no bytes: %v", path, err)
		}
		out = append(out, string(b))
	}
	return out
}

func same(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: kept %q, want %q", what, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: kept %q, want %q", what, got, want)
		}
	}
}

func TestOwnChangesKeepNothing(t *testing.T) {
	n := replacedNode(t)
	first := edit(t, n, "app/target/a.o", "build one")
	edit(t, n, "app/target/a.o", "build two")
	edit(t, n, "app/target/a.o", "build three")
	same(t, "after three builds", kept(t, n, "app/target/a.o"))
	if n.eng.store.Has(first) {
		t.Fatal("a build's bytes were copied")
	}
	if err := os.Remove(filepath.Join(n.store("docs").root, "app/target/a.o")); err != nil {
		t.Fatal(err)
	}
	if _, err := n.eng.scan(n.store("docs"), true); err != nil {
		t.Fatal(err)
	}
	same(t, "after deleting it here", kept(t, n, "app/target/a.o"))
	if v := n.store("docs").hist.Versions("app/target/a.o"); len(v) != 0 {
		t.Fatalf("the log still names it: %+v", v)
	}
}

func TestAnArrivingChangeKeepsWhatItReplaces(t *testing.T) {
	n := replacedNode(t)
	edit(t, n, "note", "mine 1")
	edit(t, n, "note", "mine 2")
	arrive(t, n, "note", "theirs 1")
	same(t, "one arrived", kept(t, n, "note"), "mine 2")
	arrive(t, n, "note", "theirs 2")
	time.Sleep(time.Millisecond)
	// (Two replaced within the hour: the schedule keeps the last.)
	same(t, "two arrived", kept(t, n, "note"), "theirs 1")

	if vs, err := n.eng.Versions("docs", "note"); err != nil || len(vs.Versions) != 1 {
		t.Fatalf("listed %+v, %v: want the one that can be restored", vs.Versions, err)
	}

	// Changing it here again keeps nothing more, and loses nothing.
	edit(t, n, "note", "mine 3")
	edit(t, n, "note", "mine 4")
	same(t, "changed here again", kept(t, n, "note"), "theirs 1")

	// And all of it is the same after a restart, from the log.
	n.eng.Close()
	n.eng = newEngine(t, n.cfg, n.log)
	n.prepareAll()
	same(t, "after a restart", kept(t, n, "note"), "theirs 1")
	if got := readFile(t, filepath.Join(n.store("docs").root, "note")); got != "mine 4" {
		t.Fatalf("the file is %q", got)
	}
}

func TestAnArrivingDeletionKeepsTheFile(t *testing.T) {
	n := replacedNode(t)
	edit(t, n, "note", "mine")
	fs := n.store("docs")
	if err := n.eng.applyDelete(fs, fs.db.Get("note")); err != nil {
		t.Fatal(err)
	}
	same(t, "deleted elsewhere", kept(t, n, "note"), "mine")
	if _, err := n.eng.Restore("docs", os.Getuid(), "note", "", time.Time{}, ""); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(fs.root, "note")); got != "mine" {
		t.Fatalf("restored %q", got)
	}
}

// Content that comes back must not take the kept copy of it along.
func TestAnOldVersionComingBackStaysKept(t *testing.T) {
	n := replacedNode(t)
	edit(t, n, "note", "good")
	arrive(t, n, "note", "bad")
	same(t, "bad arrived", kept(t, n, "note"), "good")
	arrive(t, n, "other", "good")
	same(t, "the same bytes arrived as another file", kept(t, n, "note"), "good")
}

// A restore replaces a file too, and may be a mistake: what it replaced is
// kept, though nothing arrived.
func TestARestoreCanBeUndone(t *testing.T) {
	n := replacedNode(t)
	edit(t, n, "note", "old")
	arrive(t, n, "note", "new")
	edit(t, n, "note", "an hour of work")
	fs := n.store("docs")
	// With no version named, the last one a copy was kept of.
	if _, err := n.eng.Restore("docs", os.Getuid(), "note", "", time.Time{}, ""); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(fs.root, "note")); got != "old" {
		t.Fatalf("restored %q", got)
	}
	found := false
	for _, v := range fs.hist.Versions("note") {
		if !v.Loose && v.Size == int64(len("an hour of work")) && n.eng.store.Has(v.Blob) {
			found = true
			if _, err := n.eng.Restore("docs", os.Getuid(), "note", v.Blob, time.Time{}, ""); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if !found {
		t.Fatalf("what the restore replaced is gone: %+v", fs.hist.Versions("note"))
	}
	if got := readFile(t, filepath.Join(fs.root, "note")); got != "an hour of work" {
		t.Fatalf("undone to %q", got)
	}
}
