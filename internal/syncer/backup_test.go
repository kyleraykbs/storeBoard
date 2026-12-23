package syncer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/internal/store"
)

// midSlot is late in an hour: slots are fixed in time, so whether two
// versions share one depends on the clock.
var midSlot = time.Date(2026, 6, 15, 12, 55, 0, 0, time.UTC)

// The thinning schedule, as a table: hours inside a day, days inside a week,
// weeks inside a month, months inside a year, years beyond — and the newest
// version of every file, always. A version's age is how long ago it was
// replaced, which is when the next version was recorded.
func TestKeepMaskThinsBySchedule(t *testing.T) {
	now := midSlot
	at := func(age time.Duration) Version { return Version{Time: now.Add(-age).UnixNano()} }
	h := time.Hour
	d := 24 * h

	// Each version is replaced when the next one is recorded; the comment
	// says when that was, and what happens to the version on that line.
	versions := []Version{
		at(410 * d), // 0: replaced 400d ago: dropped (past 1y)
		at(400 * d), // 1: replaced 370d ago: dropped
		at(370 * d), // 2: replaced 300d ago: month bucket m10, kept
		at(300 * d), // 3: replaced 200d ago: m6, kept
		at(200 * d), // 4: replaced 80d ago: another month, kept
		at(80 * d),  // 5: replaced 40d ago: a month of its own, kept
		at(40 * d),  // 6: replaced 20d ago: w2, kept
		at(20 * d),  // 7: replaced 10d ago: w1, kept
		at(10 * d),  // 8: replaced 6d ago: d6, kept
		at(6 * d),   // 9: replaced 3d ago: d3, kept
		at(3 * d),   // 10: replaced 30h ago: d1, kept
		at(30 * h),  // 11: replaced 5h ago: h5, but 12 was replaced later in it
		at(5 * h),   // 12: replaced 5h ago: h5, kept
		at(5 * h),   // 13: replaced 1h ago: h1, kept
		at(1 * h),   // 14: replaced just now: h0, kept
		at(0),       // 15: the current version: always kept
	}
	mask := keepMask(versions, now, DefaultKeep)

	if !mask[len(versions)-1] {
		t.Fatal("the current version must always be kept")
	}
	if mask[0] || mask[1] {
		t.Fatal("versions replaced past the deadline must be dropped")
	}
	if mask[11] {
		t.Fatal("two versions replaced in the same hour bucket were both kept")
	}
	for i := 2; i < len(versions); i++ {
		if i != 11 && !mask[i] {
			t.Errorf("version %d (replaced %v ago) should be kept", i, time.Duration(now.UnixNano()-versions[min(i+1, len(versions)-1)].Time))
		}
	}
}

// The deadline is the one Kyle asked for: nothing sticks around past it,
// whatever the schedule would say - counted from when a version was
// replaced.
func TestKeepMaskHonoursTheDeadline(t *testing.T) {
	now := midSlot
	keep := 90 * 24 * time.Hour
	versions := []Version{
		{Time: now.Add(-120 * 24 * time.Hour).UnixNano()}, // replaced 100d ago
		{Time: now.Add(-100 * 24 * time.Hour).UnixNano()}, // replaced 89d ago
		{Time: now.Add(-89 * 24 * time.Hour).UnixNano()},  // current
	}
	mask := keepMask(versions, now, keep)
	if mask[0] {
		t.Fatal("a version replaced before the keep window survived")
	}
	if !mask[1] || !mask[2] {
		t.Fatal("versions inside the window were dropped")
	}
}

// A file untouched for longer than the window and then overwritten - a
// corrupted copy arriving from a peer - keeps its last good version: it was
// replaced just now, whenever it was written.
func TestKeepMaskKeepsTheVersionJustReplaced(t *testing.T) {
	now := midSlot
	vs := []Version{
		{Time: now.Add(-2 * 365 * 24 * time.Hour).UnixNano(), Blob: "good"},
		{Time: now.Add(-time.Minute).UnixNano(), Blob: "corrupt"},
	}
	if m := keepMask(vs, now, DefaultKeep); !m[0] || !m[1] {
		t.Fatalf("mask = %v, want both kept", m)
	}
	// Three edits within the hour: the one just replaced survives the
	// current version's hour; the earlier one is thinned.
	vs = []Version{
		{Time: now.Add(-50 * time.Minute).UnixNano(), Blob: "a"},
		{Time: now.Add(-30 * time.Minute).UnixNano(), Blob: "b"},
		{Time: now.Add(-10 * time.Minute).UnixNano(), Blob: "c"},
	}
	if m := keepMask(vs, now, DefaultKeep); m[0] || !m[1] || !m[2] {
		t.Fatalf("mask = %v, want [false true true]", m)
	}
	// A deletion takes no bucket: the version it removed keeps its own.
	vs = []Version{
		{Time: now.Add(-30 * time.Minute).UnixNano(), Blob: "a"},
		{Time: now.Add(-10 * time.Minute).UnixNano(), Blob: "a", Deleted: true},
	}
	if m := keepMask(vs, now, DefaultKeep); !m[0] || !m[1] {
		t.Fatalf("mask = %v, want both kept", m)
	}
}

// mkBackupNode builds a node whose engine was constructed with history on.
func mkBackupNode(t *testing.T, syncType, keep string) *node {
	t.Helper()
	n := newNode(t, "b", "a", "127.0.0.1:1", "127.0.0.1:2", "", map[string]config.Store{
		"docs": {Group: "g", Sync: syncType},
	})
	n.eng.Close()
	n.cfg.Backup = &config.Backup{Enable: true, Keep: keep, Own: true}
	n.eng = newEngine(t, n.cfg, n.log)
	n.prepareAll()
	return n
}

// The whole point of a version log: a file's history survives its changes and
// its deletion, and a restore brings any of it back.
func TestHistoryRestoreRoundTrip(t *testing.T) {
	n := mkBackupNode(t, config.SyncLocal, "")
	eng, fs := n.eng, n.store("docs")

	// v1, then v2: two versions, and the first is recoverable.
	writeFile(t, filepath.Join(fs.root, "note.txt"), "first", time.Now().Add(-2*time.Hour))
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	firstBlob, err := store.SumFile(filepath.Join(fs.root, "note.txt"))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(fs.root, "note.txt"), "second", time.Now())
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}

	versions := fs.hist.Versions("note.txt")
	if len(versions) != 2 {
		t.Fatalf("recorded %d versions, want 2: %+v", len(versions), versions)
	}

	if _, err := eng.Restore(fs.name, os.Getuid(), "note.txt", firstBlob, time.Time{}, ""); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := readFile(t, filepath.Join(fs.root, "note.txt")); got != "first" {
		t.Fatalf("content after restore = %q, want the first version", got)
	}
	if v := fs.hist.Versions("note.txt"); len(v) < 3 {
		t.Fatalf("restore did not add a version: %+v", v)
	}

	// Delete it, then restore: the deletion is recorded with the content it
	// removed, so a bare restore brings the file back.
	if err := os.Remove(filepath.Join(fs.root, "note.txt")); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	if got := fs.db.Get("note.txt"); got == nil || !got.Deleted {
		t.Fatalf("entry not tombstoned: %+v", got)
	}
	if _, err := eng.Restore(fs.name, os.Getuid(), "note.txt", "", time.Time{}, ""); err != nil {
		t.Fatalf("restore after delete: %v", err)
	}
	if got := readFile(t, filepath.Join(fs.root, "note.txt")); got != "first" {
		t.Fatalf("content after delete+restore = %q", got)
	}
	if e := fs.db.Get("note.txt"); e == nil || e.Deleted {
		t.Fatalf("restored entry still tombstoned: %+v", e)
	}

	// --to writes beside the store and leaves it alone.
	out := filepath.Join(t.TempDir(), "copy.txt")
	res, err := eng.Restore(fs.name, os.Getuid(), "note.txt", firstBlob, time.Time{}, out)
	if err != nil || !res.Copied {
		t.Fatalf("copy restore = %+v, %v", res, err)
	}
	if got := readFile(t, out); got != "first" {
		t.Fatalf("copied content = %q", got)
	}
	eng.Close()
}

// A scan that re-observes an unchanged file must not grow the log: the
// history records transitions, not passes.
func TestHistoryRecordsTransitionsOnly(t *testing.T) {
	n := mkBackupNode(t, config.SyncLocal, "")
	eng, fs := n.eng, n.store("docs")

	writeFile(t, filepath.Join(fs.root, "note.txt"), "steady", time.Now())
	for range 4 {
		if _, err := eng.scan(fs, true); err != nil {
			t.Fatal(err)
		}
	}
	if v := fs.hist.Versions("note.txt"); len(v) != 1 {
		t.Fatalf("recorded %d versions for one unchanged file: %+v", len(v), v)
	}
	eng.Close()
}

// Retention drops old versions from the log, and the collector then frees the
// content only if nothing else references it — never a journal's, never an
// orphan journal's, never something a peer may be mid-transfer with.
func TestCollectFreesOnlyUnreferencedContent(t *testing.T) {
	old := recentBlob
	recentBlob = 0
	defer func() { recentBlob = old }()

	n := mkBackupNode(t, config.SyncLocal, "1h")
	eng, fs := n.eng, n.store("docs")

	// Two versions; the older one aged past the window, with its content in
	// the store. (The current version is never dropped, however old.)
	writeFile(t, filepath.Join(fs.root, "old.txt"), "ancient", time.Now().Add(-10*time.Hour))
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	oldBlob, err := store.SumFile(filepath.Join(fs.root, "old.txt"))
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(fs.root, "old.txt"), "current", time.Now().Add(-9*time.Hour))
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	curBlob, err := store.SumFile(filepath.Join(fs.root, "old.txt"))
	if err != nil {
		t.Fatal(err)
	}
	// Age both recorded versions past the keep window.
	fs.hist.mu.Lock()
	vs := fs.hist.byPath["old.txt"]
	vs[0].Time = time.Now().Add(-9 * time.Hour).UnixNano()
	vs[1].Time = time.Now().Add(-8 * time.Hour).UnixNano()
	vs[0].Replaced = vs[1].Time
	fs.hist.byPath["old.txt"] = vs
	fs.hist.mu.Unlock()

	// A blob only an orphan journal references (a store's data outliving its
	// config entry) must survive.
	orphan := strings.Repeat("cd", 32)
	if err := writeFakeJournal(filepath.Join(eng.dataDir, "journal", "gone.ndjson"), "keep.txt", orphan); err != nil {
		t.Fatal(err)
	}
	if err := eng.store.Adopt(mkBlob(t, eng, "orphan bytes"), orphan); err != nil {
		t.Fatal(err)
	}

	eng.pruneOnce(time.Now())
	eng.Collect()

	if !eng.store.Has(orphan) {
		t.Fatal("collector freed a blob an orphan journal references")
	}
	// The superseded version left the history, and nothing else holds it.
	if eng.store.Has(oldBlob) {
		t.Fatal("collector kept the blob of a version retention dropped")
	}
	// The current version stays in the history, so its bytes stay too.
	if !eng.store.Has(curBlob) {
		t.Fatal("collector freed the current version's blob")
	}
	// And a blob nobody references is gone.
	stranded := strings.Repeat("ef", 32)
	if err := eng.store.Adopt(mkBlob(t, eng, "nobody wants this"), stranded); err != nil {
		t.Fatal(err)
	}
	if removed, _ := eng.Collect(); removed == 0 {
		t.Fatal("collector freed nothing, though a blob was unreferenced")
	}
	if eng.store.Has(stranded) {
		t.Fatal("unreferenced blob survived the collector")
	}
	eng.Close()
}

// mkBlob writes content into a temp file and returns its path, for adopting.
func mkBlob(t *testing.T, e *Engine, content string) string {
	t.Helper()
	f, err := e.store.Temp()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return f.Name()
}

// writeFakeJournal writes a minimal journal file referencing one blob.
func writeFakeJournal(path, entry, blob string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	line := `{"entry":{"path":"` + entry + `","blob":"` + blob + `","size":1,"mtime":1}}` + "\n"
	return os.WriteFile(path, []byte(line), 0o600)
}

// The deadline applies to what deletes left behind, too.
func TestTrashObeysTheDeadline(t *testing.T) {
	n := mkBackupNode(t, config.SyncLocal, "1h")
	eng, fs := n.eng, n.store("docs")

	// The deadline counts from the deletion, not from the file's own mtime:
	// a file written long ago and deleted just now has the whole window.
	trash := filepath.Join(eng.dataDir, "trash", fs.name)
	writeFile(t, filepath.Join(trash, "old.txt"), "written long ago", time.Now().Add(-2*time.Hour))

	eng.pruneOnce(time.Now())
	if !exists(filepath.Join(trash, "old.txt")) {
		t.Fatal("a freshly trashed file was dropped by its old mtime")
	}
	eng.pruneOnce(time.Now().Add(2 * time.Hour))
	if exists(filepath.Join(trash, "old.txt")) {
		t.Fatal("a trashed file past the deadline survived")
	}
	eng.Close()
}

// A machine that streams a store keeps no versions of it: the history
// belongs to whoever holds the content. This is what makes one group-level
// backup declaration correct on every machine.
func TestRemoteStoreIgnoresBackup(t *testing.T) {
	remote := mkBackupNode(t, config.SyncStream, "")
	if fs := remote.store("docs"); fs.hist != nil {
		t.Fatal("a streamed store kept a history")
	}
	remote.eng.Close()

	local := mkBackupNode(t, config.SyncLocal, "")
	if fs := local.store("docs"); fs.hist == nil {
		t.Fatal("a local store kept no history")
	}
	local.eng.Close()
}

// A version recorded after a prune must survive a restart. The prune renames
// a compacted file into place; appending through the old handle wrote to the
// unlinked inode.
func TestHistoryAppendsSurvivePrune(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.ndjson")
	h, err := OpenHistory(path, time.Hour*24*365)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	h.Record("a.txt", Version{Blob: strings.Repeat("a", 64), Size: 1, MTime: now.Add(-time.Hour).UnixNano(), Time: now.Add(-time.Hour).UnixNano()})
	h.Prune(now)
	h.Record("a.txt", Version{Blob: strings.Repeat("b", 64), Size: 1, MTime: now.UnixNano(), Time: now.UnixNano()})
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := OpenHistory(path, time.Hour*24*365)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if got := len(again.Versions("a.txt")); got != 2 {
		t.Fatalf("versions after reopen = %d, want 2", got)
	}
}

// unrecordedNode is a node holding photo.jpg from before history was turned
// on: the journal knows the file, the history has no version of it, and the
// content store holds no copy (the tree is the only one).
func unrecordedNode(t *testing.T) (*node, string) {
	t.Helper()
	n := mkNode(t, "b", "a", "127.0.0.1:1", "127.0.0.1:2")
	n.prepareAll()
	fs := n.store("docs")
	writeFile(t, filepath.Join(fs.root, "photo.jpg"), "the good photo", time.Now().Add(-2*365*24*time.Hour))
	if _, err := n.eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	n.eng.Close()
	n.cfg.Backup = &config.Backup{Enable: true}
	n.eng = newEngine(t, n.cfg, n.log)
	n.prepareAll()
	good := sumOfString("the good photo")
	fs = n.store("docs")
	if v := fs.hist.Versions("photo.jpg"); len(v) != 0 || n.eng.store.Has(good) {
		t.Fatalf("precondition: versions %+v, blob kept %v", v, n.eng.store.Has(good))
	}
	return n, good
}

// A peer overwriting a file the history never recorded - with a corrupted
// copy, say - leaves the version it replaced restorable, past the displaced
// grace and the collector.
func TestOverwriteKeepsAnUnrecordedVersion(t *testing.T) {
	oldRecent, oldGrace := recentBlob, displacedGrace
	recentBlob, displacedGrace = 0, 0
	defer func() { recentBlob, displacedGrace = oldRecent, oldGrace }()
	n, good := unrecordedNode(t)
	defer n.eng.Close()
	eng, fs := n.eng, n.store("docs")

	loc := fs.db.Get("photo.jpg")
	bad := storeBytes(t, eng, "corrupted bytes")
	upd := &Entry{Path: "photo.jpg", Blob: bad, Size: int64(len("corrupted bytes")), MTime: time.Now().UnixNano(), Mode: 0o644,
		VV: MergeVV(loc.VV, map[string]uint64{"a": 1})}
	if err := eng.applyEntry(fs, upd); err != nil {
		t.Fatal(err)
	}
	if v := fs.hist.Versions("photo.jpg"); len(v) != 2 || v[1].Blob != good || v[0].Blob != bad {
		t.Fatalf("versions = %+v, want the replaced one recorded before the new one", v)
	}
	eng.pruneOnce(time.Now())
	eng.Collect()
	if !eng.store.Has(good) {
		t.Fatal("the replaced version's bytes were collected")
	}
	if _, err := eng.Restore(fs.name, os.Getuid(), "photo.jpg", good, time.Time{}, ""); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := readFile(t, filepath.Join(fs.root, "photo.jpg")); got != "the good photo" {
		t.Fatalf("content after restore = %q", got)
	}
}

// A peer deleting a file the history never recorded leaves it restorable
// for the history's window, not just the trash's week.
func TestRemoteDeleteKeepsAnUnrecordedVersion(t *testing.T) {
	oldRecent := recentBlob
	recentBlob = 0
	defer func() { recentBlob = oldRecent }()
	n, good := unrecordedNode(t)
	defer n.eng.Close()
	eng, fs := n.eng, n.store("docs")

	if err := eng.applyDelete(fs, fs.db.Get("photo.jpg")); err != nil {
		t.Fatal(err)
	}
	gone := fs.db.Get("photo.jpg").clone()
	gone.Deleted = true
	_ = fs.db.Put(gone)
	fs.trashKeep = 7 * 24 * time.Hour           // trash.keep = "1w", as configured
	later := time.Now().Add(8 * 24 * time.Hour) // the trash has let go
	eng.pruneOnce(later)
	eng.Collect()
	if exists(filepath.Join(eng.dataDir, "trash", "docs", "photo.jpg")) {
		t.Fatal("trash past its window survived")
	}
	if !eng.store.Has(good) {
		t.Fatal("the deleted file's bytes were collected")
	}
	if _, err := eng.Restore(fs.name, os.Getuid(), "photo.jpg", "", time.Time{}, ""); err != nil {
		t.Fatalf("restore after delete: %v", err)
	}
	if got := readFile(t, filepath.Join(fs.root, "photo.jpg")); got != "the good photo" {
		t.Fatalf("content after restore = %q", got)
	}
}
