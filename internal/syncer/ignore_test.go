package syncer

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

func unsafeData(s string) *byte { return unsafe.StringData(s) }

func ignoreNode(t *testing.T, patterns []string) *node {
	t.Helper()
	return newNode(t, "b", "a", "127.0.0.1:1", "127.0.0.1:2", "", map[string]config.Store{
		"docs": {Group: "g", Ignore: patterns},
	})
}

// An ignored path is never indexed, and an ignored directory is not walked.
func TestIgnoredPathsAreNotIndexed(t *testing.T) {
	n := ignoreNode(t, []string{"target/", "*.pyc"})
	defer n.eng.Close()
	n.prepareAll()
	eng, fs := n.eng, n.store("docs")
	old := time.Now().Add(-time.Hour)
	writeFile(t, filepath.Join(fs.root, "src", "main.rs"), "fn main() {}", old)
	writeFile(t, filepath.Join(fs.root, "target", "debug", "main.o"), "object", old)
	writeFile(t, filepath.Join(fs.root, "app", "target", "x"), "nested", old)
	writeFile(t, filepath.Join(fs.root, "py", "m.pyc"), "bytecode", old)
	writeFile(t, filepath.Join(fs.root, "py", "m.py"), "print()", old)
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	for _, keep := range []string{"src/main.rs", "py/m.py"} {
		if fs.db.Get(keep) == nil {
			t.Errorf("%s was not indexed", keep)
		}
	}
	for _, ent := range fs.db.All() {
		if strings.Contains(ent.Path, "target") || strings.HasSuffix(ent.Path, ".pyc") {
			t.Errorf("ignored path indexed: %+v", ent)
		}
	}
}

// Ignoring what is already in the journal drops it without a tombstone, so
// no peer is told to delete its copy, and the files stay on disk.
func TestAddingIgnoreDropsEntriesWithoutTombstones(t *testing.T) {
	n := ignoreNode(t, nil)
	n.prepareAll()
	eng, fs := n.eng, n.store("docs")
	old := time.Now().Add(-time.Hour)
	obj := filepath.Join(fs.root, "target", "main.o")
	writeFile(t, filepath.Join(fs.root, "main.rs"), "fn main() {}", old)
	writeFile(t, obj, "object", old)
	if _, err := eng.scan(fs, true); err != nil {
		t.Fatal(err)
	}
	if fs.db.Get("target/main.o") == nil {
		t.Fatal("setup: target/main.o was not indexed")
	}
	n.eng.Close()

	cfg := *n.cfg
	cfg.StoreTree = map[string]config.Store{"docs": {Group: "g", Ignore: []string{"target/"}}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	eng2 := newEngine(t, &cfg, n.log)
	defer eng2.Close()
	fs2 := eng2.byName["docs"]
	if ent := fs2.db.Get("target/main.o"); ent != nil {
		t.Fatalf("ignored entry still in the journal: %+v", ent)
	}
	if fs2.db.Get("main.rs") == nil {
		t.Fatal("a kept entry was dropped")
	}
	changed, err := eng2.scan(fs2, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range changed {
		if ent.Path == "target/main.o" || ent.Deleted {
			t.Fatalf("scan after ignoring changed %+v; want nothing sent for an ignored path", ent)
		}
	}
	if _, err := os.Stat(obj); err != nil {
		t.Fatalf("ignored file must stay on disk: %v", err)
	}
	// The journal refuses an ignored path whichever way it arrives.
	if err := fs2.db.Put(&Entry{Path: "target/new.o", Blob: strings.Repeat("a", 64), VV: map[string]uint64{"b": 99}}); err != nil {
		t.Fatal(err)
	}
	if fs2.db.Get("target/new.o") != nil {
		t.Fatal("journal recorded an ignored path")
	}
}

// A peer's entry under an ignored path is neither recorded nor fetched.
func TestIgnoredRemoteEntryIsNotApplied(t *testing.T) {
	n := ignoreNode(t, []string{"node_modules"})
	defer n.eng.Close()
	n.prepareAll()
	eng, fs := n.eng, n.store("docs")
	eng.mu.Lock()
	eng.sends["a"] = &capSender{}
	eng.mu.Unlock()
	sum := strings.Repeat("b", 64)
	eng.handleIndex("a", &frame{Type: "index", Store: "docs", Entries: []*Entry{
		{Path: "web/node_modules/pkg/index.js", Blob: sum, Size: 3, MTime: 1, VV: map[string]uint64{"a": 1}},
	}})
	if fs.db.Get("web/node_modules/pkg/index.js") != nil {
		t.Fatal("ignored remote entry recorded")
	}
	if eng.isWanted("docs", "web/node_modules/pkg/index.js") {
		t.Fatal("ignored remote entry fetched")
	}
}

func TestIgnoreConfigValidation(t *testing.T) {
	n := ignoreNode(t, nil)
	defer n.eng.Close()
	cfg := *n.cfg
	cfg.StoreTree = map[string]config.Store{"docs": {Group: "g", Ignore: []string{"**/target"}}}
	if err := cfg.Validate(); err == nil {
		t.Fatal("an unsupported pattern passed validation")
	}
}

// Ignoring a path drops its history and keeps no new versions of it.
func TestIgnoreDropsHistory(t *testing.T) {
	p := filepath.Join(t.TempDir(), "h.ndjson")
	h, err := OpenHistory(p, time.Hour*24*365)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixNano()
	h.Record("src/main.rs", Version{Time: now, Blob: strings.Repeat("a", 64), Size: 1})
	h.Record("target/debug/main.o", Version{Time: now, Blob: strings.Repeat("b", 64), Size: 1})
	n, err := h.Skip(func(p string) bool { return strings.HasPrefix(p, "target/") })
	if err != nil || n != 1 {
		t.Fatalf("Skip = %d, %v; want 1 version dropped", n, err)
	}
	h.Record("target/debug/new.o", Version{Time: now, Blob: strings.Repeat("c", 64), Size: 1})
	if len(h.Versions("target/debug/main.o")) != 0 || len(h.Versions("target/debug/new.o")) != 0 {
		t.Fatal("history kept versions of an ignored path")
	}
	h.Close()
	h2, err := OpenHistory(p, time.Hour*24*365)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	if len(h2.Versions("target/debug/main.o")) != 0 {
		t.Fatal("dropped history came back after a restart")
	}
	if len(h2.Versions("src/main.rs")) != 1 {
		t.Fatal("kept history was lost")
	}
}

// Version vectors share peer-name strings, but a flood of names off the
// wire cannot grow the table without bound.
func TestPeerNamesBounded(t *testing.T) {
	a := peerName(string([]byte("psilocybe")))
	b := peerName(string([]byte("psilocybe")))
	if unsafeData(a) != unsafeData(b) {
		t.Fatal("peer name not shared")
	}
	for i := range maxPeerNames + 100 {
		peerName(fmt.Sprintf("flood-%d", i))
	}
	peerNames.Lock()
	n := len(peerNames.m)
	peerNames.Unlock()
	if n > maxPeerNames {
		t.Fatalf("peer-name table grew to %d", n)
	}
}
