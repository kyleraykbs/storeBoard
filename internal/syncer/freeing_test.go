package syncer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// recordAged records a version of a file for each age, all
// different, the last one current.
func recordAged(t *testing.T, n *node, path string, size int, gone bool, ages ...time.Duration) {
	t.Helper()
	fs := n.store("docs")
	abs := filepath.Join(fs.root, path)
	for i := range len(ages) + 1 {
		writeFile(t, abs, strings.Repeat(string(rune('a'+i)), size)+path, time.Now().Add(-time.Duration(len(ages)-i)*time.Minute))
		if _, err := n.eng.scan(fs, true); err != nil {
			t.Fatal(err)
		}
	}
	if gone {
		if err := os.Remove(abs); err != nil {
			t.Fatal(err)
		}
		if _, err := n.eng.scan(fs, true); err != nil {
			t.Fatal(err)
		}
	}
	fs.hist.mu.Lock()
	defer fs.hist.mu.Unlock()
	for i, age := range ages {
		fs.hist.byPath[path][i].Time = time.Now().Add(-age).UnixNano()
	}
	if err := fs.hist.rewriteLocked(); err != nil {
		t.Fatal(err)
	}
}

// What the breakdown promises for a choice is what that choice frees.
func TestHistoryBreakdownMatchesWhatIsFreed(t *testing.T) {
	const day = 24 * time.Hour
	setup := func(t *testing.T) *node {
		noRecentBlobWindow(t)
		n := mkBackupNode(t, config.SyncLocal, "")
		recordAged(t, n, "app/target-agents/debug/deps/a.o", 40_000, false, 100*day, 10*day, time.Hour)
		recordAged(t, n, "app/target-agents/debug/b.o", 20_000, true, 10*day)
		recordAged(t, n, "app/src/main.rs", 900, false, 40*day, time.Hour)
		recordAged(t, n, "notes/today.md", 9_000, false, time.Hour)
		recordAged(t, n, "notes/old.md", 9_000, true, 100*day)
		return n
	}
	n := setup(t)
	b, err := n.eng.HistoryBreakdown("docs")
	if err != nil {
		t.Fatal(err)
	}
	find := func(p string) *api.HistoryFolder {
		for i := range b.Folders {
			if b.Folders[i].Path == p {
				return &b.Folders[i]
			}
		}
		t.Fatalf("no folder %q in %+v", p, b.Folders)
		return nil
	}
	build, notes := find("app/target-agents"), find("notes")
	if !build.MadeAgain || notes.MadeAgain {
		t.Fatalf("made again: build %v, notes %v", build.MadeAgain, notes.MadeAgain)
	}
	if b.Folders[0].Path != build.Path {
		t.Fatalf("the biggest is not first: %+v", b.Folders)
	}

	for _, c := range []struct {
		name string
		req  api.CleanupRequest
		want api.HistoryCell // Versions and Bytes
	}{
		{"build output, any age", api.CleanupRequest{Folders: []string{build.Path}}, build.Ages[0]},
		{"build output, over a week", api.CleanupRequest{Folders: []string{build.Path}, OlderThan: "1w"}, build.Ages[1]},
		{"notes, only deleted", api.CleanupRequest{Folders: []string{"notes/"}, Deleted: true}, api.HistoryCell{Versions: notes.Ages[0].DeletedVersions, Bytes: notes.Ages[0].DeletedBytes}},
		{"all but build output", api.CleanupRequest{Except: []string{build.Path}}, api.HistoryCell{Versions: notes.Ages[0].Versions + b.Rest.Ages[0].Versions, Bytes: notes.Ages[0].Bytes + b.Rest.Ages[0].Bytes}},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := setup(t)
			c.req.What, c.req.Stores = CleanupHistory, []string{"docs"}
			dry := c.req
			dry.DryRun = true
			plan, err := n.eng.RunCleanup(dry, os.Getuid())
			if err != nil {
				t.Fatal(err)
			}
			res, err := n.eng.RunCleanup(c.req, os.Getuid())
			if err != nil {
				t.Fatal(err)
			}
			if c.want.Versions == 0 || res.Versions != c.want.Versions || res.BlobBytes != c.want.Bytes {
				t.Fatalf("freed %d versions, %d bytes; the breakdown said %+v", res.Versions, res.BlobBytes, c.want)
			}
			if plan.Versions != res.Versions || plan.BlobBytes != res.BlobBytes {
				t.Fatalf("dry run said %d versions, %d bytes; %d, %d went", plan.Versions, plan.BlobBytes, res.Versions, res.BlobBytes)
			}
			p := n.eng.CleanupProgress()
			if p.Running || p.FreedBytes != res.BlobBytes || p.TotalBytes != res.BlobBytes || len(p.Stores) != 1 {
				t.Fatalf("progress at the end = %+v", p)
			}
		})
	}
}

func TestOneCleanupAtATime(t *testing.T) {
	n := mkBackupNode(t, config.SyncLocal, "")
	if err := n.eng.beginCleanup(api.CleanupRequest{What: CleanupHistory}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.eng.RunCleanup(api.CleanupRequest{What: CleanupHistory}, os.Getuid()); err == nil {
		t.Fatal("a second cleanup ran beside the first")
	}
	if _, err := n.eng.RunCleanup(api.CleanupRequest{What: CleanupHistory, DryRun: true}, os.Getuid()); err != nil {
		t.Fatalf("a dry run waits for it: %v", err)
	}
	n.eng.endCleanup()
	for _, req := range []api.CleanupRequest{
		{What: CleanupHistory, Folders: []string{"../x"}}, {What: CleanupHistory, Except: []string{"/etc"}},
		{What: CleanupTrash, Folders: []string{"x"}}, {What: CleanupTrash, Deleted: true},
	} {
		if _, err := n.eng.RunCleanup(req, os.Getuid()); err == nil {
			t.Fatalf("accepted %+v", req)
		}
	}
}

// A scan of thousands of new files takes minutes; what a person asks
// meanwhile is answered at once.
func TestAnswersDuringAScan(t *testing.T) {
	n := mkBackupNode(t, config.SyncLocal, "")
	recordAged(t, n, "notes/today.md", 100, false, time.Hour)
	fs := n.store("docs")
	fs.scanMu.Lock()
	defer fs.scanMu.Unlock()
	done := make(chan error, 1)
	go func() {
		if err := n.eng.CheckOwner("docs", os.Getuid(), "", "see"); err != nil {
			done <- err
			return
		}
		if _, err := n.eng.Versions("docs", "notes/today.md"); err != nil {
			done <- err
			return
		}
		if _, err := n.eng.HistoryBreakdown("docs"); err != nil {
			done <- err
			return
		}
		_, err := n.eng.RunCleanup(api.CleanupRequest{What: CleanupHistory, Stores: []string{"docs"}}, os.Getuid())
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("waits for the scan")
	}
}
