package syncer

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/store"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// What a person needs to choose which versions go, and to see them going.

// versionPick says which recorded versions a history cleanup drops.
type versionPick struct {
	// cutoff: only versions recorded at or before it (zero: any age).
	cutoff time.Time
	// current: also the backup copy of each file as it is now.
	current bool
	// deleted: only of files that are gone now.
	deleted bool
	// folders: only what is in these (none: the whole store).
	folders []string
	// except: nothing that is in these.
	except []string
}

// mask marks which of a file's versions (chronological) go. The current
// version of a file that still exists stays unless current is set.
func (p versionPick) mask(path string, versions []Version) []bool {
	out := make([]bool, len(versions))
	last := len(versions) - 1
	if last < 0 || (p.deleted && !versions[last].Deleted) || !within(path, p.folders) ||
		(len(p.except) > 0 && within(path, p.except)) {
		return out
	}
	for i, v := range versions {
		if !p.cutoff.IsZero() && time.Unix(0, v.Time).After(p.cutoff) {
			continue
		}
		out[i] = i != last || v.Deleted || p.current
	}
	return out
}

// within reports whether path is one of folders or in one; no folders is
// everywhere.
func within(path string, folders []string) bool {
	return len(folders) == 0 || slices.ContainsFunc(folders, func(f string) bool {
		return path == f || strings.HasPrefix(path, f+"/")
	})
}

// historyAges are the ages a breakdown tells apart, as OlderThan takes them.
var historyAges = []struct {
	name string
	age  time.Duration
}{{"", 0}, {"1w", 7 * 24 * time.Hour}, {"30d", 30 * 24 * time.Hour}, {"90d", 90 * 24 * time.Hour}}

// maxHistoryFolders is how many folders a breakdown names.
const maxHistoryFolders = 12

// madeAgain reports a folder whose name says programs fill it and can fill it
// again: build output, installed packages, caches.
func madeAgain(name string) bool {
	switch name {
	case "node_modules", "__pycache__", ".gradle", ".cache", ".direnv", ".go", "dist", ".next", ".tox", ".kotlin":
		return true
	}
	return name == "target" || strings.HasPrefix(name, "target-") ||
		name == "build" || strings.HasPrefix(name, "build-") ||
		strings.HasPrefix(name, ".venv") || name == "venv"
}

type historyNode struct {
	name     string
	path     string
	kids     map[string]*historyNode
	versions int
	bytes    int64
}

func (n *historyNode) add(parts []string, versions int, bytes int64) {
	n.versions += versions
	n.bytes += bytes
	if len(parts) <= 1 || madeAgain(n.name) {
		return // a file, or a folder nobody needs to look inside
	}
	if n.kids == nil {
		n.kids = map[string]*historyNode{}
	}
	k := n.kids[parts[0]]
	if k == nil {
		k = &historyNode{name: parts[0], path: filepath.Join(n.path, parts[0])}
		n.kids[parts[0]] = k
	}
	k.add(parts[1:], versions, bytes)
}

// folders picks the ones that say most: each that a program fills by itself,
// and otherwise the deepest one that still holds most of what is above it.
// None is inside another, so their sizes add up.
func (n *historyNode) folders(least int64) []*historyNode {
	var out []*historyNode
	var inKids int64
	for _, k := range n.kids {
		for _, f := range k.folders(least) {
			out = append(out, f)
			inKids += f.bytes
		}
	}
	if n.path == "" {
		return out
	}
	if madeAgain(n.name) {
		return []*historyNode{n}
	}
	// Kept apart when the parts say more than the whole.
	if len(out) > 0 && inKids*10 >= n.bytes*7 {
		return out
	}
	if n.bytes >= least && !slices.ContainsFunc(out, func(f *historyNode) bool { return madeAgain(f.name) }) {
		return []*historyNode{n}
	}
	return out
}

// HistoryBreakdown says what a store's old versions are: which folders, how
// old, and whether the files are gone. Each folder's sizes are exact enough to
// choose by: content two files share is counted for the first.
func (e *Engine) HistoryBreakdown(name string) (api.HistoryBreakdown, error) {
	out := api.HistoryBreakdown{Store: name, Folders: []api.HistoryFolder{}}
	fs := e.byName[name]
	if fs == nil {
		return out, fmt.Errorf("unknown store %q", name)
	}
	byPath, err := readHistoryFile(filepath.Join(e.dataDir, "history", name+".ndjson"))
	if err != nil && !os.IsNotExist(err) {
		return out, err
	}
	// What stays whatever is chosen: current copies, and content that is the
	// only copy of a live file.
	stays := map[string]bool{}
	for path, versions := range byPath {
		gone := (versionPick{}).mask(path, versions)
		for i, v := range versions {
			if !gone[i] && v.Blob != "" && !v.Loose {
				stays[v.Blob] = true
			}
		}
	}
	for _, ent := range fs.db.All() {
		if ent.Blob != "" && !ent.Dir && !stays[ent.Blob] && !e.materialised(fs, ent) {
			stays[ent.Blob] = true
		}
	}
	size := func(blob string) int64 {
		if blob == "" || stays[blob] || !store.ValidSum(blob) {
			return 0
		}
		stays[blob] = true // counted once
		if fi, err := os.Stat(filepath.Join(e.dataDir, "store", blob[:2], blob[2:4], blob)); err == nil {
			return fi.Size()
		}
		return 0
	}
	now := time.Now()
	type one struct {
		versions int
		bytes    int64
	}
	// Per file: what goes at each age.
	files := map[string][]one{}
	root := &historyNode{}
	paths := make([]string, 0, len(byPath))
	for path := range byPath {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	for _, path := range paths {
		versions := byPath[path]
		gone := (versionPick{}).mask(path, versions)
		row := make([]one, len(historyAges))
		for i, v := range versions {
			if !gone[i] {
				continue
			}
			b := size(v.Blob)
			for a, age := range historyAges {
				if now.Sub(time.Unix(0, v.Time)) >= age.age {
					row[a].versions++
					row[a].bytes += b
				}
			}
		}
		if row[0].versions == 0 {
			continue
		}
		files[path] = row
		root.add(strings.Split(path, "/"), row[0].versions, row[0].bytes)
	}
	picked := root.folders(max(root.bytes/100, 1))
	slices.SortFunc(picked, func(a, b *historyNode) int {
		if a.bytes != b.bytes {
			return int(min(max(b.bytes-a.bytes, -1), 1))
		}
		return strings.Compare(a.path, b.path)
	})
	picked = slices.DeleteFunc(picked, func(n *historyNode) bool { return n.bytes < root.bytes/100 })
	picked = picked[:min(len(picked), maxHistoryFolders)]

	cells := func() []api.HistoryCell {
		c := make([]api.HistoryCell, len(historyAges))
		for i, a := range historyAges {
			c[i].OlderThan = a.name
		}
		return c
	}
	for _, n := range picked {
		out.Folders = append(out.Folders, api.HistoryFolder{Path: n.path, MadeAgain: madeAgain(n.name), Ages: cells()})
	}
	out.Rest.Ages = cells()
	where := func(path string) *api.HistoryFolder {
		for i := range out.Folders {
			if within(path, []string{out.Folders[i].Path}) {
				return &out.Folders[i]
			}
		}
		return &out.Rest
	}
	for path, row := range files {
		vs := byPath[path]
		dead := vs[len(vs)-1].Deleted
		f := where(path)
		for a, c := range row {
			f.Ages[a].Versions += c.versions
			f.Ages[a].Bytes += c.bytes
			if dead {
				f.Ages[a].DeletedVersions += c.versions
				f.Ages[a].DeletedBytes += c.bytes
			}
		}
	}
	return out, nil
}

// beginCleanup claims the one cleanup that runs at a time.
func (e *Engine) beginCleanup(req api.CleanupRequest) error {
	e.freeingMu.Lock()
	defer e.freeingMu.Unlock()
	if e.freeing.Running {
		return fmt.Errorf("space is being freed already; wait until that is done")
	}
	e.freeing = api.CleanupProgress{Running: true, What: req.What, Stores: append([]string{}, req.Stores...)}
	return nil
}

func (e *Engine) endCleanup() {
	e.freeingMu.Lock()
	defer e.freeingMu.Unlock()
	e.freeing.Running = false
}

// step moves the progress on: total is what will be freed, 0 while that is
// still being worked out.
func (e *Engine) step(freed, total int64) {
	e.freeingMu.Lock()
	defer e.freeingMu.Unlock()
	e.freeing.FreedBytes, e.freeing.TotalBytes = freed, total
}

// CleanupProgress is how far the cleanup under way is, or how the last ended.
func (e *Engine) CleanupProgress() api.CleanupProgress {
	e.freeingMu.Lock()
	defer e.freeingMu.Unlock()
	p := e.freeing
	p.Stores = slices.Clone(p.Stores)
	return p
}
