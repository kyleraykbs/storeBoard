package syncer

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Version is one recorded version of one file: the bytes (a blob in the
// content store, which is append-only, so the bytes are already there), when
// this machine observed it, and what it looked like.
type Version struct {
	Time    int64  `json:"time"` // unix nanoseconds: when we recorded it
	Blob    string `json:"blob,omitempty"`
	Size    int64  `json:"size"`
	MTime   int64  `json:"mtime,omitempty"`
	Mode    uint32 `json:"mode,omitempty"`
	Deleted bool   `json:"deleted,omitempty"`
	// Loose: only a note of how the file is now; no copy of it is kept. The
	// next version takes its place, unless a copy was made first.
	Loose bool `json:"loose,omitempty"`
	// Replaced is when the next version took its place (0: it is the last).
	// Written down, because the next one may be thinned away before it.
	Replaced int64 `json:"replaced,omitempty"`
}

// History is a store's version log: an append-only NDJSON file under the
// data directory, replayed into memory at open (then checkpointed, like the
// journals) and rewritten only when retention prunes it.
//
// Retention is the thinning schedule, by when each version was replaced:
// the last one replaced in each hour for a day, in each day for a week, in
// each week for a month, in each month for a year, and in each year beyond
// that — and nothing replaced longer ago than the keep window at all. The
// current version of a file is never dropped.
type History struct {
	mu      sync.Mutex
	path    string
	f       *os.File
	byPath  map[string][]Version
	keep    time.Duration
	closed  bool
	pruned  int
	totalIn int
	// off and torn are the append handle's last whole-record length and
	// whether a failed write left a partial line (see FileDB).
	off  int64
	torn bool
	// skip names paths outside the store (its ignore list): they keep no
	// history, and Record drops them.
	skip func(path string) bool
}

// Skip stops keeping history for every path skip accepts and drops what is
// already kept for them, returning how many versions went. Their blobs are
// then unreferenced, so the collector reclaims the disk they held. Build
// output churns on every build, and its versions were most of a large
// store's history - in memory as well as on disk.
func (h *History) Skip(skip func(path string) bool) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.skip = skip
	if skip == nil || h.closed {
		return 0, nil
	}
	n := 0
	kept := map[string][]Version{}
	for p, vs := range h.byPath {
		if skip(p) {
			n += len(vs)
		} else {
			kept[p] = vs
		}
	}
	if n == 0 {
		return 0, nil
	}
	h.byPath = kept // fresh: a map keeps the room of deleted keys
	return n, h.rewriteLocked()
}

// OpenHistory replays the log at path (absent: a fresh history) and rewrites
// it compacted, exactly as the journals do.
func OpenHistory(path string, keep time.Duration) (*History, error) {
	if keep <= 0 {
		keep = DefaultKeep
	}
	h := &History{path: path, byPath: map[string][]Version{}, keep: keep}
	corrupt := 0

	if f, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var rec struct {
				Path    string  `json:"path"`
				Version Version `json:"version"`
			}
			if err := json.Unmarshal(line, &rec); err != nil {
				corrupt++ // a torn final line after a crash, as with the journals
				continue
			}
			if vs, ok := addVersion(h.byPath[rec.Path], rec.Version); ok {
				h.byPath[rec.Path] = vs
			}
		}
		f.Close()
		if err := sc.Err(); err != nil {
			// The compaction below rewrites the file from what was read: a
			// read error here would silently truncate the history for good.
			return nil, fmt.Errorf("history %s: %w", path, err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("history: %w", err)
	}

	if corrupt > 0 {
		keepCorrupt(path)
		slog.Warn("history had unreadable lines; they were skipped and the original kept",
			"history", path, "lines", corrupt, "copy", path+".corrupt")
	}
	if err := h.rewriteLocked(); err != nil {
		// The log on disk is intact; appending to it uncompacted beats not
		// starting at all on a full disk (see OpenFileDB).
		slog.Warn("history checkpoint failed; continuing with the uncompacted log", "history", path, "error", err)
	}
	return h, nil
}

// DefaultKeep is the retention window when a machine declares none.
const DefaultKeep = 365 * 24 * time.Hour

// Record appends a version of path, unless it duplicates the last one (same
// blob and same deletion state): a scan that re-observes a file must not add
// a line, or the log would grow with every pass.
func (h *History) Record(path string, v Version) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.skip != nil && h.skip(path)) {
		return
	}
	if v.Loose && len(h.byPath[path]) == 0 {
		return // nothing kept of it, so nothing to tell apart
	}
	vs, ok := addVersion(h.byPath[path], v)
	if !ok {
		return
	}
	h.byPath[path] = vs
	h.totalIn++
	h.appendLocked(path, v)
}

// addVersion is a file's versions with v after them, and whether that changed
// anything. A loose last one makes room for v; the same content with a copy
// kept makes it a version like any other.
func addVersion(vs []Version, v Version) ([]Version, bool) {
	if len(vs) == 0 {
		return append(vs, v), true
	}
	last := len(vs) - 1
	prev := vs[last]
	same := prev.Blob == v.Blob && prev.Deleted == v.Deleted
	switch {
	case same && (v.Loose || !prev.Loose):
		return vs, false
	case same: // a copy was made of it: it is from when it was noted
		vs[last].Loose = false
		return vs, true
	case prev.Loose:
		vs[last] = v
		return vs, true
	}
	if prev.Replaced == 0 {
		vs[last].Replaced = v.Time
	}
	return append(vs, v), true
}

// Versions returns the recorded versions of path, newest first.
func (h *History) Versions(path string) []Version {
	h.mu.Lock()
	defer h.mu.Unlock()
	vs := h.byPath[path]
	out := make([]Version, len(vs))
	for i, v := range vs {
		out[len(vs)-1-i] = v
	}
	return out
}

// Prune applies the retention schedule and returns the blobs that no longer
// appear in any kept version (the caller may collect them, after checking
// nothing else references them). The newest version of every file is always
// kept, and so is anything inside the keep window's schedule.
func (h *History) Prune(now time.Time) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}

	var orphaned []string
	kept := map[string][]Version{}
	keptBlobs := map[string]bool{}
	for path, versions := range h.byPath {
		keepIdx := keepMask(versions, now, h.keep)
		var out []Version
		for i, v := range versions {
			if keepIdx[i] {
				out = append(out, v)
				if v.Blob != "" {
					keptBlobs[v.Blob] = true
				}
			}
		}
		if len(out) == 1 && out[0].Loose {
			out = nil
		}
		if len(out) > 0 {
			kept[path] = out
		}
		h.pruned += len(versions) - len(out)
	}
	for _, versions := range h.byPath {
		for _, v := range versions {
			if v.Blob != "" && !keptBlobs[v.Blob] {
				orphaned = append(orphaned, v.Blob)
			}
		}
	}
	h.byPath = kept
	if err := h.rewriteLocked(); err != nil {
		// The in-memory view is pruned either way; the log will be rewritten
		// on the next Prune. Reporting nothing keeps the caller from acting
		// on a prune that did not reach disk.
		return nil
	}
	return orphaned
}

// keepMask decides, for a file's versions in chronological order, which to
// keep: of the versions replaced in each hour, the last, for a day; in each
// day for a week, each week for a month, each month for a year, each year
// beyond — and nothing replaced longer ago than keep. The bigger a version,
// the wider those slots (sparseness). A version's age is how long ago it was
// replaced. The current version is always kept.
func keepMask(versions []Version, now time.Time, keep time.Duration) []bool {
	out := make([]bool, len(versions))
	if len(versions) == 0 {
		return out
	}
	last := len(versions) - 1
	seen := map[string]bool{}
	// Walk newest to oldest: the first version of each bucket survives.
	for i := last; i >= 0; i-- {
		v := versions[i]
		if i == last && !v.Deleted {
			// The current version of a file that still exists, always -
			// however old: an unchanged photo is exactly the file a backup
			// exists for. The loop below used to overwrite this with "past
			// the deadline", so every file untouched for longer than the
			// window lost its only version, and the collector its bytes.
			// It takes no bucket: the buckets are for replaced versions.
			out[i] = true
			continue
		}
		if i == last {
			// A deletion record is not a current file: it expires, counted
			// from the deletion. It takes no bucket either, so the version
			// it removed (whose bytes a restore brings back) keeps its own.
			age := now.Sub(time.Unix(0, v.Time))
			out[i] = age <= keep
			continue
		}
		// A replaced version ages from when it was replaced, not from when
		// it was recorded. Counted from its recording, a photo untouched
		// for longer than the window and then overwritten (corrupted on a
		// peer, say) lost its last good version at the next prune; and the
		// version just replaced shared the current one's hour bucket and
		// was thinned away within the hour.
		replaced := v.Replaced
		if replaced == 0 {
			replaced = versions[i+1].Time
		}
		age := now.Sub(time.Unix(0, replaced))
		switch {
		case age < 0:
			out[i] = true // clock skew: keep rather than throw away
		case age > keep:
			out[i] = false // past the deadline, whatever the schedule says
		default:
			key := bucketKey(replaced, age, sparseness(v.Size))
			if !seen[key] {
				seen[key] = true
				out[i] = true
			}
		}
	}
	return out
}

// bucketKey names the slot a version falls in: finer ones close in (hours,
// then days, weeks, months), coarser ones far out (years). Slots are fixed in
// time, not counted back from now: in a slot that moves along with now, every
// version would be pushed out by the next before it could grow old.
func bucketKey(replaced int64, age time.Duration, sparse int64) string {
	const day = 24 * time.Hour
	tier, width := "y", 365*day
	switch {
	case age < day:
		tier, width = "h", time.Hour
	case age < 7*day:
		tier, width = "d", day
	case age < 28*day:
		tier, width = "w", 7*day
	case age < 365*day:
		tier, width = "m", 30*day
	}
	return fmt.Sprintf("%s%d/%d", tier, sparse, replaced/(int64(width)*sparse))
}

// sparseness is how many times wider the slots are for a version of this
// size: about 45 small ones are kept over a year, and a handful of huge ones.
func sparseness(size int64) int64 {
	const mb = 1_000_000
	switch {
	case size <= 10*mb:
		return 1
	case size <= 100*mb:
		return 2
	case size <= 1000*mb:
		return 4
	case size <= 10_000*mb:
		return 8
	}
	return 16
}

// rewriteLocked rewrites the log from the in-memory view: temp file, fsync,
// rename — the same discipline as every other write.
func (h *History) rewriteLocked() error {
	if err := os.MkdirAll(filepath.Dir(h.path), 0o700); err != nil {
		return err
	}
	tmp := h.path + ".new"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<16)
	paths := make([]string, 0, len(h.byPath))
	for p := range h.byPath {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		for _, v := range h.byPath[p] {
			line, err := json.Marshal(struct {
				Path    string  `json:"path"`
				Version Version `json:"version"`
			}{p, v})
			if err != nil {
				continue
			}
			w.Write(line)
			w.WriteByte('\n')
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, h.path); err != nil {
		os.Remove(tmp)
		return err
	}
	// The append handle still points at the inode that was just replaced.
	// Every version recorded after the first prune went to that unlinked
	// file and vanished at the next restart - and the collector then freed
	// their blobs. Reopen on the next append.
	if h.f != nil {
		h.f.Close()
		h.f = nil
	}
	return nil
}

func (h *History) appendLocked(path string, v Version) {
	if h.f == nil {
		if err := os.MkdirAll(filepath.Dir(h.path), 0o700); err != nil {
			return
		}
		f, err := os.OpenFile(h.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return
		}
		h.f = f
		h.off, h.torn = logTail(f)
	}
	line, err := json.Marshal(struct {
		Path    string  `json:"path"`
		Version Version `json:"version"`
	}{path, v})
	if err != nil {
		return
	}
	line = append(line, '\n')
	if h.torn {
		line = append([]byte{'\n'}, line...)
	}
	n, err := h.f.Write(line)
	if err != nil {
		// A short write (ENOSPC) is cut back off, so the next record does
		// not join it into one unreadable line; the version stays in memory
		// and the next rewrite stores it.
		if n > 0 {
			if terr := h.f.Truncate(h.off); terr != nil {
				h.torn = true
				h.off += int64(n)
			}
		}
		slog.Warn("history append failed", "history", h.path, "error", err)
		return
	}
	h.off += int64(n)
	h.torn = false
}

// Close flushes and releases the log.
func (h *History) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	if h.f == nil {
		return nil
	}
	err := h.f.Close()
	h.f = nil
	return err
}

// VersionOf builds a version record from a journal entry.
func VersionOf(e *Entry, at time.Time) Version {
	return Version{
		Time:    at.UnixNano(),
		Blob:    e.Blob,
		Size:    e.Size,
		MTime:   e.MTime,
		Mode:    e.Mode,
		Deleted: e.Deleted,
	}
}

// record notes a version transition for a store that keeps history. The
// journal already holds the current state; this is the time series on top.
func (e *Engine) record(fs *StoreState, ent *Entry) {
	if fs.hist == nil || ent == nil {
		return
	}
	fs.hist.Record(ent.Path, VersionOf(ent, time.Now()))
}

// recordNow notes a file as it is now, after a change made here or one that
// arrived. A copy of it is kept only with backup.own: without, the copy is
// made when a change from another machine is about to replace it, and a
// change made here is backed up by the machines it reaches.
func (e *Engine) recordNow(fs *StoreState, ent *Entry) {
	if fs.hist == nil || ent == nil {
		return
	}
	v := VersionOf(ent, time.Now())
	v.Loose = !fs.keepOwn
	fs.hist.Record(ent.Path, v)
}

// Paths lists the files the history knows, for the collector's reference set.
func (h *History) Paths() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.byPath))
	for p := range h.byPath {
		out = append(out, p)
	}
	return out
}
