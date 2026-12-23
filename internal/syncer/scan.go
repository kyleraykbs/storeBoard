package syncer

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/store"
)

// underAny reports whether p is one of dirs or lies beneath one.
func underAny(p string, dirs []string) bool {
	for _, d := range dirs {
		if p == d || strings.HasPrefix(p, d+"/") {
			return true
		}
	}
	return false
}

// massDeleteFloor is the number of held files above which an entirely empty
// root is treated as unavailable rather than emptied. A small store can
// still be cleared by hand; a library cannot vanish because a disk did.
const massDeleteFloor = 20

// massDeleteLimit is how many held files one scan may tombstone before the
// pass needs proof the root is the directory they were in: 30% of what this
// machine held, and never fewer than 50.
func massDeleteLimit(held int) int {
	return max(50, held*30/100)
}

// scanHashed, when set (tests), runs between hashing a file and re-reading
// its size and mtime.
var scanHashed func(path string)

// tmpPrefix marks scratch files the daemon writes inside store roots; the
// scanner never indexes them.
const tmpPrefix = ".storeboard-tmp"

// scan walks the store's active root and folds reality into the journal:
// new and changed files become blobs with a fresh version, vanished files
// become tombstones — but only when tombstones is set. A streamed store is
// a mirror, and its root can be empty or partial for its own reasons (a
// migration in flight, an index that arrived before its blobs, a store that
// is not live); absence there means "not here yet", and treating it as a
// deletion deletes the content everywhere. The incident that cost 448 files
// was exactly that. Replicas own their root, and a live streamed store can
// tell its peers about a real deletion, so both may tombstone. It returns
// the entries that changed, in their newest state, ready to hand to peers.
func (e *Engine) scan(fs *StoreState, tombstones bool) ([]*Entry, error) {
	fs.scanMu.Lock()
	defer fs.scanMu.Unlock()

	root := fs.root
	// A root that is missing or not a directory is a pool that is not
	// mounted, not a store whose files were all deleted. Walking it reported
	// nothing, and every file became a tombstone the mesh then applied.
	if info, err := os.Stat(root); err != nil || !info.IsDir() {
		if err == nil {
			err = fmt.Errorf("%s is not a directory", root)
		}
		return nil, fmt.Errorf("store root unavailable; not scanning: %w", err)
	}
	fs.setScanning(true)
	defer fs.setScanning(false)
	seen := make(map[string]bool)
	var dirs []string
	var changed []*Entry
	var unmaterialised int

	// Subtrees the walk could not read. Their entries are not absent, only
	// unseen, so they are never tombstoned; the rest of the store still
	// scans. Aborting on the first unreadable directory stopped every file
	// after it, in lexical order, from ever syncing.
	var unreadable []string
	walkErr := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil // vanished mid-walk: tombstoning below covers it
			}
			if path == root {
				return err
			}
			rel, rerr := filepath.Rel(root, path)
			if rerr != nil {
				return err
			}
			e.logger.Warn("unreadable path skipped; its entries are kept", "store", fs.name, "path", rel, "error", err)
			unreadable = append(unreadable, rel)
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			// WalkDir does not follow directory symlinks. Every directory is
			// collected: reconcileDirs decides which of them need an entry.
			if path != root {
				if rel, rerr := filepath.Rel(root, path); rerr == nil {
					if fs.ignore.Leaf(rel, true) {
						// Outside the store: not walked, so nothing beneath it
						// is indexed - or seen, which is harmless, because the
						// journal holds no entry under it to tombstone.
						return filepath.SkipDir
					}
					dirs = append(dirs, rel)
				}
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, tmpPrefix) {
			// Never indexed. One left behind by a crash is junk nobody will
			// ever rename into place; anything the daemon is writing right
			// now was touched far more recently than scratchMaxAge (and it
			// writes them under the scan lock this pass holds anyway).
			if info, ierr := d.Info(); ierr == nil && info.Mode().IsRegular() && staleScratch(info, time.Now()) {
				if os.Remove(path) == nil {
					e.logger.Info("removed a stale scratch file", "store", fs.name, "path", path)
				}
			}
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return rerr
		}
		if fs.ignore.Leaf(rel, false) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			// Symlinks, sockets, fifos: not synced yet (documented
			// limitation), and never followed.
			return nil
		}
		seen[rel] = true

		// Read-only: every use below either compares it or clones it.
		cur := fs.db.peek(rel)
		if cur != nil && !cur.Deleted && cur.Size == info.Size() && cur.MTime == info.ModTime().UnixNano() {
			return nil // untouched
		}

		// A file being written in place must not be recorded mid-write: its
		// hash would describe bytes that never existed as a whole, and the
		// half-written version would be sent to every peer (and adopted into
		// a backup store's content store again on every pass while it grew).
		// Size and mtime are taken before and after the hash; if they moved,
		// the file is left for the next pass.
		pre, perr := os.Lstat(path)
		if perr != nil {
			return nil
		}
		sum, herr := store.SumFile(path)
		if herr != nil {
			return nil
		}
		if scanHashed != nil {
			scanHashed(path)
		}
		// The dirent snapshot WalkDir handed us can be stale — a file
		// truncated and rewritten while the walk passed it reads as size 0
		// with a fresh mtime — so size, mtime and mode are re-read AFTER
		// the hash. An entry whose size contradicts its blob poisons every
		// later apply (each one parks the "unsynced local change" as a
		// false conflict).
		post, serr := os.Lstat(path)
		if serr != nil {
			return nil
		}
		if post.Size() != pre.Size() || !post.ModTime().Equal(pre.ModTime()) {
			e.logger.Debug("file changing while scanned; left for the next pass", "store", fs.name, "path", rel)
			return nil
		}
		info = post

		if cur != nil && !cur.Deleted && cur.Blob == sum {
			// Content identical, only the timestamp moved (or a stale size
			// is being repaired): fold it in without a version bump so a
			// touch does not churn the mesh.
			upd := cur.clone()
			upd.Size = info.Size()
			upd.MTime = info.ModTime().UnixNano()
			upd.Mode = uint32(info.Mode().Perm())
			return fs.db.Put(upd)
		}

		// Adopt the bytes into the content store only when they are needed
		// there (a kept version, or a streamed store with no tree of its
		// own). Copying every local file into the store and then deleting the
		// copy would double the write for no gain.
		if fs.hist != nil && fs.keepOwn && !e.store.Has(sum) {
			stored, aerr := e.adoptFile(path, sum)
			if aerr != nil {
				return aerr
			}
			if stored != sum {
				// Changed while it was copied in: the next pass records it
				// once it holds still. (The stray blob is the collector's.)
				return nil
			}
		}
		// A local change builds on what this replica already knew: the new
		// version vector inherits the old one and bumps our own counter.
		// Replacing it outright would make history look concurrent and turn
		// every edit into a conflict.
		vv := map[string]uint64{}
		if cur != nil {
			vv = MergeVV(cur.VV, nil)
		}
		vv[e.me] = fs.db.Next()
		ent := &Entry{
			Path:  rel,
			Blob:  sum,
			Size:  info.Size(),
			MTime: info.ModTime().UnixNano(),
			Mode:  uint32(info.Mode().Perm()),
			VV:    vv,
			Local: true, // this machine has the file
		}
		if err := fs.db.Put(ent); err != nil {
			return err
		}
		e.recordNow(fs, ent)
		changed = append(changed, ent)
		return nil
	})
	if walkErr != nil {
		return changed, walkErr
	}
	fs.setLocal(len(seen))

	// A root that lost most of the files this machine held is what a pool
	// that failed to mount looks like once the directory has been recreated
	// - empty, or holding the first few files a peer sent into it. Only a
	// root that is demonstrably the same directory (same device and inode as
	// when its files were last all there) may lose that many in one pass;
	// anything else is treated as unavailable, not as a mass deletion.
	// Uncopied (see FileDB.view): the loops below only read these, and every
	// write goes through a clone.
	all := fs.db.view()
	if tombstones {
		held, vanishing := 0, 0
		for _, ent := range all {
			if !ent.Local || ent.Deleted || ent.Dir {
				continue
			}
			held++
			if !seen[ent.Path] && !underAny(ent.Path, unreadable) {
				vanishing++
			}
		}
		id, idOK := statRootID(root)
		rec, recOK := e.recordedRootID(fs)
		suspicious := (len(seen) == 0 && held >= massDeleteFloor) || vanishing > massDeleteLimit(held)
		switch {
		case !suspicious:
			fs.rootEmpty.Store(false)
			if idOK {
				e.recordRootID(fs, id)
			}
		case idOK && recOK && id == rec:
			// The same directory: these are real deletions.
			fs.rootEmpty.Store(false)
			e.logger.Warn("many files deleted from the store in one pass", "store", fs.name, "files", vanishing, "of", held)
		default:
			fs.rootEmpty.Store(true)
			e.logger.Error("store root lost most of the files this machine held and is not the directory they were in; not treating that as a deletion (is the filesystem mounted?)",
				"store", fs.name, "root", root, "missing", vanishing, "held", held, "rootID", id.String(), "recorded", rec.String(), "recordedKnown", recOK,
				"ifIntended", "remove "+e.rootIDPath(fs)+" and the next scans accept the deletion")
			tombstones = false
			if !recOK && idOK {
				// Nothing to compare against (an upgrade, or the record was
				// removed to accept the change): this pass refuses, and the
				// identity recorded now is what the next pass is judged by.
				e.recordRootID(fs, id)
			}
		}
	}

	for _, ent := range all {
		if ent.Deleted || ent.Dir || seen[ent.Path] || underAny(ent.Path, unreadable) {
			continue
		}
		if !tombstones {
			continue
		}
		// An entry this machine never materialised is known from the mesh (an
		// index that arrived before its bytes, or a journal restored beside a
		// root that moved). Its absence from the walk says nothing, and
		// tombstoning it would delete the content everywhere: the 448-file
		// incident on amanita was exactly this, an empty storage root scanned
		// against a journal full of entries. Holding the blob was the old
		// evidence; now that a replica releases blobs once the file is
		// materialised, the entry records it directly.
		if !ent.Local && ent.Blob != "" && !e.store.Has(ent.Blob) {
			unmaterialised++
			continue
		}
		// A file this engine moved aside itself - parked as a conflict copy
		// while the winning version downloads - is not a deletion. Reading it
		// as one tombstoned the path under the arriving winner, which was
		// then refused as older than the tombstone.
		if e.awaitingUpdate(fs.name, ent.Path) {
			continue
		}
		tomb := ent.clone()
		tomb.Deleted = true
		tomb.Blob = ""
		tomb.Size = 0
		// Same rule as an edit: the tombstone extends the version it saw.
		vv := MergeVV(ent.VV, nil)
		vv[e.me] = fs.db.Next()
		tomb.VV = vv
		if err := fs.db.Put(tomb); err != nil {
			return changed, err
		}
		// The version that vanished is worth keeping: this is the delete a
		// restore would undo, so it is recorded as a deletion holding the
		// content it removed - what `backup list` shows as gone and what a
		// bare `backup restore` brings back.
		gone := ent.clone()
		gone.Deleted = true
		e.recordNow(fs, gone)
		changed = append(changed, tomb)
		// A directory exists because it held a file; once that file is gone
		// the directory goes too. A directory the user made is recorded as a
		// Dir entry and stops the walk.
		fs.noteEmptied(ent.Path)
	}

	// Directories are reconciled after deletions: a directory this pass just
	// emptied has been pruned, and recording it now would resurrect it as a
	// user-created empty directory.
	changed = append(changed, e.reconcileDirs(fs, dirs, seen, tombstones, unreadable)...)

	if unmaterialised > 0 {
		e.logger.Info("skipped entries this machine never materialised; their absence is not a deletion",
			"store", fs.name, "skipped", unmaterialised)
	}
	if len(changed) > 0 {
		if err := fs.db.Sync(); err != nil {
			return changed, err
		}
	}
	fs.setLastScan(time.Now().UTC())
	return changed, nil
}

// adoptFile copies a file into the content store, hashing WHILE it copies,
// and returns the hash of the bytes actually stored. Hashing first and
// copying after would let a mid-write file land in the store under a sum
// that does not describe its content — a poisoned blob every peer then
// fails to verify.
func (e *Engine) adoptFile(path, sum string) (string, error) {
	src, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer src.Close()

	tmp, err := e.store.Temp()
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())

	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), src); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	stored := hex.EncodeToString(h.Sum(nil))
	if err := e.store.Adopt(tmp.Name(), stored); err != nil {
		return "", err
	}
	if stored != sum {
		e.logger.Debug("file changed while being scanned", "path", path, "hashed", sum, "stored", stored)
	}
	return stored, nil
}

// reconcileDirs keeps the journal's directory entries in step with the tree.
//
// Only directories with no files below them are recorded. A directory holding
// files is already described by those paths, and applying a file creates its
// parents, so an entry would be churn. An empty directory — the one the user
// just made, or one holding nothing but other empty directories — has no
// other trace in the journal, and without an entry it would never reach a
// peer.
//
// The inverse matters just as much: once a directory gains a file its entry
// is tombstoned, so that when the file is later deleted nothing claims the
// directory should stay. That is what makes "the files left, so the directory
// goes" true without touching empty directories the user created.
func (e *Engine) reconcileDirs(fs *StoreState, dirs []string, files map[string]bool, tombstones bool, unreadable []string) []*Entry {
	if len(unreadable) > 0 {
		// An unreadable directory says nothing about what is inside it.
		kept := dirs[:0]
		for _, d := range dirs {
			if !underAny(d, unreadable) {
				kept = append(kept, d)
			}
		}
		dirs = kept
	}
	hasFiles := make(map[string]bool, len(dirs))
	for path := range files {
		for dir := filepath.Dir(path); dir != "." && dir != string(filepath.Separator); dir = filepath.Dir(dir) {
			if hasFiles[dir] {
				break
			}
			hasFiles[dir] = true
		}
	}
	present := make(map[string]bool, len(dirs))
	for _, d := range dirs {
		present[d] = true
	}

	for d := range fs.emptied {
		if hasFiles[d] || (!present[d] && !underAny(d, unreadable)) {
			delete(fs.emptied, d) // filled again, or gone
		}
	}

	var changed []*Entry
	for _, d := range dirs {
		cur := fs.db.peek(d) // read-only; tombstoneEntry clones
		live := cur != nil && !cur.Deleted
		switch {
		case hasFiles[d]:
			// The tree now describes this directory. Drop the entry so a
			// later deletion of the last file can prune it.
			if live && cur.Dir {
				if tomb := e.tombstoneEntry(fs, cur); tomb != nil {
					changed = append(changed, tomb)
				}
			}
		case live && cur.Dir:
			// Already recorded and still empty: nothing to do.
		case live:
			// A file entry at this path and a directory on disk. The walk
			// saw the directory, so the stale file entry loses.
			if tomb := e.tombstoneEntry(fs, cur); tomb != nil {
				changed = append(changed, tomb)
			}
			fallthrough
		default:
			if info, err := os.Stat(filepath.Join(fs.root, d)); err != nil || !info.IsDir() {
				continue // pruned by this pass: the files left it
			}
			if at, ok := fs.emptied[d]; ok {
				// Its files left it, so it goes too, but not at once: a
				// program that just emptied it (a build, an unpacking) may
				// be about to fill it again.
				if time.Since(at) >= emptyGrace {
					e.pruneEmptyParents(fs, filepath.Join(d, "x"))
				}
				continue
			}
			ent := &Entry{Path: d, Dir: true, Mode: 0o755}
			vv := map[string]uint64{}
			if cur != nil {
				vv = MergeVV(cur.VV, nil)
			}
			vv[e.me] = fs.db.Next()
			ent.VV = vv
			if err := fs.db.Put(ent); err != nil {
				e.logger.Warn("record directory", "store", fs.name, "path", d, "error", err)
				continue
			}
			changed = append(changed, ent)
		}
	}

	if !tombstones {
		return changed
	}
	for _, ent := range fs.db.view() {
		if !ent.Dir || ent.Deleted || present[ent.Path] || underAny(ent.Path, unreadable) {
			continue
		}
		if tomb := e.tombstoneEntry(fs, ent); tomb != nil {
			changed = append(changed, tomb)
		}
	}
	return changed
}

// tombstoneEntry records that a path is gone, extending the version it saw so
// the deletion dominates. The vanished version is kept in history, which is
// what a restore undoes; directories carry no content, so they are not
// recorded there.
func (e *Engine) tombstoneEntry(fs *StoreState, ent *Entry) *Entry {
	tomb := ent.clone()
	tomb.Deleted = true
	tomb.Blob = ""
	tomb.Size = 0
	vv := MergeVV(ent.VV, nil)
	vv[e.me] = fs.db.Next()
	tomb.VV = vv
	if err := fs.db.Put(tomb); err != nil {
		e.logger.Warn("tombstone", "store", fs.name, "path", ent.Path, "error", err)
		return nil
	}
	if !ent.Dir {
		gone := ent.clone()
		gone.Deleted = true
		e.recordNow(fs, gone)
	}
	return tomb
}

// emptyGrace is how long a directory whose last file was deleted here stays.
var emptyGrace = 10 * time.Minute

// noteEmptied remembers the directories a file deleted here may have left
// empty. Callers hold scanMu.
func (fs *StoreState) noteEmptied(path string) {
	if fs.emptied == nil {
		fs.emptied = map[string]time.Time{}
	}
	now := time.Now()
	for dir := filepath.Dir(path); dir != "." && dir != string(filepath.Separator); dir = filepath.Dir(dir) {
		if fs.emptied[dir].Equal(now) {
			break
		}
		fs.emptied[dir] = now
	}
}

// pruneEmptyParents removes the directories a deleted file leaves behind,
// walking up until something is non-empty or the store's declared empty
// directory is reached. Callers hold scanMu.
//
// A directory recorded as a Dir entry is never removed: that entry is the
// user's statement that the directory should exist, and it is exactly the
// difference between an empty directory they made and one the files left.
func (e *Engine) pruneEmptyParents(fs *StoreState, path string) {
	if fs.stream {
		return // a streamed store has no directories on disk to prune
	}
	for dir := filepath.Dir(path); dir != "." && dir != string(filepath.Separator) && dir != ""; dir = filepath.Dir(dir) {
		if ent := fs.db.Get(dir); ent != nil && !ent.Deleted && ent.Dir {
			return
		}
		// rmdir refuses a non-empty directory by itself. Listing it first
		// made deleting n files from one directory read n²/2 entries.
		if err := os.Remove(filepath.Join(fs.root, dir)); err != nil {
			return
		}
		e.logger.Info("removed empty directory", "store", fs.name, "path", dir)
	}
}
