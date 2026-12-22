package syncer

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"codeberg.org/kyleraykbs/storeboard/internal/sporeprint"
)

// Edits by path, for a client with no mount and no shell (the phone's file
// list). On a kept store each is what the owner's file manager would do, then
// a scan, so the change is on its way when the call returns. On a streamed
// store each goes through the mount's own write surface.

// editStore finds a store the caller may change, and the clean path in it.
func (e *Engine) editStore(name string, uid int, path, what string) (*StoreState, string, error) {
	fs, err := e.browseStore(name)
	if err != nil {
		return nil, "", err
	}
	if err := e.checkOwner(fs, uid, sporeprint.Write, what); err != nil {
		return nil, "", err
	}
	if !validRel(path) || path == "." {
		return nil, "", fmt.Errorf("unsafe path %q", path)
	}
	return fs, path, nil
}

// onDisk runs one change inside a kept store's root (no symlink leads out of
// it), then indexes it.
func (e *Engine) onDisk(fs *StoreState, change func(*os.Root) error) error {
	root, err := os.OpenRoot(fs.root)
	if err != nil {
		return err
	}
	defer root.Close()
	fs.scanMu.Lock()
	err = change(root)
	fs.scanMu.Unlock()
	if err != nil {
		return err
	}
	e.scanOnce(fs)
	return nil
}

// arrived refuses a change to files whose bytes are still on their way: on
// disk there is nothing to move or delete yet, and the change would be lost.
func arrived(fs *StoreState, path string) error {
	for _, ent := range fs.db.Under(path) {
		if !ent.Deleted && !ent.Dir && !ent.Local {
			return fmt.Errorf("%s is still arriving; try again once it is here", ent.Path)
		}
	}
	return nil
}

// Delete removes a file, or a folder with all that is in it. The versions
// stay in the history of every machine that keeps one.
func (e *Engine) Delete(name string, uid int, path string) error {
	fs, rel, err := e.editStore(name, uid, path, "delete from")
	if err != nil {
		return err
	}
	if _, ok := fs.view().Get(rel); !ok {
		return fmt.Errorf("%s: %w", rel, ErrNotFound)
	}
	if !fs.stream {
		if err := arrived(fs, rel); err != nil {
			return err
		}
		return e.onDisk(fs, func(r *os.Root) error { return r.RemoveAll(rel) })
	}
	m := &storeMutator{e: e, fs: fs}
	var dirs []string
	for _, ent := range fs.db.Under(rel) {
		switch {
		case ent.Deleted:
		case ent.Dir:
			dirs = append(dirs, ent.Path)
		default:
			if err := m.Remove(ent.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			// Emptying a folder records it, and it is going too.
			for d := filepath.Dir(ent.Path); d == rel || strings.HasPrefix(d, rel+"/"); d = filepath.Dir(d) {
				dirs = append(dirs, d)
			}
		}
	}
	// The deepest first: a folder goes once nothing is left in it.
	slices.Sort(dirs)
	dirs = slices.Compact(dirs)
	slices.Reverse(dirs)
	for _, d := range dirs {
		if err := m.RemoveDir(d); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// Move renames a file or folder within its store. It never replaces: a name
// that is taken is an error.
func (e *Engine) Move(name string, uid int, from, to string) error {
	fs, src, err := e.editStore(name, uid, from, "rename in")
	if err != nil {
		return err
	}
	if !validRel(to) || to == "." || to == src || strings.HasPrefix(to, src+"/") {
		return fmt.Errorf("can't move %s to %q", src, to)
	}
	tree := fs.view()
	if _, ok := tree.Get(src); !ok {
		return fmt.Errorf("%s: %w", src, ErrNotFound)
	}
	if _, ok := tree.Get(to); ok {
		return fmt.Errorf("%s: %w", to, os.ErrExist)
	}
	if fs.stream {
		return (&storeMutator{e: e, fs: fs}).Rename(src, to)
	}
	if err := arrived(fs, src); err != nil {
		return err
	}
	return e.onDisk(fs, func(r *os.Root) error {
		if _, err := r.Lstat(to); err == nil {
			return fmt.Errorf("%s: %w", to, os.ErrExist)
		}
		if dir := filepath.Dir(to); dir != "." {
			if err := r.MkdirAll(dir, 0o755); err != nil {
				return err
			}
		}
		return r.Rename(src, to)
	})
}

// MakeDir makes an empty folder.
func (e *Engine) MakeDir(name string, uid int, path string) error {
	fs, rel, err := e.editStore(name, uid, path, "make a folder in")
	if err != nil {
		return err
	}
	if _, ok := fs.view().Get(rel); ok {
		return fmt.Errorf("%s: %w", rel, os.ErrExist)
	}
	if fs.stream {
		return (&storeMutator{e: e, fs: fs}).MakeDir(rel, 0o755)
	}
	return e.onDisk(fs, func(r *os.Root) error { return r.MkdirAll(rel, 0o755) })
}
