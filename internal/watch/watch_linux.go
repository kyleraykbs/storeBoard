package watch

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

// What a change looks like. IN_ATTRIB is in because a chmod is a change the
// store syncs; IN_MODIFY because a file rewritten in place and never closed
// (a log, a database) sends nothing else.
const mask = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MODIFY | unix.IN_CLOSE_WRITE |
	unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_ATTRIB |
	unix.IN_DELETE_SELF | unix.IN_MOVE_SELF | unix.IN_ONLYDIR | unix.IN_EXCL_UNLINK

// Watcher watches one store root with inotify: one watch per directory.
type Watcher struct {
	root string
	opt  Options
	f    *os.File // the inotify fd, in Go's poller so Close wakes Read
	fd   int
	deb  *debouncer

	mu  sync.Mutex
	wds map[int]string // watch descriptor -> directory, relative to root

	healthy atomic.Bool
	err     atomic.Pointer[error]
	closed  atomic.Bool
	done    chan struct{}
}

// New watches root and everything below it that opt.SkipDir does not skip.
// A failure to set the whole tree up (the watch limit, most likely) is an
// error: a watcher that sees only part of the tree would leave the rest
// unscanned until the safety net.
func New(root string, opt Options) (*Watcher, error) {
	opt.defaults()
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("inotify: %w", err)
	}
	w := &Watcher{
		root: root,
		opt:  opt,
		f:    os.NewFile(uintptr(fd), "inotify"),
		fd:   fd,
		deb:  newDebouncer(opt.Quiet, opt.MaxDelay),
		wds:  map[int]string{},
		done: make(chan struct{}),
	}
	if err := w.addTree(""); err != nil {
		w.Close()
		return nil, err
	}
	w.healthy.Store(true)
	go w.read()
	return w, nil
}

// C fires, once per burst of changes, when the tree should be scanned.
func (w *Watcher) C() <-chan struct{} { return w.deb.out }

// Healthy reports whether the watcher still sees every change. Once false it
// stays false; Err says why.
func (w *Watcher) Healthy() bool { return w.healthy.Load() }

// Err is why the watcher stopped being healthy, or nil.
func (w *Watcher) Err() error {
	if p := w.err.Load(); p != nil {
		return *p
	}
	return nil
}

// Watches is how many directories are watched.
func (w *Watcher) Watches() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.wds)
}

// Close releases every watch.
func (w *Watcher) Close() error {
	if !w.closed.CompareAndSwap(false, true) {
		return nil
	}
	err := w.f.Close() // wakes read; closing the fd drops every watch
	w.deb.stop()
	return err
}

func (w *Watcher) fail(err error) {
	if w.healthy.CompareAndSwap(true, false) {
		w.err.Store(&err)
	}
	// One last scan: whatever was missed is picked up by it, and from now on
	// the caller polls.
	w.deb.Poke()
}

// addTree watches rel and every directory below it.
func (w *Watcher) addTree(rel string) error {
	start := filepath.Join(w.root, rel)
	return filepath.WalkDir(start, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) {
				// Gone already, or unreadable: the scanner reports the
				// latter, and a vanished directory needs no watch.
				if d != nil && d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		r, rerr := filepath.Rel(w.root, path)
		if rerr != nil {
			return rerr
		}
		if r == "." {
			r = ""
		}
		if r != "" && w.opt.SkipDir(r) {
			return filepath.SkipDir
		}
		wd, err := unix.InotifyAddWatch(w.fd, path, mask)
		if err != nil {
			if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) {
				return filepath.SkipDir // raced a removal or a rename
			}
			if errors.Is(err, unix.ENOSPC) {
				return fmt.Errorf("inotify watch limit reached at %d directories (fs.inotify.max_user_watches): %w", w.Watches(), err)
			}
			return fmt.Errorf("watch %s: %w", path, err)
		}
		w.mu.Lock()
		w.wds[wd] = r
		w.mu.Unlock()
		return nil
	})
}

func (w *Watcher) read() {
	buf := make([]byte, 64*1024)
	for {
		n, err := w.f.Read(buf)
		if err != nil {
			if !w.closed.Load() {
				w.fail(fmt.Errorf("inotify read: %w", err))
			}
			return
		}
		for off := 0; off+unix.SizeofInotifyEvent <= n; {
			ev := (*unix.InotifyEvent)(unsafe.Pointer(&buf[off]))
			name := ""
			if ev.Len > 0 {
				raw := buf[off+unix.SizeofInotifyEvent : off+unix.SizeofInotifyEvent+int(ev.Len)]
				for i, b := range raw {
					if b == 0 {
						raw = raw[:i]
						break
					}
				}
				name = string(raw)
			}
			off += unix.SizeofInotifyEvent + int(ev.Len)
			w.handle(int(ev.Wd), ev.Mask, name)
		}
	}
}

func (w *Watcher) handle(wd int, m uint32, name string) {
	if m&unix.IN_Q_OVERFLOW != 0 {
		// Events were dropped, but every watch is still in place: one scan
		// recovers everything that was missed, and watching goes on.
		w.deb.Poke()
		return
	}
	w.mu.Lock()
	dir, known := w.wds[wd]
	if m&unix.IN_IGNORED != 0 {
		delete(w.wds, wd) // the directory went, or was moved out of the tree
	}
	w.mu.Unlock()
	if !known {
		return
	}
	if name == "" {
		// About the watched directory itself. Its attributes change under
		// every scan (the daemon re-applies the root's permissions), and a
		// scan that caused the next scan would never stop. Its removal or
		// move is reported by its parent's watch as a named event.
		if m&(unix.IN_DELETE_SELF|unix.IN_MOVE_SELF) != 0 && dir == "" {
			w.fail(errors.New("the store root was removed or moved"))
		}
		return
	}
	if w.opt.SkipName(name) {
		return
	}
	rel := name
	if dir != "" {
		rel = dir + "/" + name
	}
	isDir := m&unix.IN_ISDIR != 0
	if isDir && w.opt.SkipDir(rel) {
		return // outside the store
	}
	if isDir && m&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0 {
		// A new directory: watch it and everything already inside it. Files
		// made in it before the watch existed are the scan's to find, and
		// the scan this event asks for is what finds them.
		if err := w.addTree(rel); err != nil {
			w.fail(err)
		}
	}
	w.deb.Poke()
}
