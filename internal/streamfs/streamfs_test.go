package streamfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// fuseAvailable reports whether this machine can mount a userspace filesystem
// at all. The daemon's deployment requires it; a test host without it skips.
func fuseAvailable() bool {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		return false
	}
	for _, name := range []string{"fusermount3", "fusermount"} {
		if _, err := lookPath(name); err == nil {
			return true
		}
	}
	return false
}

func lookPath(name string) (string, error) {
	for _, dir := range []string{"/run/wrappers/bin", "/usr/bin", "/bin", "/nix/var/nix/profiles/default/bin"} {
		p := filepath.Join(dir, name)
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p, nil
		}
	}
	return "", errors.New("not found")
}

// memoryFetcher serves entries from a map, standing in for the engine's
// network fetch.
type memoryFetcher struct {
	mu     sync.Mutex
	bodies map[string]string
	opened []string
}

func (m *memoryFetcher) ReadRange(_ context.Context, entry Entry, offset, length int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.opened = append(m.opened, entry.Blob)
	body, ok := m.bodies[entry.Blob]
	if !ok {
		return nil, os.ErrNotExist
	}
	if offset < 0 || offset > int64(len(body)) || length < 0 || offset+length > int64(len(body)) {
		return nil, syscall.EINVAL
	}
	return []byte(body[offset : offset+length]), nil
}

// The mount presents the journal's tree: directories synthesised from deep
// paths, sizes from entries, and file bytes fetched on open — never stored.
func TestMountServesJournalTree(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	const body = "photo bytes that live on the holder\n"
	tree := NewTree(map[string]Entry{
		"Walks & Daily/October 2026/Walk 4/IMG_5639.JPG": {Blob: "blob-jpg", Size: int64(len(body)), Mode: 0o644, MTime: time.Unix(1700000000, 0)},
		"notes.txt": {Blob: "blob-txt", Size: 5, Mode: 0o644},
		"album":     {Dir: true, Mode: 0o755},
	})
	fetcher := &memoryFetcher{bodies: map[string]string{"blob-jpg": body, "blob-txt": "hello"}}

	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: fetcher})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })

	entries, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	for _, want := range []string{"Walks & Daily", "notes.txt", "album"} {
		found := false
		for _, name := range names {
			if name == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("root listing %v is missing %q", names, want)
		}
	}

	// Reads happen in at least one explicit range and write nothing locally.
	deep, err := openDeep(t, mnt)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := deep.ReadAt(buf, 2); err != nil {
		t.Fatal(err)
	}
	if string(buf) != body[2:6] {
		t.Fatalf("ranged read = %q", buf)
	}
	if err := deep.Close(); err != nil {
		t.Fatal(err)
	}
	fetcher.mu.Lock()
	opened := len(fetcher.opened)
	fetcher.mu.Unlock()
	if opened == 0 {
		t.Fatal("no ranged fetch happened")
	}
	if err := mounted.Unmount(); err != nil {
		t.Fatalf("unmount: %v", err)
	}
	leftovers, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatalf("readdir after unmount: %v", err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("%d files were written behind the mount", len(leftovers))
	}
}

func openDeep(t *testing.T, mount string) (*os.File, error) {
	t.Helper()
	return os.Open(filepath.Join(mount, "Walks & Daily", "October 2026", "Walk 4", "IMG_5639.JPG"))
}

func TestSeekUsesByteRanges(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	tree := NewTree(map[string]Entry{"big.bin": {Blob: "big", Size: 1024, Mode: 0o644}})
	fetcher := &memoryFetcher{bodies: map[string]string{"big": strings.Repeat("x", 1024)}}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: fetcher})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	f, err := os.Open(filepath.Join(mnt, "big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	middle := make([]byte, 8)
	if _, err := f.ReadAt(middle, 100); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if string(middle) != strings.Repeat("x", 8) {
		t.Fatalf("seeking read = %q", middle)
	}
}

// A file nobody has the bytes of fails to read, not as a silent empty file.
// Newer kernels report that first read as EIO whatever the mount answers, so
// the mount says why when the file is opened again - and stops saying so once
// somebody has it.
func TestMissingBlobReportsNoSuchFile(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	tree := NewTree(map[string]Entry{"gone.txt": {Blob: "absent", Size: 3, Mode: 0o644}})
	fetcher := &memoryFetcher{bodies: map[string]string{}}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: fetcher})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })

	_, err = os.ReadFile(filepath.Join(mnt, "gone.txt"))
	if err == nil {
		t.Fatal("reading a file with no holder copy succeeded")
	}
	if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.EIO) {
		t.Fatalf("first read = %v, want ENOENT, or the kernel's EIO", err)
	}
	if _, err := os.Open(filepath.Join(mnt, "gone.txt")); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("opening it again = %v, want ENOENT", err)
	}

	fetcher.mu.Lock()
	fetcher.bodies["absent"] = "abc"
	fetcher.mu.Unlock()
	if got, err := os.ReadFile(filepath.Join(mnt, "gone.txt")); err != nil || string(got) != "abc" {
		t.Fatalf("after a holder has it: %q, %v", got, err)
	}
}

// Writes are refused until write-through exists: silently accepting them
// would create a shadow tree the user believes is in the store.
func TestWriteIsRefused(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	tree := NewTree(map[string]Entry{"file.txt": {Blob: "b", Size: 1, Mode: 0o644}})
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: &memoryFetcher{bodies: map[string]string{"b": "x"}}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })

	if err := os.WriteFile(filepath.Join(mnt, "file.txt"), []byte("new"), 0o644); err == nil {
		t.Fatal("write succeeded on a streamed store")
	}
	if err := os.WriteFile(filepath.Join(mnt, "new.txt"), []byte("new"), 0o644); err == nil {
		t.Fatal("creating a file succeeded on a streamed store")
	}
}

// A journal replaced under a mounted filesystem is visible to the next lookup:
// the tree is the source of truth, not a cache of it.
func TestTreeReplacementIsVisible(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	tree := NewTree(map[string]Entry{"one.txt": {Blob: "1", Size: 1, Mode: 0o644}})
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: &memoryFetcher{bodies: map[string]string{"1": "a", "2": "b"}}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })

	if _, err := os.Stat(filepath.Join(mnt, "one.txt")); err != nil {
		t.Fatalf("initial entry missing: %v", err)
	}
	tree.Replace(map[string]Entry{"two.txt": {Blob: "2", Size: 1, Mode: 0o644}})
	if _, err := os.Stat(filepath.Join(mnt, "two.txt")); err != nil {
		t.Fatalf("replaced entry missing: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(mnt, "two.txt"))
	if err != nil || string(got) != "b" {
		t.Fatalf("content = %q (%v)", got, err)
	}
}

// Empty stores still mount: a streamed store with no journal entries is an
// empty directory, not a failure.
func TestEmptyTreeMounts(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, NewTree(nil), Options{Fetcher: &memoryFetcher{}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	entries, err := os.ReadDir(mnt)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("empty tree listed %d entries", len(entries))
	}
	fmt.Fprint(io.Discard, "")
}

// fakePending records what the mount did to a file being written.
type fakePending struct {
	body   []byte
	size   int64
	synced bool
	closed int
}

func (f *fakePending) ReadAt(p []byte, off int64) (int, error) {
	if f.closed > 0 {
		return 0, os.ErrClosed
	}
	if off >= int64(len(f.body)) {
		return 0, io.EOF
	}
	return copy(p, f.body[off:]), nil
}

func (f *fakePending) WriteAt(p []byte, off int64) (int, error) {
	if f.closed > 0 {
		return 0, os.ErrClosed
	}
	f.body = append(f.body, p...)
	return len(p), nil
}

func (f *fakePending) Truncate(size int64) error {
	if f.closed > 0 {
		return os.ErrClosed
	}
	f.size = size
	return nil
}

func (f *fakePending) Sync() error { f.synced = true; return nil }

func (f *fakePending) Close() error { f.closed++; return nil }

// Truncate reaches the mutator when no write handle is open, which is what
// `truncate(2)` and open(O_TRUNC) on an existing file do.
func TestSetattrTruncatesThroughTheMutator(t *testing.T) {
	pending := &fakePending{}
	m := &recordingMutator{pending: pending}
	f := &fileNode{fsys: &FS{mutator: m}, path: "notes.txt", entry: Entry{Path: "notes.txt", Size: 40}}

	in := &fuse.SetAttrIn{}
	in.Valid = fuse.FATTR_SIZE
	in.Size = 7
	out := &fuse.AttrOut{}
	if errno := f.Setattr(context.Background(), nil, in, out); errno != 0 {
		t.Fatalf("setattr: %v", errno)
	}
	if m.truncated != 7 {
		t.Fatalf("truncate(%d), want 7", m.truncated)
	}
	if f.entry.Size != 7 || out.Size != 7 {
		t.Fatalf("sizes after truncate: entry=%d out=%d", f.entry.Size, out.Size)
	}
}

// recordingMutator captures the calls the mount makes.
type recordingMutator struct {
	pending   *fakePending
	truncated int64
}

func (m *recordingMutator) Create(string, uint32) (PendingFile, error) { return m.pending, nil }
func (m *recordingMutator) Open(string, bool) (PendingFile, error)     { return m.pending, nil }
func (m *recordingMutator) Truncate(_ string, size int64) error        { m.truncated = size; return nil }
func (m *recordingMutator) Remove(string) error                        { return nil }
func (m *recordingMutator) MakeDir(string, uint32) error               { return nil }
func (m *recordingMutator) RemoveDir(string) error                     { return nil }
func (m *recordingMutator) Rename(string, string) error                { return nil }

// The same path must keep one inode number: a file manager keys selections,
// refreshes and "is this the same folder" on (mount, inode), and go-fuse hands
// out a fresh number per lookup unless the filesystem supplies one. Nautilus
// showed streamed subdirectories falling apart because of exactly that.
func TestInodeNumbersAreStableAcrossLookups(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	tree := NewTree(map[string]Entry{
		"Adventures/Walk 1/IMG_1.JPG": {Blob: "b", Size: 4, Mode: 0o644},
	})
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, tree, Options{Fetcher: &memoryFetcher{bodies: map[string]string{"b": "data"}}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })

	root := filepath.Join(mnt, "Adventures", "Walk 1")
	first, err := os.Stat(root)
	if err != nil {
		t.Fatal(err)
	}
	// Force the kernel to look the path up again: forget the inode by
	// dropping every reference, then stat a second time.
	for range 3 {
		if _, err := os.Stat(filepath.Join(mnt, "Adventures")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	again, err := os.Stat(root)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := again.Sys().(*syscall.Stat_t).Ino, first.Sys().(*syscall.Stat_t).Ino; got != want {
		t.Fatalf("inode number changed: %d then %d", want, got)
	}
	// And a sibling keeps its own distinct number.
	other, err := os.Stat(filepath.Join(mnt, "Adventures"))
	if err != nil {
		t.Fatal(err)
	}
	if other.Sys().(*syscall.Stat_t).Ino == again.Sys().(*syscall.Stat_t).Ino {
		t.Fatal("two directories share an inode number")
	}
}

// A cached FUSE inode must report journal updates after the tree changes. A
// directory listing or previous stat must not pin a zero-byte placeholder on
// the inode and make a later open look empty.
func TestReplaceRefreshesCachedFileAttributes(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	tree := NewTree(map[string]Entry{"Adventures/clip.jpg": {Path: "Adventures/clip.jpg", Blob: "old", Size: 0}})
	mounted, err := Mount(mnt, tree, Options{Fetcher: &memoryFetcher{bodies: map[string]string{"new": "photo"}}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	p := filepath.Join(mnt, "Adventures", "clip.jpg")
	if info, err := os.Stat(p); err != nil || info.Size() != 0 {
		t.Fatalf("initial size: info=%v err=%v", info, err)
	}
	mounted.Replace(map[string]Entry{"Adventures/clip.jpg": {Path: "Adventures/clip.jpg", Blob: "new", Size: 5}})
	info, err := os.Stat(p)
	if err != nil {
		t.Fatalf("stat after Replace: %v", err)
	}
	if info.Size() != 5 {
		t.Fatalf("cached size after Replace = %d, want 5", info.Size())
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read after Replace: %v", err)
	}
	if string(got) != "photo" {
		t.Fatalf("content = %q, want photo", got)
	}
}

func TestMountReportsFilesystemNameLimit(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, NewTree(nil), Options{Fetcher: &memoryFetcher{}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	var st syscall.Statfs_t
	if err := syscall.Statfs(mnt, &st); err != nil {
		t.Fatalf("statfs: %v", err)
	}
	if st.Namelen != 255 {
		t.Fatalf("filesystem name limit = %d, want 255", st.Namelen)
	}
}

// A rename moves the kernel's dentry but not the absolute paths held by our
// inodes. Reading immediately through the new name must still work.
func TestReadImmediatelyAfterDirectoryRename(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	tree := NewTree(map[string]Entry{
		"Before/nested/a.txt": {Path: "Before/nested/a.txt", Blob: "b", Size: 5},
	})
	renamer := &renameMutator{tree: tree}
	mounted, err := Mount(mnt, tree, Options{
		Fetcher: &memoryFetcher{bodies: map[string]string{"b": "alpha"}},
		Mutator: renamer,
		UID:     uint32(os.Getuid()),
		GID:     uint32(os.Getgid()),
	})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	// Read once so the subtree inodes exist and carry their paths.
	if got := readMounted(t, filepath.Join(mnt, "Before", "nested", "a.txt")); got != "alpha" {
		t.Fatalf("before rename = %q", got)
	}
	if err := os.Rename(filepath.Join(mnt, "Before"), filepath.Join(mnt, "After")); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if got := readMounted(t, filepath.Join(mnt, "After", "nested", "a.txt")); got != "alpha" {
		t.Fatalf("after rename = %q", got)
	}
}

func readMounted(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b)
}

// renameMutator records the rename in the tree like the engine does.
type renameMutator struct {
	mu   sync.Mutex
	tree *Tree
}

func (m *renameMutator) Create(string, uint32) (PendingFile, error) { return nil, os.ErrPermission }
func (m *renameMutator) Open(string, bool) (PendingFile, error)     { return nil, os.ErrPermission }
func (m *renameMutator) Truncate(string, int64) error               { return os.ErrPermission }
func (m *renameMutator) Remove(string) error                        { return nil }
func (m *renameMutator) MakeDir(string, uint32) error               { return nil }
func (m *renameMutator) RemoveDir(string) error                     { return nil }
func (m *renameMutator) Rename(from, to string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := map[string]Entry{}
	m.tree.mu.RLock()
	for p, e := range m.tree.entries {
		if p == from || strings.HasPrefix(p, from+"/") {
			e.Path = to + strings.TrimPrefix(p, from)
			p = e.Path
		}
		next[p] = e
	}
	m.tree.mu.RUnlock()
	m.tree.Replace(next)
	return nil
}

// A rename inside a subdirectory must return. The kernel holds both parents
// locked for the whole request, and an invalidation sent from inside the
// handler waited on that lock forever - every GIO save in a subfolder hung.
func TestNestedRenameDoesNotDeadlock(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	tree := NewTree(map[string]Entry{
		"Before/nested/a.txt":       {Blob: "b", Size: 5},
		"Before/x/.goutputstream-1": {Blob: "b", Size: 5},
	})
	mounted, err := Mount(mnt, tree, Options{
		Fetcher: &memoryFetcher{bodies: map[string]string{"b": "alpha"}},
		Mutator: &renameMutator{tree: tree},
		UID:     uint32(os.Getuid()),
		GID:     uint32(os.Getgid()),
	})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	readMounted(t, filepath.Join(mnt, "Before", "nested", "a.txt"))
	readMounted(t, filepath.Join(mnt, "Before", "x", ".goutputstream-1"))

	done := make(chan error, 2)
	go func() {
		done <- os.Rename(filepath.Join(mnt, "Before", "nested"), filepath.Join(mnt, "Before", "moved"))
	}()
	go func() {
		done <- os.Rename(filepath.Join(mnt, "Before", "x", ".goutputstream-1"), filepath.Join(mnt, "Before", "x", "photo.jpg"))
	}()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("rename: %v", err)
			}
		case <-time.After(5 * time.Second):
			// Leave the mount to the lazy detach in Unmount; failing here is
			// the point.
			t.Fatal("nested rename hung")
		}
	}
	if got := readMounted(t, filepath.Join(mnt, "Before", "moved", "a.txt")); got != "alpha" {
		t.Fatalf("after rename = %q", got)
	}
	if got := readMounted(t, filepath.Join(mnt, "Before", "x", "photo.jpg")); got != "alpha" {
		t.Fatalf("after save rename = %q", got)
	}
}

// Single-path updates keep the directory index exact: implied directories
// appear with their first file and vanish with their last.
func TestTreeIncrementalUpdates(t *testing.T) {
	tree := NewTree(nil)
	tree.Set(Entry{Path: "a/b/c.txt", Blob: "1", Size: 1})
	tree.Set(Entry{Path: "a/d.txt", Blob: "2", Size: 1})
	if e, ok := tree.Get("a/b"); !ok || !e.Dir {
		t.Fatalf("implied dir a/b = %+v %v", e, ok)
	}
	names := func(dir string) []string {
		var out []string
		for _, c := range tree.children(dir) {
			out = append(out, c.name)
		}
		return out
	}
	if got := fmt.Sprint(names("a")); got != "[b d.txt]" {
		t.Fatalf("children(a) = %s", got)
	}
	tree.Delete("a/b/c.txt")
	if _, ok := tree.Get("a/b"); ok {
		t.Fatal("a/b survived its last file")
	}
	if got := fmt.Sprint(names("a")); got != "[d.txt]" {
		t.Fatalf("children(a) after delete = %s", got)
	}
	tree.Delete("a/d.txt")
	if _, ok := tree.Get("a"); ok || tree.hasChildren("") {
		t.Fatal("empty tree still lists a")
	}
	// An explicit empty directory exists on its own.
	tree.Set(Entry{Path: "empty", Dir: true})
	if e, ok := tree.Get("empty"); !ok || !e.Dir {
		t.Fatalf("explicit dir = %+v %v", e, ok)
	}
}

// A path that changes kind gets a new inode of the right kind instead of the
// cached one.
func TestPathChangingKindGetsANewInode(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	tree := NewTree(map[string]Entry{"thing": {Blob: "b", Size: 5}})
	mounted, err := Mount(mnt, tree, Options{Fetcher: &memoryFetcher{bodies: map[string]string{"b": "alpha"}}})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	if info, err := os.Stat(filepath.Join(mnt, "thing")); err != nil || info.IsDir() {
		t.Fatalf("thing as file: %v %v", info, err)
	}
	mounted.Replace(map[string]Entry{"thing/inside.txt": {Blob: "b", Size: 5}})
	deadline := time.Now().Add(3 * time.Second)
	for {
		info, err := os.Stat(filepath.Join(mnt, "thing"))
		if err == nil && info.IsDir() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("thing never became a directory: %v %v", info, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := readMounted(t, filepath.Join(mnt, "thing", "inside.txt")); got != "alpha" {
		t.Fatalf("inside = %q", got)
	}
}

// A sequential read of a file bigger than one readahead window returns every
// byte in order, whatever the kernel's request sizes.
func TestSequentialReadAcrossWindows(t *testing.T) {
	if !fuseAvailable() {
		t.Skip("no /dev/fuse or fusermount on this host")
	}
	var b strings.Builder
	for i := 0; b.Len() < 3*raBlockSize+12345; i++ {
		fmt.Fprintf(&b, "%08d\n", i)
	}
	body := b.String()
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	fetcher := &memoryFetcher{bodies: map[string]string{"big": body}}
	mounted, err := Mount(mnt, NewTree(map[string]Entry{"big.bin": {Blob: "big", Size: int64(len(body))}}), Options{Fetcher: fetcher})
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() { _ = mounted.Unmount() })
	if got := readMounted(t, filepath.Join(mnt, "big.bin")); got != body {
		t.Fatalf("sequential read mismatch: got %d bytes, want %d", len(got), len(body))
	}
	fetcher.mu.Lock()
	fetches := len(fetcher.opened)
	fetcher.mu.Unlock()
	if want := (len(body) + raBlockSize - 1) / raBlockSize; fetches > want+1 {
		t.Fatalf("%d fetches for %d windows", fetches, want)
	}
}

// Directory operations cost the directory, not the store.
func BenchmarkLookupInLargeTree(b *testing.B) {
	entries := map[string]Entry{}
	for d := range 200 {
		for f := range 500 {
			p := fmt.Sprintf("dir%03d/sub/file%04d.jpg", d, f)
			entries[p] = Entry{Blob: "x", Size: 1}
		}
	}
	tree := NewTree(entries)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = tree.Get(fmt.Sprintf("dir%03d/sub", i%200))
		_ = tree.children(fmt.Sprintf("dir%03d", i%200))
	}
}
