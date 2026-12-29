package streamfs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A test (or a daemon of a normal user) that ends while something still holds
// the mount must not leave a dead endpoint behind for every later `df`.
func TestUnmountDetachesABusyMount(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no /dev/fuse")
	}
	mnt := filepath.Join(t.TempDir(), "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	mounted, err := Mount(mnt, NewTree(map[string]Entry{"a.txt": {Blob: "b", Size: 5}}), Options{
		Fetcher: &memoryFetcher{bodies: map[string]string{"b": "alpha"}},
		UID:     uint32(os.Getuid()),
		GID:     uint32(os.Getgid()),
	})
	if err != nil {
		t.Skipf("mount: %v", err)
	}
	held, err := os.Open(mnt)
	if err != nil {
		t.Fatal(err)
	}
	uerr := mounted.Unmount()
	mounts, err := os.ReadFile("/proc/self/mounts")
	held.Close()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(mounts), " "+mnt+" ") {
		_ = mounted.server.Unmount()
		t.Fatalf("still mounted after Unmount (err=%v)", uerr)
	}
	if uerr != nil {
		t.Fatalf("Unmount: %v", uerr)
	}
}
