package calm

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func TestApplyBoundsThreads(t *testing.T) {
	if os.Getenv("GOMAXPROCS") != "" {
		t.Skip("GOMAXPROCS is set: Apply leaves it alone by design")
	}
	prev := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	got, err := Apply(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1 {
		t.Fatalf("GOMAXPROCS = %d, want 1", got)
	}
}

// Renicing is one-way for an unprivileged process, so it runs in a child.
func TestReniceEveryThread(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("per-thread niceness is Linux's")
	}
	if os.Getenv("CALM_CHILD") == "1" {
		if _, err := Apply(0, 7); err != nil {
			t.Fatal(err)
		}
		tasks, err := os.ReadDir("/proc/self/task")
		if err != nil {
			t.Fatal(err)
		}
		for _, task := range tasks {
			tid, _ := strconv.Atoi(task.Name())
			// getpriority's raw syscall returns 20-nice.
			prio, err := syscall.Getpriority(syscall.PRIO_PROCESS, tid)
			if err != nil {
				continue // the thread exited
			}
			if nice := 20 - prio; nice != 7 {
				t.Fatalf("thread %d nice %d, want 7", tid, nice)
			}
		}
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	out, err := runChild(exe)
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	if !strings.Contains(out, "PASS") {
		t.Fatalf("child did not pass:\n%s", out)
	}
}
