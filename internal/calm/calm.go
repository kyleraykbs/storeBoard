// Package calm keeps the daemon in the background: a bound on the threads Go
// runs on, and a lower scheduling priority for the whole process.
package calm

import (
	"os"
	"runtime"
)

// Apply bounds the Go runtime to threads OS threads (0 leaves it alone, as
// does a GOMAXPROCS environment variable, which is the operator's word) and
// renices the process to nice. It returns the thread bound now in effect.
func Apply(threads, nice int) (int, error) {
	if threads > 0 && os.Getenv("GOMAXPROCS") == "" {
		runtime.GOMAXPROCS(min(threads, runtime.NumCPU()))
	}
	return runtime.GOMAXPROCS(0), renice(nice)
}
