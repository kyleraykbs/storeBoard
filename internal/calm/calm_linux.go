package calm

import (
	"errors"
	"os"
	"strconv"
	"syscall"
)

// renice sets every thread of the process to nice. On Linux niceness belongs
// to a thread, not a process (setpriority on the pid moves only the main
// thread), and the Go runtime has threads before main runs. A thread made
// later inherits the niceness of the thread that made it, so once every
// existing thread is set the whole process stays set; the list is walked
// twice to catch a thread that was being created during the first pass.
// Disk I/O priority follows, because the kernel derives a thread's default
// I/O priority from its niceness.
func renice(nice int) error {
	if nice <= 0 {
		return nil
	}
	var errs []error
	for range 2 {
		tasks, err := os.ReadDir("/proc/self/task")
		if err != nil {
			return syscall.Setpriority(syscall.PRIO_PROCESS, 0, nice)
		}
		errs = errs[:0]
		for _, t := range tasks {
			tid, err := strconv.Atoi(t.Name())
			if err != nil {
				continue
			}
			if err := syscall.Setpriority(syscall.PRIO_PROCESS, tid, nice); err != nil && !errors.Is(err, syscall.ESRCH) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
