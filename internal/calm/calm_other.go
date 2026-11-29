//go:build !linux

package calm

import "syscall"

// renice lowers the process's priority where niceness is per process.
func renice(nice int) error {
	if nice <= 0 {
		return nil
	}
	return syscall.Setpriority(syscall.PRIO_PROCESS, 0, nice)
}
