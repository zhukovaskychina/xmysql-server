package manager

import (
	"os"
	"syscall"
)

// For existing append logs, persist data and all metadata needed to read
// it (including file length). Creation, rotation and renames retain fsync.
func syncLogData(f *os.File) error {
	c, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var result error
	err = c.Control(func(fd uintptr) {
		for {
			result = syscall.Fdatasync(int(fd))
			if result != syscall.EINTR {
				break
			}
		}
	})
	if err != nil {
		return err
	}
	if result == syscall.ENOSYS || result == syscall.EINVAL {
		return f.Sync()
	}
	return result
}
