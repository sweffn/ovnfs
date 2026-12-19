//go:build windows

package cowtree

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

// lockFile opens the file at path, creating it if need be, with an exclusive
// lock that lasts until it is closed. It waits up to wait for another
// process to let go of the lock. The lock is on one byte far past any page,
// so that it does not stand in the way of this process's own reads.
func lockFile(path string, wait time.Duration) (*os.File, error) {
	assert(wait >= 0)
	assert(wait <= time.Minute)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	const pause = 10 * time.Millisecond
	const flags = windows.LOCKFILE_EXCLUSIVE_LOCK | windows.LOCKFILE_FAIL_IMMEDIATELY
	for range wait/pause + 1 {
		at := windows.Overlapped{Offset: 1<<32 - 1, OffsetHigh: 1<<32 - 1}
		err = windows.LockFileEx(windows.Handle(file.Fd()), flags, 0, 1, 0, &at)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			file.Close()
			return nil, err
		}
		time.Sleep(pause)
	}
	file.Close()
	return nil, ErrLocked
}
