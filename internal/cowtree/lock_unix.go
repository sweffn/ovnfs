//go:build !windows

package cowtree

import (
	"errors"
	"os"
	"syscall"
	"time"
)

// lockFile opens the file at path, creating it if need be, with an exclusive
// lock that lasts until it is closed. It waits up to wait for another
// process to let go of the lock.
func lockFile(path string, wait time.Duration) (*os.File, error) {
	assert(wait >= 0)
	assert(wait <= time.Minute)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	const pause = 10 * time.Millisecond
	for range wait/pause + 1 {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			file.Close()
			return nil, err
		}
		time.Sleep(pause)
	}
	file.Close()
	return nil, ErrLocked
}
