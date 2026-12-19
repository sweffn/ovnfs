//go:build !windows

package base

import (
	"errors"
	"os"
	"syscall"
	"time"
)

// lockLedger takes an exclusive flock on path, waiting up to wait for another
// process to release it. Closing the returned file releases the lock.
func lockLedger(path string, wait time.Duration) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			f.Close()
			return nil, err
		}
		if !time.Now().Before(deadline) {
			f.Close()
			return nil, errors.New("the cache ledger is locked by another process")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
