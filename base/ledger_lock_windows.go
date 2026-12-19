//go:build windows

package base

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

// lockLedger takes an exclusive byte-range lock on path, waiting up to wait
// for another process to release it. Closing the returned file releases it.
func lockLedger(path string, wait time.Duration) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	for {
		var overlapped windows.Overlapped
		err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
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
