package base

import "golang.org/x/sys/unix"

// unmap lets go of the pages of the mapped segments that reads brought in,
// which a walk does after a write. They stay in the page cache, where a later
// read faults them in again, and no longer count as the daemon's memory.
func (l *ledger) unmap() {
	l.mu.RLock()
	for _, s := range l.segs {
		if s.mapped {
			_ = unix.Madvise(s.data, unix.MADV_DONTNEED)
		}
	}
	l.mu.RUnlock()
}
