//go:build !linux

package base

// unmap is for the hosts that count a mapped file's pages as the daemon's
// memory until they are let go; see the Linux one.
func (l *ledger) unmap() {}
