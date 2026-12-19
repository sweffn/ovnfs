package base

import (
	"crypto/sha256"
	"io"
	"io/fs"
	"math"
	"os"
	"sync/atomic"

	"github.com/stencil-hq/ovnfs/internal/hostfile"
	"github.com/stencil-hq/ovnfs/internal/ident"
	"github.com/stencil-hq/ovnfs/internal/search/fsys"
)

// heldFile is where builds before the ledger kept a snapshot's record of
// the files below its cache roots, as JSON lines; a snapshot such a build
// took keeps it (see [heldRecord]).
const heldFile = "held"

// sumSize is the bytes of a SHA-256 digest a record keeps: enough to tell
// two files apart by their bytes, short enough to keep one per file.
const sumSize = 16

// heldEntry is a file below a cache root as a walk saw it: what identifies it
// in the folder, the change time it had, and the sum of its bytes then.
type heldEntry struct {
	ino   uint64
	size  int64
	mtime int64
	typ   fs.FileMode
	ctime int64
	sum   [sumSize]byte
}

// heldEntryOf describes the non-directory entry info, which must carry an
// inode (Unix). Directories are born, not changed: the fence shows them by
// birth time alone. The change time is left for the caller to fill in.
func heldEntryOf(info os.FileInfo) (heldEntry, bool) {
	id, ok := ident.Of(info)
	if !ok || id.Space() != ident.State || info.IsDir() {
		return heldEntry{}, false
	}
	return heldEntry{ino: id.Value(), size: info.Size(), mtime: info.ModTime().UnixNano(), typ: info.Mode().Type()}, true
}

// heldEntryOfOrZero describes info, or a zero entry that is no file's.
func heldEntryOfOrZero(info os.FileInfo) heldEntry {
	e, _ := heldEntryOf(info)
	return e
}

// same reports whether e and o are the same entry: the folder's same inode,
// type, size and modification time.
func (e heldEntry) same(o heldEntry) bool {
	return e.ino == o.ino && e.typ == o.typ && e.size == o.size && e.mtime == o.mtime
}

// sumOf returns the sum of the bytes of the open file, read from its start
// without moving its offset (a reader of the descriptor keeps its place), and
// the change time the file had throughout the read. It fails when the file is
// not the entry e when read, or changes while it is read: the caller then
// answers for it as it did before. A file that is no regular file has no
// bytes to sum.
func sumOf(file *os.File, e heldEntry) ([sumSize]byte, int64, error) {
	var sum [sumSize]byte
	if e.typ != 0 {
		return sum, 0, nil
	}
	before, err := fsys.FileChangeTime(file)
	if err != nil {
		return sum, 0, err
	}
	info, err := file.Stat()
	now, ok := heldEntryOf(info)
	if err != nil || !ok || !now.same(e) {
		return sum, 0, fs.ErrInvalid
	}
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(file, 0, math.MaxInt64)); err != nil {
		return sum, 0, err
	}
	if after, err := fsys.FileChangeTime(file); err != nil || after != before {
		return sum, 0, fs.ErrInvalid
	}
	copy(sum[:], h.Sum(nil))
	return sum, before, nil
}

// A snapshot's fence hides a file once its change time passes, since that is
// the only stamp no tool sets back: a file made after the fence may carry any
// mtime, and so may one rewritten in place. But a change time also moves when
// nothing in the file did: another name is linked to it or unlinked (a package
// manager linking a store file into another tree, a backup or a cleaned-up
// worktree), which is the common case for the hard-linked files of a
// dependency tree. So the folder's ledger sums the files below its cache
// roots, and a file past a snapshot's fence stays while the ledger has a row
// the fence can use for its path (see [ledger.at]) and the file is still that
// row's inode, type, size and mtime with the same bytes: the snapshot then
// answers for it at that change time. Anything else past the fence leaves the
// view as before, and a file whose bytes differ is forgotten by the snapshot,
// so it never comes back there.
//
// The rows a snapshot uses are made or confirmed by a walk of the cache roots
// begun after its fence, so they hold files the view never looked up. A file
// changed before the walk reaches it has no row the snapshot can use: the
// view answers for it as it did before.

// record returns the ledger's row for the file at view path p that the
// snapshot's fence can use, or else what an earlier build's record of the
// snapshot has of it, unless the snapshot forgot p.
func (c *Caches) record(p string) (heldEntry, bool) {
	if c.ledger == nil || c.fence.at == 0 {
		return heldEntry{}, false
	}
	c.heldMu.Lock()
	gone := c.forgotten[p]
	c.heldMu.Unlock()
	if gone {
		return heldEntry{}, false
	}
	if e, ok := c.ledger.at(p, c.fence.at); ok {
		return e, true
	}
	return c.earlier.find(p, nil)
}

// held reports whether the snapshot answers for the folder's entry that info,
// its lstat data at host, describes at view path p, whose change time is past
// the fence. file is that entry open, when the caller has it: its bytes are
// read through that descriptor, the ones the view serves. The ledger's sum
// for the file's change time now spares the read where a walk made one. An
// answer is remembered by change time, so a later lookup at the same time
// needs no read. An entry that is no longer the recorded file, or whose bytes
// differ, is forgotten.
func (c *Caches) held(p, host string, info os.FileInfo, file *os.File) bool {
	e, ok := heldEntryOf(info)
	if !ok {
		return false
	}
	old, there := c.record(p)
	if !there {
		return false
	}
	if !old.same(e) {
		c.forget(p)
		return false
	}
	ctime, err := fsys.ChangeTime(host, info)
	if err != nil {
		return false
	}
	c.heldMu.Lock()
	answered, was := c.answers[p]
	c.heldMu.Unlock()
	if was && ctime == answered && ctime != 0 {
		return true
	}
	sum, at, read := [sumSize]byte{}, ctime, false
	if now, ok := c.ledger.newest(p); ok && now.same(e) && now.ctime == ctime {
		sum = now.sum
	} else if old.typ == 0 {
		if file == nil {
			if file, err = hostfile.Open(host); err != nil {
				return false
			}
			defer file.Close()
		}
		if sum, at, err = sumOf(file, old); err != nil {
			return false
		}
		heldReads.Add(1)
		read = true
	}
	if sum != old.sum {
		c.forget(p)
		return false
	}
	c.answer(p, at, read)
	return true
}

// answersKept is the answers a snapshot remembers, which bounds what it
// keeps in memory for a folder of any size.
const answersKept = 1024

// heldReads counts the files a snapshot's reads summed, for tests.
var heldReads atomic.Int64

// answer remembers that the snapshot answered for p at change time ctime.
// Dropping answers only costs a later sum. read says that the answer took a
// read of the file, no walk having seen it at that change time. Once as many
// answers did as the snapshot remembers, remembering spares no more reads:
// the folder was relinked at large, by an install, a backup or a removed
// worktree. The snapshot then asks for a walk, which records those files at
// the change time they have now, for every snapshot on the folder.
func (c *Caches) answer(p string, ctime int64, read bool) {
	c.heldMu.Lock()
	if c.answers == nil || len(c.answers) >= answersKept {
		c.answers = make(map[string]int64)
	}
	c.answers[p] = ctime
	again := false
	if read {
		if c.reads++; c.reads >= answersKept {
			c.reads, again = 0, true
		}
	}
	c.heldMu.Unlock()
	if again {
		c.ledger.again(c)
	}
}

// forget ends the snapshot's record of the file at view path p, which the view
// answered absent or changed, so that no later change brings it back.
func (c *Caches) forget(p string) {
	if _, ok := c.record(p); !ok {
		return // negative lookups of names never recorded must not accumulate
	}
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	delete(c.answers, p)
	if c.forgotten == nil {
		c.forgotten = make(map[string]bool)
	}
	c.forgotten[p] = true
}
