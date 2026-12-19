// Package cowtree keeps an ordered map from byte keys to byte values in one
// file, for one process: a copy-on-write B+tree of fixed pages with atomic,
// durable commits. It exists so that the cache ledger needs no database
// dependency, and it is written to the rules of TigerStyle: every quantity
// has a limit, all memory is allocated when the file is opened, control flow
// is loops with a stated bound and no recursion, and what the code relies on
// is asserted where it relies on it.
//
// # The file
//
// The file is pages of [PageSize] bytes. Pages 0 and 1 hold a meta record
// each; a commit writes the one its sequence number selects, so the other
// still names the tree before it. Every other page is a branch, a leaf, part
// of an overflow run that holds one large value, or free. Each page carries
// a checksum of its bytes, its own number and the stamp of the transaction
// that wrote it, and whatever leads to a page names that stamp. All three
// are checked whenever a page is read from the file: a torn or misplaced
// write, or a page another transaction wrote, is found, not followed.
//
// # Commits
//
// A change never writes a page of the committed tree. It copies the pages on
// the way from the root to what it changes into free pages, and the commit
// is: write those, sync, write the meta record, sync. A crash at any point
// leaves a file that opens as the tree before the commit or the tree after
// it. Which pages are free is not stored. A store just opened knows none,
// and grows the file, until [DB.Reclaim] reads the whole tree: the rest is
// free.
//
// # Memory
//
// Pages are read with ReadAt into [framesCount] buffers, never mapped, so
// what the store holds in memory is the same whatever the size of the file.
// Values are copied into the caller's buffer.
//
// # Failure
//
// An error from the storage ends the transaction, which leaves the tree as
// it was; an error from the last step of a commit is [ErrPending], and the
// next Update settles it. A page that fails its checks is [ErrCorrupt]. A
// failed assertion is [ErrBroken]: it stops the store, not the process,
// since what it holds is a cache. After either the store answers nothing
// more and [DB.Damaged] is true.
package cowtree

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stencil-hq/ovnfs/internal/durable"
)

// The limits. Everything the store does is bounded by one of them.
const (
	PageSize     = 16 << 10 // bytes of a page
	KeySizeMax   = 1 << 10  // bytes of a key; a key holds at least one
	ValueSizeMax = 64 << 20 // bytes of a value

	pagesMaxDefault = 1 << 20          // pages of a file: 16 GiB
	pagesMeta       = 2                // the pages that hold meta records
	depthMax        = 12               // pages on the way from the root to a leaf
	framesCount     = 256              // pages held in memory: 4 MiB
	readersMax      = 64               // View transactions open at once
	metaSize        = 512              // bytes of a meta record: one sector
	metaMagic       = 0x65657274776f63 // "cowtree"
	metaVersion     = 1
	lockWait        = 5 * time.Second // for the lock of a process that is exiting
)

var (
	ErrCorrupt   = errors.New("cowtree: the file is damaged")
	ErrBroken    = errors.New("cowtree: an assertion failed")
	ErrFull      = errors.New("cowtree: the file or the tree is at its limit")
	ErrKeySize   = errors.New("cowtree: a key holds 1 to 1024 bytes")
	ErrValueSize = errors.New("cowtree: a value holds at most 64 MiB")
	ErrClosed    = errors.New("cowtree: closed")
	ErrPending   = errors.New("cowtree: a commit may not have reached the file")
	ErrLocked    = errors.New("cowtree: the file is locked by another process")
)

// Storage is the file as the store uses it. Tests put one in its place that
// loses power and returns errors.
type Storage interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Size() (int64, error)
	Close() error
}

type fileStorage struct{ *os.File }

// Sync is [durable.Sync], as for the rest of what ovnfs keeps: on macOS a
// commit survives a crash of the process or the kernel, and may not survive
// lost power. The file then holds the tree before it or, the drive having
// kept the record and not a page, one that is found damaged by that page's
// stamp, and the ledger starts over.
func (s fileStorage) Sync() error { return durable.Sync(s.File) }

func (s fileStorage) Size() (int64, error) {
	assert(s.File != nil)
	info, err := s.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// meta is what a meta record says of a commit.
type meta struct {
	sequence   uint64 // of the commit: the record at page sequence%2
	root       uint32 // 0: the tree holds nothing
	rootStamp  uint64 // of the root page; see page.go
	depth      uint8  // levels below the root; a leaf is level 0
	pagesCount uint32 // pages the file holds, the meta pages included
	nextID     uint64 // the last number Sequence gave out
}

// DB is an open file.
type DB struct {
	storage Storage
	write   sync.Mutex   // one Update at a time
	swap    sync.RWMutex // Views hold it; a commit takes it to publish its tree
	cache   cache
	readers chan *Tx
	damaged atomic.Bool

	meta   meta // swap: the committed tree
	closed bool // swap

	// The writer's, under write. The buffers are used with the cache locked.
	alloc   allocator
	failed  error // the meta record of pending may or may not have reached the file; see finish
	pending meta
	writer  Tx
	path    [depthMax]step
	scratch [PageSize]byte
	cell    [cellSizeMax]byte
	header  [headerSize]byte
	record  [metaSize]byte
}

// Tx is a transaction: a View reads the tree of one commit, an Update reads
// and changes its own. The first error ends it: every later call does
// nothing, and View or Update returns the error.
type Tx struct {
	db       *DB
	meta     meta
	stamp    uint64 // of the pages an Update writes
	writable bool
	changed  bool
	err      error
}

// Open opens the file at path, creating it if need be, and locks it against
// other processes.
func Open(path string) (*DB, error) {
	assert(path != "")
	file, err := lockFile(path, lockWait)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	db, err := OpenStorage(fileStorage{file}, pagesMaxDefault)
	if err != nil {
		file.Close()
		return nil, err
	}
	if info.Size() == 0 {
		if err := durable.Dir(filepath.Dir(path)); err != nil {
			db.Close()
			return nil, err
		}
	}
	return db, nil
}

// OpenStorage opens a store of at most pagesMax pages on storage, which
// Close closes. All the memory the store uses is allocated here.
func OpenStorage(storage Storage, pagesMax uint32) (*DB, error) {
	assert(storage != nil)
	assert(pagesMax > pagesMeta)
	assert(pagesMax <= pagesMaxDefault)
	db := &DB{storage: storage, readers: make(chan *Tx, readersMax)}
	for range readersMax {
		db.readers <- new(Tx)
	}
	db.cache.init(storage)
	size, err := storage.Size()
	if err != nil {
		return nil, err
	}
	if size == 0 {
		db.meta = meta{pagesCount: pagesMeta}
		if err := db.metaWrite(db.meta); err != nil {
			return nil, err
		}
		if err := storage.Sync(); err != nil {
			return nil, err
		}
	} else {
		if db.meta, err = db.metaRead(); err != nil {
			return nil, err
		}
	}
	if db.meta.pagesCount > pagesMax {
		return nil, corrupt("the file holds %d pages, over the limit of %d", db.meta.pagesCount, pagesMax)
	}
	assert(db.meta.pagesCount >= pagesMeta)
	assert(db.meta.depth < depthMax)
	db.alloc.init(pagesMax, db.meta.pagesCount, db.meta.root == 0)
	return db, nil
}

// metaEncode writes m as the meta record for its sequence number.
func metaEncode(record []byte, m meta) {
	assert(len(record) == metaSize)
	assert(m.pagesCount >= pagesMeta)
	assert(m.depth < depthMax)
	clear(record)
	le.PutUint32(record[4:], uint32(m.sequence%pagesMeta))
	le.PutUint64(record[8:], m.sequence)
	record[16], record[17] = kindMeta, m.depth
	le.PutUint64(record[24:], metaMagic)
	le.PutUint32(record[32:], metaVersion)
	le.PutUint32(record[36:], PageSize)
	le.PutUint32(record[40:], m.root)
	le.PutUint32(record[44:], m.pagesCount)
	le.PutUint64(record[48:], m.nextID)
	le.PutUint64(record[56:], m.rootStamp)
	le.PutUint32(record, crc32.Checksum(record[4:], castagnoli))
}

// metaDecode reads the meta record of page, if record holds a whole one.
func metaDecode(record []byte, page uint32) (m meta, ok bool) {
	assert(len(record) == metaSize)
	assert(page < pagesMeta)
	if crc32.Checksum(record[4:], castagnoli) != le.Uint32(record) {
		return m, false
	}
	if record[16] != kindMeta || le.Uint64(record[24:]) != metaMagic || le.Uint32(record[32:]) != metaVersion || le.Uint32(record[36:]) != PageSize {
		return m, false
	}
	m = meta{sequence: le.Uint64(record[8:]), depth: record[17], root: le.Uint32(record[40:]), pagesCount: le.Uint32(record[44:]), nextID: le.Uint64(record[48:]), rootStamp: le.Uint64(record[56:])}
	if le.Uint32(record[4:]) != page || m.sequence%pagesMeta != uint64(page) {
		return m, false // written for the other page
	}
	if m.depth >= depthMax || m.pagesCount < pagesMeta || m.root == 1 || m.root >= m.pagesCount {
		return m, false
	}
	if (m.root == 0) != (m.rootStamp == 0) {
		return m, false
	}
	return m, true
}

func (db *DB) metaWrite(m meta) error {
	assert(m.root == 0 || m.root >= pagesMeta)
	assert(m.root < m.pagesCount)
	assert((m.root == 0) == (m.rootStamp == 0))
	metaEncode(db.record[:], m)
	_, err := db.storage.WriteAt(db.record[:], int64(m.sequence%pagesMeta)*PageSize)
	return err
}

// metaRead returns the newer of the two meta records that are whole.
func (db *DB) metaRead() (newest meta, err error) {
	found := false
	for page := range uint32(pagesMeta) {
		n, err := db.storage.ReadAt(db.record[:], int64(page)*PageSize)
		if n != metaSize {
			if err != nil && err != io.EOF {
				return newest, err
			}
			continue
		}
		if m, ok := metaDecode(db.record[:], page); ok && (!found || m.sequence > newest.sequence) {
			newest, found = m, true
		}
	}
	if !found {
		return newest, corrupt("no meta record is whole")
	}
	assert(newest.pagesCount >= pagesMeta) // metaDecode saw to it
	return newest, nil
}

// Damaged reports whether the store stopped over a damaged file or a failed
// assertion. The file is then of no more use.
func (db *DB) Damaged() bool { return db.damaged.Load() }

// Close closes the storage. Transactions end first.
func (db *DB) Close() error {
	db.write.Lock()
	defer db.write.Unlock()
	db.swap.Lock()
	defer db.swap.Unlock()
	assert(db.storage != nil)
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	return db.storage.Close()
}

// usable is nil while transactions may run; swap or write is held.
func (db *DB) usable() error {
	if db.closed {
		return ErrClosed
	}
	if db.damaged.Load() {
		return ErrCorrupt
	}
	return nil
}

// judge notes what an error says of the store.
func (db *DB) judge(err error) error {
	if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrBroken) {
		db.damaged.Store(true)
	}
	return err
}

// recovered turns a panic, which is a failed assertion, into err. The store
// stops there: its memory is no longer known to be what the code expects.
func (db *DB) recovered(err *error) {
	assert(err != nil)
	if r := recover(); r != nil {
		*err = db.judge(fmt.Errorf("%w: %v\n%s", ErrBroken, r, debug.Stack()))
	}
}

// View calls fn with a transaction that reads the tree of the last commit,
// all of it as of that commit. At most readersMax run at once; more wait.
// fn starts no transaction of its own: a commit that waits for this View
// would keep it waiting.
func (db *DB) View(fn func(tx *Tx) error) (err error) {
	assert(fn != nil)
	tx := <-db.readers
	defer func() { *tx = Tx{}; db.readers <- tx }()
	db.swap.RLock()
	defer db.swap.RUnlock()
	if err := db.usable(); err != nil {
		return err
	}
	defer db.recovered(&err)
	*tx = Tx{db: db, meta: db.meta}
	if err = fn(tx); err == nil {
		err = tx.err
	}
	assert(tx.meta == db.meta) // a View changes nothing
	assert(!tx.changed)
	return db.judge(err)
}

// Update calls fn with a transaction that changes the tree, and commits what
// it did when fn returns nil and no call failed. Otherwise the tree stays as
// it was, but for an error from the last step of the commit, which leaves it
// open whether the file has the new tree. That error is [ErrPending], and
// the next Update first sees to it that the file has the tree (see finish):
// what the failed Update did then shows after all. One Update runs at a
// time; Views go on beside it and see its tree once it has committed.
func (db *DB) Update(fn func(tx *Tx) error) (err error) {
	assert(fn != nil)
	db.write.Lock()
	defer db.write.Unlock()
	if err := db.usable(); err != nil {
		return err
	}
	defer db.recovered(&err)
	if db.failed != nil {
		if err := db.finish(); err != nil {
			return err
		}
	}
	tx := &db.writer
	*tx = Tx{db: db, meta: db.meta, writable: true}
	tx.meta.sequence++
	for tx.stamp == 0 {
		tx.stamp = rand.Uint64()
	}
	if err = fn(tx); err == nil {
		err = tx.err
	}
	assert(tx.meta.sequence == db.meta.sequence+1)
	if err == nil && tx.changed {
		err = db.commit(tx)
	}
	if err != nil || !tx.changed {
		db.rollback()
	}
	*tx = Tx{}
	return db.judge(err)
}

// commit makes tx's tree the committed one: its pages, a sync, the meta
// record, a sync. Until the record is whole in the file the old one stands.
func (db *DB) commit(tx *Tx) error {
	assert(tx.writable)
	assert(tx.meta.sequence == db.meta.sequence+1)
	if err := db.cache.flush(); err != nil {
		return err
	}
	if err := db.storage.Sync(); err != nil {
		return err
	}
	next := tx.meta
	next.pagesCount = db.alloc.pagesCount
	assert(next.root < next.pagesCount)
	// From here the record may be in the file whatever the calls return, so
	// an error leaves two trees this process cannot tell apart.
	err := db.metaWrite(next)
	if err == nil {
		err = db.storage.Sync()
	}
	if err != nil {
		db.pending, db.failed = next, fmt.Errorf("%w: %w", ErrPending, err)
		return db.failed
	}
	db.swap.Lock()
	db.meta = next
	db.swap.Unlock()
	db.alloc.commit()
	return nil
}

// finish settles a commit whose meta record may or may not have reached the
// file, in favour of the commit: its pages are in the file, the sync before
// the record having returned, and no page was written since, so the record
// is written again. Written again and not only synced again: a sync that
// failed may have dropped what it was to write. Until that works the store
// writes nothing else, and Views read the tree before the commit, which is
// whole either way.
func (db *DB) finish() error {
	assert(db.failed != nil)
	assert(db.pending.sequence == db.meta.sequence+1)
	assert(db.pending.pagesCount == db.alloc.pagesCount)
	err := db.metaWrite(db.pending)
	if err == nil {
		err = db.storage.Sync()
	}
	if err != nil {
		return db.failed
	}
	db.swap.Lock()
	db.meta = db.pending
	db.swap.Unlock()
	// The failed Update gave back the pages of the tree that now stands.
	db.alloc.unknown()
	db.failed = nil
	return nil
}

// rollback forgets the pages the transaction wrote. They were free pages,
// and are again.
func (db *DB) rollback() {
	assert(db.writer.writable)
	db.cache.mu.Lock()
	defer db.cache.mu.Unlock()
	db.cache.drop(db.alloc.private)
	db.alloc.rollback()
}

// Reclaim learns which pages of the file no tree uses, by reading the whole
// tree, if the store does not know: the file does not say. Until then, after
// it is opened, the store reuses only the pages its own commits gave back
// and otherwise grows the file. The reading takes as long as the tree is
// large and keeps Updates waiting, not Views: it is for a caller's idle
// time, before it writes much.
func (db *DB) Reclaim() (err error) {
	db.write.Lock()
	defer db.write.Unlock()
	if err := db.usable(); err != nil {
		return err
	}
	if db.failed != nil || db.alloc.known {
		return nil // known, or not to be until the next Update has settled a commit
	}
	defer db.recovered(&err)
	tx := Tx{db: db, meta: db.meta}
	err = tx.scan(db.alloc.use)
	db.alloc.learned(err == nil)
	return db.judge(err)
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

// assert stops the store when the code is not in a state it was written
// for; see [DB.recovered].
func assert(ok bool) {
	if !ok {
		panic("a state the code does not allow")
	}
}
