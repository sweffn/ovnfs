package base

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/stencil-hq/ovnfs/internal/cowtree"
)

// A ledger records the files below the cache roots of one source folder, for
// every base on it and every snapshot of those bases (see [Caches.held]). A
// row says that while the file at a path had a change time, it was this
// inode, type, size and mtime and its bytes summed to this sum, and that a
// walk begun at seen still found it at that change time. A change time moves
// on every change to the file and is never set back, so the row's sum is the
// file's bytes for as long as it keeps that change time. A snapshot fenced at
// F uses a path's row whose change time is before F and whose seen is at or
// after F: the file's bytes at F.
//
// Rows are never per snapshot: a walk extends the seen of the rows whose file
// still has their change time and hashes only the files no row describes, so
// after a folder's first walk a new snapshot, base or revision costs a stat
// of each file below the cache roots and a read of those that changed. One
// walk at a time runs per folder, serving every snapshot fenced before it
// began (ledger_walk.go).
//
// A folder's ledger is a file of its own in the ledger directory, named by a
// sum of the folder's path: an ordered map with atomic commits
// (internal/cowtree), which has one writer, so that the walks of two folders
// do not wait for each other. A key begins with its kind: a record per
// directory, keyed by its view path, the seens of the records, keyed by
// their ids, the fences of the live snapshots, the floor and the folder's
// path. A record holds the rows of the directory's files (ledger_record.go),
// as a walk lists a directory and finds nearly all of them as recorded: the
// newest row of a file then takes the seen of its record, and that of a
// record found as it is is the ledger's floor, the start of the last walk
// that swept. So a walk writes nothing for a directory in which nothing
// changed, and the floor once.
const (
	ledgerName  = "ledger."
	ledgerExt   = ".db"
	ledgerClock = "clock."
	// The kinds of key.
	ledgerDirs   = 'd'
	ledgerSeens  = 's'
	ledgerFences = 'f'
	ledgerFloor  = 'w' // the one key of its kind
	ledgerFolder = 'p' // likewise
	// ledgerPathMax is the longest view path of a directory that has a
	// record: its key is the kind and the path.
	ledgerPathMax = cowtree.KeySizeMax - 1
	// walkedFile, in a snapshot's directory, marks that a walk begun past its
	// fence ended.
	walkedFile = "walked"
)

// ledgerSums counts the files ledger walks read, for tests.
var ledgerSums atomic.Int64

// fenced reports whether a snapshot fenced at f uses a row: one whose change
// time is before f, made or confirmed by a walk begun at or after f.
func fenced(f, ctime, seen int64) bool { return ctime < f && f <= seen }

// ledger is one source folder's record; see above. It is shared through
// ledgers by every base on the folder.
type ledger struct {
	file, folder    string
	db              *cowtree.DB // nil: the ledger holds nothing, its file could not be opened
	looked, lookKey []byte      // the walker's: the record look read last, and its key
	clock           string      // the file a walk reads the volume's clock off
	fault           func(string)
	stop            <-chan struct{} // the registry stopping takes
	refs            int             // ledgers.Mutex

	// Lookups come in bursts for the files of a few directories, from every
	// checkout on the folder at once, and a read transaction for each costs
	// several times the lookup. So the records lookups fetched are kept until
	// the next write, which can change any of them.
	rmu    sync.RWMutex
	read   map[string]ledgerRead // rmu: by directory, since the write that made writes what it is
	writes uint64                // rmu: the writes so far
	closed bool                  // rmu
	// What a seen of seenFloor is (see seenAt). The walker alone changes
	// these, under rmu, and reads them as it is.
	floor int64    // the start of the last walk that swept, as the store has it
	pass  int64    // the start of the walk in hand, 0 for none
	bits  []uint64 // by record id: that walk found the record as it is
	doubt bool     // the walker's: a write of its failed, see resync

	wmu     sync.Mutex    // guards the walk state below and the snapshots' dropped
	waiting []*Caches     // snapshots waiting for a walk begun past their fence
	earlier []*heldRecord // the records earlier builds left with the folder's snapshots
	running bool
	poke    chan struct{} // a waiting snapshot was dropped
	closing chan struct{}
	walkers sync.WaitGroup
}

// ledgerRead is a directory's record as a lookup fetched it, with its seen
// as stored; a directory that has none is kept as such.
type ledgerRead struct {
	record ledgerRecord
	seen   int64
}

// readsKept is the directories whose records lookups keep.
const readsKept = 4096

// wrote ends what lookups kept, after a write that changed the store, and
// notes the records the write's walk found as they are, once it committed:
// a lookup that read a record before the commit must not take the pass for
// the rows the commit replaced, and tells the one from the other by writes.
func (l *ledger) wrote(w *ledgerWriting, err error) {
	if err != nil {
		l.doubt = true
	}
	if !w.wrote && (err != nil || len(w.passing) == 0) {
		return
	}
	l.rmu.Lock()
	defer l.rmu.Unlock()
	if w.wrote {
		l.read, l.writes = nil, l.writes+1
	}
	if err != nil {
		return
	}
	for _, id := range w.passing {
		if n := int(id/64) + 1; n > len(l.bits) {
			l.bits = append(l.bits, make([]uint64, n-len(l.bits))...)
		}
		l.bits[id/64] |= 1 << (id % 64)
	}
}

// seenAt returns the seen of record id, stored as seen. One of seenFloor
// is the floor, or the start of the walk in hand once that walk passed the
// record: a pass is in memory only, so a walk that ends by a sweep writes its
// start once, as the new floor, and one that does not has its passes written
// out before the next walk begins or the ledger closes (settle).
func (l *ledger) seenAt(seen int64, id uint64) int64 {
	if seen != seenFloor {
		return seen
	}
	if l.passed(id) {
		return max(l.floor, l.pass)
	}
	return l.floor
}

// passed reports whether the walk in hand found record id as it is.
func (l *ledger) passed(id uint64) bool {
	return id/64 < uint64(len(l.bits)) && l.bits[id/64]>>(id%64)&1 != 0
}

// resync follows a write of the walker's that failed. The store may hold
// what it wrote all the same, at once or when its next write sees to that
// (see [cowtree.ErrPending]): records, seens and the floor. So the store
// settles which, with a write of nothing, and the ledger forgets what
// lookups kept, of the tree before, and reads the floor again. What the walk
// in hand passed stays: a pass is noted once its write is in the store (see
// wrote), and the next walk gives it its seen (see settle). A walk ends at a
// write that fails, so none goes on to sweep without the passes of that
// write.
func (l *ledger) resync() error {
	if !l.doubt {
		return nil
	}
	floor := int64(0)
	err := l.db.Update(func(tx *cowtree.Tx) error {
		floor = floorOf(tx)
		return nil
	})
	if err != nil {
		return err
	}
	l.rmu.Lock()
	l.floor = floor
	l.read, l.writes = nil, l.writes+1
	l.rmu.Unlock()
	l.doubt = false
	return nil
}

// floorOf reads the floor in tx, 0 while no walk swept.
func floorOf(tx *cowtree.Tx) int64 {
	if value, found := tx.Get([]byte{ledgerFloor}, nil); found && len(value) == 8 {
		return int64(binary.LittleEndian.Uint64(value))
	}
	return 0
}

// walking makes the walk begun at s the one in hand, settling the one before.
func (l *ledger) walking(s int64) error {
	if err := l.resync(); err != nil {
		return err
	}
	if l.pass == s {
		return nil
	}
	if err := l.settle(); err != nil {
		return err
	}
	l.rmu.Lock()
	l.pass = s
	l.rmu.Unlock()
	return nil
}

// settle ends the walk in hand without a sweep: the records it passed take
// its start as a seen of their own, since the floor stays where it is.
func (l *ledger) settle() error {
	if err := l.resync(); err != nil {
		return err
	}
	if l.pass == 0 {
		return nil
	}
	w := &ledgerWriting{l: l}
	if l.pass > l.floor && len(l.bits) != 0 {
		err := l.db.Update(func(tx *cowtree.Tx) error {
			w.tx = tx
			w.level(true, l.pass)
			return nil
		})
		if err != nil {
			l.doubt = true
			return err
		}
	}
	l.rmu.Lock()
	l.pass, l.bits = 0, nil
	if w.wrote {
		l.read, l.writes = nil, l.writes+1
	}
	l.rmu.Unlock()
	return nil
}

// swept ends the walk begun at s, whose sweep committed: its start is the
// floor, unless the clock was set back, and its passes are of no use. What
// lookups kept ends with the floor they read it under.
func (l *ledger) swept(s int64) {
	l.rmu.Lock()
	l.floor = max(l.floor, s)
	l.pass, l.bits = 0, nil
	l.read, l.writes = nil, l.writes+1
	l.rmu.Unlock()
}

// ledgers holds the open ledgers by file.
var ledgers struct {
	sync.Mutex
	open map[string]*ledger
}

// ledgerDir names the directory with the ledger of base b's folder.
func (b *Base) ledgerDir() string {
	if b.config.LedgerDir == "" {
		return filepath.Join(b.config.StateDir, "held")
	}
	return b.config.LedgerDir
}

// ledgerOf returns the ledger of b's folder, opening it for b on first use.
func (b *Base) ledgerOf() *ledger {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ledger == nil {
		b.ledger = acquireLedger(b.ledgerDir(), b.meta.Dir, b.fault, b.config.StopTakes)
	}
	return b.ledger
}

func acquireLedger(dir, folder string, fault func(string), stop <-chan struct{}) *ledger {
	ledgers.Lock()
	defer ledgers.Unlock()
	file, clock := ledgerFile(dir, folder)
	if l := ledgers.open[file]; l != nil {
		l.refs++
		return l
	}
	l := &ledger{file: file, folder: folder, clock: clock,
		fault: fault, stop: stop, refs: 1, poke: make(chan struct{}, 1), closing: make(chan struct{})}
	db, err := openLedgerDB(file)
	if err != nil {
		l.report("opening the cache ledger: " + err.Error())
		return l
	}
	if l.db = db; ledgers.open == nil {
		ledgers.open = make(map[string]*ledger)
	}
	ledgers.open[file] = l
	named := false
	db.View(func(tx *cowtree.Tx) error {
		l.floor = floorOf(tx)
		value, _ := tx.Get([]byte{ledgerFolder}, nil)
		named = string(value) == folder
		return nil
	})
	if !named {
		// Once in the file's life: by it the file goes when the folder has (see [DropLedgers]).
		db.Update(func(tx *cowtree.Tx) error { tx.Put([]byte{ledgerFolder}, []byte(folder)); return nil })
	}
	return l
}

// ledgerFile names the ledger of folder in the ledger directory dir, and the
// file its walks read the volume's clock off.
func ledgerFile(dir, folder string) (file, clock string) {
	// 128 bits of the sum: two folders are not to share rows.
	sum := sha256.Sum256([]byte(folder))
	return filepath.Join(dir, ledgerName+hex.EncodeToString(sum[:16])+ledgerExt), filepath.Join(dir, ledgerClock+hex.EncodeToString(sum[:8]))
}

// DropLedgers removes from the ledger directory dir the ledgers of folders
// that are gone: those none of folders, the folders that have a base, and
// whose folder is no directory any more. The ledger of a folder that is
// there stays without a base on it: the next one has its files summed. So
// does one that names no folder, and one another process holds. A folder on
// a volume that is not mounted is gone here, and its files are summed again.
func DropLedgers(dir string, folders []string) error {
	ledgers.Lock()
	defer ledgers.Unlock()
	used := make(map[string]bool, len(folders))
	for _, folder := range folders {
		file, _ := ledgerFile(dir, folder)
		used[file] = true
	}
	entries, _ := os.ReadDir(dir)
	var errs []error
	for _, entry := range entries {
		file := filepath.Join(dir, entry.Name())
		if !strings.HasPrefix(entry.Name(), ledgerName) || !strings.HasSuffix(entry.Name(), ledgerExt) || used[file] || ledgers.open[file] != nil {
			continue
		}
		db, err := cowtree.Open(file)
		if err != nil {
			continue
		}
		var folder []byte
		db.View(func(tx *cowtree.Tx) error { folder, _ = tx.Get([]byte{ledgerFolder}, nil); return nil })
		db.Close()
		if len(folder) == 0 {
			continue
		}
		if info, err := os.Stat(string(folder)); !errors.Is(err, os.ErrNotExist) && (err != nil || info.IsDir()) {
			continue
		}
		_, clock := ledgerFile(dir, string(folder))
		if err := os.Remove(clock); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
		if err := os.Remove(file); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ledgerKey makes a key in buf: its kind, then the rest.
func ledgerKey[S string | []byte](buf []byte, kind byte, rest S) []byte {
	return append(append(buf[:0], kind), rest...)
}

// openLedgerDB opens a ledger's file, making it and its directory if need
// be. The ledger is a cache: a file that is no ledger, or a damaged one,
// starts over.
func openLedgerDB(file string) (*cowtree.DB, error) {
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return nil, err
	}
	db, err := cowtree.Open(file)
	if errors.Is(err, cowtree.ErrCorrupt) {
		if err = os.Remove(file); err == nil {
			db, err = cowtree.Open(file)
		}
	}
	return db, err
}

// release ends a base's use of l; the last one stops its walker and closes
// its file, while no other base can open it again.
func (l *ledger) release() {
	ledgers.Lock()
	defer ledgers.Unlock()
	if l.refs--; l.refs > 0 {
		return
	}
	close(l.closing)
	l.walkers.Wait()
	opened := ledgers.open[l.file] == l
	if opened {
		l.settle() // a pass it cannot write out is lost with the ledger's memory, as after a crash
	}
	l.rmu.Lock()
	l.read, l.closed = nil, true
	l.rmu.Unlock()
	if !opened {
		return // its file never opened
	}
	delete(ledgers.open, l.file)
	l.db.Close()
	if l.db.Damaged() {
		os.Remove(l.file) // found damaged while open: the next opening starts over
	}
}

// report hands a problem to the fault sink of the base that opened l.
func (l *ledger) report(msg string) {
	if l.fault != nil {
		l.fault(msg)
	}
}

// rows calls use with the rows of the file at view path p, newest first, and
// the seen of its directory's record, if p has rows. A ledger that is closed
// or holds nothing has none.
func (l *ledger) rows(p string, use func(rows []byte, seen int64)) {
	i := strings.LastIndexByte(p, '/')
	if l.db == nil || i < 0 {
		return
	}
	dir := p[:i]
	l.rmu.RLock()
	r, kept := l.read[dir]
	seen := l.seenAt(r.seen, r.record.id())
	writes, floor, closed := l.writes, l.floor, l.closed
	l.rmu.RUnlock()
	if closed {
		return
	}
	for !kept {
		r = ledgerRead{}
		err := l.db.View(func(tx *cowtree.Tx) error {
			var key [128]byte
			var seens [seenChunkSize]byte
			record, _ := tx.Get(ledgerKey(key[:0], ledgerDirs, dir), nil)
			if id := ledgerRecord(record).id(); id != 0 {
				value, _ := tx.Get(seenKey(key[:0], id), seens[:0])
				r.record, r.seen = record, seenIn(value, id)
			}
			return nil
		})
		if err != nil {
			return
		}
		l.rmu.Lock()
		switch {
		case l.floor != floor || l.writes != writes && r.seen == seenFloor:
			// The floor moved under the read: the sweep that moved it gave
			// the records its walk did not pass a seen of their own, and
			// what was read may be one of them from before. Or a write
			// followed the read of a record at the floor: whether a walk
			// passed the record as read is not known any more, the walk
			// may have ended since. Read again.
			writes, floor = l.writes, l.floor
		case l.writes != writes:
			// A write since may have changed the record: the next lookup
			// fetches it, and the rows read have the seen read with them.
			kept, seen = true, r.seen
		default:
			kept, seen = true, l.seenAt(r.seen, r.record.id())
			if !l.closed {
				if l.read == nil || len(l.read) >= readsKept {
					l.read = make(map[string]ledgerRead)
				}
				l.read[dir] = r
			}
		}
		l.rmu.Unlock()
	}
	if rows := r.record.find(p[i+1:]); len(rows) >= rowSize {
		use(rows, seen)
	}
}

// at returns the row of p that a snapshot fenced at f uses.
func (l *ledger) at(p string, f int64) (e heldEntry, ok bool) {
	l.rows(p, func(rows []byte, dir int64) {
		for ; len(rows) >= rowSize && !ok; rows = rows[rowSize:] {
			row, seen := rowAt(rows, dir)
			if ok = fenced(f, row.ctime, seen); ok {
				e = row
			}
		}
	})
	return e, ok
}

// newest returns the newest row of p.
func (l *ledger) newest(p string) (e heldEntry, ok bool) {
	l.rows(p, func(rows []byte, dir int64) { e, _ = rowAt(rows, dir); ok = true })
	return e, ok
}

// fenceOf returns the key of snapshot c's fence and its value: the fence,
// then the snapshot's directory.
func (l *ledger) fenceOf(c *Caches) (key, value []byte) {
	return ledgerKey(nil, ledgerFences, c.owner.meta.ID+"."+c.id), append(binary.LittleEndian.AppendUint64(nil, uint64(c.fence.at)), c.dir...)
}

// keepFence records c's fence, so that walks keep the rows it uses, also
// before c is opened again after a restart.
func (l *ledger) keepFence(c *Caches) {
	if l.db == nil {
		return
	}
	key, value := l.fenceOf(c)
	kept := false
	l.db.View(func(tx *cowtree.Tx) error {
		has, found := tx.Get(key, nil)
		kept = found && bytes.Equal(has, value)
		return nil
	})
	if kept {
		return // as on every reopen: spare the commit
	}
	if err := l.db.Update(func(tx *cowtree.Tx) error { tx.Put(key, value); return nil }); err != nil {
		l.report("recording a cache snapshot's fence: " + err.Error())
	}
}

// dropFence forgets c's fence, once c is gone.
func (l *ledger) dropFence(c *Caches) {
	if l.db == nil {
		return
	}
	key, _ := l.fenceOf(c)
	l.db.Update(func(tx *cowtree.Tx) error { tx.Delete(key); return nil })
}

// fencesLive returns the fences of the snapshots whose directories are still
// there, forgetting the others. With an error it has not read them all, and
// a walk that wrote by such a list would drop rows a snapshot uses.
func (l *ledger) fencesLive() (live []int64, err error) {
	err = l.db.Update(func(tx *cowtree.Tx) error {
		var gone [][]byte
		for after := []byte{ledgerFences}; ; {
			key, value, found := tx.Next(after, nil, nil)
			if !found || key[0] != ledgerFences {
				break
			}
			if _, err := os.Stat(string(value[min(8, len(value)):])); len(value) < 8 || errors.Is(err, os.ErrNotExist) {
				gone = append(gone, key)
			} else {
				live = append(live, int64(binary.LittleEndian.Uint64(value)))
			}
			after = key
		}
		for _, key := range gone {
			tx.Delete(key)
		}
		return nil
	})
	return live, err
}
