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
)

// A ledger records the files below the cache roots of one source folder for
// every base and snapshot ([Caches.held]). A row says that while a file had a
// change time it was this inode, type, size and mtime, its bytes summed to
// this sum, and a walk begun at seen found it at that change time; a snapshot
// fenced at F uses the row with change time before F and seen at or after F.
// Change times never move back, so the sum holds while the change time does.
//
// Rows are shared: a walk extends the seen of rows whose file still has its
// change time and sums only the rest, so after the first walk a new snapshot,
// base or revision costs a stat per file and a read of what changed. One walk
// at a time runs per folder, serving snapshots fenced before it began.
//
// Each folder has a directory below the ledger directory, named from the
// first 8 bytes of sha256(folder) in hex, with a lock file for the ledger's
// life. Its segments NNNNNNNN.seg are written once, synced, renamed and
// mapped read-only: directories sorted by view path, with a header, directory
// table, path hash table, paths and records (ledger_store.go); a record
// without a file is a tombstone and a newer segment wins. A seen file
// NNNNNNNN.seen holds seens by position and is rewritten whole when extended;
// missing or damaged means zero seens, safe until a walk sees the files
// again. The live snapshots' fences are one small file. The floor file holds
// the start of the last walk whose sweep completed, and the folder file names
// the folder the ledger belongs to.
//
// A write makes one segment of changed records and rewrites extended seen
// files. Above eight segments, a merge takes the consecutive run in one size
// tier (4^k <= bytes < 4^(k+1)) with the least total bytes, or the least
// adjacent pair if no neighbours share a tier, merging in path order with the
// newest record winning and dropping tombstones if the run includes the
// oldest segment. Small updates merge in their own tier, in proportion to
// what changed; within a tier a byte is rewritten at most three times before
// its segment leaves the tier, so a first walk of N equal segments writes at
// most 4(1+log4 N) times its final size (O(log N)). Opening maps and checks
// every segment, skips and removes bad or unknown files without a fault, and
// keeps no heap index beyond the seens; a segment is unmapped after its last
// reader releases it.
const (
	ledgerClock   = "clock."
	ledgerMaxPath = 32768
	walkedFile    = "walked" // in a snapshot dir once a walk begun past its fence ended
)

// ledgerSums counts the files ledger walks read, for tests.
var ledgerSums atomic.Int64

func fenced(f, ctime, seen int64) bool { return ctime < f && f <= seen }

// ledger is one source folder's record; see above.
type ledger struct {
	dir, folder string
	clock       string // the file a walk reads the volume's clock off
	fault       func(string)
	stop        <-chan struct{} // the registry stopping takes
	refs        int             // ledgers.Mutex
	lock        *os.File
	broken      bool
	closed      atomic.Bool

	mu         sync.RWMutex     // guards segs
	segs       []*ledgerSegment // oldest first
	nextFileID uint32           // the writer's next segment number
	nextOrder  uint64           // the writer's next segment order

	fmu    sync.Mutex // guards fences and its file
	fences map[string][]byte

	floor int64 // the start of the last walk whose sweep completed
	// floorStale is the walker's: the floor file could not be written and
	// holds an earlier floor (see flushSeens).
	floorStale bool
	writes     uint64 // the write, sweep and close calls that wrote a file, for tests

	wmu     sync.Mutex    // guards the walk state below and the snapshots' dropped
	waiting []*Caches     // snapshots waiting for a walk begun past their fence
	earlier []*heldRecord // the records earlier builds left with the folder's snapshots
	running bool
	poke    chan struct{} // a waiting snapshot was dropped
	closing chan struct{}
	walkers sync.WaitGroup
}

// ledgers holds the open ledgers by folder directory.
var ledgers struct {
	sync.Mutex
	open map[string]*ledger
}

func (b *Base) ledgerDir() string {
	if b.config.LedgerDir == "" {
		return filepath.Join(b.config.StateDir, "held")
	}
	return b.config.LedgerDir
}

func (b *Base) ledgerOf() *ledger {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ledger == nil {
		b.ledger = acquireLedger(b.ledgerDir(), b.meta.Dir, b.fault, b.config.StopTakes)
	}
	return b.ledger
}

func acquireLedger(dir, folder string, fault func(string), stop <-chan struct{}) *ledger {
	key, clock := ledgerPaths(dir, folder)
	ledgers.Lock()
	defer ledgers.Unlock()
	if l := ledgers.open[key]; l != nil {
		l.refs++
		return l
	}
	l := &ledger{dir: key, folder: folder, clock: clock, fault: fault,
		stop: stop, refs: 1, fences: make(map[string][]byte), poke: make(chan struct{}, 1), closing: make(chan struct{})}
	if err := l.open(); err != nil {
		l.broken = true
		l.report("opening the cache ledger: " + err.Error())
		return l
	}
	if ledgers.open == nil {
		ledgers.open = make(map[string]*ledger)
	}
	ledgers.open[key] = l
	return l
}

// ledgerPaths names the directory of folder's ledger below dir and the file
// its walks read the volume's clock off.
func ledgerPaths(dir, folder string) (folderDir, clock string) {
	sum := sha256.Sum256([]byte(folder))
	hexDir := hex.EncodeToString(sum[:8])
	return filepath.Join(dir, hexDir), filepath.Join(dir, ledgerClock+hexDir)
}

// DropLedgers removes from the ledger directory dir the ledger of every folder
// that is gone: one none of folders, the folders that have a base, names, and
// whose folder is no directory any more. The ledger of a folder that is there
// stays without a base on it: the next one has its files summed. So does one
// that names no folder, and one another process holds.
func DropLedgers(dir string, folders []string) error {
	ledgers.Lock()
	defer ledgers.Unlock()
	used := make(map[string]bool, len(folders))
	for _, folder := range folders {
		folderDir, _ := ledgerPaths(dir, folder)
		used[folderDir] = true
	}
	entries, _ := os.ReadDir(dir)
	var errs []error
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		folderDir := filepath.Join(dir, entry.Name())
		if used[folderDir] || ledgers.open[folderDir] != nil {
			continue
		}
		folder, err := os.ReadFile(filepath.Join(folderDir, ledgerFolderFile))
		if err != nil || len(folder) == 0 {
			continue
		}
		if info, err := os.Stat(string(folder)); !errors.Is(err, os.ErrNotExist) && (err != nil || info.IsDir()) {
			continue
		}
		lock, err := lockLedger(filepath.Join(folderDir, ledgerLockFile), 0)
		if err != nil {
			continue
		}
		lock.Close()
		if err := os.Remove(filepath.Join(dir, ledgerClock+entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
		if err := os.RemoveAll(folderDir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// release ends a base's use of l; the last stops its walker, unmaps its
// segments and releases the folder lock.
func (l *ledger) release() {
	ledgers.Lock()
	defer ledgers.Unlock()
	if l.refs--; l.refs > 0 {
		return
	}
	close(l.closing)
	l.walkers.Wait()
	if ledgers.open[l.dir] != l {
		return
	}
	if err := l.settle(); err != nil {
		l.report("writing the cache ledger: " + err.Error())
	}
	delete(ledgers.open, l.dir)
	l.closed.Store(true)
	l.mu.Lock()
	segs := l.segs
	l.segs = nil
	l.mu.Unlock()
	for _, s := range segs {
		s.release()
	}
	if l.lock != nil {
		l.lock.Close()
		l.lock = nil
	}
}

func (l *ledger) report(msg string) {
	if l.fault != nil {
		l.fault(msg)
	}
}

// settle clears the floored bit of every record whose memory seen is not the
// floor and rewrites its segment's seen file: a walk that ended without a
// sweep left its passes in memory only.
func (l *ledger) settle() error {
	for _, seg := range l.snapshot() {
		for idx := uint32(0); idx < seg.dirs; idx++ {
			if flooredAt(seg, idx) && seg.seen[idx].Load() != l.floor {
				setFloored(seg, idx, false)
				seg.stale = true
			}
		}
		seg.release()
	}
	wrote, err := l.flushSeens()
	if wrote {
		l.writes++
	}
	return err
}

// findForRead returns the newest segment, index and record of dir, with a
// reference the caller releases; pathHash runs once for all segments.
func (l *ledger) findForRead(dir string) (*ledgerSegment, uint32, []byte, bool) {
	h := pathHash(dir)
	l.mu.RLock()
	var seg *ledgerSegment
	var idx uint32
	var rec []byte
	ok := false
	for i := len(l.segs) - 1; i >= 0; i-- {
		s := l.segs[i]
		if idx, rec, ok = s.find(h, dir); ok {
			seg = s
			break
		}
	}
	if ok {
		seg.refs.Add(1)
	}
	l.mu.RUnlock()
	if !ok {
		return nil, 0, nil, false
	}
	return seg, idx, rec, true
}

// rows calls use with the rows of p, newest first, and its directory's seen.
func (l *ledger) rows(p string, use func(rows []byte, seen int64)) {
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return
	}
	seg, idx, rec, ok := l.findForRead(p[:i])
	if !ok {
		return
	}
	rows := ledgerRecord(rec).find(p[i+1:])
	if len(rows) >= rowSize {
		use(rows, seg.seen[idx].Load())
	}
	seg.release()
}

// at returns the row of p a snapshot fenced at f uses.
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

func (l *ledger) newest(p string) (e heldEntry, ok bool) {
	l.rows(p, func(rows []byte, dir int64) { e, _ = rowAt(rows, dir); ok = true })
	return e, ok
}

// fenceOf returns snapshot c's key and value: its fence then its directory.
func fenceOf(c *Caches) (key, value []byte) {
	return []byte(c.owner.meta.ID + "." + c.id), append(binary.LittleEndian.AppendUint64(nil, uint64(c.fence.at)), c.dir...)
}

// keepFence records c's fence so walks keep the rows it uses across restarts.
func (l *ledger) keepFence(c *Caches) {
	if l.broken || l.closed.Load() {
		return
	}
	key, value := fenceOf(c)
	l.fmu.Lock()
	defer l.fmu.Unlock()
	k := string(key)
	old, had := l.fences[k]
	if had && bytes.Equal(old, value) {
		return // as on every reopen: spare the write
	}
	l.fences[k] = value
	if err := l.saveFences(); err != nil {
		if had {
			l.fences[k] = old
		} else {
			delete(l.fences, k)
		}
		l.report("recording a cache snapshot's fence: " + err.Error())
	}
}

func (l *ledger) dropFence(c *Caches) {
	if l.broken || l.closed.Load() {
		return
	}
	key, _ := fenceOf(c)
	l.fmu.Lock()
	defer l.fmu.Unlock()
	k := string(key)
	if _, ok := l.fences[k]; !ok {
		return
	}
	delete(l.fences, k)
	_ = l.saveFences()
}

// liveFences returns the fences whose snapshot directories still exist.
func (l *ledger) liveFences() (live []int64) {
	if l.broken || l.closed.Load() {
		return nil
	}
	l.fmu.Lock()
	defer l.fmu.Unlock()
	changed := false
	for k, v := range l.fences {
		if len(v) < 8 {
			delete(l.fences, k)
			changed = true
			continue
		}
		if _, err := os.Stat(string(v[8:])); errors.Is(err, os.ErrNotExist) {
			delete(l.fences, k)
			changed = true
			continue
		}
		live = append(live, int64(binary.LittleEndian.Uint64(v)))
	}
	if changed {
		_ = l.saveFences()
	}
	return live
}
