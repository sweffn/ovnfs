package base

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/stencil-hq/ovnfs/internal/cowtree"
)

// failingStorage is a store's file in memory, whose nth Sync from now fails
// once when failSync is n.
type failingStorage struct {
	mu       sync.Mutex
	data     []byte
	failSync int
}

func (s *failingStorage) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if off >= int64(len(s.data)) {
		return 0, io.EOF
	}
	if n := copy(p, s.data[off:]); n < len(p) {
		return n, io.EOF
	}
	return len(p), nil
}

func (s *failingStorage) WriteAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if end := int(off) + len(p); end > len(s.data) {
		s.data = append(s.data, make([]byte, end-len(s.data))...)
	}
	return copy(s.data[off:], p), nil
}

func (s *failingStorage) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failSync > 0 {
		if s.failSync--; s.failSync == 0 {
			return errors.New("the sync failed")
		}
	}
	return nil
}

func (s *failingStorage) Size() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.data)), nil
}

func (s *failingStorage) Close() error { return nil }

// TestLedgerWriteThatMayNotHaveReachedTheFile fails the last sync of a
// walk's write, which the store's next write then lands (see
// [cowtree.ErrPending]). Lookups read the record there was before meanwhile,
// and keep it. The next walk finds the directory as the landed write has it:
// no snapshot gets the row the write replaced for a time the file had
// changed by.
func TestLedgerWriteThatMayNotHaveReachedTheFile(t *testing.T) {
	storage := &failingStorage{}
	db, err := cowtree.OpenStorage(storage, 1<<12)
	if err != nil {
		t.Fatal(err)
	}
	l := &ledger{file: "in memory", folder: "/folder", db: db, refs: 1, poke: make(chan struct{}, 1), closing: make(chan struct{})}
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	if err := l.sweep([]string{"a"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	// a/x changes at 30, and the walk begun at 40 sums it.
	storage.failSync = 2
	err = l.write([]foundDir{{dir: "a", files: []foundFile{fileOf("x", 1, 30, 2)}, whole: true}}, 40, nil)
	if !errors.Is(err, cowtree.ErrPending) {
		t.Fatalf("the write whose last sync failed returned %v, want cowtree.ErrPending", err)
	}
	checkAt(t, l, ledgerAt{"a/x", 15, 1}, ledgerAt{"a/x", 35, 0})
	l.liveFences() // as a walk begins: a write that lands the one before
	id, _ := l.look("a", []foundFile{{name: "x", e: fileOf("x", 1, 30, 0).e}})
	if id == 0 {
		t.Fatal("the write did not land: a is not as the walk begun at 40 recorded it")
	}
	if err := l.write([]foundDir{{id: id}}, 60, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"a/x", 35, 2}, ledgerAt{"a/x", 55, 2})
	if err := l.sweep([]string{"a"}, 60, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"a/x", 35, 2}, ledgerAt{"a/x", 55, 2}, ledgerAt{"a/x", 65, 0})
}

// TestLedgerKeepsWhatAWalkPassedBeforeAWriteFailed fails a write of a walk
// that found another directory as recorded before, with the store keeping
// the failed write or not. A file of that directory changes before the next
// walk: the snapshot the failed walk was for still finds the row that walk
// vouched for.
func TestLedgerKeepsWhatAWalkPassedBeforeAWriteFailed(t *testing.T) {
	for _, failSync := range []int{1, 2} {
		t.Run(fmt.Sprintf("sync %d fails", failSync), func(t *testing.T) {
			storage := &failingStorage{}
			db, err := cowtree.OpenStorage(storage, 1<<12)
			if err != nil {
				t.Fatal(err)
			}
			l := &ledger{file: "in memory", folder: "/folder", db: db, refs: 1, poke: make(chan struct{}, 1), closing: make(chan struct{})}
			live := []int64{15, 35}
			writeDir(t, l, "a", []foundFile{fileOf("z", 1, 10, 9)}, 20, live...)
			writeDir(t, l, "b", []foundFile{fileOf("x", 2, 10, 1)}, 20, live...)
			if err := l.sweep([]string{"a", "b"}, 20, live); err != nil {
				t.Fatal(err)
			}
			// The walk begun at 40 finds a as recorded, and its write of b,
			// where b/x changed at 30, fails.
			id, _ := l.look("a", []foundFile{{name: "z", e: fileOf("z", 1, 10, 0).e}})
			if id == 0 {
				t.Fatal("a is not as recorded")
			}
			if err := l.write([]foundDir{{id: id}}, 40, live); err != nil {
				t.Fatal(err)
			}
			storage.failSync = failSync
			if err := l.write([]foundDir{{dir: "b", files: []foundFile{fileOf("x", 2, 30, 2)}, whole: true}}, 40, live); err == nil {
				t.Fatal("the write whose sync failed returned no error")
			}
			checkAt(t, l, ledgerAt{"a/z", 15, 9}, ledgerAt{"a/z", 35, 9})
			// a/z changes at 50, and the walk begun at 60 finishes.
			l.liveFences()
			writeDir(t, l, "a", []foundFile{fileOf("z", 1, 50, 8)}, 60, live...)
			writeDir(t, l, "b", []foundFile{fileOf("x", 2, 30, 2)}, 60, live...)
			if err := l.sweep([]string{"a", "b"}, 60, live); err != nil {
				t.Fatal(err)
			}
			checkAt(t, l, ledgerAt{"a/z", 15, 9}, ledgerAt{"a/z", 35, 9}, ledgerAt{"a/z", 55, 8}, ledgerAt{"a/z", 65, 0},
				ledgerAt{"b/x", 15, 1}, ledgerAt{"b/x", 35, 2}, ledgerAt{"b/x", 55, 2})
		})
	}
}

// ledgerKilled opens a ledger on a copy of what l's store holds now: what a
// daemon finds that starts after this one was killed here.
func ledgerKilled(t *testing.T, l *ledger) *ledger {
	t.Helper()
	data, err := os.ReadFile(l.file)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	file, _ := ledgerFile(dir, l.folder)
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return openTestLedger(t, dir, l.folder)
}

// ledgerValues returns all the ledger's store holds, by key.
func ledgerValues(t *testing.T, l *ledger) map[string]string {
	t.Helper()
	values := map[string]string{}
	err := l.db.View(func(tx *cowtree.Tx) error {
		for after := []byte{0}; ; {
			key, value, found := tx.Next(after, nil, nil)
			if !found {
				return nil
			}
			values[string(key)] = string(value)
			after = key
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return values
}

// ledgerWrites counts the writes that changed what the ledger's store holds.
func ledgerWrites(l *ledger) uint64 { return l.writes }

// liveFences is fencesLive for the tests, whose store reads.
func (l *ledger) liveFences() []int64 {
	live, err := l.fencesLive()
	if err != nil {
		panic(err)
	}
	return live
}

// ledgerHolds counts what the ledger holds, for checkHolds: the directories
// it has rows of, their rows, and the fences of live snapshots.
func ledgerHolds(l *ledger) (records, rows, fences int, err error) {
	err = l.db.View(func(tx *cowtree.Tx) error {
		each := func(begin []byte, count func(value []byte)) {
			for after := begin; ; {
				key, value, found := tx.Next(after, nil, nil)
				if !found || !bytes.HasPrefix(key, begin) {
					return
				}
				count(value)
				after = key
			}
		}
		each([]byte{ledgerFences}, func([]byte) { fences++ })
		each([]byte{ledgerDirs}, func(value []byte) {
			records++
			for r, i := ledgerRecord(value), 0; i < r.files(); i++ {
				_, of := r.file(i)
				rows += len(of) / rowSize
			}
		})
		return nil
	})
	return records, rows, fences, err
}
