package base

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// ledgerValues returns every file in the ledger's directory by name, each
// value its bytes followed by its inode number: a file rewritten with the same
// bytes through a rename counts as changed. The lock file holds nothing, and
// Windows refuses to read it while the ledger holds it.
func ledgerValues(t *testing.T, l *ledger) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		t.Fatal(err)
	}
	values := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == ledgerLockFile {
			continue
		}
		data, err := os.ReadFile(filepath.Join(l.dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		_, ino, err := fileIdentity(info, l.dir, entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		values[entry.Name()] = string(data) + strconv.FormatUint(ino, 10)
	}
	return values
}

// ledgerKilled opens a ledger on a copy of what l's store holds now: what a
// daemon finds that starts after this one was killed here.
func ledgerKilled(t *testing.T, l *ledger) *ledger {
	t.Helper()
	dir := t.TempDir()
	to, _ := ledgerPaths(dir, l.folder)
	if err := os.Mkdir(to, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == ledgerLockFile {
			continue
		}
		data, err := os.ReadFile(filepath.Join(l.dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, entry.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return openTestLedger(t, dir, l.folder)
}

// ledgerWrites counts the write, sweep and close calls that wrote a file.
func ledgerWrites(l *ledger) uint64 { return l.writes }

// ledgerHolds counts what the ledger holds, for checkHolds: the directories
// it has rows of, their rows, and the fences of live snapshots.
func ledgerHolds(l *ledger) (records, rows, fences int, err error) {
	l.latest(func(_, rec []byte, _ int64) bool {
		r := ledgerRecord(rec)
		if r.files() == 0 || r.id() == 0 {
			return true
		}
		n := 0
		for i := range r.files() {
			_, of := r.file(i)
			n += len(of) / rowSize
		}
		if n > 0 {
			records++
			rows += n
		}
		return true
	})
	l.fmu.Lock()
	fences = len(l.fences)
	l.fmu.Unlock()
	return records, rows, fences, nil
}
