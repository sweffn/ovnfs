package base

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"
)

// TestLedgerSeenFileThatCouldNotBeWritten fails the write of a seen file
// twice, the directory read-only for the while: in a sweep that gave the
// record of another root a seen of its own, and in a walk that found a
// record as it is. The next walk writes the file: what the files hold neither
// passes the other root's file off as seen, nor loses the rows of a walk
// that came by every directory.
func TestLedgerSeenFileThatCouldNotBeWritten(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("needs a directory that refuses a new file")
	}
	dir := t.TempDir()
	l := acquireLedger(dir, "/folder", nil, nil)
	t.Cleanup(l.release)
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	writeDir(t, l, "b", []foundFile{fileOf("z", 2, 10, 2)}, 20)
	if err := l.sweep([]string{"a", "b"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	// walk is one begun at s that finds dirs as recorded, then sweeps roots;
	// with refused, the directory takes no file meanwhile.
	walk := func(s int64, refused bool, roots []string, dirs ...string) error {
		t.Helper()
		var found []foundDir
		for _, d := range dirs {
			name, ino := "x", uint64(1)
			if d == "b" {
				name, ino = "z", 2
			}
			id, _ := l.look(d, []foundFile{{name: name, e: fileOf(name, ino, 10, 0).e}})
			if id == 0 {
				t.Fatalf("walk at %d: %s is not as recorded", s, d)
			}
			found = append(found, foundDir{id: id})
		}
		if refused {
			if err := os.Chmod(l.dir, 0o500); err != nil {
				t.Fatal(err)
			}
			defer os.Chmod(l.dir, 0o700)
		}
		if err := l.write(found, s, nil); err != nil {
			return err
		}
		return l.sweep(roots, s, nil)
	}
	// The walk begun at 40 is of a alone, and its sweep cannot write b's seen.
	if err := walk(40, true, []string{"a"}, "a"); err == nil {
		t.Fatal("a walk wrote into a directory that takes no file")
	}
	// b/z changes at 50, and the walk begun at 60 is of a alone again.
	if err := walk(60, false, []string{"a"}, "a"); err != nil {
		t.Fatal(err)
	}
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 55, 1}, ledgerAt{"b/z", 15, 2}, ledgerAt{"b/z", 55, 0})
	// The walk begun at 80 finds both and cannot write; the one begun at 100 can.
	if err := walk(80, true, []string{"a", "b"}, "a", "b"); err == nil {
		t.Fatal("a walk wrote into a directory that takes no file")
	}
	if err := walk(100, false, []string{"a", "b"}, "a", "b"); err != nil {
		t.Fatal(err)
	}
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 95, 1}, ledgerAt{"b/z", 95, 2}, ledgerAt{"b/z", 105, 0})
}

// TestLedgerFloorFileThatCouldNotBeWritten fails the write of the floor
// file, the directory read-only for the while, after which the clock is set
// back: the next walk begins before the floor and so has none to write of
// its own. It writes the one that failed, and a snapshot whose walk it was
// keeps its rows when the daemon starts again.
func TestLedgerFloorFileThatCouldNotBeWritten(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("needs a directory that refuses a new file")
	}
	l := acquireLedger(t.TempDir(), "/folder", nil, nil)
	t.Cleanup(l.release)
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	if err := l.sweep([]string{"a"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	walk := func(s int64) error {
		t.Helper()
		id, _ := l.look("a", []foundFile{{name: "x", e: fileOf("x", 1, 10, 0).e}})
		if id == 0 {
			t.Fatalf("walk at %d: a is not as recorded", s)
		}
		if err := l.write([]foundDir{{id: id}}, s, nil); err != nil {
			return err
		}
		return l.sweep([]string{"a"}, s, nil)
	}
	if err := os.Chmod(l.dir, 0o500); err != nil {
		t.Fatal(err)
	}
	err := walk(200)
	if err := os.Chmod(l.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err == nil {
		t.Fatal("a walk wrote its start into a directory that takes no file")
	}
	if err := walk(150); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"a/x", 140, 1})
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 140, 1}, ledgerAt{"a/x", 205, 0})
}

// TestLedgerDamagedFloorVouchesForNothing changes a byte of the floor file
// so that it reads as a later time: the records at the floor have no seen
// then, where they would pass for seen by a walk that never ran.
func TestLedgerDamagedFloorVouchesForNothing(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	if err := l.sweep([]string{"a"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"a/x", 15, 1})
	l.release()
	file := filepath.Join(ledgerFolder(t, dir), ledgerFloorFile)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data[18] ^= 1 // the floor's third byte: 65,536 more
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	checkAt(t, openTestLedger(t, dir, "/folder"), ledgerAt{"a/x", 15, 0}, ledgerAt{"a/x", 1000, 0})
}

// ledgerFolder finds the one folder directory of the ledger in dir.
func ledgerFolder(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			return filepath.Join(dir, e.Name())
		}
	}
	t.Fatalf("no ledger folder in %s", dir)
	return ""
}

// ledgerSegments returns the segment files in folder, sorted by name.
func ledgerSegments(t *testing.T, folder string) []string {
	t.Helper()
	segs, err := filepath.Glob(filepath.Join(folder, "*.seg"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(segs)
	return segs
}

// TestLedgerDamagedSegmentIsSkipped overwrites one segment and an unknown
// file: opening skips and removes them without a fault, keeps the other
// segment, and a missing seen file leaves rows unused until a walk extends
// the seen again.
func TestLedgerDamagedSegmentIsSkipped(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	writeDir(t, l, "b", []foundFile{fileOf("y", 2, 10, 2)}, 20)
	l.release()
	folder := ledgerFolder(t, dir)
	segs := ledgerSegments(t, folder)
	if len(segs) != 2 {
		t.Fatalf("segments = %v, want 2", segs)
	}
	if err := os.WriteFile(segs[0], []byte("not a segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "junk"), []byte("unknown"), 0o600); err != nil {
		t.Fatal(err)
	}
	seenPath := segs[0][:len(segs[0])-4] + ".seen"
	l = openTestLedger(t, dir, "/folder")
	checkAt(t, l, ledgerAt{"a/x", 15, 0}, ledgerAt{"b/y", 15, 2})
	if _, err := os.Stat(segs[0]); !os.IsNotExist(err) {
		t.Errorf("damaged segment is still there: %v", err)
	}
	if _, err := os.Stat(seenPath); !os.IsNotExist(err) {
		t.Errorf("damaged segment's seen file is still there: %v", err)
	}
	if _, err := os.Stat(filepath.Join(folder, "junk")); !os.IsNotExist(err) {
		t.Errorf("unknown file is still there: %v", err)
	}
	// A missing seen file means its record is not used until a walk confirms it.
	if err := os.WriteFile(segs[1][:len(segs[1])-4]+".seen", []byte("bad seen"), 0o600); err != nil {
		t.Fatal(err)
	}
	l.release()
	l = openTestLedger(t, dir, "/folder")
	checkAt(t, l, ledgerAt{"b/y", 15, 0})
	if e, ok := l.newest("b/y"); !ok || e.sum[0] != 2 {
		t.Errorf("newest(b/y) = sum %d, %v; want 2", e.sum[0], ok)
	}
	writeDir(t, l, "b", []foundFile{fileOf("y", 2, 10, 2)}, 25)
	checkAt(t, l, ledgerAt{"b/y", 15, 2})
}

// TestLedgerDamagedRecordIsAbsent flips a byte in a segment's record section,
// which the header CRC does not cover: opening keeps the segment and reading
// the damaged record treats it as absent without panicking.
func TestLedgerDamagedRecordIsAbsent(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	l.release()
	folder := ledgerFolder(t, dir)
	segs := ledgerSegments(t, folder)
	if len(segs) != 1 {
		t.Fatalf("segments = %v, want 1", segs)
	}
	data, err := os.ReadFile(segs[0])
	if err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	records := int(le.Uint64(data[56:]))
	recStart := records + int(le.Uint32(data[ledgerHeaderSize+8:]))
	recLen := int(le.Uint32(data[ledgerHeaderSize+12:]))
	if recLen < 12 || recStart+recLen > len(data) {
		t.Fatalf("record %d+%d is out of %d bytes", recStart, recLen, len(data))
	}
	le.PutUint32(data[recStart+8:], 0xffffffff) // 0xffffffff files: one past any record
	if err := os.WriteFile(segs[0], data, 0o600); err != nil {
		t.Fatal(err)
	}
	l = openTestLedger(t, dir, "/folder")
	if _, ok := l.at("a/x", 15); ok {
		t.Error("at returned a damaged record")
	}
	if _, ok := l.newest("a/x"); ok {
		t.Error("newest returned a damaged record")
	}
	found := []foundFile{{name: "x", e: fileOf("x", 1, 10, 1).e}}
	if id, has := l.look("a", found); id != 0 || has {
		t.Errorf("look = %d, %v; want no record", id, has)
	}
	if _, _, _, err := ledgerHolds(l); err != nil {
		t.Fatal(err)
	}
}

// TestLedgerLeftoverMergeInputIsDropped puts back the oldest segment, which
// merges replaced, as a crash before its removal leaves it. It holds a
// directory that was removed before those merges, which dropped the mark of
// the removal: opening drops the segment, so the directory does not come back.
func TestLedgerLeftoverMergeInputIsDropped(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "d00", []foundFile{fileOf("f", 1, 10, 1)}, 20)
	folder := ledgerFolder(t, dir)
	first := ledgerSegments(t, folder)[0]
	kept := map[string][]byte{first: nil, first[:len(first)-4] + ".seen": nil}
	for name := range kept {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		kept[name] = data
	}
	writeDir(t, l, "d00", nil, 30)
	for i := 1; i < 40; i++ {
		writeDir(t, l, fmt.Sprintf("d%02d", i), []foundFile{fileOf("f", uint64(i+1), 10, byte(i))}, 30)
	}
	checkAt(t, l, ledgerAt{"d00/f", 15, 0})
	l.release()
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Fatalf("the first segment was not merged away: %v", err)
	}
	for name, data := range kept {
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l = openTestLedger(t, dir, "/folder")
	checkAt(t, l, ledgerAt{"d00/f", 15, 0}, ledgerAt{"d39/f", 25, 39})
	checkHolds(t, l, 39, 39, 0)
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Errorf("the leftover segment is still there: %v", err)
	}
}

// TestLedgerMergeWriteBound drives many one-directory writes and checks that
// segments stay bounded and the first walk's total writes stay logarithmic
// in the final size: the rule states at most 4(1+log4 N), and at 1000 writes
// the ratio stays below 8.
func TestLedgerMergeWriteBound(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	folder := ledgerFolder(t, dir)
	before := ledgerBytes.Load()
	const n = 1000
	for i := range n {
		writeDir(t, l, fmt.Sprintf("d%04d", i), []foundFile{fileOf("f", uint64(i+1), 10, byte(i))}, 20)
		if segs := ledgerSegments(t, folder); len(segs) > ledgerMaxSegments {
			t.Fatalf("after write %d: %d segments, want at most %d", i, len(segs), ledgerMaxSegments)
		}
	}
	written := ledgerBytes.Load() - before
	var final int64
	entries, err := os.ReadDir(folder)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			info, err := e.Info()
			if err != nil {
				t.Fatal(err)
			}
			final += info.Size()
		}
	}
	ratio := float64(written) / float64(final)
	if ratio >= 8 {
		t.Fatalf("wrote %d bytes for a %d-byte ledger: ratio %.2f, want below 8", written, final, ratio)
	}
	checkHolds(t, l, n, n, 0)
}

// TestLedgerMergeBoundsSegments writes many directories one segment at a time
// and removes one: the segments merge to at most eight, the newest record
// wins, and subsequent merges do not resurrect a removed directory.
func TestLedgerMergeBoundsSegments(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	for i := range 40 {
		writeDir(t, l, fmt.Sprintf("d%02d", i), []foundFile{fileOf("f", uint64(i+1), 10, byte(i))}, 20)
	}
	checkHolds(t, l, 40, 40, 0)
	writeDir(t, l, "d00", nil, 30)
	for i := 40; i < 60; i++ {
		writeDir(t, l, fmt.Sprintf("d%02d", i), []foundFile{fileOf("f", uint64(i+1), 10, byte(i))}, 30)
	}
	segs := ledgerSegments(t, ledgerFolder(t, dir))
	if len(segs) > 8 {
		t.Fatalf("%d segments after merges, want at most 8", len(segs))
	}
	checkHolds(t, l, 59, 59, 0)
	checkAt(t, l, ledgerAt{"d00/f", 25, 0}, ledgerAt{"d59/f", 25, byte(59)})
	l.release()
	l = openTestLedger(t, dir, "/folder")
	checkHolds(t, l, 59, 59, 0)
	checkAt(t, l, ledgerAt{"d00/f", 25, 0}, ledgerAt{"d59/f", 25, byte(59)})
}
