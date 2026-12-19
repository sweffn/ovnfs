package base

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// openTestLedger opens the ledger of folder in dir's database, without a walker.
func openTestLedger(t *testing.T, dir, folder string) *ledger {
	t.Helper()
	l := acquireLedger(dir, folder, func(msg string) { t.Error(msg) }, nil)
	t.Cleanup(func() {
		if l.refs > 0 {
			l.release()
		}
	})
	return l
}

// fileOf is a file as a walk found and summed it.
func fileOf(name string, ino uint64, ctime int64, sum byte) foundFile {
	return foundFile{name: name, e: heldEntry{ino: ino, size: 2, mtime: 1, ctime: ctime, sum: [sumSize]byte{sum}}, ok: true}
}

// writeDir records the files of directory dir, all there are, as a walk begun
// at s that keeps the rows of the live fences would.
func writeDir(t *testing.T, l *ledger, dir string, files []foundFile, s int64, live ...int64) {
	t.Helper()
	if err := l.write([]foundDir{{dir: dir, files: files, whole: true}}, s, live); err != nil {
		t.Fatal(err)
	}
}

// ledgerAt is what a snapshot fenced at f is to find at path p: the row of
// that sum, or none for sum 0.
type ledgerAt struct {
	p   string
	f   int64
	sum byte
}

func checkAt(t *testing.T, l *ledger, want ...ledgerAt) {
	t.Helper()
	for _, c := range want {
		if e, ok := l.at(c.p, c.f); ok != (c.sum != 0) || e.sum[0] != c.sum {
			t.Errorf("at(%s, %d) = sum %d, %v; want sum %d", c.p, c.f, e.sum[0], ok, c.sum)
		}
	}
}

// checkHolds counts what the ledger holds: the directories it has rows of,
// their rows, and the fences of live snapshots (see ledgerHolds).
func checkHolds(t *testing.T, l *ledger, records, rows, fences int) {
	t.Helper()
	gotRecords, gotRows, gotFences, err := ledgerHolds(l)
	if err != nil || gotRecords != records || gotRows != rows || gotFences != fences {
		t.Errorf("the ledger holds %d records, %d rows and %d fences (%v), want %d, %d and %d", gotRecords, gotRows, gotFences, err, records, rows, fences)
	}
}

// damageLedger overwrites every file below the ledger directory dir with
// bytes that are no ledger, as a damaged disk or another program leaves them.
func damageLedger(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		return os.WriteFile(p, bytes.Repeat([]byte("no ledger "), 4096), 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestLedgerRowsForAFence answers each fence with the row whose change time
// is before it and that a walk begun at or after it saw, newest first, keeps
// the rows of two folders in one database apart, and reads the rows and the
// seens later walks extended back after a reload.
func TestLedgerRowsForAFence(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	other := openTestLedger(t, dir, "/other")
	x, y := fileOf("x", 1, 10, 1), fileOf("y", 2, 10, 2)
	writeDir(t, l, "a", []foundFile{x, y}, 20)
	// The next walk finds both as recorded, and only extends the record's seen.
	found := []foundFile{{name: "x", e: x.e}, {name: "y", e: y.e}}
	found[0].e.sum, found[1].e.sum = [sumSize]byte{}, [sumSize]byte{}
	id, _ := l.look("a", found)
	if id == 0 || !found[0].ok || found[1].e.sum != y.e.sum {
		t.Fatalf("look = record %d, files %+v; want the record of both files, with their sums", id, found)
	}
	if err := l.write([]foundDir{{id: id}}, 22, nil); err != nil {
		t.Fatal(err)
	}
	// Then x changes, which a snapshot fenced at 15 is not to see, and later
	// cannot be read, while y stays as it is.
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 30, 3), y}, 40, 15)
	writeDir(t, l, "a", []foundFile{{name: "x", e: fileOf("x", 1, 45, 0).e}, y}, 50, 15, 35)
	writeDir(t, other, "a", []foundFile{fileOf("z", 3, 10, 4)}, 20)
	check := func(l *ledger) {
		t.Helper()
		checkAt(t, l,
			ledgerAt{"a/x", 15, 1},
			ledgerAt{"a/x", 21, 1}, // the walk begun at 22 saw the first row
			ledgerAt{"a/x", 25, 0}, // neither row was seen at 25 with a change before it
			ledgerAt{"a/x", 35, 3},
			ledgerAt{"a/x", 45, 0}, // the walk begun at 50 could not read x
			ledgerAt{"a/y", 45, 2},
			ledgerAt{"a/y", 55, 0},
			ledgerAt{"a/z", 15, 0}, // the other folder's
			ledgerAt{"x", 15, 0},
		)
		if e, ok := l.newest("a/x"); !ok || e.sum[0] != 3 {
			t.Errorf("newest(a/x) = sum %d, %v; want 3", e.sum[0], ok)
		}
	}
	check(l)
	l.release()
	other.release()
	if _, ok := l.at("a/x", 15); ok {
		t.Error("a closed ledger still answers")
	}
	check(openTestLedger(t, dir, "/folder"))
}

// TestLedgerStartsOverWhenDamaged opens a ledger whose files are no ledger
// any more: it is a cache, so it starts empty, reports no fault, and keeps
// what it is given from then on.
func TestLedgerStartsOverWhenDamaged(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	checkAt(t, l, ledgerAt{"a/x", 15, 1})
	l.release()
	damageLedger(t, dir)
	l = openTestLedger(t, dir, "/folder")
	checkAt(t, l, ledgerAt{"a/x", 15, 0})
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	l.release()
	checkAt(t, openTestLedger(t, dir, "/folder"), ledgerAt{"a/x", 15, 1})
}

// TestLedgerWriteKeepsLiveFences keeps, as a walk writes a directory, the
// newest row of each file and the older rows the fences of live snapshots
// use, with their seens; a fence whose snapshot is gone keeps nothing and is
// forgotten.
func TestLedgerWriteKeepsLiveFences(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	b := &Base{meta: Meta{ID: "b"}}
	snapshots := t.TempDir()
	for id, at := range map[string]int64{"live": 15, "dead": 35} {
		c := &Caches{id: id, dir: filepath.Join(snapshots, id), owner: b, fence: fence{at: at}}
		l.keepFence(c)
	}
	if err := os.Mkdir(filepath.Join(snapshots, "live"), 0o700); err != nil {
		t.Fatal(err)
	}
	live := l.liveFences()
	if len(live) != 1 || live[0] != 15 {
		t.Fatalf("live fences = %v, want the one at 15", live)
	}
	y := fileOf("y", 2, 10, 2)
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1), y}, 20, live...) // used by the live fence at 15
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 30, 3), y}, 40, live...) // used by the dead fence at 35
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 50, 5), y}, 60, live...) // newest
	check := func(l *ledger) {
		t.Helper()
		checkHolds(t, l, 1, 3, 1)
		checkAt(t, l, ledgerAt{"a/x", 15, 1}, ledgerAt{"a/x", 35, 0}, ledgerAt{"a/x", 55, 5}, ledgerAt{"a/y", 15, 2})
	}
	check(l)
	l.release()
	check(openTestLedger(t, dir, "/folder"))
}

// TestLedgerDropsWhatIsGone ends the rows of a file a walk no longer finds,
// and of a directory it no longer comes by, at the last walk that saw them: a
// snapshot fenced before it keeps them, and they go once it is gone. A
// directory whose name only begins like the root's is none of the walk's.
func TestLedgerDropsWhatIsGone(t *testing.T) {
	l := openTestLedger(t, t.TempDir(), "/folder")
	y := fileOf("y", 2, 10, 2)
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1), y}, 20)
	writeDir(t, l, "a/sub", []foundFile{fileOf("z", 3, 10, 3)}, 20)
	writeDir(t, l, "a-b", []foundFile{fileOf("z", 4, 10, 4)}, 20)
	walk := func(s int64, live ...int64) {
		t.Helper()
		writeDir(t, l, "a", []foundFile{y}, s, live...)
		if err := l.sweep([]string{"a"}, s, live); err != nil {
			t.Fatal(err)
		}
	}
	walk(40, 15)
	checkHolds(t, l, 3, 4, 0)
	checkAt(t, l,
		ledgerAt{"a/x", 15, 1}, ledgerAt{"a/x", 35, 0},
		ledgerAt{"a/sub/z", 15, 3}, ledgerAt{"a/sub/z", 35, 0},
		ledgerAt{"a/y", 35, 2})
	walk(60)
	checkHolds(t, l, 2, 2, 0)
	checkAt(t, l, ledgerAt{"a/x", 15, 0}, ledgerAt{"a/sub/z", 15, 0}, ledgerAt{"a/y", 55, 2}, ledgerAt{"a-b/z", 15, 4})
}

// TestLedgerSeenOfARowAlone gives a row a seen of its own where the walk that
// made it does not extend its record's: one that stopped before it looked at
// every file of the directory, and one begun after the clock was set back.
// Neither may pass for a walk that saw the directory's other files, or saw
// them later than it did.
func TestLedgerSeenOfARowAlone(t *testing.T) {
	l := openTestLedger(t, t.TempDir(), "/folder")
	x, y := fileOf("x", 1, 30, 3), fileOf("y", 2, 10, 2)
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1), y}, 20)
	// A walk begun at 40 sums x anew and stops before y.
	if err := l.write([]foundDir{{dir: "a", files: []foundFile{x}}}, 40, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"a/x", 35, 3}, ledgerAt{"a/y", 15, 2}, ledgerAt{"a/y", 35, 0})
	writeDir(t, l, "a", []foundFile{x, y}, 50)
	// A walk begun at 30, the clock set back, finds a new file changed at 25:
	// a snapshot fenced at 35 saw the folder before it was.
	w := fileOf("w", 5, 25, 5)
	writeDir(t, l, "a", []foundFile{w, x, y}, 30)
	checkAt(t, l, ledgerAt{"a/w", 28, 5}, ledgerAt{"a/w", 35, 0}, ledgerAt{"a/x", 45, 3}, ledgerAt{"a/y", 45, 2})
	// The next walk that sees all of them has only the record's seen to extend from then on.
	writeDir(t, l, "a", []foundFile{w, x, y}, 60)
	checkAt(t, l, ledgerAt{"a/w", 55, 5}, ledgerAt{"a/x", 55, 3}, ledgerAt{"a/y", 55, 2})
	if id, _ := l.look("a", []foundFile{{name: "w", e: w.e}, {name: "x", e: x.e}, {name: "y", e: y.e}}); id == 0 {
		t.Error("a directory found as recorded still has rows to write")
	}
}

// TestLedgerWalkOfAFolderAsRecordedWritesItsStartOnce walks a folder of 265
// directories in which nothing changed since the walk before: one directory
// is gone, and a live snapshot keeps its rows. The walk writes once, and
// changes one value of all the ledger holds, its start; so does the first
// walk after the ledger was closed and opened. A snapshot fenced before the
// walk has the rows of a directory once the walk's write of it returned,
// before the sweep, and after a reload.
func TestLedgerWalkOfAFolderAsRecordedWritesItsStartOnce(t *testing.T) {
	const dirs, live = 265, 15
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	name := func(d int) string { return fmt.Sprintf("root/d%04d", d) }
	var found []foundDir
	for d := range dirs {
		found = append(found, foundDir{dir: name(d), files: []foundFile{fileOf("x", uint64(d+1), 10, 1)}, whole: true})
	}
	// pass writes the directories from..to as a walk begun at s that found them as recorded.
	pass := func(s int64, from, to int) {
		t.Helper()
		found = found[:0]
		for d := from; d < to; d++ {
			id, _ := l.look(name(d), []foundFile{{name: "x", e: fileOf("x", uint64(d+1), 10, 0).e}})
			if id == 0 {
				t.Fatalf("walk at %d: %s is not as recorded", s, name(d))
			}
			found = append(found, foundDir{id: id})
		}
		if err := l.write(found, s, []int64{live}); err != nil {
			t.Fatal(err)
		}
	}
	sweep := func(s int64) {
		t.Helper()
		if err := l.sweep([]string{"root"}, s, []int64{live}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.write(found, 20, []int64{live}); err != nil {
		t.Fatal(err)
	}
	sweep(20)
	// The first directory goes, which the walk begun at 30 finds.
	pass(30, 1, dirs)
	sweep(30)
	// unchanged is the walk begun at s, which finds the folder as recorded.
	unchanged := func(s int64) {
		t.Helper()
		before, writes := ledgerValues(t, l), ledgerWrites(l)
		pass(s, 1, dirs/2)
		checkAt(t, l, ledgerAt{name(1) + "/x", s - 5, 1}, ledgerAt{name(dirs-1) + "/x", s - 5, 0})
		pass(s, dirs/2, dirs)
		sweep(s)
		after, changed := ledgerValues(t, l), 0
		for key, value := range after {
			if before[key] != value {
				changed++
			}
		}
		if wrote := ledgerWrites(l) - writes; len(after) != len(before) || changed != 1 || wrote != 1 {
			t.Errorf("the walk at %d of a folder as recorded wrote %d times and changed %d of %d values, leaving %d", s, wrote, changed, len(before), len(after))
		}
	}
	// check finds the folder as the walk begun at s left it.
	check := func(s int64) {
		t.Helper()
		checkAt(t, l, ledgerAt{name(0) + "/x", live, 1}, ledgerAt{name(0) + "/x", 25, 0})
		for d := 1; d < dirs; d++ {
			checkAt(t, l, ledgerAt{name(d) + "/x", s - 5, 1}, ledgerAt{name(d) + "/x", s + 5, 0})
		}
	}
	unchanged(40)
	check(40)
	l.release()
	l = openTestLedger(t, dir, "/folder")
	check(40)
	unchanged(50)
	check(50)
}

// TestLedgerWalkOfOneRootDoesNotVouchForAnother walks two roots, then one of
// them alone, as for a base whose rules name fewer cache roots. The other
// root's rows keep the seen they had: a file there that changed since is not
// passed off as seen by the later walk, also after a reload.
func TestLedgerWalkOfOneRootDoesNotVouchForAnother(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	writeDir(t, l, "b", []foundFile{fileOf("z", 2, 10, 2)}, 20)
	if err := l.sweep([]string{"a", "b"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	// b/z changes at 30. The walk begun at 40 is of a alone.
	id, _ := l.look("a", []foundFile{{name: "x", e: fileOf("x", 1, 10, 0).e}})
	if err := l.write([]foundDir{{id: id}}, 40, nil); err != nil {
		t.Fatal(err)
	}
	if err := l.sweep([]string{"a"}, 40, nil); err != nil {
		t.Fatal(err)
	}
	check := func(l *ledger) {
		t.Helper()
		checkAt(t, l, ledgerAt{"a/x", 35, 1}, ledgerAt{"b/z", 15, 2}, ledgerAt{"b/z", 35, 0})
	}
	check(l)
	l.release()
	l = openTestLedger(t, dir, "/folder")
	check(l)
	// The next walk of both finds b/z as it is now.
	writeDir(t, l, "b", []foundFile{fileOf("z", 2, 30, 3)}, 60)
	if err := l.sweep([]string{"a", "b"}, 60, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, l, ledgerAt{"b/z", 35, 3}, ledgerAt{"b/z", 55, 3})
}

// TestLedgerWalkBegunBeforeTheFloor has the clock set back between two
// walks, each of one root: the later one begins before the floor the other
// left. It vouches for its own start and no more, in what the store holds
// then and after a reload.
func TestLedgerWalkBegunBeforeTheFloor(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	writeDir(t, l, "b", []foundFile{fileOf("z", 2, 10, 2)}, 20)
	if err := l.sweep([]string{"a", "b"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	// walk is one of root alone, begun at s, which finds its file as recorded.
	walk := func(root, name string, ino uint64, s int64) {
		t.Helper()
		id, _ := l.look(root, []foundFile{{name: name, e: fileOf(name, ino, 10, 0).e}})
		if id == 0 {
			t.Fatalf("walk at %d: %s is not as recorded", s, root)
		}
		if err := l.write([]foundDir{{id: id}}, s, nil); err != nil {
			t.Fatal(err)
		}
		if err := l.sweep([]string{root}, s, nil); err != nil {
			t.Fatal(err)
		}
	}
	walk("a", "x", 1, 60)
	walk("b", "z", 2, 40)
	// A directory the walk begun at 40 is the first to find.
	writeDir(t, l, "b/new", []foundFile{fileOf("y", 3, 10, 3)}, 40)
	check := func(l *ledger) {
		t.Helper()
		checkAt(t, l, ledgerAt{"a/x", 55, 1}, ledgerAt{"b/z", 35, 2}, ledgerAt{"b/z", 45, 0}, ledgerAt{"b/new/y", 35, 3}, ledgerAt{"b/new/y", 45, 0})
	}
	check(l)
	check(ledgerKilled(t, l))
	l.release()
	check(openTestLedger(t, dir, "/folder"))
}

// TestLedgerAsAKilledDaemonLeavesIt opens what the store holds in the course
// of walks, as a daemon finds it that starts after this one was killed there
// (see ledgerKilled). What a walk in hand passed may be lost with its
// memory, though not the sums it read nor what the walks before it left; no
// row is vouched for past the walk that saw it.
func TestLedgerAsAKilledDaemonLeavesIt(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
	writeDir(t, l, "b", []foundFile{fileOf("z", 2, 10, 2)}, 20)
	killed := ledgerKilled(t, l)
	checkAt(t, killed, ledgerAt{"a/x", 25, 0}, ledgerAt{"b/z", 25, 0})
	if id, _ := killed.look("a", []foundFile{{name: "x", e: fileOf("x", 1, 10, 0).e}}); id == 0 {
		t.Error("the next walk has to sum a file again that the walk before the kill recorded")
	}
	if err := l.sweep([]string{"a", "b"}, 20, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 15, 1}, ledgerAt{"b/z", 15, 2}, ledgerAt{"a/x", 25, 0}, ledgerAt{"b/z", 25, 0})
	// passed is a walk begun at s that found the file of dir as recorded.
	passed := func(dir, name string, ino uint64, s int64) {
		t.Helper()
		id, _ := l.look(dir, []foundFile{{name: name, e: fileOf(name, ino, 10, 0).e}})
		if id == 0 {
			t.Fatalf("walk at %d: %s is not as recorded", s, dir)
		}
		if err := l.write([]foundDir{{id: id}}, s, nil); err != nil {
			t.Fatal(err)
		}
	}
	// The walk begun at 40 is of a alone: killed before its sweep, and after.
	passed("a", "x", 1, 40)
	checkAt(t, l, ledgerAt{"a/x", 35, 1})
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 15, 1}, ledgerAt{"a/x", 45, 0}, ledgerAt{"b/z", 15, 2}, ledgerAt{"b/z", 25, 0})
	if err := l.sweep([]string{"a"}, 40, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 35, 1}, ledgerAt{"a/x", 45, 0}, ledgerAt{"b/z", 15, 2}, ledgerAt{"b/z", 25, 0})
	// The walk begun at 60 came by b and not yet by a.
	passed("b", "z", 2, 60)
	checkAt(t, l, ledgerAt{"b/z", 55, 2})
	checkAt(t, ledgerKilled(t, l), ledgerAt{"a/x", 35, 1}, ledgerAt{"a/x", 45, 0}, ledgerAt{"b/z", 15, 2}, ledgerAt{"b/z", 65, 0})
	// It ends there, and the ledger is closed and opened: b/z was seen at 60.
	// The walk begun at 80 finds b as recorded, and one of its files changed.
	l.release()
	l = openTestLedger(t, dir, "/folder")
	checkAt(t, ledgerKilled(t, l), ledgerAt{"b/z", 55, 2}, ledgerAt{"b/z", 65, 0})
	passed("b", "z", 2, 80)
	checkAt(t, ledgerKilled(t, l), ledgerAt{"b/z", 55, 2}, ledgerAt{"b/z", 85, 0})
	writeDir(t, l, "b", []foundFile{fileOf("new", 3, 70, 4), fileOf("z", 2, 10, 2)}, 80)
	checkAt(t, ledgerKilled(t, l), ledgerAt{"b/z", 55, 2}, ledgerAt{"b/z", 85, 0}, ledgerAt{"b/new", 75, 4}, ledgerAt{"b/new", 85, 0})
	// The walk begun at 100 stopped among the files of c, and left c/y a row
	// seen then. The walk begun at 120 finds all of c.
	if err := l.write([]foundDir{{dir: "c", files: []foundFile{fileOf("y", 5, 90, 5)}}}, 100, nil); err != nil {
		t.Fatal(err)
	}
	checkAt(t, ledgerKilled(t, l), ledgerAt{"c/y", 95, 5}, ledgerAt{"c/y", 105, 0})
	writeDir(t, l, "c", []foundFile{fileOf("y", 5, 90, 5)}, 120)
	checkAt(t, ledgerKilled(t, l), ledgerAt{"c/y", 95, 5}, ledgerAt{"c/y", 125, 0})
}

// TestDropLedgersOfFoldersThatAreGone removes all there is of the ledger of
// a folder that is no directory any more and has no base, one that is gone
// and one that a file took the place of, and keeps the ledgers of a folder
// that is there and of one that has a base.
func TestDropLedgersOfFoldersThatAreGone(t *testing.T) {
	dir := t.TempDir()
	there, gone, based, file := t.TempDir(), filepath.Join(t.TempDir(), "gone"), filepath.Join(t.TempDir(), "based"), filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, folder := range []string{there, gone, based, file} {
		l := openTestLedger(t, dir, folder)
		writeDir(t, l, "a", []foundFile{fileOf("x", 1, 10, 1)}, 20)
		if _, err := volumeNow(l.clock); err != nil {
			t.Fatal(err)
		}
		l.release()
	}
	before, _ := os.ReadDir(dir)
	if err := DropLedgers(dir, []string{based}); err != nil {
		t.Fatal(err)
	}
	if after, _ := os.ReadDir(dir); len(before) == 0 || 2*len(after) != len(before) {
		t.Errorf("of the %d files of four ledgers, %d are left; want those of two", len(before), len(after))
	}
	for folder, sum := range map[string]byte{there: 1, gone: 0, based: 1, file: 0} {
		checkAt(t, openTestLedger(t, dir, folder), ledgerAt{"a/x", 15, sum})
	}
}

// TestLedgerManyWalks walks a folder that keeps changing forty times, as the
// walker does: it looks at each directory, writes the record's seen for one
// found as recorded and the files of any other, some directories to a write,
// then sweeps. Three snapshots stay live. After every walk, and again after
// the ledger is closed and opened, each live snapshot finds every file the
// folder had at its fence with the bytes it had then, and the newest finds
// nothing that is gone.
func TestLedgerManyWalks(t *testing.T) {
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	rng := rand.New(rand.NewPCG(1, 2))
	var inodes, sums uint64
	// changed is file e as a change at ctime leaves it.
	changed := func(e heldEntry, ctime int64) heldEntry {
		sums++
		e.ctime, e.mtime = ctime, e.mtime+1
		binary.LittleEndian.PutUint64(e.sum[:], sums)
		return e
	}
	created := func(ctime int64) heldEntry {
		inodes++
		return changed(heldEntry{ino: inodes, size: 2}, ctime)
	}
	folder := map[string]map[string]heldEntry{} // directory -> name -> the file now
	for d := range 120 {
		files := map[string]heldEntry{}
		for f := range 6 {
			files[fmt.Sprintf("f%d", f)] = created(900)
		}
		folder[fmt.Sprintf("r/d%03d", d)] = files
	}
	folder["r"] = map[string]heldEntry{"top": created(900)}
	folder["r/d000/sub"] = map[string]heldEntry{"deep": created(900)}
	type snapshot struct {
		fence int64
		files map[string]heldEntry // path -> the file at the fence
	}
	var live []snapshot
	pick := func(of []string) string { return of[rng.IntN(len(of))] }
	for k := range 40 {
		s := int64(1000 + 10*k)
		// The folder changes, a snapshot is fenced, and then the walk begins.
		dirs := slices.Sorted(maps.Keys(folder))
		var gone []string
		for range 5 {
			if d := pick(dirs); len(folder[d]) > 0 {
				name := pick(slices.Sorted(maps.Keys(folder[d])))
				folder[d][name] = changed(folder[d][name], s-7)
			}
		}
		if d := pick(dirs); k%5 == 4 && len(folder[d]) > 0 {
			name := pick(slices.Sorted(maps.Keys(folder[d])))
			delete(folder[d], name)
			gone = append(gone, d+"/"+name)
		}
		if d := pick(dirs); k%7 == 6 && d != "r" {
			for name := range folder[d] {
				gone = append(gone, d+"/"+name)
			}
			delete(folder, d)
		}
		if k%9 == 8 {
			folder[fmt.Sprintf("r/n%03d", k)] = map[string]heldEntry{"a": created(s - 7), "b": created(s - 7)}
		}
		snap := snapshot{fence: s - 5, files: map[string]heldEntry{}}
		for d, files := range folder {
			for name, e := range files {
				snap.files[d+"/"+name] = e
			}
		}
		if live = append(live, snap); len(live) > 3 {
			live = live[1:]
		}
		var fences []int64
		for _, snap := range live {
			fences = append(fences, snap.fence)
		}
		var found []foundDir
		write := func() {
			if err := l.write(found, s, fences); err != nil {
				t.Fatal(err)
			}
			found = found[:0]
		}
		dirs, asRecorded := slices.Sorted(maps.Keys(folder)), 0
		for _, d := range dirs {
			var files []foundFile
			for _, name := range slices.Sorted(maps.Keys(folder[d])) {
				e := folder[d][name]
				e.sum = [sumSize]byte{}
				files = append(files, foundFile{name: name, e: e})
			}
			if id, _ := l.look(d, files); id != 0 {
				asRecorded++
				found = append(found, foundDir{id: id})
			} else {
				for i := range files {
					if f := &files[i]; !f.ok {
						f.e.sum, f.ok = folder[d][f.name].sum, true
					}
				}
				found = append(found, foundDir{dir: d, files: files, whole: true})
			}
			if len(found) == 32 {
				write()
			}
		}
		write()
		if err := l.sweep([]string{"r"}, s, fences); err != nil {
			t.Fatal(err)
		}
		// A directory has rows to write while a file of it changed, or a live
		// snapshot still uses an older row: at most eight a walk, for four walks.
		if k > 0 && asRecorded < len(dirs)-40 {
			t.Fatalf("walk %d found %d of %d directories as recorded", k, asRecorded, len(dirs))
		}
		check := func(when string) {
			t.Helper()
			for _, snap := range live {
				for p, want := range snap.files {
					if e, ok := l.at(p, snap.fence); !ok || e.sum != want.sum {
						t.Fatalf("walk %d, %s: at(%s, %d) = sum %x, %v; want sum %x", k, when, p, snap.fence, e.sum, ok, want.sum)
					}
				}
			}
			for _, p := range gone {
				if e, ok := l.at(p, s-5); ok {
					t.Fatalf("walk %d, %s: at(%s, %d) = sum %x for a file that is gone", k, when, p, s-5, e.sum)
				}
			}
		}
		check("after the walk")
		if k%6 == 5 {
			l.release()
			l = openTestLedger(t, dir, "/folder")
			check("after a reload")
		}
	}
}

// TestLedgerLookupsDuringWalks looks rows up from several goroutines while
// walks record a folder in which one file of every directory keeps changing,
// a directory to a write, through enough writes for a store to replace what
// it keeps on disk many times over. A snapshot fenced before the walks finds
// every file as it was then, throughout and after a reload, and once a walk
// ended the newest row of each changed file is that walk's.
func TestLedgerLookupsDuringWalks(t *testing.T) {
	const dirs, files, fence = 40, 4, 100
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	walk := func(round int) {
		s := int64(fence + 10*round)
		for d := range dirs {
			found := make([]foundFile, files)
			for f := range found {
				found[f] = fileOf(fmt.Sprintf("f%d", f), uint64(d*files+f+1), fence-50, byte(f+1))
			}
			if round > 0 {
				found[0] = fileOf("f0", uint64(d*files+1), s-1, byte(100+round))
			}
			if err := l.write([]foundDir{{dir: fmt.Sprintf("r/d%02d", d), files: found, whole: true}}, s, []int64{fence}); err != nil {
				t.Error(err)
			}
		}
		if err := l.sweep([]string{"r"}, s, []int64{fence}); err != nil {
			t.Error(err)
		}
	}
	check := func(l *ledger) bool {
		for d := range dirs {
			for f := range files {
				p := fmt.Sprintf("r/d%02d/f%d", d, f)
				if e, ok := l.at(p, fence); !ok || e.sum[0] != byte(f+1) {
					t.Errorf("at(%s, %d) = sum %d, %v; want sum %d", p, fence, e.sum[0], ok, f+1)
					return false
				}
				if _, ok := l.newest(p); !ok {
					t.Errorf("newest(%s) found no row", p)
					return false
				}
			}
		}
		return true
	}
	walk(0)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for check(l) {
				select {
				case <-stop:
					return
				default:
				}
			}
		})
	}
	for round := 1; round <= 12; round++ {
		walk(round)
		for d := range dirs {
			p := fmt.Sprintf("r/d%02d/f0", d)
			if e, _ := l.newest(p); e.sum[0] != byte(100+round) {
				t.Fatalf("after walk %d, newest(%s) = sum %d, want %d", round, p, e.sum[0], 100+round)
			}
		}
	}
	close(stop)
	readers.Wait()
	l.release()
	check(openTestLedger(t, dir, "/folder"))
}
