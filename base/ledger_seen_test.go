package base

import (
	"fmt"
	"testing"
)

// TestSeensOfAChunk reads back, in both forms of a chunk's value, the seens
// it was made of: none, one, as many as the sparse form still holds, one
// more, and all.
func TestSeensOfAChunk(t *testing.T) {
	for _, has := range []int{0, 1, 113, 114, seenChunk} {
		var seens [seenChunk]int64
		// The records that have a seen are spread, the last of the chunk among them.
		for n := range has {
			seens[seenChunk-1-n*seenChunk/max(has, 1)] = int64(1000 + n)
		}
		v := appendSeens(nil, &seens)
		if want := min(has*seenSparse, seenChunkSize); has < 114 && len(v) != want || has >= 114 && len(v) != seenChunkSize {
			t.Errorf("%d seens take %d bytes", has, len(v))
		}
		if got := seensOf(v); got != seens {
			t.Errorf("%d seens read back as %v, want %v", has, got, seens)
		}
		for at, seen := range seens {
			// A record's id says its place, whatever its chunk.
			if got := seenIn(v, uint64(5*seenChunk+at)); got != seen {
				t.Errorf("of %d seens, the one at %d reads %d, want %d", has, at, got, seen)
			}
		}
	}
}

// TestLedgerSeensOfManyDirectories has more directories than a chunk of
// seens holds. A walk that finds them all as recorded extends every seen, so
// that a snapshot taken after the first walk has their rows, also once most
// of the directories are gone and their chunks hold a few seens, and after a
// reload.
func TestLedgerSeensOfManyDirectories(t *testing.T) {
	const dirs = 3*seenChunk + 7
	dir := t.TempDir()
	l := openTestLedger(t, dir, "/folder")
	name := func(d int) string { return fmt.Sprintf("root/d%04d", d) }
	var found []foundDir
	for d := range dirs {
		found = append(found, foundDir{dir: name(d), files: []foundFile{fileOf("x", uint64(d+1), 10, 1)}, whole: true})
	}
	if err := l.write(found, 20, nil); err != nil {
		t.Fatal(err)
	}
	// walk finds the directories that keep, a set of their numbers, as recorded.
	walk := func(s int64, keep func(d int) bool, live ...int64) {
		t.Helper()
		found = found[:0]
		for d := range dirs {
			if !keep(d) {
				continue
			}
			id, _ := l.look(name(d), []foundFile{{name: "x", e: fileOf("x", uint64(d+1), 10, 0).e}})
			if id == 0 {
				t.Fatalf("walk at %d: %s is not as recorded", s, name(d))
			}
			found = append(found, foundDir{id: id})
		}
		if err := l.write(found, s, live); err != nil {
			t.Fatal(err)
		}
		if err := l.sweep([]string{"root"}, s, live); err != nil {
			t.Fatal(err)
		}
	}
	check := func(l *ledger, f int64, keep func(d int) bool) {
		t.Helper()
		for d := range dirs {
			want := byte(0)
			if keep(d) {
				want = 1
			}
			checkAt(t, l, ledgerAt{name(d) + "/x", f, want})
		}
	}
	all := func(int) bool { return true }
	check(l, 25, func(int) bool { return false }) // no walk begun at or after 25 saw them
	walk(30, all)
	check(l, 25, all)
	// All but a few go, of every chunk: the walk at 40 finds the rest.
	few := func(d int) bool { return d%50 == 3 }
	walk(40, few)
	check(l, 35, few)
	checkHolds(t, l, dirs/50+1, dirs/50+1, 0)
	l.release()
	l = openTestLedger(t, dir, "/folder")
	check(l, 35, few)
	// And the rest: a chunk left without a seen is none.
	walk(50, func(int) bool { return false })
	checkHolds(t, l, 0, 0, 0)
	check(l, 45, func(int) bool { return false })
}
