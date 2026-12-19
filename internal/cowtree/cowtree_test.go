package cowtree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// TestSimulation is the store against a map, through lost power, failed
// writes and syncs, and transactions that give up: see simulate.
func TestSimulation(t *testing.T) {
	seeds, rounds := 24, 160
	if testing.Short() {
		seeds, rounds = 6, 80
	}
	for seed := range seeds {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			t.Parallel()
			// Few keys make a small tree that every change rewrites; many
			// make one three levels deep.
			simulate(t, int64(seed), rounds, []int{40, 400, 4000}[seed%3])
		})
	}
}

// TestDamageIsFoundOrHarmless flips one bit of a file at a time. The store
// then says the file is damaged, or holds what it held: after its last
// commit, or after the one before, when the bit was in the newest meta
// record. It never returns other data.
func TestDamageIsFoundOrHarmless(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	disk := &simDisk{rng: rng}
	db := simOpen(t, disk)
	older, newer := map[string][]byte{}, map[string][]byte{}
	for round, m := range []map[string][]byte{older, newer} {
		err := db.Update(func(tx *Tx) error {
			for n := range 300 {
				if round == 1 && n%3 != 0 {
					continue
				}
				key, value := simKey(n), simValue(rng)
				tx.Put(key, value)
				m[string(key)] = value
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for key, value := range older {
		if _, changed := newer[key]; !changed {
			newer[key] = value
		}
	}
	holds(t, db, newer)
	trials := 600
	if testing.Short() {
		trials = 150
	}
	found, served := 0, 0
	for trial := range trials {
		image := bytes.Clone(disk.durable)
		bit := rng.IntN(len(image) * 8)
		image[bit/8] ^= 1 << (bit % 8)
		db, err := OpenStorage(&simDisk{rng: rng, current: image, durable: bytes.Clone(image)}, pagesMaxDefault)
		var got map[string][]byte
		if err == nil {
			// A write reads every page of the tree first.
			err = db.Update(func(tx *Tx) error { tx.Put([]byte("one more"), []byte("value")); return nil })
		}
		if err == nil {
			got, err = contents(db)
		}
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("trial %d, bit %d: %v", trial, bit, err)
			}
			found++
			continue
		}
		delete(got, "one more")
		if !sameContents(got, newer) && !sameContents(got, older) {
			t.Fatalf("trial %d, bit %d: the store served %d keys that are neither commit's", trial, bit, len(got))
		}
		served++
	}
	if found == 0 || served == 0 {
		t.Fatalf("%d flips were found and %d were harmless: the test does not cover both", found, served)
	}
}

// TestOlderTreeIsNotReadThroughLaterPages takes a file back to its first
// commit after a third has written its pages where the first's were: as when
// the third lost power before its meta record and the second's record then
// rotted. The first tree's pages are gone, and the store must say so, not
// read the third's in their place. The tree is one leaf, so that the page is
// of the kind and at the level the first commit expects.
func TestOlderTreeIsNotReadThroughLaterPages(t *testing.T) {
	disk := &simDisk{rng: rand.New(rand.NewPCG(9, 10))}
	db := simOpen(t, disk)
	var first []byte
	for commit := byte(1); commit <= 3; commit++ {
		err := db.Update(func(tx *Tx) error {
			for n := range 20 {
				tx.Put(simKey(n), bytes.Repeat([]byte{commit}, 300))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if db.meta.depth != 0 {
			t.Fatal("the tree is more than a leaf")
		}
		if commit == 1 {
			first = bytes.Clone(disk.durable[PageSize : PageSize+metaSize])
		}
	}
	copy(disk.durable[PageSize:], first) // the third's record never made it
	disk.durable[40] ^= 1                // and the second's is damaged
	disk.current = bytes.Clone(disk.durable)
	db, err := OpenStorage(disk, pagesMaxDefault)
	if err == nil {
		if db.meta.sequence != 1 {
			t.Fatalf("the file opened at commit %d, want the first", db.meta.sequence)
		}
		// The first read must already say so: one value of the third commit
		// handed out as the first's is one too many.
		err = db.View(func(tx *Tx) error {
			if value, found := tx.Get(simKey(0), nil); found {
				return fmt.Errorf("read %d bytes of %d from a page of the third commit", len(value), value[0])
			}
			return nil
		})
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading the first commit's tree through the third's pages: %v", err)
	}
}

// TestMisplacedPageIsFound swaps two leaves of a file, each whole and with
// its checksum: the store must not take one for the other.
func TestMisplacedPageIsFound(t *testing.T) {
	disk := &simDisk{rng: rand.New(rand.NewPCG(11, 12))}
	db := simOpen(t, disk)
	err := db.Update(func(tx *Tx) error {
		for n := range 300 {
			tx.Put(simKey(3*n), []byte("value"))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var leaves []int
	for page := pagesMeta; (page+1)*PageSize <= len(disk.durable); page++ {
		if p := disk.durable[page*PageSize : (page+1)*PageSize]; pageKind(p) == kindLeaf && pageCheck(p, uint32(page), pageStamp(p)) == nil {
			leaves = append(leaves, page)
		}
	}
	if len(leaves) < 4 {
		t.Fatalf("the file has %d leaves, want several", len(leaves))
	}
	a, b := leaves[1]*PageSize, leaves[len(leaves)-1]*PageSize
	swapped := bytes.Clone(disk.durable[a : a+PageSize])
	copy(disk.durable[a:], disk.durable[b:b+PageSize])
	copy(disk.durable[b:], swapped)
	disk.current = bytes.Clone(disk.durable)
	if db, err = OpenStorage(disk, pagesMaxDefault); err == nil {
		_, err = contents(db)
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading a tree with two leaves swapped: %v", err)
	}
}

// TestFailedCommitIsSettledByTheNext fails the write of a commit's meta
// record. The record may be in the file all the same, so the store cannot
// build on the tree before it: it goes on serving that tree and writes
// nothing else until the record is written, which the next Update does. What
// the failed commit changed is then there, and in the file.
func TestFailedCommitIsSettledByTheNext(t *testing.T) {
	put := func(db *DB, key, value string) error {
		return db.Update(func(tx *Tx) error { tx.Put([]byte(key), []byte(value)); return nil })
	}
	want := func(pairs ...string) map[string][]byte {
		m := map[string][]byte{}
		for i := 0; i < len(pairs); i += 2 {
			m[pairs[i]] = []byte(pairs[i+1])
		}
		return m
	}
	// The record is the write before a commit's last sync.
	disk := &simDisk{rng: rand.New(rand.NewPCG(13, 14))}
	db := simOpen(t, disk)
	before := disk.calls
	if err := put(db, "a", "1"); err != nil {
		t.Fatal(err)
	}
	calls := disk.calls - before
	db = simOpen(t, disk) // and does not know what is free
	disk.arm(calls-1, false)
	if err := put(db, "b", "2"); !errors.Is(err, ErrPending) || !errors.Is(err, errSim) {
		t.Fatalf("a commit whose meta record was not written: %v", err)
	}
	holds(t, db, want("a", "1"))
	// Nor does it learn it by a tree that may not be the file's.
	if err := db.Reclaim(); err != nil {
		t.Fatal(err)
	}
	disk.arm(1, false)
	if err := put(db, "c", "3"); !errors.Is(err, ErrPending) {
		t.Fatalf("an Update whose record failed again: %v", err)
	}
	disk.failAt = 0
	holds(t, db, want("a", "1"))
	if err := db.Update(func(*Tx) error { return nil }); err != nil {
		t.Fatalf("an Update once the file takes writes: %v", err)
	}
	holds(t, db, want("a", "1", "b", "2"))
	disk.crash()
	db = simOpen(t, disk)
	holds(t, db, want("a", "1", "b", "2"))
	if err := put(db, "c", "3"); err != nil {
		t.Fatal(err)
	}
	holds(t, db, want("a", "1", "b", "2", "c", "3"))
}

// TestPageOfAnEarlierCommitIsFound puts back a page as an earlier commit
// wrote it, whole and with its checksum, as a disk does that lost the write
// of the page and kept the record that leads to it: the store must not read
// the earlier tree's page as the later tree's.
func TestPageOfAnEarlierCommitIsFound(t *testing.T) {
	for _, valueSize := range []int{300, 3 * PageSize} { // in the leaf, and in a run of its own
		disk := &simDisk{rng: rand.New(rand.NewPCG(17, 18))}
		db := simOpen(t, disk)
		earlier := map[uint32][]byte{}
		for commit := byte(1); commit <= 3; commit++ {
			err := db.Update(func(tx *Tx) error {
				tx.Put([]byte("key"), bytes.Repeat([]byte{commit}, valueSize))
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if commit == 1 {
				for page := uint32(pagesMeta); page < db.meta.pagesCount; page++ {
					earlier[page] = bytes.Clone(disk.durable[page*PageSize : (page+1)*PageSize])
				}
			}
		}
		// The third commit wrote again the pages the first had and the
		// second gave back. Each is lost alone, and a whole run is, under
		// the leaf that leads to the third commit's.
		pages := slices.Sorted(maps.Keys(earlier))
		sets := [][]uint32{}
		for _, page := range pages {
			sets = append(sets, []uint32{page})
		}
		if len(pages) > 1 {
			sets = append(sets, pages[:len(pages)-1])
		}
		for _, set := range sets {
			found := bytes.Clone(disk.durable)
			for _, page := range set {
				copy(found[page*PageSize:], earlier[page])
			}
			lost := &simDisk{rng: disk.rng, durable: found, current: bytes.Clone(found)}
			db, err := OpenStorage(lost, pagesMaxDefault)
			if err == nil {
				err = db.View(func(tx *Tx) error {
					if value, found := tx.Get([]byte("key"), nil); found && value[0] != 3 {
						return fmt.Errorf("read the value of commit %d", value[0])
					}
					return nil
				})
			}
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("values of %d bytes, pages %v as the first commit wrote them: %v", valueSize, set, err)
			}
		}
	}
}

// TestPageOfATransactionGivenUpIsFound is the same for a page that a
// transaction wrote to the file before it failed: no commit's page, and the
// place the next commit, which has the same number, writes its own.
func TestPageOfATransactionGivenUpIsFound(t *testing.T) {
	disk := &simDisk{rng: rand.New(rand.NewPCG(23, 24))}
	db := simOpen(t, disk)
	put := func(value string) error {
		return db.Update(func(tx *Tx) error { tx.Put([]byte("key"), []byte(value)); return nil })
	}
	if err := put("first"); err != nil {
		t.Fatal(err)
	}
	// The page is written, the sync after it fails.
	disk.arm(2, false)
	if err := put("given up"); !errors.Is(err, errSim) || errors.Is(err, ErrPending) {
		t.Fatalf("a commit whose first sync fails: %v", err)
	}
	disk.failAt = 0
	page := db.meta.pagesCount // the first page past the file as the first commit left it
	givenUp := bytes.Clone(disk.current[page*PageSize : (page+1)*PageSize])
	if err := put("second"); err != nil {
		t.Fatal(err)
	}
	if db.meta.root != page {
		t.Fatalf("the second commit has its root at page %d, not at page %d as the transaction given up", db.meta.root, page)
	}
	copy(disk.durable[page*PageSize:], givenUp)
	disk.current = bytes.Clone(disk.durable)
	db, err := OpenStorage(disk, pagesMaxDefault)
	if err == nil {
		err = db.View(func(tx *Tx) error {
			if value, found := tx.Get([]byte("key"), nil); found && string(value) != "second" {
				return fmt.Errorf("read %q", value)
			}
			return nil
		})
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading a tree with the page of a transaction given up: %v", err)
	}
}

// TestFileCutShortIsFound opens a file that ends early, at every page and
// inside pages: it is damaged, or was cut in pages no tree uses.
func TestFileCutShortIsFound(t *testing.T) {
	rng := rand.New(rand.NewPCG(19, 20))
	disk := &simDisk{rng: rng}
	db := simOpen(t, disk)
	want := map[string][]byte{}
	err := db.Update(func(tx *Tx) error {
		for n := range 60 {
			key, value := simKey(n), simValue(rng)
			tx.Put(key, value)
			want[string(key)] = value
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for size := pagesMeta * PageSize; size < len(disk.durable); size += PageSize / 2 {
		short := &simDisk{rng: rng, durable: disk.durable[:size], current: bytes.Clone(disk.durable[:size])}
		db, err := OpenStorage(short, pagesMaxDefault)
		var got map[string][]byte
		if err == nil {
			got, err = contents(db)
		}
		if errors.Is(err, ErrCorrupt) && db != nil && db.Damaged() {
			found++
		} else if err != nil || !sameContents(got, want) {
			t.Fatalf("a file cut to %d bytes of %d: %v, with %d keys of %d", size, len(disk.durable), err, len(got), len(want))
		}
	}
	if found < 10 {
		t.Fatalf("%d cuts were found, want most of them", found)
	}
}

// TestReclaim opens a file with pages no tree uses. The store grows the file
// until it is told to learn which those are, and then writes them again. A
// reading of the tree that a failed read cuts short frees nothing.
func TestReclaim(t *testing.T) {
	disk := &simDisk{rng: rand.New(rand.NewPCG(21, 22))}
	db := simOpen(t, disk)
	want := map[string][]byte{}
	change := func(from, to int, value []byte) {
		t.Helper()
		err := db.Update(func(tx *Tx) error {
			for n := from; n < to; n++ {
				if key := simKey(n); value == nil {
					tx.Delete(key)
					delete(want, string(key))
				} else {
					tx.Put(key, value)
					want[string(key)] = value
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	change(0, 2000, []byte("first"))
	change(0, 1500, nil)
	full := db.meta.pagesCount
	db = simOpen(t, disk)
	change(2000, 2200, []byte("second"))
	if db.meta.pagesCount <= full {
		t.Fatalf("the file has %d pages as before: a store just opened knows no free page", full)
	}
	holds(t, db, want)
	db = simOpen(t, disk) // with no page in memory
	disk.readFail = 2
	if err := db.Reclaim(); !errors.Is(err, errSim) || db.Damaged() {
		t.Fatalf("learning what is free with a read that fails: %v, damaged %v", err, db.Damaged())
	}
	holds(t, db, want)
	if err := db.Reclaim(); err != nil {
		t.Fatal(err)
	}
	grown := db.meta.pagesCount
	change(2200, 3000, []byte("third"))
	if db.meta.pagesCount != grown {
		t.Fatalf("the file grew from %d to %d pages with free ones to write", grown, db.meta.pagesCount)
	}
	holds(t, db, want)
	// Opened again and again, each time rewriting part of the tree once it
	// knows what is free, the file stays the size it is.
	for round := range 8 {
		db = simOpen(t, disk)
		if err := db.Reclaim(); err != nil {
			t.Fatal(err)
		}
		change(2200, 2600, fmt.Appendf(nil, "round %d", round))
		if db.meta.pagesCount > grown {
			t.Fatalf("the file grew from %d to %d pages in round %d", grown, db.meta.pagesCount, round)
		}
	}
	holds(t, db, want)
	// A tree that holds little ends the file after its last page.
	change(0, 3000, nil)
	db = simOpen(t, disk)
	change(0, 3, []byte("last"))
	if db.meta.pagesCount > pagesMeta+4 {
		t.Fatalf("a tree of three keys is in a file of %d pages", db.meta.pagesCount)
	}
	holds(t, db, want)
}

// TestKeysInOrderFillPages puts keys in ascending order, as a walk of a
// folder does: the pages left behind are full, not half full.
func TestKeysInOrderFillPages(t *testing.T) {
	db := simOpen(t, &simDisk{rng: rand.New(rand.NewPCG(15, 16))})
	const keys, valueSize = 20000, 100
	stored := 0
	for from := 0; from < keys; from += 2000 {
		err := db.Update(func(tx *Tx) error {
			for n := from; n < from+2000; n++ {
				key := fmt.Appendf(nil, "dir/%08d", n)
				tx.Put(key, make([]byte, valueSize))
				stored += slotSize + cellHeaderSize + len(key) + valueSize
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if pages := int(db.meta.pagesCount - pagesMeta); pages*pagePayload > stored*10/9 {
		t.Fatalf("%d bytes of cells are in %d pages: under nine tenths full", stored, pages)
	}
}

func TestLimits(t *testing.T) {
	disk := &simDisk{rng: rand.New(rand.NewPCG(3, 4))}
	const pagesMax = 40
	db, err := OpenStorage(disk, pagesMax)
	if err != nil {
		t.Fatal(err)
	}
	put := func(key, value []byte) error {
		return db.Update(func(tx *Tx) error { tx.Put(key, value); return nil })
	}
	for _, key := range [][]byte{nil, make([]byte, KeySizeMax+1)} {
		if err := put(key, nil); !errors.Is(err, ErrKeySize) {
			t.Fatalf("a key of %d bytes: %v", len(key), err)
		}
	}
	if err := put([]byte("k"), make([]byte, ValueSizeMax+1)); !errors.Is(err, ErrValueSize) {
		t.Fatalf("a value over the limit: %v", err)
	}
	if err := put(bytes.Repeat([]byte("k"), KeySizeMax), bytes.Repeat([]byte("v"), 100)); err != nil {
		t.Fatalf("the longest key: %v", err)
	}
	want := map[string][]byte{string(bytes.Repeat([]byte("k"), KeySizeMax)): bytes.Repeat([]byte("v"), 100)}
	// Each value takes a page of its own, until the file is at its limit.
	full := false
	for n := range 2 * pagesMax {
		key, value := fmt.Appendf(nil, "key %03d", n), bytes.Repeat([]byte{byte(n)}, PageSize-200)
		err := put(key, value)
		if err != nil {
			if !errors.Is(err, ErrFull) {
				t.Fatal(err)
			}
			full = true
			break
		}
		want[string(key)] = value
	}
	if !full {
		t.Fatal("the file never came to its limit")
	}
	holds(t, db, want) // the Update that did not fit left nothing behind
	if size, _ := disk.Size(); size > pagesMax*PageSize {
		t.Fatalf("the file is %d bytes, over its limit of %d pages", size, pagesMax)
	}
	// What is deleted is room again.
	for round := range 3 {
		err := db.Update(func(tx *Tx) error {
			for key := range want {
				tx.Delete([]byte(key))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("round %d, deleting: %v", round, err)
		}
		holds(t, db, nil)
		for key, value := range want {
			if err := put([]byte(key), value); err != nil {
				t.Fatalf("round %d, putting back: %v", round, err)
			}
		}
		holds(t, db, want)
	}
}

// TestDeepTree fills a tree three levels deep with keys in random order,
// empties it, and fills it again in the pages that freed.
func TestDeepTree(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	disk := &simDisk{rng: rng}
	db := simOpen(t, disk)
	const keys = 6000
	order := rng.Perm(keys)
	want := map[string][]byte{}
	change := func(from, to int, put bool) {
		err := db.Update(func(tx *Tx) error {
			for _, n := range order[from:to] {
				key := simKey(3 * n) // every one of them long
				if put {
					value := fmt.Appendf(nil, "value %d", n)
					tx.Put(key, value)
					want[string(key)] = value
				} else {
					tx.Delete(key)
					delete(want, string(key))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for from := 0; from < keys; from += 500 {
		change(from, from+500, true)
	}
	holds(t, db, want)
	checkNext(t, db, nextKeys(want))
	if db.meta.depth < 2 {
		t.Fatalf("the tree is %d levels deep, want 3 or more", db.meta.depth+1)
	}
	pages := db.alloc.pagesCount
	rng.Shuffle(keys, func(i, j int) { order[i], order[j] = order[j], order[i] })
	for from := 0; from < keys-500; from += 500 {
		change(from, from+500, false)
		holds(t, db, want)
	}
	// With one key left the tree is one leaf again.
	change(keys-500, keys-1, false)
	holds(t, db, want)
	if db.meta.depth != 0 {
		t.Fatalf("a tree of one key is %d levels deep", db.meta.depth+1)
	}
	change(keys-1, keys, false)
	if db.meta.root != 0 {
		t.Fatalf("an empty tree has root %d", db.meta.root)
	}
	for from := 0; from < keys; from += 500 {
		change(from, from+500, true)
	}
	holds(t, db, want)
	if db.alloc.pagesCount > pages+pages/4 {
		t.Fatalf("filled again, the file holds %d pages, from %d: freed pages were not used again", db.alloc.pagesCount, pages)
	}
	// And what a new process finds in the file is the same.
	db = simOpen(t, disk)
	holds(t, db, want)
}

// flatDisk is storage in memory that never allocates.
type flatDisk struct {
	data []byte
	size int
}

func (d *flatDisk) ReadAt(p []byte, offset int64) (int, error) {
	return copy(p, d.data[offset:d.size]), nil
}

func (d *flatDisk) WriteAt(p []byte, offset int64) (int, error) {
	d.size = max(d.size, int(offset)+len(p))
	return copy(d.data[offset:], p), nil
}

func (d *flatDisk) Sync() error          { return nil }
func (d *flatDisk) Size() (int64, error) { return int64(d.size), nil }
func (d *flatDisk) Close() error         { return nil }

// TestNoAllocationAfterOpen holds the store to using only the memory it
// allocated when it was opened, whatever the transactions do.
func TestNoAllocationAfterOpen(t *testing.T) {
	db, err := OpenStorage(&flatDisk{data: make([]byte, 256<<20)}, pagesMaxDefault)
	if err != nil {
		t.Fatal(err)
	}
	var n uint64
	key, value, large := make([]byte, 40), make([]byte, 300), make([]byte, 3*PageSize)
	keyBuffer, valueBuffer := make([]byte, 0, KeySizeMax), make([]byte, 0, 4*PageSize)
	change := func(tx *Tx) error {
		for range 20 {
			n++
			binary.BigEndian.PutUint64(key, n*0x9e3779b97f4a7c15%5000)
			switch n % 4 {
			case 0:
				tx.Delete(key)
			case 1:
				tx.Put(key, large)
			default:
				tx.Put(key, value[:n%300])
			}
		}
		return nil
	}
	read := func(tx *Tx) error {
		for range 20 {
			n++
			binary.BigEndian.PutUint64(key, n*0x9e3779b97f4a7c15%5000)
			tx.Get(key, valueBuffer)
			tx.Next(key, keyBuffer, valueBuffer)
		}
		return nil
	}
	round := func() {
		if err := db.Update(change); err != nil {
			t.Fatal(err)
		}
		if err := db.View(read); err != nil {
			t.Fatal(err)
		}
	}
	for range 400 {
		round() // until the tree and the map of frames are as large as they get
	}
	if allocations := testing.AllocsPerRun(300, round); allocations != 0 {
		t.Fatalf("a round of transactions allocated %v times", allocations)
	}
}

// TestViewsSeeWholeCommits reads the tree from four goroutines while commits
// rewrite every value: what a View reads is all of one commit.
func TestViewsSeeWholeCommits(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "tree"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const keys, commits = 300, 60
	write := func(commit uint64) error {
		return db.Update(func(tx *Tx) error {
			for n := range keys {
				value := make([]byte, 8+(n*37%20)*1000) // some in cells, some in runs
				binary.BigEndian.PutUint64(value, commit)
				tx.Put(simKey(n), value)
			}
			return nil
		})
	}
	if err := write(1); err != nil {
		t.Fatal(err)
	}
	done, failed := make(chan struct{}), make(chan error, 4)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				got, err := contents(db)
				if err == nil && len(got) != keys {
					err = fmt.Errorf("a View read %d keys, want %d", len(got), keys)
				}
				var commit uint64
				for _, value := range got {
					if at := binary.BigEndian.Uint64(value); commit == 0 {
						commit = at
					} else if at != commit && err == nil {
						err = fmt.Errorf("a View read values of commits %d and %d", commit, at)
					}
				}
				if err != nil {
					failed <- err
					return
				}
			}
		})
	}
	for commit := uint64(2); commit <= commits; commit++ {
		if err := write(commit); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	readers.Wait()
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
}

func TestFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tree")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{"a": []byte("1"), "b": bytes.Repeat([]byte("2"), 5*PageSize)}
	err = db.Update(func(tx *Tx) error {
		for key, value := range want {
			tx.Put([]byte(key), value)
		}
		if first, second := tx.Sequence(), tx.Sequence(); first != 1 || second != 2 {
			return fmt.Errorf("Sequence gave %d and %d", first, second)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockFile(path, 30*time.Millisecond); !errors.Is(err, ErrLocked) {
		t.Fatalf("a second opening of an open file: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(*Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("a View of a closed store: %v", err)
	}
	if db, err = Open(path); err != nil {
		t.Fatal(err)
	}
	holds(t, db, want)
	err = db.Update(func(tx *Tx) error {
		if next := tx.Sequence(); next != 3 {
			return fmt.Errorf("after reopening Sequence gave %d", next)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	// A file that is no store is said to be damaged, and is left alone.
	other := filepath.Join(t.TempDir(), "other")
	garbage := bytes.Repeat([]byte("not a tree "), 4000)
	if err := os.WriteFile(other, garbage, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("opening a file that is no store: %v", err)
	}
	if left, _ := os.ReadFile(other); !bytes.Equal(left, garbage) {
		t.Fatal("opening a file that is no store changed it")
	}
}

// TestAssertionStopsTheStore breaks a rule of the code, a Put in a View, and
// expects an error and a stopped store where a panic would end the process.
func TestAssertionStopsTheStore(t *testing.T) {
	db := simOpen(t, &simDisk{rng: rand.New(rand.NewPCG(7, 8))})
	want := map[string][]byte{"key": []byte("value")}
	if err := db.Update(func(tx *Tx) error { tx.Put([]byte("key"), want["key"]); return nil }); err != nil {
		t.Fatal(err)
	}
	holds(t, db, maps.Clone(want))
	err := db.View(func(tx *Tx) error { tx.Put([]byte("key"), nil); return nil })
	if !errors.Is(err, ErrBroken) {
		t.Fatalf("a Put in a View: %v", err)
	}
	if !db.Damaged() {
		t.Fatal("the store goes on after a failed assertion")
	}
	if err := db.View(func(*Tx) error { return nil }); err == nil {
		t.Fatal("a View ran on a stopped store")
	}
}
