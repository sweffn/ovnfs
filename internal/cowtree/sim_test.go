package cowtree

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

var errSim = errors.New("simulated storage failure")

// simDisk is storage that fails and loses power. A write is in the file as
// reads see it at once, and on the disk only once a Sync returned. When
// power is lost, each write since the last Sync is on the disk, is not, or
// is torn: some of its 512-byte sectors are and the rest are not.
type simDisk struct {
	rng      *rand.Rand
	current  []byte // the file as reads see it
	durable  []byte // the file as it is on the disk
	pending  []simWrite
	calls    int  // writes and syncs so far
	failAt   int  // the call that fails; 0: none does
	readFail int  // the read from now that fails; 0: none does
	powerOff bool // and every call after it
	dead     bool
}

type simWrite struct {
	offset int64
	data   []byte
}

func simApply(file *[]byte, offset int64, data []byte) {
	if need := int(offset) + len(data); need > len(*file) {
		*file = append(*file, make([]byte, need-len(*file))...)
	}
	copy((*file)[offset:], data)
}

func (d *simDisk) fails() bool {
	if d.dead {
		return true
	}
	if d.calls++; d.failAt != 0 && d.calls == d.failAt {
		d.dead = d.powerOff
		return true
	}
	return false
}

func (d *simDisk) ReadAt(p []byte, offset int64) (int, error) {
	if d.readFail > 0 {
		if d.readFail--; d.readFail == 0 {
			return 0, errSim
		}
	}
	if offset >= int64(len(d.current)) {
		return 0, io.EOF
	}
	if n := copy(p, d.current[offset:]); n < len(p) {
		return n, io.EOF
	}
	return len(p), nil
}

func (d *simDisk) WriteAt(p []byte, offset int64) (int, error) {
	if d.fails() {
		return 0, errSim
	}
	simApply(&d.current, offset, p)
	d.pending = append(d.pending, simWrite{offset, bytes.Clone(p)})
	return len(p), nil
}

func (d *simDisk) Sync() error {
	if d.fails() {
		return errSim
	}
	for _, w := range d.pending {
		simApply(&d.durable, w.offset, w.data)
	}
	d.pending = nil
	return nil
}

func (d *simDisk) Size() (int64, error) { return int64(len(d.current)), nil }
func (d *simDisk) Close() error         { return nil }

// arm makes the n-th call from now fail, and with powerOff all after it.
func (d *simDisk) arm(n int, powerOff bool) { d.failAt, d.powerOff = d.calls+n, powerOff }

// crash is power lost and back: the file is what the disk holds.
func (d *simDisk) crash() {
	for _, w := range d.pending {
		switch d.rng.IntN(3) {
		case 0:
			simApply(&d.durable, w.offset, w.data)
		case 1:
			for sector := 0; sector < len(w.data); sector += 512 {
				if d.rng.IntN(2) == 0 {
					simApply(&d.durable, w.offset+int64(sector), w.data[sector:min(sector+512, len(w.data))])
				}
			}
		}
	}
	d.pending, d.current, d.dead, d.failAt = nil, bytes.Clone(d.durable), false, 0
}

// simKey is the n-th key of a simulation: one in three is near the longest
// a key can be, so that branches hold few and trees grow deep.
func simKey(n int) []byte {
	key := fmt.Appendf(nil, "key/%05d", n*7919%100003)
	if n%3 == 0 {
		key = append(key, bytes.Repeat([]byte{byte('a' + n%26)}, KeySizeMax-len(key)-n%40)...)
	}
	return key
}

// simValue is a value of a size picked across what the store treats apart:
// empty, small, around the largest a cell holds, and several pages long.
func simValue(rng *rand.Rand) []byte {
	size := 0
	switch pick := rng.IntN(100); {
	case pick < 5:
	case pick < 75:
		size = 1 + rng.IntN(200)
	case pick < 93:
		size = cellSizeMax - 1200 + rng.IntN(1400)
	default:
		size = PageSize - 100 + rng.IntN(3*PageSize)
	}
	value := make([]byte, size)
	for i := range value {
		value[i] = byte(rng.Uint32())
	}
	return value
}

// contents reads the whole tree in key order.
func contents(db *DB) (map[string][]byte, error) {
	got := map[string][]byte{}
	err := db.View(func(tx *Tx) error {
		var last []byte
		for range 1 << 20 {
			key, value, found := tx.Next(last, nil, nil)
			if !found {
				return nil
			}
			if bytes.Compare(key, last) <= 0 {
				return fmt.Errorf("Next(%q) = %q, which is not above it", last, key)
			}
			got[string(key)], last = value, key
		}
		return errors.New("Next never ended")
	})
	return got, err
}

func sameContents(a, b map[string][]byte) bool { return maps.EqualFunc(a, b, bytes.Equal) }

// holds fails the test unless db holds want: by reading it in order, by
// looking up every key, and by the store's own accounting of its pages.
func holds(t *testing.T, db *DB, want map[string][]byte) {
	t.Helper()
	got, err := contents(db)
	if err != nil {
		t.Fatalf("reading the tree: %v", err)
	}
	if !sameContents(got, want) {
		t.Fatalf("the tree holds %d keys, want %d, or some with other values", len(got), len(want))
	}
	err = db.View(func(tx *Tx) error {
		var buffer []byte
		for key, value := range want {
			got, found := tx.Get([]byte(key), buffer)
			if !found || !bytes.Equal(got, value) {
				return fmt.Errorf("Get(%.20q) found %v with %d bytes, want %d", key, found, len(got), len(value))
			}
			buffer = got
		}
		if _, found := tx.Get([]byte("no such key"), nil); found {
			return errors.New("Get found a key that was never put")
		}
		// In order once more, as a caller with one buffer for the key reads.
		keys := nextKeys(want)
		var key, value []byte
		for i := 0; ; i++ {
			found := false
			if key, value, found = tx.Next(key, key, value); !found {
				if i != len(keys) {
					return fmt.Errorf("Next ended after %d keys of %d", i, len(keys))
				}
				return nil
			}
			if i >= len(keys) || string(key) != keys[i] || !bytes.Equal(value, want[keys[i]]) {
				return fmt.Errorf("Next gave %.20q as key %d", key, i)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.verify(); err != nil {
		t.Fatal(err)
	}
}

// verify checks the allocator against the tree: every page the tree comes by
// is in use, once, and no such page is free. Once the store knows what is
// free, every other page is.
func (db *DB) verify() error {
	db.write.Lock()
	defer db.write.Unlock()
	used := make(bitset, len(db.alloc.free))
	tx := Tx{db: db, meta: db.meta}
	err := tx.scan(func(page, count uint32) error {
		for at := page; at < page+count; at++ {
			if at < pagesMeta || at >= db.meta.pagesCount || used.get(at) {
				return fmt.Errorf("page %d is used twice or is outside the file", at)
			}
			used.set(at)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for page := uint32(pagesMeta); page < db.alloc.pagesCount; page++ {
		lost := db.alloc.known && !used.get(page) && !db.alloc.free.get(page)
		if lost || used.get(page) && db.alloc.free.get(page) || db.alloc.freed.get(page) || db.alloc.private.get(page) {
			return fmt.Errorf("page %d: the tree uses it %v, the allocator has it free %v, freed %v, private %v",
				page, used.get(page), db.alloc.free.get(page), db.alloc.freed.get(page), db.alloc.private.get(page))
		}
	}
	return nil
}

func simOpen(t *testing.T, disk *simDisk) *DB {
	t.Helper()
	db, err := OpenStorage(disk, pagesMaxDefault)
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	return db
}

// simulate runs transactions of random changes against the store and a map,
// with a fault in three of ten: power lost at some write or sync, one write
// or sync that fails, or a transaction that gives up. After each, the store
// holds what the map says it must. Now and then the store is told to learn
// what is free, so that it runs both knowing and not.
func simulate(t *testing.T, seed int64, rounds, keys int) {
	rng := rand.New(rand.NewPCG(uint64(seed), 0x5eed))
	disk := &simDisk{rng: rng}
	db := simOpen(t, disk)
	committed := map[string][]byte{}
	// settle reads what the store came back with: the tree after the
	// transaction, or the one before it unless the transaction had returned.
	settle := func(next map[string][]byte, returned bool) map[string][]byte {
		got, err := contents(db)
		if err != nil {
			t.Fatalf("round reading after a fault: %v", err)
		}
		if sameContents(got, next) {
			return next
		}
		if returned || !sameContents(got, committed) {
			t.Fatalf("after a fault the tree holds %d keys: neither the %d before the transaction nor the %d after (returned: %v)", len(got), len(committed), len(next), returned)
		}
		return committed
	}
	empty := func(*Tx) error { return nil }
	for round := range rounds {
		if rng.IntN(6) == 0 {
			if err := db.Reclaim(); err != nil {
				t.Fatalf("round %d: learning what is free: %v", round, err)
			}
		}
		next := maps.Clone(committed)
		fault := rng.IntN(10)
		if fault < 2 {
			disk.arm(1+rng.IntN(60), fault == 0)
		}
		err := db.Update(func(tx *Tx) error {
			for range 1 + rng.IntN(40) {
				key := simKey(rng.IntN(keys))
				switch pick := rng.IntN(10); {
				case pick < 6:
					value := simValue(rng)
					tx.Put(key, value)
					next[string(key)] = value
				case pick < 8:
					tx.Delete(key)
					delete(next, string(key))
				default:
					got, found := tx.Get(key, nil)
					if want, has := next[string(key)]; tx.err == nil && (found != has || !bytes.Equal(got, want)) {
						t.Fatalf("round %d: in the transaction Get found %v with %d bytes, want %v with %d", round, found, len(got), has, len(want))
					}
				}
			}
			if fault == 2 {
				return errSim
			}
			return nil
		})
		disk.failAt = 0
		switch {
		case fault == 0:
			disk.crash()
			db = simOpen(t, disk)
			committed = settle(next, err == nil)
		case err == nil:
			committed = next
		case !errors.Is(err, ErrPending):
			holds(t, db, committed) // the tree is as it was
		default:
			// The last step of the commit failed. The tree is as it was
			// until the next Update settles the commit, which power lost
			// before that may or may not have reached, and which a record
			// that fails again leaves open.
			holds(t, db, committed)
			pick := rng.IntN(4)
			if pick == 0 {
				disk.crash()
				db = simOpen(t, disk)
				committed = settle(next, false)
				break
			}
			if pick == 1 {
				disk.arm(1, false)
				if err := db.Update(empty); !errors.Is(err, ErrPending) {
					t.Fatalf("round %d: an Update whose record failed again: %v", round, err)
				}
				disk.failAt = 0
				holds(t, db, committed)
			}
			if err := db.Update(empty); err != nil {
				t.Fatalf("round %d: settling a commit: %v", round, err)
			}
			committed = next
		}
		if fault < 3 || round%8 == 0 || round == rounds-1 {
			holds(t, db, committed)
		}
	}
	if next := nextKeys(committed); len(next) > 0 {
		checkNext(t, db, next)
	}
}

func nextKeys(m map[string][]byte) []string {
	keys := slices.Collect(maps.Keys(m))
	slices.Sort(keys)
	return keys
}

// checkNext asks for the key after each key, and after one between keys.
func checkNext(t *testing.T, db *DB, keys []string) {
	t.Helper()
	err := db.View(func(tx *Tx) error {
		for i, key := range keys {
			for _, after := range []string{key, key + "\x00"} {
				if len(after) > KeySizeMax {
					continue
				}
				got, _, found := tx.Next([]byte(after), nil, nil)
				if i+1 == len(keys) {
					if found {
						return fmt.Errorf("Next(%.20q) found %.20q after the last key", after, got)
					}
				} else if !found || string(got) != keys[i+1] {
					return fmt.Errorf("Next(%.20q) = %.20q, %v; want %.20q", after, got, found, keys[i+1])
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
