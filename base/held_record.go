package base

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"github.com/stencil-hq/ovnfs/internal/mapped"
)

// A build before the ledger kept a record with every snapshot, in heldFile:
// a line for each file the snapshot's walk found below the cache roots, with
// the sum of the file's bytes. A snapshot such a build took keeps its record
// for as long as it lives. It answers by it for a file the ledger has no row
// of that its fence can use, which is any file whose change time moved
// between the snapshot's walk and the ledger's first: without the record
// that file would leave the checkout when the build changes. And the
// ledger's walks take from the newest record of a folder the sums of the
// files that have not changed since, in place of reading them all again.
//
// The record stays as that build wrote it. Beside it goes an index
// (heldIndexFile), made when a lookup first needs the record: for each line
// the hash of its path and where the line is, in the order of the hashes.
// Both are mapped, so a record costs the pages its lookups touch and nothing
// of it is kept on the heap.

// heldIndexFile is the index of a snapshot's heldFile: a header of
// heldIndexMagic and the record's size, then a heldAt for each line.
const (
	heldIndexFile   = "held.index"
	heldIndexMagic  = "ovnfsHI1"
	heldIndexHeader = 16
	heldAtSize      = 16
)

// heldLineMax is the longest line of a record that is read, and heldLenBits
// the bits of a heldAt that hold a line's length.
const (
	heldLineMax = 1 << 20
	heldLenBits = 21
)

// heldLine is one file of a record.
type heldLine struct {
	Path  string      `json:"p"`
	Ino   uint64      `json:"i"`
	Size  int64       `json:"s"`
	Mtime int64       `json:"m"`
	Type  fs.FileMode `json:"t"`
	Sum   string      `json:"u"`
}

// heldAt is a line of a record: the hash of its path, and its offset above
// heldLenBits bits of its length.
type heldAt struct{ hash, at uint64 }

// heldRecord is the record an earlier build left with a snapshot.
type heldRecord struct {
	dir   string // the snapshot's
	fence int64  // the snapshot's: the record's walk began past it

	mu     sync.RWMutex
	opened bool         // lines and index are what they will be
	lines  *mapped.File // the record; nil when it cannot be read, or is closed
	index  *mapped.File // its index
}

// earlierRecord returns the record an earlier build left in the snapshot
// directory dir, of a snapshot fenced at fence; nil for none.
func earlierRecord(dir string, fence int64) *heldRecord {
	if _, err := os.Lstat(filepath.Join(dir, heldFile)); err != nil || fence == 0 {
		return nil
	}
	return &heldRecord{dir: dir, fence: fence}
}

// open maps the record and its index, which it makes if there is none of
// this record. The caller holds mu.
func (r *heldRecord) open() {
	r.opened = true
	lines, err := mapped.Open(filepath.Join(r.dir, heldFile))
	if err != nil {
		return
	}
	name := filepath.Join(r.dir, heldIndexFile)
	index := heldIndexOf(name, lines.Size())
	if index == nil {
		index = makeHeldIndex(name, lines)
	}
	if index == nil {
		lines.Close()
		return
	}
	r.lines, r.index = lines, index
}

// heldIndexOf maps the index at name if it is one of a record of size bytes.
func heldIndexOf(name string, size int64) *mapped.File {
	index, err := mapped.Open(name)
	if err != nil {
		return nil
	}
	var header [heldIndexHeader]byte
	if _, err := index.ReadAt(header[:], 0); err != nil || string(header[:8]) != heldIndexMagic ||
		binary.LittleEndian.Uint64(header[8:]) != uint64(size) || (index.Size()-heldIndexHeader)%heldAtSize != 0 {
		index.Close()
		return nil
	}
	return index
}

// makeHeldIndex reads the record once and writes its index at name. An index
// that cannot be written, as on a full volume, is kept in memory instead.
func makeHeldIndex(name string, lines *mapped.File) *mapped.File {
	var at []heldAt
	scan := bufio.NewScanner(lines.Reader(0))
	scan.Buffer(make([]byte, 64<<10), heldLineMax)
	var off uint64
	for scan.Scan() {
		line := scan.Bytes()
		var of struct {
			Path string `json:"p"`
		}
		if len(line) != 0 && json.Unmarshal(line, &of) == nil && of.Path != "" {
			at = append(at, heldAt{pathHash(of.Path), off<<heldLenBits | uint64(len(line))})
		}
		off += uint64(len(line)) + 1
	}
	slices.SortFunc(at, func(a, b heldAt) int { return cmp.Compare(a.hash, b.hash) })
	write := func(w io.Writer) error {
		var slot [heldAtSize]byte
		copy(slot[:], heldIndexMagic)
		binary.LittleEndian.PutUint64(slot[8:], uint64(lines.Size()))
		if _, err := w.Write(slot[:]); err != nil {
			return err
		}
		for _, a := range at {
			binary.LittleEndian.PutUint64(slot[:], a.hash)
			binary.LittleEndian.PutUint64(slot[8:], a.at)
			if _, err := w.Write(slot[:]); err != nil {
				return err
			}
		}
		return nil
	}
	tmp := name + ".tmp"
	if f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600); err == nil {
		w := bufio.NewWriterSize(f, 64<<10)
		err = write(w)
		if err == nil {
			err = w.Flush()
		}
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		if err == nil {
			err = os.Rename(tmp, name)
		}
		if err == nil {
			if index, err := mapped.Open(name); err == nil {
				return index
			}
		}
	}
	os.Remove(tmp)
	var data bytes.Buffer
	data.Grow(heldIndexHeader + heldAtSize*len(at))
	write(&data)
	return mapped.Bytes(data.Bytes())
}

// find returns what the record has of the file at view path p; with as set,
// only of a line that is the same entry as as.
func (r *heldRecord) find(p string, as *heldEntry) (e heldEntry, ok bool) {
	if r == nil {
		return e, false
	}
	r.mu.RLock()
	if !r.opened {
		r.mu.RUnlock()
		r.mu.Lock()
		if !r.opened {
			r.open()
		}
		r.mu.Unlock()
		r.mu.RLock()
	}
	defer r.mu.RUnlock()
	if r.lines == nil {
		return e, false
	}
	hash := pathHash(p)
	var slot [heldAtSize]byte
	at := func(i int) (heldAt, bool) {
		if _, err := r.index.ReadAt(slot[:], heldIndexHeader+int64(i)*heldAtSize); err != nil {
			return heldAt{}, false
		}
		return heldAt{binary.LittleEndian.Uint64(slot[:]), binary.LittleEndian.Uint64(slot[8:])}, true
	}
	n := int((r.index.Size() - heldIndexHeader) / heldAtSize)
	i := sort.Search(n, func(i int) bool {
		a, ok := at(i)
		return !ok || a.hash >= hash
	})
	for ; i < n; i++ {
		a, ok := at(i)
		if !ok || a.hash != hash {
			break
		}
		line, err := r.lines.Slice(int64(a.at>>heldLenBits), int64(a.at&(1<<heldLenBits-1)))
		if err != nil {
			continue
		}
		var l heldLine
		if json.Unmarshal(line, &l) != nil || l.Path != p || len(l.Sum) != 2*sumSize {
			continue
		}
		e = heldEntry{ino: l.Ino, size: l.Size, mtime: l.Mtime, typ: l.Type}
		if as != nil && !as.same(e) {
			continue
		}
		if _, err := hex.Decode(e.sum[:], []byte(l.Sum)); err == nil {
			return e, true
		}
	}
	return heldEntry{}, false
}

// sum returns the sum the record has for the file at view path p, which e
// describes as it is now, where that is the sum of the file's bytes now. The
// record's walk began past its snapshot's fence and summed the same entry:
// inode, type, size and modification time. A file whose change time is
// before that fence has not changed since the walk read it. One changed
// since is for the ledger's walk to read.
func (r *heldRecord) sum(p string, e heldEntry) ([sumSize]byte, bool) {
	if r == nil || e.ctime >= r.fence {
		return [sumSize]byte{}, false
	}
	o, ok := r.find(p, &e)
	return o.sum, ok
}

// close ends the snapshot's use of the record: it answers nothing from then
// on, and its files can go with the snapshot's directory.
func (r *heldRecord) close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lines != nil {
		r.lines.Close()
		r.index.Close()
	}
	r.opened, r.lines, r.index = true, nil, nil
}

// closed reports whether the record answers nothing any more.
func (r *heldRecord) closed() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.opened && r.lines == nil
}

// inherit offers the ledger the record an earlier build left with a snapshot
// of its folder.
func (l *ledger) inherit(r *heldRecord) {
	if r == nil {
		return
	}
	l.wmu.Lock()
	l.earlier = append(l.earlier, r)
	l.wmu.Unlock()
}

// inherited returns the record of the newest fence among those the ledger
// was offered and that still answer, nil for none.
func (l *ledger) inherited() *heldRecord {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	l.earlier = slices.DeleteFunc(l.earlier, func(r *heldRecord) bool { return r.closed() })
	var newest *heldRecord
	for _, r := range l.earlier {
		if newest == nil || r.fence > newest.fence {
			newest = r
		}
	}
	return newest
}
