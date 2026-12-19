package base

import (
	"bytes"
	"encoding/binary"
	"maps"
	"os"
	"slices"
	"sort"
	"strings"
)

// rowSize is the bytes of a row, little-endian:
//
//	0 i64 seen (0: the record's)   8 i64 ctime   16 u64 inode
//	24 i64 size   32 i64 mtime   40 u32 type   44 [16] sum
//
// A row a walk confirms or makes has its record's seen, which the walk
// extends; any other row has a fixed seen of its own.
const rowSize = 44 + sumSize

// seenFloor is a record's seen in a seen file while it is the ledger's floor.
const seenFloor = 1

func appendRow(buf []byte, e heldEntry, seen int64) []byte {
	le := binary.LittleEndian
	buf = le.AppendUint64(buf, uint64(seen))
	buf = le.AppendUint64(buf, uint64(e.ctime))
	buf = le.AppendUint64(buf, e.ino)
	buf = le.AppendUint64(buf, uint64(e.size))
	buf = le.AppendUint64(buf, uint64(e.mtime))
	buf = le.AppendUint32(buf, uint32(e.typ))
	return append(buf, e.sum[:]...)
}

// rowAt reads the row at v; a row with seen 0 has dir, its record's seen.
func rowAt(v []byte, dir int64) (e heldEntry, seen int64) {
	le := binary.LittleEndian
	e.ctime = int64(le.Uint64(v[8:]))
	e.ino = le.Uint64(v[16:])
	e.size = int64(le.Uint64(v[24:]))
	e.mtime = int64(le.Uint64(v[32:]))
	e.typ = os.FileMode(le.Uint32(v[40:]))
	copy(e.sum[:], v[44:rowSize])
	if seen = int64(le.Uint64(v)); seen == 0 {
		seen = dir
	}
	return e, seen
}

// A ledgerRecord is a directory's value: id (from 1), then files sorted by
// name, each with its rows, newest first. Little-endian:
//
//	0 u64 id   8 u32 files   12 u32 offset of each file
//	each file: u16 name length, name, rows
type ledgerRecord []byte

// header returns the record's id, file count and file-entry offset, or ok
// false when the record is too short or its count out of bounds.
func (r ledgerRecord) header() (id uint64, n, head int, ok bool) {
	if len(r) < 12 {
		return 0, 0, 0, false
	}
	le := binary.LittleEndian
	u := uint64(le.Uint32(r[8:]))
	if 12+4*u > uint64(len(r)) {
		return 0, 0, 0, false
	}
	return le.Uint64(r), int(u), int(12 + 4*u), true
}

func (r ledgerRecord) id() uint64 {
	id, _, _, ok := r.header()
	if !ok {
		return 0
	}
	return id
}

func (r ledgerRecord) files() int {
	_, n, _, _ := r.header()
	return n
}

// fileAt returns file i's name and rows, or false when out of bounds or its
// rows not a positive multiple of rowSize.
func (r ledgerRecord) fileAt(i int) (name, rows []byte, ok bool) {
	_, n, head, ok := r.header()
	if !ok || i < 0 || i >= n {
		return nil, nil, false
	}
	le := binary.LittleEndian
	start := uint64(le.Uint32(r[12+4*i:]))
	end := uint64(len(r))
	if i+1 < n {
		end = uint64(le.Uint32(r[12+4*(i+1):]))
	}
	if start < uint64(head) || start > end || end > uint64(len(r)) || end-start < 2 {
		return nil, nil, false
	}
	f := r[start:end]
	nl := 2 + uint64(le.Uint16(f))
	if nl > uint64(len(f)) {
		return nil, nil, false
	}
	rows = f[nl:]
	if len(rows) == 0 || len(rows)%rowSize != 0 {
		return nil, nil, false
	}
	return f[2:nl], rows, true
}

// file returns file i's name and rows, or nil for a damaged entry.
func (r ledgerRecord) file(i int) (name, rows []byte) {
	name, rows, _ = r.fileAt(i)
	return name, rows
}

// valid reports that every file entry and its rows are in bounds.
func (r ledgerRecord) valid() bool {
	_, n, head, ok := r.header()
	if !ok {
		return false
	}
	if n == 0 {
		return len(r) == head
	}
	le := binary.LittleEndian
	prev := uint64(head)
	for i := range n {
		start := uint64(le.Uint32(r[12+4*i:]))
		if start < prev || start > uint64(len(r)) {
			return false
		}
		prev = start
	}
	for i := range n {
		if _, _, ok := r.fileAt(i); !ok {
			return false
		}
	}
	return true
}

func (r ledgerRecord) find(name string) []byte {
	n := r.files()
	i := sort.Search(n, func(i int) bool {
		got, _, ok := r.fileAt(i)
		return !ok || string(got) >= name
	})
	if i < n {
		if got, rows, ok := r.fileAt(i); ok && string(got) == name {
			return rows
		}
	}
	return nil
}

// foundFile is a file as a walk found it; ok says e describes its bytes now.
type foundFile struct {
	name string
	e    heldEntry
	ok   bool
}

// foundDir is the files found in dir; id is set instead when the directory is
// as its record of that id has it and only the record's seen needs writing.
type foundDir struct {
	dir   string
	files []foundFile
	whole bool
	id    uint64
}

// look compares files found in dir with its record: it marks files whose
// newest row is the file at its change time now, with that row's sum, and
// returns the record's id when the walk has only its seen to extend.
func (l *ledger) look(dir string, files []foundFile) (id uint64, has bool) {
	seg, _, rec, ok := l.findForRead(dir)
	var r ledgerRecord
	if ok {
		defer seg.release()
		if len(rec) > 0 && ledgerRecord(rec).valid() {
			r = ledgerRecord(rec)
		}
	}
	n := r.files()
	same := n == len(files)
	has = r.id() != 0
	for i := range files {
		f := &files[i]
		var rows []byte
		if same {
			if name, at := r.file(i); string(name) == f.name {
				rows = at
			}
		}
		if rows == nil {
			same, rows = false, r.find(f.name)
		}
		if len(rows) >= rowSize {
			if e, _ := rowAt(rows, 0); e.same(f.e) && e.ctime == f.e.ctime {
				f.e.sum, f.ok = e.sum, true
				same = same && len(rows) == rowSize && binary.LittleEndian.Uint64(rows) == 0
				continue
			}
		}
		same = false
	}
	if same && n != 0 {
		id = r.id()
	}
	return id, has
}

// write records what a walk begun at s found, keeping rows live fences use.
func (l *ledger) write(found []foundDir, s int64, live []int64) error {
	if l.broken || l.closed.Load() {
		return nil
	}
	w := l.writing(s, live)
	for _, d := range found {
		if err := w.record(d); err != nil {
			if w.wrote {
				l.writes++
			}
			return err
		}
	}
	err := w.finish()
	if w.wrote {
		l.writes++
	}
	return err
}

// sweep tombstones directories at or below roots that a complete walk begun
// at s did not come by, unless a live fence still uses a row.
func (l *ledger) sweep(roots []string, s int64, live []int64) error {
	if l.broken || l.closed.Load() {
		return nil
	}
	segs := l.snapshot()
	candidates := make(map[string]bool)
	for _, root := range roots {
		candidates[root] = true
		low, high := root+"/", root+"0"
		for _, seg := range segs {
			for i := seg.lowerBound(low); i < seg.dirs; i++ {
				p, ok := seg.pathAt(i)
				if !ok {
					continue
				}
				sp := string(p)
				if sp >= high {
					break
				}
				if strings.HasPrefix(sp, low) {
					candidates[sp] = true
				}
			}
		}
	}
	for _, seg := range segs {
		seg.release()
	}
	var gone []string
	for p := range candidates {
		seg, idx, rec, ok := l.findForRead(p)
		if !ok {
			continue
		}
		if seg.seen[idx].Load() < s && len(rec) > 0 && ledgerRecord(rec).valid() {
			gone = append(gone, p)
		}
		seg.release()
	}
	w := l.writing(s, live)
	for _, dir := range gone {
		if err := w.record(foundDir{dir: dir, whole: true}); err != nil {
			if w.wrote {
				l.writes++
			}
			return err
		}
	}
	if s > l.floor {
		w.level(s)
	}
	err := w.finish()
	if err == nil && s > l.floor {
		// The floor in memory moves also when its write fails: the write may
		// have reached the disk, and the records at the floor are those this
		// walk passed either way. An older floor on disk vouches for less.
		l.floor, err = s, l.writeFloor(s)
		l.floorStale, w.wrote = err != nil, w.wrote || err == nil
	}
	if w.wrote {
		l.writes++
	}
	return err
}

// ledgerPending is a changed record without an id, its new segment's seen and
// whether that seen is the ledger's floor in the seen file.
type ledgerPending struct {
	rec     []byte
	seen    int64
	floored bool
}

type ledgerWriting struct {
	l       *ledger
	s       int64
	live    []int64
	pending map[string]ledgerPending
	wrote   bool     // the files this writing wrote
	offs    []uint32 // the record being made: where each file begins in files
	files   []byte
}

func (l *ledger) writing(s int64, live []int64) *ledgerWriting {
	return &ledgerWriting{l: l, s: s, live: live, pending: make(map[string]ledgerPending)}
}

func (w *ledgerWriting) saw(id uint64) error {
	seq, idx := uint32(id>>32), uint32(id)
	l := w.l
	l.mu.RLock()
	var seg *ledgerSegment
	for _, s := range l.segs {
		if s.fileID == seq {
			seg = s
			break
		}
	}
	l.mu.RUnlock()
	if seg == nil || idx >= seg.dirs {
		return nil // a stale id is harmless: the row is seen again by a later walk
	}
	was := seg.seen[idx].Load()
	if was >= w.s {
		return nil
	}
	seg.seen[idx].Store(w.s)
	switch {
	case flooredAt(seg, idx):
		// Its seen file says the floor, which the sweep moves.
	case was > l.floor || w.s <= l.floor:
		// The record keeps a seen of its own where the floor would vouch
		// for less or for more: its seen is past the floor, which a daemon
		// killed before the sweep would be left with, or the walk began
		// before the floor, the clock set back.
		seg.stale = true
	default:
		setFloored(seg, idx, true)
		seg.stale = true
	}
	return nil
}

// level clears the floored bit of every record whose memory seen is not s,
// giving it the seen it has as an explicit one: the floor is about to move,
// so a record this walk did not pass cannot keep taking the new floor. The
// segments whose records change get their seen files rewritten.
func (w *ledgerWriting) level(s int64) {
	segs := w.l.snapshot()
	for _, seg := range segs {
		changed := false
		for idx := uint32(0); idx < seg.dirs; idx++ {
			if flooredAt(seg, idx) && seg.seen[idx].Load() != s {
				setFloored(seg, idx, false)
				changed = true
			}
		}
		if changed {
			seg.stale = true
		}
		seg.release()
	}
	for k, p := range w.pending {
		if p.floored && p.seen != s {
			p.floored = false
			w.pending[k] = p
		}
	}
}

func addFile[S string | []byte](w *ledgerWriting, name S) {
	w.offs = append(w.offs, uint32(len(w.files)))
	w.files = append(binary.LittleEndian.AppendUint16(w.files, uint16(len(name))), name...)
}

// keep adds the rows live fences use, each with its own seen (was: record's).
func (w *ledgerWriting) keep(rows []byte, was int64) {
	for ; len(rows) >= rowSize; rows = rows[rowSize:] {
		e, seen := rowAt(rows, was)
		if slices.ContainsFunc(w.live, func(f int64) bool { return fenced(f, e.ctime, seen) }) {
			w.files = appendRow(w.files, e, seen)
		}
	}
}

func (w *ledgerWriting) endFile() {
	at := int(w.offs[len(w.offs)-1])
	if at+2+int(binary.LittleEndian.Uint16(w.files[at:])) == len(w.files) {
		w.offs, w.files = w.offs[:len(w.offs)-1], w.files[:at]
	}
}

// record writes a directory's record from the old one and the files found:
// each keeps its newest row when still current and the older rows live fences
// use, and a record left without a file becomes a tombstone.
func (w *ledgerWriting) record(d foundDir) error {
	if d.id != 0 {
		return w.saw(d.id)
	}
	le := binary.LittleEndian
	seg, idx, rec, ok := w.l.findForRead(d.dir)
	var old ledgerRecord
	was := int64(0)
	live, wasFloored, past := false, false, false
	if ok {
		defer seg.release()
		if len(rec) > 0 && ledgerRecord(rec).valid() {
			old = ledgerRecord(rec)
			live = old.id() != 0
			if live {
				was = seg.seen[idx].Load()
				wasFloored = flooredAt(seg, idx)
			}
		}
	}
	// The rows of the files found take the record's seen, the walk's start
	// from now on, unless the walk stopped early or the clock was set back.
	extend := d.whole && w.s >= was
	w.offs, w.files = w.offs[:0], w.files[:0]
	i, n := 0, old.files()
	// pass adds the record's files before the file name, or all that are
	// left, which the walk did not find, and returns the rows of that file.
	pass := func(name string, rest bool) []byte {
		for ; i < n; i++ {
			got, rows := old.file(i)
			if !rest && string(got) >= name {
				if string(got) != name {
					return nil
				}
				i++
				return rows
			}
			addFile(w, got)
			if d.whole {
				w.keep(rows, was)
			} else {
				w.files = append(w.files, rows...)
			}
			w.endFile()
		}
		return nil
	}
	for _, f := range d.files {
		rows := pass(f.name, false)
		addFile(w, f.name)
		if f.ok {
			e, seen, own := f.e, w.s, int64(0)
			if len(rows) >= rowSize {
				if newest, _ := rowAt(rows, 0); newest.same(f.e) && newest.ctime == f.e.ctime {
					own = int64(le.Uint64(rows)) // 0: the row has its record's seen
					if e, rows = newest, rows[rowSize:]; own == 0 && !extend {
						seen = 0 // and keeps it: the record's stays
					} else {
						seen = max(seen, own)
					}
				}
			}
			if extend && seen == w.s {
				seen = 0
			}
			past = past || seen == 0 && own > w.l.floor
			w.files = appendRow(w.files, e, seen)
		}
		w.keep(rows, was)
		w.endFile()
	}
	pass("", true)
	if len(w.offs) == 0 {
		if !live {
			return nil
		}
		w.pending[d.dir] = ledgerPending{} // tombstone
		return nil
	}
	head := 12 + 4*len(w.offs)
	value := make([]byte, head, head+len(w.files))
	le.PutUint32(value[8:], uint32(len(w.offs)))
	for i, at := range w.offs {
		le.PutUint32(value[12+4*i:], uint32(head)+at)
	}
	value = append(value, w.files...)
	if live && len(value) == len(old) && bytes.Equal(value[8:], old[8:]) {
		if extend && len(d.files) != 0 {
			return w.saw(old.id())
		}
		return nil
	}
	seen, floored := was, wasFloored
	// Only a record with a file found takes the walk's start: the rows of one
	// with no file left all have their own seen, and extending it would make
	// every later walk write.
	if extend && len(d.files) != 0 {
		// A seen of its own where the floor would vouch for less or for
		// more, as in saw; past, a row that takes the record's seen from
		// now on had one of its own past the floor.
		seen, floored = w.s, w.s > w.l.floor && (wasFloored || was <= w.l.floor) && !past
	}
	w.pending[d.dir] = ledgerPending{rec: value, seen: seen, floored: floored}
	return nil
}

// finish writes the seen files that are stale and the new segment, then
// merges above eight.
func (w *ledgerWriting) finish() error {
	l := w.l
	wrote, err := l.flushSeens()
	if w.wrote = w.wrote || wrote; err != nil {
		return err
	}
	if len(w.pending) > 0 {
		each := func(yield func(path, rec []byte, seen int64, floored bool) bool) {
			for _, k := range slices.Sorted(maps.Keys(w.pending)) {
				p := w.pending[k]
				if !yield([]byte(k), p.rec, p.seen, p.floored) {
					return
				}
			}
		}
		fileID := l.nextFileID
		seg, err := l.writeSegment(fileID, l.nextOrder, l.nextOrder, each)
		if err != nil {
			return err
		}
		if seg != nil {
			w.wrote = true
			l.nextFileID = fileID + 1
			l.nextOrder++
			l.mu.Lock()
			l.segs = append(l.segs, seg)
			l.mu.Unlock()
		}
	}
	for {
		l.mu.RLock()
		n := len(l.segs)
		l.mu.RUnlock()
		if n <= ledgerMaxSegments {
			return nil
		}
		wrote, err := l.mergeOnce()
		if err != nil {
			return err
		}
		w.wrote = w.wrote || wrote
	}
}
