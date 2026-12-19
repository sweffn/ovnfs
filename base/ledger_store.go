package base

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/stencil-hq/ovnfs/internal/durable"
	"github.com/stencil-hq/ovnfs/internal/mapped"
)

// A segment, NNNNNNNN.seg, is immutable, written once, synced, renamed, then
// mapped read-only. Little endian:
//
//	header  magic; version u32; dirs u32; table slot log2 u32; CRC-32 u32 of
//	        header (CRC zero) and dir table; order u64; table, paths, records
//	        offsets and file size u64; from u64, the lowest order of the
//	        segments a merge made this one of, else its own
//	dirs    16 bytes each sorted by view path: path offset/length and record
//	        offset/length u32 relative to paths and records (length 0:
//	        tombstone)
//	table   open-addressed hash table of paths (pathHash), probed linearly:
//	        slot = dir+1 u32 (0 empty) and hash top 32 bits
//	paths   view paths concatenated
//	records ledgerRecords, each prefixed by its encoded id (8 bytes)
//
// The CRC covers only header and dir table: records are bounds-checked at
// access and a damaged one counts as absent (ledgerRecord.valid), so opening
// reads no more than headers and tables and one bad record is not fatal.
//
// NNNNNNNN.seen: magic, CRC-32 u32 (CRC zero), dir count u32, i64 seen per dir
// in table order. fences: magic, CRC-32 u32, count u32, then per entry key and
// value lengths u32, key and value, sorted by key; its CRC covers the file.
const (
	ledgerMagic        = "ovnfs-ledger-v1\n"
	ledgerVersion      = 1
	ledgerHeaderSize   = 80
	ledgerDirEntrySize = 16
	ledgerMaxFileID    = 99_999_999
	ledgerMaxSection   = 1<<32 - 1
	ledgerSeenMagic    = "ovnfs-lseen-v01\n"
	ledgerSeenHeader   = 24
	ledgerFenceMagic   = "ovnfs-fence-v01\n"
	ledgerFenceHeader  = 24
	ledgerFencesFile   = "fences"
	ledgerFloorFile    = "floor"
	ledgerFloorMagic   = "ovnfs-floor-v01\n"
	ledgerFloorSize    = 28 // the magic, the floor, and the sum of both
	ledgerFolderFile   = "folder"
	ledgerLockFile     = "lock"
	ledgerLockWait     = 5 * time.Second
	ledgerMaxSegments  = 8
)

var (
	errCorruptLedger = errors.New("corrupt ledger segment")
	// ledgerBytes counts bytes written to ledger files, for tests.
	ledgerBytes atomic.Int64
)

// ledgerSegment is one mapped segment. The ledger holds a reference while the
// segment is in its list; readers add one while they read it, and the last
// release unmaps it and, if it was replaced, removes its files.
type ledgerSegment struct {
	fileID    uint32
	from      uint64 // the orders from..order are this segment's: a merge's inputs lie within
	order     uint64
	name      string
	path      string
	seenPath  string
	data      []byte
	dirTable  []byte
	table     []byte
	paths     []byte
	records   []byte
	dirs      uint32
	tableBits uint32
	f         *mapped.File
	mapped    bool
	seen      []atomic.Int64
	floored   []uint64 // by record index: its seen in the seen file is the floor's
	stale     bool     // the walker's: the seen file is not what seen and floored say
	refs      atomic.Int32
	remove    atomic.Bool
}

// flooredAt reports whether record idx's seen file holds the floor marker.
func flooredAt(seg *ledgerSegment, idx uint32) bool {
	return idx/64 < uint32(len(seg.floored)) && seg.floored[idx/64]>>(idx%64)&1 != 0
}

// setFloored sets or clears record idx's floor marker.
func setFloored(seg *ledgerSegment, idx uint32, bit bool) {
	word, mask := idx/64, uint64(1)<<(idx%64)
	if word >= uint32(len(seg.floored)) {
		return
	}
	if bit {
		seg.floored[word] |= mask
	} else {
		seg.floored[word] &^= mask
	}
}

// newFloored makes room for a segment's floor markers.
func newFloored(dirs uint32) []uint64 {
	return make([]uint64, (uint64(dirs)+63)/64)
}

// release drops a reference, unmapping and removing s when none remains.
func (s *ledgerSegment) release() {
	if s.refs.Add(-1) != 0 {
		return
	}
	if s.f != nil {
		s.f.Close()
		s.f = nil
	}
	if s.remove.Load() {
		os.Remove(s.path)
		os.Remove(s.seenPath)
	}
}

// dirSpan returns directory i's path and record spans, or ok false if out of bounds.
func (s *ledgerSegment) dirSpan(i uint32) (pathStart, pathEnd, recStart, recEnd int, ok bool) {
	if i >= s.dirs {
		return 0, 0, 0, 0, false
	}
	e := s.dirTable[int(i)*ledgerDirEntrySize:]
	le := binary.LittleEndian
	po, pl := le.Uint32(e), le.Uint32(e[4:])
	ro, rl := le.Uint32(e[8:]), le.Uint32(e[12:])
	if uint64(po)+uint64(pl) > uint64(len(s.paths)) || uint64(ro)+uint64(rl) > uint64(len(s.records)) {
		return 0, 0, 0, 0, false
	}
	return int(po), int(po + pl), int(ro), int(ro + rl), true
}

func (s *ledgerSegment) pathAt(i uint32) ([]byte, bool) {
	ps, pe, _, _, ok := s.dirSpan(i)
	if !ok {
		return nil, false
	}
	return s.paths[ps:pe], true
}

func (s *ledgerSegment) lowerBound(p string) uint32 {
	lo, hi := uint32(0), s.dirs
	for lo < hi {
		mid := lo + (hi-lo)/2
		q, ok := s.pathAt(mid)
		if !ok || string(q) < p {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// find returns directory p's index and record; h is pathHash(p).
func (s *ledgerSegment) find(h uint64, p string) (uint32, []byte, bool) {
	tag := uint32(h >> 32)
	mask := uint64(1)<<s.tableBits - 1
	le := binary.LittleEndian
	for i, probes := h&mask, uint64(0); probes <= mask; i, probes = (i+1)&mask, probes+1 {
		e := le.Uint64(s.table[8*i:])
		if e == 0 {
			break
		}
		if uint32(e>>32) == tag {
			if n := uint32(e) - 1; n < s.dirs {
				ps, pe, rs, re, ok := s.dirSpan(n)
				if ok && string(s.paths[ps:pe]) == p {
					return n, s.records[rs:re], true
				}
			}
		}
	}
	return 0, nil, false
}

func segName(id uint32) string  { return fmt.Sprintf("%08d.seg", id) }
func seenName(id uint32) string { return fmt.Sprintf("%08d.seen", id) }

func parseLedgerName(name, suffix string) (uint32, bool) {
	if len(name) != 8+len(suffix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	var v uint32
	for i := range 8 {
		c := name[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + uint32(c-'0')
	}
	return v, v > 0
}

func openSegment(path string, fileID uint32, name string) (*ledgerSegment, error) {
	f, err := mapped.Open(path)
	if err != nil {
		return nil, err
	}
	data := f.Mapped()
	isMapped := data != nil
	if !isMapped {
		data, err = io.ReadAll(f.Reader(0))
		f.Close()
		if err != nil {
			return nil, err
		}
		f = nil
	}
	seg, err := parseSegment(data, fileID, name)
	if err != nil {
		if f != nil {
			f.Close()
		}
		return nil, err
	}
	seg.data, seg.f, seg.mapped = data, f, isMapped
	seg.path = path
	seg.seenPath = filepath.Join(filepath.Dir(path), seenName(fileID))
	seg.refs.Store(1)
	return seg, nil
}

func parseSegment(data []byte, fileID uint32, name string) (*ledgerSegment, error) {
	le := binary.LittleEndian
	if len(data) < ledgerHeaderSize || string(data[:16]) != ledgerMagic ||
		le.Uint32(data[16:]) != ledgerVersion {
		return nil, errCorruptLedger
	}
	dirs, bits := le.Uint32(data[20:]), le.Uint32(data[24:])
	order, from := le.Uint64(data[32:]), le.Uint64(data[72:])
	tableOff, pathsOff, recordsOff, fileSize := le.Uint64(data[40:]), le.Uint64(data[48:]), le.Uint64(data[56:]), le.Uint64(data[64:])
	size := uint64(len(data))
	if dirs == 0 || bits == 0 || bits > 32 || from > order {
		return nil, errCorruptLedger
	}
	tableLen := uint64(8) << bits
	tableEnd := uint64(ledgerHeaderSize) + uint64(dirs)*ledgerDirEntrySize
	if tableOff != tableEnd || tableOff > size || tableLen > size-tableOff || pathsOff != tableOff+tableLen ||
		recordsOff < pathsOff || recordsOff > size || fileSize != size {
		return nil, errCorruptLedger
	}
	if checksum(data[:ledgerHeaderSize], 28, data[ledgerHeaderSize:tableOff]) != le.Uint32(data[28:]) {
		return nil, errCorruptLedger
	}
	return &ledgerSegment{
		fileID: fileID, from: from, order: order, name: name, dirs: dirs, tableBits: bits,
		dirTable: data[ledgerHeaderSize:tableOff], table: data[tableOff:pathsOff],
		paths: data[pathsOff:recordsOff], records: data[recordsOff:],
	}, nil
}

func checksum(header []byte, crcOff int, body []byte) uint32 {
	hdr := make([]byte, len(header))
	copy(hdr, header)
	binary.LittleEndian.PutUint32(hdr[crcOff:], 0)
	h := crc32.NewIEEE()
	h.Write(hdr)
	h.Write(body)
	return h.Sum32()
}

func atomicFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".ledger-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	ledgerBytes.Add(int64(len(data)))
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return err
	}
	if err := durable.Sync(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

func ledgerTableBits(n int) int {
	bits := 1
	for (1<<bits)*7/10 < n {
		bits++
	}
	return bits
}

func encodeSeen(seens []int64) []byte {
	b := make([]byte, ledgerSeenHeader+8*len(seens))
	copy(b, ledgerSeenMagic)
	le := binary.LittleEndian
	le.PutUint32(b[20:], uint32(len(seens)))
	for i, v := range seens {
		le.PutUint64(b[ledgerSeenHeader+8*i:], uint64(v))
	}
	le.PutUint32(b[16:], crc32.ChecksumIEEE(b))
	return b
}

func decodeSeen(seg *ledgerSegment, data []byte, floor int64) bool {
	le := binary.LittleEndian
	if len(data) < ledgerSeenHeader || string(data[:16]) != ledgerSeenMagic ||
		le.Uint32(data[20:]) != seg.dirs || uint64(len(data)-ledgerSeenHeader) != uint64(seg.dirs)*8 ||
		checksum(data[:ledgerSeenHeader], 16, data[ledgerSeenHeader:]) != le.Uint32(data[16:]) {
		return false
	}
	for i := range seg.dirs {
		seen := int64(le.Uint64(data[ledgerSeenHeader+8*int(i):]))
		if seen == seenFloor {
			seg.seen[i].Store(floor)
			setFloored(seg, i, true)
		} else {
			seg.seen[i].Store(seen)
		}
	}
	return true
}

func (l *ledger) writeSeen(seg *ledgerSegment) error {
	vals := make([]int64, len(seg.seen))
	for i := range vals {
		if flooredAt(seg, uint32(i)) {
			vals[i] = seenFloor
		} else {
			vals[i] = seg.seen[i].Load()
		}
	}
	if err := atomicFile(filepath.Join(l.dir, seenName(seg.fileID)), encodeSeen(vals)); err != nil {
		return err
	}
	return durable.Dir(l.dir)
}

// flushSeens writes the seen file of every segment whose seens or floor
// markers changed since it was last written: also those an earlier write
// failed on, which nothing else would write again. So with the floor file,
// and first: a record at the floor in a seen file has a seen no less than it.
func (l *ledger) flushSeens() (wrote bool, err error) {
	if l.floorStale {
		if err := l.writeFloor(l.floor); err != nil {
			return false, err
		}
		l.floorStale, wrote = false, true
	}
	segs := l.snapshot()
	defer func() {
		for _, seg := range segs {
			seg.release()
		}
	}()
	for _, seg := range segs {
		if !seg.stale {
			continue
		}
		if err := l.writeSeen(seg); err != nil {
			return wrote, err
		}
		seg.stale, wrote = false, true
	}
	return wrote, nil
}

// writeFloor records s as the start of the last walk whose sweep completed.
func (l *ledger) writeFloor(s int64) error {
	le := binary.LittleEndian
	data := le.AppendUint64([]byte(ledgerFloorMagic), uint64(s))
	if err := atomicFile(filepath.Join(l.dir, ledgerFloorFile), le.AppendUint32(data, crc32.ChecksumIEEE(data))); err != nil {
		return err
	}
	return durable.Dir(l.dir)
}

// floorIn reads the floor in the bytes of its file: 0, which vouches for
// nothing, unless they are whole.
func floorIn(data []byte) int64 {
	le := binary.LittleEndian
	if len(data) != ledgerFloorSize || string(data[:16]) != ledgerFloorMagic || crc32.ChecksumIEEE(data[:24]) != le.Uint32(data[24:]) {
		return 0
	}
	return int64(le.Uint64(data[16:]))
}

func encodeFences(fences map[string][]byte) []byte {
	keys := make([]string, 0, len(fences))
	for k := range fences {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b := make([]byte, ledgerFenceHeader, ledgerFenceHeader+len(keys)*64)
	copy(b, ledgerFenceMagic)
	le := binary.LittleEndian
	le.PutUint32(b[20:], uint32(len(keys)))
	for _, k := range keys {
		v := fences[k]
		b = le.AppendUint32(b, uint32(len(k)))
		b = le.AppendUint32(b, uint32(len(v)))
		b = append(append(b, k...), v...)
	}
	le.PutUint32(b[16:], crc32.ChecksumIEEE(b))
	return b
}

func decodeFences(data []byte) (map[string][]byte, bool) {
	le := binary.LittleEndian
	if len(data) < ledgerFenceHeader || string(data[:16]) != ledgerFenceMagic ||
		checksum(data[:ledgerFenceHeader], 16, data[ledgerFenceHeader:]) != le.Uint32(data[16:]) {
		return nil, false
	}
	n := le.Uint32(data[20:])
	if uint64(n)*8 > uint64(len(data)-ledgerFenceHeader) {
		return nil, false
	}
	m := make(map[string][]byte, n)
	rest := data[ledgerFenceHeader:]
	for range n {
		if len(rest) < 8 {
			return nil, false
		}
		kl, vl := le.Uint32(rest), le.Uint32(rest[4:])
		rest = rest[8:]
		if uint64(kl)+uint64(vl) > uint64(len(rest)) || vl < 8 {
			return nil, false
		}
		m[string(rest[:kl])] = append([]byte(nil), rest[kl:kl+vl]...)
		rest = rest[kl+vl:]
	}
	if len(rest) != 0 {
		return nil, false
	}
	return m, true
}

func (l *ledger) saveFences() error {
	if err := atomicFile(filepath.Join(l.dir, ledgerFencesFile), encodeFences(l.fences)); err != nil {
		return err
	}
	return durable.Dir(l.dir)
}

// open locks the folder for the ledger's life, maps valid segments and removes
// bad or unknown files silently: the ledger is only a cache. A file it cannot
// read is no bad file: it stays, and the ledger holds nothing this time.
func (l *ledger) open() (err error) {
	if err = os.MkdirAll(l.dir, 0o700); err != nil {
		return err
	}
	lock, err := lockLedger(filepath.Join(l.dir, ledgerLockFile), ledgerLockWait)
	if err != nil {
		return err
	}
	l.lock = lock
	defer func() {
		if err != nil {
			lock.Close()
			l.lock = nil
		}
	}()
	entries, err := os.ReadDir(l.dir)
	if err != nil {
		return err
	}
	// The floor file is read before the seen files, whose seenFloor values
	// load as the floor.
	data, readErr := os.ReadFile(filepath.Join(l.dir, ledgerFloorFile))
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	l.floor = floorIn(data)
	folderPath := filepath.Join(l.dir, ledgerFolderFile)
	namedData, namedErr := os.ReadFile(folderPath)
	if namedErr != nil && !errors.Is(namedErr, os.ErrNotExist) {
		return namedErr
	}
	segs, known := make(map[uint32]*ledgerSegment), map[string]bool{ledgerLockFile: true}
	defer func() {
		if err != nil {
			for _, seg := range segs {
				seg.release()
			}
		}
	}()
	for _, e := range entries {
		name := e.Name()
		path := filepath.Join(l.dir, name)
		if e.IsDir() {
			continue
		}
		if id, ok := parseLedgerName(name, ".seg"); ok {
			seg, err := openSegment(path, id, name)
			if errors.Is(err, errCorruptLedger) {
				os.Remove(path)
				continue
			}
			if err != nil {
				return err
			}
			seg.seen = make([]atomic.Int64, seg.dirs)
			seg.floored = newFloored(seg.dirs)
			segs[id], known[name] = seg, true
		}
	}
	l.fences = make(map[string][]byte)
	for _, e := range entries {
		name := e.Name()
		path := filepath.Join(l.dir, name)
		if e.IsDir() {
			continue
		}
		if id, ok := parseLedgerName(name, ".seen"); ok {
			if seg := segs[id]; seg != nil {
				known[name] = true
				data, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				if !decodeSeen(seg, data, l.floor) {
					os.Remove(path)
				}
			} else {
				os.Remove(path)
			}
		} else if name == ledgerFencesFile {
			known[name] = true
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if fences, ok := decodeFences(data); ok {
				l.fences = fences
			} else {
				os.Remove(path)
			}
		} else if name == ledgerFloorFile || name == ledgerFolderFile {
			known[name] = true
		} else if !known[name] {
			os.Remove(path)
		}
	}
	if namedErr != nil || string(namedData) != l.folder {
		if err := atomicFile(folderPath, []byte(l.folder)); err != nil {
			return err
		}
	}
	list := make([]*ledgerSegment, 0, len(segs))
	for _, seg := range segs {
		list = append(list, seg)
	}
	// A segment whose orders lie within a later file's went into the merge
	// that made that file, and a crash kept it from being removed. It may hold
	// what the merge dropped, and its seens are older: it goes now.
	all := slices.Clone(list)
	list = slices.DeleteFunc(list, func(s *ledgerSegment) bool {
		merged := slices.ContainsFunc(all, func(o *ledgerSegment) bool {
			return o.fileID > s.fileID && o.from <= s.from && s.order <= o.order
		})
		if merged {
			s.remove.Store(true)
			delete(segs, s.fileID)
			s.release()
		}
		return merged
	})
	sort.Slice(list, func(i, j int) bool {
		if list[i].order != list[j].order {
			return list[i].order < list[j].order
		}
		return list[i].fileID < list[j].fileID
	})
	l.segs = list
	l.nextFileID, l.nextOrder = 1, 1
	for _, s := range list {
		l.nextFileID = max(l.nextFileID, s.fileID+1)
		l.nextOrder = max(l.nextOrder, s.order+1)
	}
	if l.nextFileID == 0 {
		l.nextFileID = 1
	}
	return nil
}

// ledgerEach yields directories in path order, stopping when yield is false.
type ledgerEach func(yield func(path, rec []byte, seen int64, floored bool) bool)

// mergeEach yields the newest valid record of each path, oldest to newest, in
// path order; a damaged record is absent and dropTombstones drops a path whose
// newest record is a tombstone.
func mergeEach(segs []*ledgerSegment, dropTombstones bool) ledgerEach {
	return func(yield func(path, rec []byte, seen int64, floored bool) bool) {
		pos := make([]uint32, len(segs))
		paths := make([][]byte, len(segs))
		recs := make([][]byte, len(segs))
		seens := make([]int64, len(segs))
		flooreds := make([]bool, len(segs))
		live := make([]bool, len(segs))
		load := func(k int) {
			s := segs[k]
			live[k] = false
			for pos[k] < s.dirs {
				i := pos[k]
				pos[k]++
				ps, pe, rs, re, ok := s.dirSpan(i)
				if !ok {
					continue
				}
				rec := s.records[rs:re]
				if len(rec) > 0 && !ledgerRecord(rec).valid() {
					continue
				}
				paths[k], recs[k], seens[k], flooreds[k], live[k] = s.paths[ps:pe], rec, s.seen[i].Load(), flooredAt(s, i), true
				return
			}
		}
		for k := range segs {
			load(k)
		}
		for {
			minIdx := -1
			for k := range segs {
				if live[k] && (minIdx < 0 || bytes.Compare(paths[k], paths[minIdx]) < 0) {
					minIdx = k
				}
			}
			if minIdx < 0 {
				return
			}
			min := paths[minIdx]
			var rec []byte
			var seen int64
			floored := false
			for k := range segs {
				if live[k] && bytes.Equal(paths[k], min) {
					rec, seen, floored = recs[k], seens[k], flooreds[k]
					load(k)
				}
			}
			if len(rec) == 0 && dropTombstones {
				continue
			}
			if !yield(min, rec, seen, floored) {
				return
			}
		}
	}
}

func (l *ledger) snapshot() []*ledgerSegment {
	l.mu.RLock()
	segs := append([]*ledgerSegment(nil), l.segs...)
	for _, s := range segs {
		s.refs.Add(1)
	}
	l.mu.RUnlock()
	return segs
}

func (l *ledger) latest(yield func(path, rec []byte, seen int64) bool) {
	segs := l.snapshot()
	defer func() {
		for _, s := range segs {
			s.release()
		}
	}()
	mergeEach(segs, false)(func(path, rec []byte, seen int64, _ bool) bool { return yield(path, rec, seen) })
}

type ledgerEntry struct {
	path, rec []byte
}

// writeSegment writes one segment of the orders from..order from each, in
// one pass, and maps it; it returns nil, nil when each yields nothing.
func (l *ledger) writeSegment(fileID uint32, from, order uint64, each ledgerEach) (*ledgerSegment, error) {
	if fileID == 0 || fileID > ledgerMaxFileID {
		return nil, errors.New("ledger segment numbers are exhausted")
	}
	var entries []ledgerEntry
	var seens []int64
	var flags []bool // by record: its seen is the floor's
	var pathsLen, recsLen uint64
	each(func(path, rec []byte, seen int64, floored bool) bool {
		entries = append(entries, ledgerEntry{path, rec})
		seens = append(seens, seen)
		flags = append(flags, floored)
		pathsLen += uint64(len(path))
		recsLen += uint64(len(rec))
		return true
	})
	count := len(entries)
	if count == 0 {
		return nil, nil
	}
	if pathsLen > ledgerMaxSection || recsLen > ledgerMaxSection {
		return nil, errors.New("ledger segment section is too large")
	}
	bits := ledgerTableBits(count)
	tableLen := uint64(8) << bits
	tableOff := uint64(ledgerHeaderSize) + uint64(count)*ledgerDirEntrySize
	pathsOff := tableOff + tableLen
	recordsOff := pathsOff + pathsLen
	fileSize := recordsOff + recsLen
	le := binary.LittleEndian
	dirTable := make([]byte, count*ledgerDirEntrySize)
	table := make([]uint64, 1<<bits)
	mask := uint64(len(table) - 1)
	var pathOff, recOff uint64
	for i, e := range entries {
		if len(e.rec) > 0 && len(e.rec) < 8 {
			return nil, errors.New("ledger record is too short")
		}
		d := dirTable[i*ledgerDirEntrySize:]
		le.PutUint32(d[0:], uint32(pathOff))
		le.PutUint32(d[4:], uint32(len(e.path)))
		le.PutUint32(d[8:], uint32(recOff))
		le.PutUint32(d[12:], uint32(len(e.rec)))
		h := pathHash(string(e.path))
		j := h & mask
		for table[j] != 0 {
			j = (j + 1) & mask
		}
		table[j] = h>>32<<32 | uint64(i+1)
		pathOff += uint64(len(e.path))
		recOff += uint64(len(e.rec))
	}
	var hb [ledgerHeaderSize]byte
	copy(hb[:], ledgerMagic)
	le.PutUint32(hb[16:], ledgerVersion)
	le.PutUint32(hb[20:], uint32(count))
	le.PutUint32(hb[24:], uint32(bits))
	le.PutUint64(hb[32:], order)
	le.PutUint64(hb[40:], tableOff)
	le.PutUint64(hb[48:], pathsOff)
	le.PutUint64(hb[56:], recordsOff)
	le.PutUint64(hb[64:], fileSize)
	le.PutUint64(hb[72:], from)
	crc := crc32.NewIEEE()
	crc.Write(hb[:])
	crc.Write(dirTable)
	le.PutUint32(hb[28:], crc.Sum32())
	tmp, err := os.CreateTemp(l.dir, ".ledger-")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	fail := func(err error) (*ledgerSegment, error) {
		tmp.Close()
		return nil, err
	}
	bw := bufio.NewWriterSize(tmp, 64<<10)
	bw.Write(hb[:])
	bw.Write(dirTable)
	var sb [8]byte
	for _, slot := range table {
		le.PutUint64(sb[:], slot)
		bw.Write(sb[:])
	}
	for _, e := range entries {
		bw.Write(e.path)
	}
	for i, e := range entries {
		if len(e.rec) > 0 {
			le.PutUint64(sb[:], uint64(fileID)<<32|uint64(uint32(i)))
			bw.Write(sb[:])
			bw.Write(e.rec[8:])
		}
	}
	if err := bw.Flush(); err != nil {
		return fail(err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fail(err)
	}
	if err := durable.Sync(tmp); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		return nil, err
	}
	ledgerBytes.Add(int64(fileSize))
	name := segName(fileID)
	seenPath := filepath.Join(l.dir, seenName(fileID))
	encoded := make([]int64, count)
	for i := range encoded {
		if flags[i] {
			encoded[i] = seenFloor
		} else {
			encoded[i] = seens[i]
		}
	}
	if err := atomicFile(seenPath, encodeSeen(encoded)); err != nil {
		return nil, err
	}
	finalPath := filepath.Join(l.dir, name)
	if err := os.Rename(tmpName, finalPath); err != nil {
		os.Remove(seenPath)
		return nil, err
	}
	if err := durable.Dir(l.dir); err != nil {
		os.Remove(finalPath)
		os.Remove(seenPath)
		return nil, err
	}
	seg, err := openSegment(finalPath, fileID, name)
	if err != nil {
		os.Remove(finalPath)
		os.Remove(seenPath)
		return nil, err
	}
	seg.seen = make([]atomic.Int64, len(seens))
	seg.floored = newFloored(uint32(count))
	for i, v := range seens {
		seg.seen[i].Store(v)
		if flags[i] {
			setFloored(seg, uint32(i), true)
		}
	}
	return seg, nil
}

func segTier(s *ledgerSegment) uint32 {
	if len(s.data) == 0 {
		return 0
	}
	return uint32(bits.Len64(uint64(len(s.data)))-1) / 2
}

// mergeOnce merges the consecutive run in one size tier with the least bytes,
// or the least adjacent pair if no tier has neighbours, keeping newest records.
// A run including the oldest drops tombstones; the result takes the run's
// newest order and a new file number.
func (l *ledger) mergeOnce() (bool, error) {
	segs := l.snapshot()
	defer func() {
		for _, s := range segs {
			s.release()
		}
	}()
	n := len(segs)
	if n < 2 {
		return false, nil
	}
	size := func(s *ledgerSegment) uint64 { return uint64(len(s.data)) }
	bestI, bestJ := -1, -1
	var bestSum uint64
	for i := 0; i < n; {
		j := i + 1
		for j < n && segTier(segs[j]) == segTier(segs[i]) {
			j++
		}
		if j-i >= 2 {
			var sum uint64
			for k := i; k < j; k++ {
				sum += size(segs[k])
			}
			if bestI < 0 || sum < bestSum {
				bestI, bestJ, bestSum = i, j-1, sum
			}
		}
		i = j
	}
	if bestI < 0 {
		bestI, bestJ = 0, 1
		bestSum = size(segs[0]) + size(segs[1])
		for i := 1; i+1 < n; i++ {
			if sum := size(segs[i]) + size(segs[i+1]); sum < bestSum {
				bestI, bestJ, bestSum = i, i+1, sum
			}
		}
	}
	group := segs[bestI : bestJ+1]
	fileID := l.nextFileID
	merged, err := l.writeSegment(fileID, segs[bestI].from, segs[bestJ].order, mergeEach(group, bestI == 0))
	if err != nil {
		return false, err
	}
	newSegs := make([]*ledgerSegment, 0, n-(bestJ-bestI))
	newSegs = append(newSegs, segs[:bestI]...)
	if merged != nil {
		newSegs = append(newSegs, merged)
	}
	newSegs = append(newSegs, segs[bestJ+1:]...)
	l.mu.Lock()
	l.segs = newSegs
	if merged != nil {
		l.nextFileID = fileID + 1
	}
	l.mu.Unlock()
	for _, s := range group {
		s.remove.Store(true)
		s.release() // the ledger's reference; readers may hold it longer
	}
	return merged != nil, nil
}
