package cowtree

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// A page begins with a header, little-endian:
//
//	0  u32 checksum of the bytes after it   4  u32 its own number
//	8  u64 stamp of the transaction that wrote it
//	16 u8  kind   17 u8 level   18 u16 cells   20 u16 where its cells begin
//	22 u16 bytes of removed cells among them
//	24 u32 length of the value (overflow)   28 u32 its checksum (overflow)
//
// A branch or leaf then holds a slot per cell, in key order, each the offset
// of its cell, and the cells at the end of the page, growing down. A cell is
// u16 key length, u32 word, the key, and a tail. A branch cell's word is its
// child page and its tail that page's stamp. A leaf cell's word is its
// value's length and its tail the value; with overflowFlag set the value is
// in an overflow run, and the tail is the run's first page and its stamp.
//
// A stamp is a number drawn at random for each transaction, never 0, that
// every page the transaction writes carries. Whatever leads to a page says
// which stamp it must find there: the meta record for the root, a branch
// cell for its child, a leaf cell for a run. A page some other transaction
// wrote for the same place, earlier or later, committed or given up, whole
// and with its checksum, is then seen for what it is. So the store does not
// rely on the disk to keep writes in the order of its syncs: a disk that
// does not, loses power and leaves a tree with a page of another, leaves
// one that is found damaged.
//
// The first cell of a branch leads to every key below the second cell's, so
// its own key is never compared and may be empty.
const (
	headerSize      = 32
	slotSize        = 2
	cellHeaderSize  = 6
	branchTailSize  = 8
	overflowRefSize = 12
	overflowFlag    = 1 << 31
	pagePayload     = PageSize - headerSize
	// A cell fills at most half a page, so that a page too full for one more
	// always splits into two that hold them all.
	cellSizeMax   = pagePayload/2 - slotSize
	cellsCountMax = pagePayload / (slotSize + cellHeaderSize)

	kindMeta     = 1
	kindBranch   = 2
	kindLeaf     = 3
	kindOverflow = 4
)

// What the layout relies on, checked by the compiler: an array of negative
// length does not compile.
var (
	_ [cellSizeMax - (cellHeaderSize + KeySizeMax + overflowRefSize)]struct{} // the largest key fits a cell
	_ [1<<16 - 1 - PageSize]struct{}                                          // offsets in a page fit 16 bits
	_ [overflowFlag - 1 - ValueSizeMax]struct{}                               // a value's length leaves the flag free
	_ [metaSize - 64]struct{}                                                 // a meta record fits its sector
	_ [PageSize - pagesMeta*metaSize]struct{}
)

var (
	le         = binary.LittleEndian
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// header returns the header of a page, or of the first page of a run.
func header(p []byte) []byte {
	assert(len(p) >= headerSize)
	return p[:headerSize]
}

func pageNumber(p []byte) uint32     { return le.Uint32(header(p)[4:]) }
func pageStamp(p []byte) uint64      { return le.Uint64(header(p)[8:]) }
func pageKind(p []byte) uint8        { return header(p)[16] }
func pageLevel(p []byte) uint8       { return header(p)[17] }
func pageCount(p []byte) uint32      { return uint32(le.Uint16(header(p)[18:])) }
func pageCellsStart(p []byte) uint32 { return uint32(le.Uint16(header(p)[20:])) }
func pageGarbage(p []byte) uint32    { return uint32(le.Uint16(header(p)[22:])) }

// pageInit makes p an empty branch or leaf.
func pageInit(p []byte, kind, level uint8, page uint32, stamp uint64) {
	assert(len(p) == PageSize)
	assert(kind == kindBranch || kind == kindLeaf)
	assert((kind == kindLeaf) == (level == 0))
	assert(page >= pagesMeta)
	assert(stamp != 0)
	clear(p)
	le.PutUint32(p[4:], page)
	le.PutUint64(p[8:], stamp)
	p[16], p[17] = kind, level
	le.PutUint16(p[20:], PageSize)
	assert(pageFree(p) == pagePayload)
}

// pageFree is the bytes between p's slots and its cells.
func pageFree(p []byte) uint32 {
	slotsEnd := headerSize + slotSize*pageCount(p)
	assert(pageCellsStart(p) <= PageSize)
	assert(slotsEnd <= pageCellsStart(p))
	return pageCellsStart(p) - slotsEnd
}

func slotOffset(p []byte, index uint32) uint32 {
	assert(index < pageCount(p))
	offset := uint32(le.Uint16(p[headerSize+slotSize*index:]))
	assert(offset >= pageCellsStart(p))
	assert(offset+cellHeaderSize <= PageSize)
	return offset
}

func cellWord(p []byte, offset uint32) uint32 {
	assert(offset >= headerSize)
	assert(offset+cellHeaderSize <= uint32(len(p)))
	return le.Uint32(p[offset+2:])
}

func cellKey(p []byte, offset uint32) []byte {
	assert(offset >= headerSize)
	size := uint32(le.Uint16(p[offset:]))
	assert(size <= KeySizeMax)
	return p[offset+cellHeaderSize : offset+cellHeaderSize+size]
}

// cellSize is the bytes of the cell at offset.
func cellSize(p []byte, offset uint32) uint32 {
	assert(pageKind(p) == kindBranch || pageKind(p) == kindLeaf)
	size := cellHeaderSize + uint32(le.Uint16(p[offset:]))
	if pageKind(p) == kindBranch {
		return size + branchTailSize
	}
	if word := cellWord(p, offset); word&overflowFlag == 0 {
		return size + word
	}
	return size + overflowRefSize
}

// cellChild returns the page the branch cell at offset leads to, and its
// stamp.
func cellChild(p []byte, offset uint32) (page uint32, stamp uint64) {
	assert(pageKind(p) == kindBranch)
	end := offset + cellSize(p, offset)
	assert(end <= PageSize)
	return cellWord(p, offset), le.Uint64(p[end-branchTailSize:])
}

// cellChildSet makes the branch cell at offset lead to page, which has
// stamp.
func cellChildSet(p []byte, offset, page uint32, stamp uint64) {
	assert(pageKind(p) == kindBranch)
	assert(page >= pagesMeta)
	assert(stamp != 0)
	end := offset + cellSize(p, offset)
	assert(end <= PageSize)
	le.PutUint32(p[offset+2:], page)
	le.PutUint64(p[end-branchTailSize:], stamp)
}

// cellValue returns the value of the leaf cell at offset when the cell holds
// it, and otherwise the run that does.
func cellValue(p []byte, offset uint32) (value []byte, at run) {
	assert(pageKind(p) == kindLeaf)
	word, end := cellWord(p, offset), offset+cellSize(p, offset)
	assert(end <= PageSize)
	if word&overflowFlag == 0 {
		assert(end-word >= offset+cellHeaderSize)
		return p[end-word : end], run{}
	}
	tail := p[end-overflowRefSize : end]
	return nil, run{page: le.Uint32(tail), length: word &^ overflowFlag, stamp: le.Uint64(tail[4:])}
}

// cellBuild writes a cell into buffer and returns it.
func cellBuild(buffer, key []byte, word uint32, tail []byte) []byte {
	assert(len(key) <= KeySizeMax)
	size := cellHeaderSize + len(key) + len(tail)
	assert(word&overflowFlag == 0 || len(tail) == overflowRefSize)
	assert(size <= cellSizeMax)
	assert(size <= len(buffer))
	le.PutUint16(buffer, uint16(len(key)))
	le.PutUint32(buffer[2:], word)
	copy(buffer[cellHeaderSize:], key)
	copy(buffer[cellHeaderSize+len(key):], tail)
	return buffer[:size]
}

// pageSearch returns the first cell of p from index from on whose key is not
// below key, and whether it is key. With none it returns p's cell count.
func pageSearch(p, key []byte, from uint32) (index uint32, found bool) {
	low, high := from, pageCount(p)
	assert(len(key) <= KeySizeMax)
	assert(high <= cellsCountMax)
	assert(low <= high)
	for steps := 0; low < high; steps++ {
		assert(steps < 16) // high-low halves, and began below 1<<16
		middle := low + (high-low)/2
		order := bytes.Compare(cellKey(p, slotOffset(p, middle)), key)
		if order == 0 {
			return middle, true
		}
		if order < 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low, false
}

// branchIndex returns the cell of branch p that leads to key: the last one
// whose key is not above it, the first cell's key counting as below any.
func branchIndex(p, key []byte) uint32 {
	assert(pageKind(p) == kindBranch)
	assert(pageCount(p) >= 1)
	index, found := pageSearch(p, key, 1)
	if found {
		return index
	}
	assert(index >= 1)
	return index - 1
}

// pageInsert adds cell to p as its index-th. There is room for it.
func pageInsert(p []byte, index uint32, cell []byte) {
	count, size := pageCount(p), uint32(len(cell))
	assert(index <= count)
	assert(size >= cellHeaderSize)
	assert(size <= cellSizeMax)
	assert(pageFree(p) >= size+slotSize)
	start := pageCellsStart(p) - size
	copy(p[start:], cell)
	slots := p[headerSize:]
	copy(slots[slotSize*(index+1):slotSize*(count+1)], slots[slotSize*index:slotSize*count])
	le.PutUint16(slots[slotSize*index:], uint16(start))
	le.PutUint16(p[18:], uint16(count+1))
	le.PutUint16(p[20:], uint16(start))
	assert(cellSize(p, start) == size)
	// The page stays in key order: the cell is above the one before it and
	// below the one after.
	keyless := pageKind(p) == kindBranch && index == 1 // before it is the key that is never compared
	if index > 0 && !keyless {
		assert(bytes.Compare(cellKey(p, slotOffset(p, index-1)), cellKey(p, start)) < 0)
	}
	if index < count {
		assert(bytes.Compare(cellKey(p, start), cellKey(p, slotOffset(p, index+1))) < 0)
	}
}

// pageRemove takes the index-th cell out of p. Its bytes stay as garbage
// until the page is compacted, unless they are the lowest.
func pageRemove(p []byte, index uint32) {
	count := pageCount(p)
	assert(index < count)
	offset := slotOffset(p, index)
	size := cellSize(p, offset)
	assert(size >= cellHeaderSize)
	assert(offset+size <= PageSize)
	slots := p[headerSize:]
	copy(slots[slotSize*index:], slots[slotSize*(index+1):slotSize*count])
	le.PutUint16(p[18:], uint16(count-1))
	switch {
	case count == 1:
		le.PutUint16(p[20:], PageSize)
		le.PutUint16(p[22:], 0)
	case offset == pageCellsStart(p):
		le.PutUint16(p[20:], uint16(offset+size))
	default:
		le.PutUint16(p[22:], uint16(pageGarbage(p)+size))
	}
	assert(pageCellsStart(p)+pageGarbage(p) <= PageSize)
}

// pageCompact rewrites p's cells without the garbage among them.
func pageCompact(p, scratch []byte) {
	assert(len(p) == PageSize)
	assert(len(scratch) == PageSize)
	assert(pageGarbage(p) > 0)
	count := pageCount(p)
	copy(scratch, p)
	start := uint32(PageSize)
	for index := range count {
		offset := slotOffset(scratch, index)
		size := cellSize(scratch, offset)
		start -= size
		copy(p[start:], scratch[offset:offset+size])
		le.PutUint16(p[headerSize+slotSize*index:], uint16(start))
	}
	assert(start >= headerSize+slotSize*count)
	assert(start == pageCellsStart(scratch)+pageGarbage(scratch))
	le.PutUint16(p[20:], uint16(start))
	le.PutUint16(p[22:], 0)
}

// pageSeal sets p's checksum, before it is written.
func pageSeal(p []byte) {
	assert(len(p) == PageSize)
	assert(pageKind(p) == kindBranch || pageKind(p) == kindLeaf)
	le.PutUint32(p, crc32.Checksum(p[4:], castagnoli))
}

// pageCheck is what is checked of a page read from the file as page, where
// what led to it says it has stamp: that it is whole, was written for this
// place by that transaction, and that every offset in it stays inside it, so
// that no later use of it can.
func pageCheck(p []byte, page uint32, stamp uint64) error {
	assert(len(p) == PageSize)
	assert(page >= pagesMeta)
	if crc32.Checksum(p[4:], castagnoli) != le.Uint32(p) {
		return corrupt("page %d fails its checksum", page)
	}
	if pageNumber(p) != page {
		return corrupt("page %d was written for page %d", page, pageNumber(p))
	}
	if pageStamp(p) != stamp {
		return corrupt("page %d has stamp %x, not %x: another transaction wrote it", page, pageStamp(p), stamp)
	}
	kind, count, start := pageKind(p), pageCount(p), pageCellsStart(p)
	if kind != kindBranch && kind != kindLeaf {
		return corrupt("page %d is of kind %d", page, kind)
	}
	if (kind == kindLeaf) != (pageLevel(p) == 0) {
		return corrupt("page %d is of kind %d at level %d", page, kind, pageLevel(p))
	}
	if count > cellsCountMax || start > PageSize || start < headerSize+slotSize*count || start+pageGarbage(p) > PageSize {
		return corrupt("page %d has %d cells from offset %d", page, count, start)
	}
	for index := range count {
		offset := uint32(le.Uint16(p[headerSize+slotSize*index:]))
		if offset < start || offset+cellHeaderSize > PageSize {
			return corrupt("page %d has a cell at offset %d", page, offset)
		}
		keySize, word := uint32(le.Uint16(p[offset:])), cellWord(p, offset)
		keyless := kind == kindBranch && index == 0
		if keySize > KeySizeMax || (keySize == 0 && !keyless) {
			return corrupt("page %d has a key of %d bytes", page, keySize)
		}
		if kind == kindLeaf && word&overflowFlag == 0 && word > cellSizeMax {
			return corrupt("page %d has a value of %d bytes in a cell", page, word)
		}
		if offset+cellSize(p, offset) > PageSize {
			return corrupt("page %d has a cell that ends outside it", page)
		}
		if kind == kindLeaf && word&overflowFlag != 0 {
			if _, at := cellValue(p, offset); at.page < pagesMeta || at.length > ValueSizeMax || at.stamp == 0 {
				return corrupt("page %d has a value of %d bytes at page %d", page, at.length, at.page)
			}
		}
		if kind == kindBranch {
			if child, of := cellChild(p, offset); child < pagesMeta || of == 0 {
				return corrupt("page %d leads to page %d with stamp %x", page, child, of)
			}
		}
	}
	return nil
}
