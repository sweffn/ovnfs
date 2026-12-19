package cowtree

import (
	"bytes"
	"hash/crc32"
	"io"
	"runtime"
)

// scanStride is the steps of a scan between two chances for Views to run.
const scanStride = 64

// step is a place in a branch on the way to a key: the page, its stamp, its
// level and the cell taken.
type step struct {
	page  uint32
	index uint32
	stamp uint64
	level uint8
}

// run is an overflow run: the pages from page on that hold one value of
// length bytes, after a header that has stamp.
type run struct {
	page, length uint32
	stamp        uint64
}

func (r run) pages() uint32 {
	assert(r.length <= ValueSizeMax)
	pages := (headerSize + r.length + PageSize - 1) / PageSize
	assert(pages >= 1)
	return pages
}

// ready reports whether the transaction goes on.
func (tx *Tx) ready() bool {
	assert(tx.db != nil) // not after View or Update returned
	return tx.err == nil
}

func (tx *Tx) fail(err error) {
	assert(tx.db != nil)
	assert(err != nil)
	if tx.err == nil {
		tx.err = err
	}
}

func keyValid(key []byte) bool { return len(key) >= 1 && len(key) <= KeySizeMax }

// pagesCount is the pages a page of tx's tree can be among.
func (tx *Tx) pagesCount() uint32 {
	assert(tx.db != nil)
	if tx.writable {
		return tx.db.alloc.pagesCount
	}
	return tx.meta.pagesCount
}

// fetch returns a page of tx's tree, which is at level and has stamp.
func (tx *Tx) fetch(page uint32, level uint8, stamp uint64) ([]byte, error) {
	assert(level < depthMax)
	assert(stamp != 0) // of the meta record, or of a page that was checked
	if page < pagesMeta || page >= tx.pagesCount() {
		return nil, corrupt("page %d is outside the file", page)
	}
	p, err := tx.db.cache.fetch(page, stamp)
	if err != nil {
		return nil, err
	}
	if pageLevel(p) != level {
		return nil, corrupt("page %d is at level %d, not %d", page, pageLevel(p), level)
	}
	assert((pageKind(p) == kindLeaf) == (level == 0)) // pageCheck saw to it
	return p, nil
}

// change returns a page the transaction made, to change it.
func (tx *Tx) change(page uint32, level uint8) ([]byte, error) {
	assert(tx.writable)
	assert(tx.db.alloc.private.get(page))
	p, err := tx.fetch(page, level, tx.stamp)
	if err != nil {
		return nil, err
	}
	tx.db.cache.dirty(page)
	return p, nil
}

// seek returns the leaf that key belongs in. With next it also notes the
// lowest place to the right of the way there, if there is one: where the
// keys after that leaf's begin.
func (tx *Tx) seek(key []byte, next *step) ([]byte, error) {
	page, stamp := tx.meta.root, tx.meta.rootStamp
	assert(page != 0)
	assert(tx.meta.depth < depthMax)
	for level := tx.meta.depth; level > 0; level-- {
		p, err := tx.fetch(page, level, stamp)
		if err != nil {
			return nil, err
		}
		if pageCount(p) == 0 {
			return nil, corrupt("branch page %d is empty", page)
		}
		index := branchIndex(p, key)
		if next != nil && index+1 < pageCount(p) {
			*next = step{page: page, index: index + 1, stamp: stamp, level: level}
		}
		page, stamp = cellChild(p, slotOffset(p, index))
	}
	return tx.fetch(page, 0, stamp)
}

// first returns the leaf with the lowest keys below the place at.
func (tx *Tx) first(at step) ([]byte, error) {
	assert(at.level >= 1)
	assert(at.page >= pagesMeta)
	page, index, stamp := at.page, at.index, at.stamp
	for level := at.level; level > 0; level-- {
		p, err := tx.fetch(page, level, stamp)
		if err != nil {
			return nil, err
		}
		if index >= pageCount(p) {
			return nil, corrupt("branch page %d is empty", page)
		}
		page, stamp = cellChild(p, slotOffset(p, index))
		index = 0
	}
	p, err := tx.fetch(page, 0, stamp)
	if err == nil && pageCount(p) == 0 {
		return nil, corrupt("leaf page %d is empty", page)
	}
	return p, err
}

// Get returns the value of key, in buffer if it has the room: the value is
// the caller's, and stays as it is whatever the transaction does next.
func (tx *Tx) Get(key, buffer []byte) (value []byte, found bool) {
	if !tx.ready() || !keyValid(key) {
		return nil, false
	}
	value, at, found, err := tx.get(key, buffer[:0])
	if err == nil && at.page != 0 {
		value, err = tx.overflowRead(at, buffer[:0])
	}
	if err != nil {
		tx.fail(err)
		return nil, false
	}
	assert(len(value) <= ValueSizeMax)
	return value, found
}

func (tx *Tx) get(key, buffer []byte) (value []byte, at run, found bool, err error) {
	c := &tx.db.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx.meta.root == 0 {
		return nil, run{}, false, nil
	}
	p, err := tx.seek(key, nil)
	if err != nil {
		return nil, run{}, false, err
	}
	index, found := pageSearch(p, key, 0)
	if !found {
		return nil, run{}, false, nil
	}
	assert(index < pageCount(p))
	value, at = cellValue(p, slotOffset(p, index))
	return append(buffer, value...), at, true, nil
}

// Next returns the first key above after, and its value, each in its buffer
// if that has the room. An empty after is below every key; one longer than a
// key can be is an error. The key's buffer may be the one that holds after.
func (tx *Tx) Next(after, keyBuffer, valueBuffer []byte) (key, value []byte, found bool) {
	if !tx.ready() {
		return nil, nil, false
	}
	if len(after) > KeySizeMax {
		tx.fail(ErrKeySize)
		return nil, nil, false
	}
	key, value, at, found, err := tx.next(after, keyBuffer[:0], valueBuffer[:0])
	if err == nil && at.page != 0 {
		value, err = tx.overflowRead(at, valueBuffer[:0])
	}
	if err != nil {
		tx.fail(err)
		return nil, nil, false
	}
	assert(!found || keyValid(key))
	assert(len(value) <= ValueSizeMax)
	return key, value, found
}

func (tx *Tx) next(after, keyBuffer, valueBuffer []byte) (key, value []byte, at run, found bool, err error) {
	c := &tx.db.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx.meta.root == 0 {
		return nil, nil, run{}, false, nil
	}
	var right step
	p, err := tx.seek(after, &right)
	if err != nil {
		return nil, nil, run{}, false, err
	}
	index, same := pageSearch(p, after, 0)
	if same {
		index++
	}
	assert(index <= pageCount(p))
	if index == pageCount(p) {
		if right.page == 0 {
			return nil, nil, run{}, false, nil
		}
		if p, err = tx.first(right); err != nil {
			return nil, nil, run{}, false, err
		}
		index = 0
	}
	assert(index < pageCount(p))
	offset := slotOffset(p, index)
	assert(bytes.Compare(cellKey(p, offset), after) > 0) // before the key takes a buffer that may hold after
	value, at = cellValue(p, offset)
	return append(keyBuffer, cellKey(p, offset)...), append(valueBuffer, value...), at, true, nil
}

// overflowRead reads the value in the run at into buffer, and checks it.
func (tx *Tx) overflowRead(at run, buffer []byte) ([]byte, error) {
	assert(at.page != 0)
	assert(len(buffer) == 0)
	if at.length > ValueSizeMax || at.page < pagesMeta || at.pages() > tx.pagesCount() || at.page > tx.pagesCount()-at.pages() {
		return nil, corrupt("the value at page %d of %d bytes is outside the file", at.page, at.length)
	}
	size := int(headerSize + at.length)
	if cap(buffer) < size {
		buffer = make([]byte, size)
	}
	buffer = buffer[:size]
	if n, err := tx.db.storage.ReadAt(buffer, int64(at.page)*PageSize); n != size {
		if err == nil || err == io.EOF {
			err = corrupt("the value at page %d is beyond the end of the file", at.page)
		}
		return nil, err
	}
	header, value := buffer[:headerSize], buffer[headerSize:]
	if crc32.Checksum(header[4:], castagnoli) != le.Uint32(header) || crc32.Checksum(value, castagnoli) != le.Uint32(header[28:]) {
		return nil, corrupt("the value at page %d fails its checksum", at.page)
	}
	if pageNumber(header) != at.page || pageKind(header) != kindOverflow || le.Uint32(header[24:]) != at.length || pageStamp(header) != at.stamp {
		return nil, corrupt("the value at page %d is not the one its key names", at.page)
	}
	// The value begins the buffer, so that the caller can pass it again.
	return buffer[:copy(buffer, value)], nil
}

// overflowWrite writes value to a run of new pages. The cache is locked.
func (tx *Tx) overflowWrite(value []byte) (run, error) {
	assert(tx.writable)
	assert(len(value) <= ValueSizeMax)
	db, at := tx.db, run{length: uint32(len(value)), stamp: tx.stamp}
	page, err := db.alloc.allocate(at.pages())
	if err != nil {
		return run{}, err
	}
	at.page = page
	assert(at.page >= pagesMeta)
	header := db.header[:]
	clear(header)
	le.PutUint32(header[4:], page)
	le.PutUint64(header[8:], tx.stamp)
	header[16] = kindOverflow
	le.PutUint32(header[24:], at.length)
	le.PutUint32(header[28:], crc32.Checksum(value, castagnoli))
	le.PutUint32(header, crc32.Checksum(header[4:], castagnoli))
	if _, err := db.storage.WriteAt(header, int64(page)*PageSize); err != nil {
		return run{}, err
	}
	if _, err := db.storage.WriteAt(value, int64(page)*PageSize+headerSize); err != nil {
		return run{}, err
	}
	return at, nil
}

// Sequence returns a number no earlier call returned, from 1 on.
func (tx *Tx) Sequence() uint64 {
	assert(tx.writable)
	if !tx.ready() {
		return 0
	}
	tx.changed = true
	tx.meta.nextID++
	assert(tx.meta.nextID != 0)
	return tx.meta.nextID
}

// Put sets the value of key.
func (tx *Tx) Put(key, value []byte) {
	assert(tx.writable)
	if !tx.ready() {
		return
	}
	if !keyValid(key) {
		tx.fail(ErrKeySize)
		return
	}
	if len(value) > ValueSizeMax {
		tx.fail(ErrValueSize)
		return
	}
	if err := tx.put(key, value); err != nil {
		tx.fail(err)
	}
}

func (tx *Tx) put(key, value []byte) error {
	c := &tx.db.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	tx.changed = true
	cell, err := tx.leafCell(key, value)
	if err != nil {
		return err
	}
	leaf, err := tx.descend(key)
	if err != nil {
		return err
	}
	p, err := tx.change(leaf, 0)
	if err != nil {
		return err
	}
	assert(pageKind(p) == kindLeaf)
	assert(len(cell) <= cellSizeMax)
	index, found := pageSearch(p, key, 0)
	if found {
		offset := slotOffset(p, index)
		tx.valueRelease(p, offset)
		if cellSize(p, offset) == uint32(len(cell)) {
			copy(p[offset:], cell)
			return nil
		}
		pageRemove(p, index)
	}
	return tx.insert(0, index, cell)
}

// leafCell builds the cell of key and value in the writer's buffer, writing
// the value to an overflow run when a cell cannot hold it.
func (tx *Tx) leafCell(key, value []byte) ([]byte, error) {
	assert(keyValid(key))
	assert(len(value) <= ValueSizeMax)
	buffer := tx.db.cell[:]
	if cellHeaderSize+len(key)+len(value) <= cellSizeMax {
		return cellBuild(buffer, key, uint32(len(value)), value), nil
	}
	at, err := tx.overflowWrite(value)
	if err != nil {
		return nil, err
	}
	var tail [overflowRefSize]byte
	le.PutUint32(tail[:], at.page)
	le.PutUint64(tail[4:], at.stamp)
	return cellBuild(buffer, key, at.length|overflowFlag, tail[:]), nil
}

// valueRelease gives back the overflow run of the leaf cell at offset, if
// its value is in one.
func (tx *Tx) valueRelease(p []byte, offset uint32) {
	assert(tx.writable)
	assert(pageKind(p) == kindLeaf)
	if _, at := cellValue(p, offset); at.page != 0 {
		tx.db.alloc.release(at.page, at.pages())
	}
}

// own returns the page, which has stamp, as one the transaction made:
// itself, or a copy of it in a new page, the page then being one the
// transaction's tree gave back.
func (tx *Tx) own(page uint32, level uint8, stamp uint64) (uint32, error) {
	assert(tx.writable)
	db := tx.db
	if page >= pagesMeta && page < db.alloc.pagesCount && db.alloc.private.get(page) {
		assert(stamp == tx.stamp) // what leads to a page the transaction made says so
		return page, nil
	}
	from, err := tx.fetch(page, level, stamp)
	if err != nil {
		return 0, err
	}
	copied, err := db.alloc.allocate(1)
	if err != nil {
		return 0, err
	}
	to, err := db.cache.take(copied, pageKind(from), level, tx.stamp)
	if err != nil {
		return 0, err
	}
	copy(to[16:], from[16:]) // all but the checksum, the number and the stamp
	assert(pageNumber(to) == copied)
	assert(pageCount(to) == pageCount(from))
	assert(db.alloc.private.get(copied))
	db.alloc.release(page, 1)
	return copied, nil
}

// descend makes the pages from the root to the leaf that key belongs in the
// transaction's own, noting them in the writer's path, and returns the leaf.
// A tree that holds nothing gets a leaf for a root.
func (tx *Tx) descend(key []byte) (uint32, error) {
	assert(tx.writable)
	assert(keyValid(key))
	db := tx.db
	if tx.meta.root == 0 {
		page, err := db.alloc.allocate(1)
		if err != nil {
			return 0, err
		}
		if _, err := db.cache.take(page, kindLeaf, 0, tx.stamp); err != nil {
			return 0, err
		}
		tx.meta.root, tx.meta.depth, tx.meta.rootStamp = page, 0, tx.stamp
	}
	page, err := tx.own(tx.meta.root, tx.meta.depth, tx.meta.rootStamp)
	if err != nil {
		return 0, err
	}
	tx.meta.root, tx.meta.rootStamp = page, tx.stamp
	for level := tx.meta.depth; level > 0; level-- {
		p, err := tx.fetch(page, level, tx.stamp)
		if err != nil {
			return 0, err
		}
		if pageCount(p) == 0 {
			return 0, corrupt("branch page %d is empty", page)
		}
		index := branchIndex(p, key)
		db.path[level] = step{page: page, index: index, stamp: tx.stamp, level: level}
		child, stamp := cellChild(p, slotOffset(p, index))
		owned, err := tx.own(child, level-1, stamp)
		if err != nil {
			return 0, err
		}
		if owned != child {
			if p, err = tx.change(page, level); err != nil {
				return 0, err
			}
			cellChildSet(p, slotOffset(p, index), owned, tx.stamp)
		}
		page = owned
	}
	db.path[0] = step{page: page, stamp: tx.stamp}
	assert(db.alloc.private.get(page))
	return page, nil
}

// insert adds cell as the index-th of the page the path has at level,
// splitting pages on the way up for as long as they are full.
func (tx *Tx) insert(level uint8, index uint32, cell []byte) error {
	assert(tx.writable)
	assert(len(cell) >= cellHeaderSize)
	db := tx.db
	for range depthMax {
		assert(level <= tx.meta.depth)
		page := db.path[level].page
		p, err := tx.change(page, level)
		if err != nil {
			return err
		}
		need := uint32(len(cell)) + slotSize
		if pageFree(p) < need && pageFree(p)+pageGarbage(p) >= need {
			pageCompact(p, db.scratch[:])
		}
		if pageFree(p) >= need {
			pageInsert(p, index, cell)
			return nil
		}
		right, err := tx.split(level, index, cell)
		if err != nil {
			return err
		}
		// The page above learns of the right half, by its first key.
		q, err := tx.fetch(right, level, tx.stamp)
		if err != nil {
			return err
		}
		var tail [branchTailSize]byte
		le.PutUint64(tail[:], tx.stamp)
		cell = cellBuild(db.cell[:], cellKey(q, slotOffset(q, 0)), right, tail[:])
		if level == tx.meta.depth {
			return tx.grow(page, cell)
		}
		level++
		index = db.path[level].index + 1
	}
	panic("a path longer than the tree is deep")
}

// split divides the page the path has at level, with cell added as its
// index-th, between that page and a new one to its right, which it returns.
func (tx *Tx) split(level uint8, index uint32, cell []byte) (uint32, error) {
	db, page := tx.db, tx.db.path[level].page
	p, err := tx.change(page, level)
	if err != nil {
		return 0, err
	}
	scratch := db.scratch[:]
	copy(scratch, p)
	count, kind := pageCount(scratch)+1, pageKind(scratch)
	point := splitPoint(scratch, index, cell)
	assert(point >= 1)
	assert(point < count)
	pageInit(p, kind, level, page, tx.stamp)
	for at := range point {
		pageInsert(p, at, splitCell(scratch, index, cell, at))
	}
	right, err := db.alloc.allocate(1)
	if err != nil {
		return 0, err
	}
	q, err := db.cache.take(right, kind, level, tx.stamp)
	if err != nil {
		return 0, err
	}
	for at := point; at < count; at++ {
		pageInsert(q, at-point, splitCell(scratch, index, cell, at))
	}
	assert(pageCount(q) >= 1)
	assert(pageCount(q) == count-point)
	return right, nil
}

// splitCell returns the at-th cell of page p with cell added as its
// index-th.
func splitCell(p []byte, index uint32, cell []byte, at uint32) []byte {
	assert(index <= pageCount(p))
	assert(at <= pageCount(p))
	if at == index {
		return cell
	}
	if at > index {
		at--
	}
	offset := slotOffset(p, at)
	size := cellSize(p, offset)
	assert(size >= cellHeaderSize)
	return p[offset : offset+size]
}

// splitPoint returns how many of those cells stay in the left page. A cell
// added at the end goes to the right page alone: keys that arrive in order
// then leave full pages behind. Otherwise the left page takes cells up to
// half of the bytes, or as many as it holds.
func splitPoint(p []byte, index uint32, cell []byte) uint32 {
	count := pageCount(p) + 1
	assert(count >= 2)
	if index == count-1 {
		return count - 1
	}
	total := uint32(0)
	for at := range count {
		total += uint32(len(splitCell(p, index, cell, at))) + slotSize
	}
	assert(total > pagePayload) // or there was no need to split
	assert(total <= pagePayload+cellSizeMax+slotSize)
	left := uint32(0)
	for at := range count - 1 {
		size := uint32(len(splitCell(p, index, cell, at))) + slotSize
		if left+size > pagePayload {
			return at
		}
		if left += size; left >= total/2 {
			return at + 1
		}
	}
	return count - 1
}

// grow puts a new root above the old one, left, and the page that cell,
// built from its right half, leads to.
func (tx *Tx) grow(left uint32, cell []byte) error {
	db := tx.db
	assert(left == tx.meta.root)
	assert(len(cell) > cellHeaderSize+branchTailSize) // it has a key
	if tx.meta.depth+1 >= depthMax {
		return ErrFull
	}
	root, err := db.alloc.allocate(1)
	if err != nil {
		return err
	}
	p, err := db.cache.take(root, kindBranch, tx.meta.depth+1, tx.stamp)
	if err != nil {
		return err
	}
	// The old root is the transaction's own: the path to the leaf is.
	var first [cellHeaderSize + branchTailSize]byte
	le.PutUint32(first[2:], left)
	le.PutUint64(first[cellHeaderSize:], tx.stamp)
	pageInsert(p, 0, first[:])
	pageInsert(p, 1, cell)
	assert(pageCount(p) == 2)
	tx.meta.root, tx.meta.depth, tx.meta.rootStamp = root, tx.meta.depth+1, tx.stamp
	return nil
}

// Delete removes key and its value, if the tree has it.
func (tx *Tx) Delete(key []byte) {
	assert(tx.writable)
	if !tx.ready() || !keyValid(key) {
		return
	}
	if err := tx.delete(key); err != nil {
		tx.fail(err)
	}
}

func (tx *Tx) delete(key []byte) error {
	db := tx.db
	db.cache.mu.Lock()
	defer db.cache.mu.Unlock()
	if tx.meta.root == 0 {
		return nil
	}
	// Look first: a key the tree does not have costs no copy of the way to it.
	p, err := tx.seek(key, nil)
	if err != nil {
		return err
	}
	if _, found := pageSearch(p, key, 0); !found {
		return nil
	}
	tx.changed = true
	leaf, err := tx.descend(key)
	if err != nil {
		return err
	}
	if p, err = tx.change(leaf, 0); err != nil {
		return err
	}
	index, found := pageSearch(p, key, 0)
	assert(found)
	assert(pageKind(p) == kindLeaf)
	tx.valueRelease(p, slotOffset(p, index))
	return tx.remove(index)
}

// remove takes the index-th cell out of the path's leaf. A page left with no
// cell is given back and its cell taken out of the page above, and so on up.
func (tx *Tx) remove(index uint32) error {
	assert(tx.writable)
	db := tx.db
	for level := uint8(0); level <= tx.meta.depth; level++ {
		page := db.path[level].page
		p, err := tx.change(page, level)
		if err != nil {
			return err
		}
		assert(index < pageCount(p))
		pageRemove(p, index)
		if pageCount(p) > 0 {
			return tx.collapse()
		}
		db.cache.discard(page)
		db.alloc.release(page, 1)
		if level < tx.meta.depth {
			index = db.path[level+1].index
		}
	}
	tx.meta.root, tx.meta.depth, tx.meta.rootStamp = 0, 0, 0
	return nil
}

// collapse drops a root that leads to one page only, for as long as it does.
func (tx *Tx) collapse() error {
	assert(tx.writable)
	db := tx.db
	for range depthMax {
		if tx.meta.depth == 0 {
			return nil
		}
		p, err := tx.fetch(tx.meta.root, tx.meta.depth, tx.meta.rootStamp)
		if err != nil {
			return err
		}
		if pageCount(p) != 1 {
			return nil
		}
		child, stamp := cellChild(p, slotOffset(p, 0))
		assert(child != tx.meta.root)
		db.cache.discard(tx.meta.root)
		db.alloc.release(tx.meta.root, 1)
		tx.meta.root, tx.meta.depth, tx.meta.rootStamp = child, tx.meta.depth-1, stamp
	}
	panic("a tree deeper than its limit")
}

// scan comes by every page of tx's tree, each once, and tells use of it and
// of every overflow run. The tree is the committed one and no Update runs.
func (tx *Tx) scan(use func(page, count uint32) error) error {
	assert(use != nil)
	assert(!tx.writable)
	c := &tx.db.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx.meta.root == 0 {
		return nil
	}
	if err := use(tx.meta.root, 1); err != nil {
		return err
	}
	var path [depthMax]step
	level := tx.meta.depth
	path[level] = step{page: tx.meta.root, stamp: tx.meta.rootStamp}
	// A page is come to once from above and once from each cell it has.
	for steps := uint64(0); ; steps++ {
		assert(steps <= uint64(tx.pagesCount())*(cellsCountMax+2))
		assert(level <= tx.meta.depth)
		if steps%scanStride == scanStride-1 {
			// Views wait for the cache, and get it here: the next step
			// fetches its page again.
			c.mu.Unlock()
			runtime.Gosched()
			c.mu.Lock()
		}
		at := &path[level]
		p, err := tx.fetch(at.page, level, at.stamp)
		if err != nil {
			return err
		}
		if level > 0 && at.index < pageCount(p) {
			child, stamp := cellChild(p, slotOffset(p, at.index))
			at.index++
			if err := use(child, 1); err != nil {
				return err
			}
			level--
			path[level] = step{page: child, stamp: stamp}
			continue
		}
		if level == 0 {
			if err := scanLeaf(p, use); err != nil {
				return err
			}
		}
		if level == tx.meta.depth {
			return nil
		}
		level++
	}
}

func scanLeaf(p []byte, use func(page, count uint32) error) error {
	assert(use != nil)
	assert(pageKind(p) == kindLeaf)
	for index := range pageCount(p) {
		if _, at := cellValue(p, slotOffset(p, index)); at.page != 0 {
			if err := use(at.page, at.pages()); err != nil {
				return err
			}
		}
	}
	return nil
}
