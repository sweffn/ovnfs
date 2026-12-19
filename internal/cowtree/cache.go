package cowtree

import (
	"io"
	"sync"
)

// cache holds framesCount pages in memory: pages read from the file, and the
// pages a transaction made and has not written yet. Its mutex is held for
// the whole of each tree operation, so an operation uses the frames it was
// handed without more locking, with one rule: a frame stays as it is only
// until the operation asks for its second frame after it. No operation needs
// more than two at once.
type cache struct {
	mu      sync.Mutex
	storage Storage
	frames  [framesCount]frame
	data    []byte            // the frames' pages
	index   map[uint32]uint32 // page to frame
	hand    uint32            // where the search for a frame to reuse goes on
	recent  [2]uint32         // the two frames handed out last
}

type frame struct {
	page       uint32
	state      uint8
	referenced bool // used since the hand last passed
}

const (
	frameEmpty = iota
	frameClean // as in the file
	frameDirty // made or changed by the transaction, not written
)

func (c *cache) init(storage Storage) {
	assert(c.data == nil)
	assert(storage != nil)
	c.storage = storage
	c.data = make([]byte, framesCount*PageSize)
	c.index = make(map[uint32]uint32, framesCount)
	c.recent = [2]uint32{framesCount, framesCount}
}

func (c *cache) bytes(index uint32) []byte {
	assert(index < framesCount)
	assert(len(c.data) == framesCount*PageSize)
	start := int(index) * PageSize
	return c.data[start : start+PageSize : start+PageSize]
}

// hold notes that frame index was handed out.
func (c *cache) hold(index uint32) {
	assert(index < framesCount)
	assert(c.frames[index].state != frameEmpty)
	c.frames[index].referenced = true
	if c.recent[0] != index {
		c.recent[1], c.recent[0] = c.recent[0], index
	}
}

// reuse returns an empty frame, writing out the page of one if need be: the
// first the hand comes to that was not used since it last passed.
func (c *cache) reuse() (uint32, error) {
	// Each pass clears what it skips, so the second finds a frame.
	for range 3 * framesCount {
		assert(c.hand < framesCount)
		index := c.hand
		c.hand = (c.hand + 1) % framesCount
		f := &c.frames[index]
		if index == c.recent[0] || index == c.recent[1] {
			continue
		}
		if f.state != frameEmpty && f.referenced {
			f.referenced = false
			continue
		}
		if f.state == frameDirty {
			if err := c.write(index); err != nil {
				return 0, err
			}
		}
		if f.state != frameEmpty {
			delete(c.index, f.page)
			f.state = frameEmpty
		}
		assert(len(c.index) < framesCount)
		return index, nil
	}
	panic("no frame to reuse")
}

// fetch returns the page, which has stamp, reading and checking it if no
// frame holds it.
func (c *cache) fetch(page uint32, stamp uint64) ([]byte, error) {
	assert(page >= pagesMeta)
	if index, held := c.index[page]; held {
		assert(c.frames[index].page == page)
		c.hold(index)
		p := c.bytes(index)
		assert(pageNumber(p) == page)
		if pageStamp(p) != stamp {
			return nil, corrupt("page %d has stamp %x, not %x: another transaction wrote it", page, pageStamp(p), stamp)
		}
		return p, nil
	}
	index, err := c.reuse()
	if err != nil {
		return nil, err
	}
	p := c.bytes(index)
	if n, err := c.storage.ReadAt(p, int64(page)*PageSize); n != PageSize {
		if err == nil || err == io.EOF {
			return nil, corrupt("page %d is beyond the end of the file", page)
		}
		return nil, err
	}
	if err := pageCheck(p, page, stamp); err != nil {
		return nil, err
	}
	assert(pageNumber(p) == page) // checked twice: as the page was read, and as it is kept
	c.frames[index] = frame{page: page, state: frameClean}
	c.index[page] = index
	c.hold(index)
	return p, nil
}

// take returns a frame for a page the transaction just allocated, as an
// empty branch or leaf.
func (c *cache) take(page uint32, kind, level uint8, stamp uint64) ([]byte, error) {
	assert(page >= pagesMeta)
	assert(kind == kindBranch || kind == kindLeaf)
	index, held := c.index[page]
	if !held {
		var err error
		if index, err = c.reuse(); err != nil {
			return nil, err
		}
		c.index[page] = index
	}
	c.frames[index] = frame{page: page, state: frameDirty}
	c.hold(index)
	p := c.bytes(index)
	pageInit(p, kind, level, page, stamp)
	assert(len(c.index) <= framesCount)
	return p, nil
}

// dirty notes that the transaction changed the page, which a frame holds.
func (c *cache) dirty(page uint32) {
	index, held := c.index[page]
	assert(held)
	assert(c.frames[index].page == page)
	c.frames[index].state = frameDirty
}

// write writes the page of a dirty frame to its place in the file.
func (c *cache) write(index uint32) error {
	f := &c.frames[index]
	assert(f.state == frameDirty)
	p := c.bytes(index)
	assert(pageNumber(p) == f.page)
	assert(pageStamp(p) != 0)
	pageSeal(p)
	if _, err := c.storage.WriteAt(p, int64(f.page)*PageSize); err != nil {
		return err
	}
	f.state = frameClean
	return nil
}

// flush writes every dirty page.
func (c *cache) flush() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	assert(len(c.index) <= framesCount)
	for index := range uint32(framesCount) {
		if c.frames[index].state == frameDirty {
			if err := c.write(index); err != nil {
				return err
			}
		}
	}
	return nil
}

// discard forgets a page the transaction gave back.
func (c *cache) discard(page uint32) {
	assert(page >= pagesMeta)
	if index, held := c.index[page]; held {
		assert(c.frames[index].page == page)
		delete(c.index, page)
		c.frames[index].state = frameEmpty
	}
}

// drop forgets the pages the transaction made: what they hold is not, or
// will not stay, in the file.
func (c *cache) drop(private bitset) {
	assert(len(private) > 0)
	for index := range uint32(framesCount) {
		f := &c.frames[index]
		if f.state != frameEmpty && private.get(f.page) {
			delete(c.index, f.page)
			f.state = frameEmpty
		}
	}
	assert(len(c.index) <= framesCount)
}
