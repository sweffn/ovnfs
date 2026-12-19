package cowtree

import "math/bits"

// bitset is a bit per page.
type bitset []uint64

// word returns the word of the set with page's bit, and the bit.
func (b bitset) word(page uint32) (*uint64, uint64) {
	assert(page/64 < uint32(len(b)))
	return &b[page/64], 1 << (page % 64)
}

func (b bitset) get(page uint32) bool { word, bit := b.word(page); return *word&bit != 0 }
func (b bitset) set(page uint32)      { word, bit := b.word(page); *word |= bit }
func (b bitset) clear(page uint32)    { word, bit := b.word(page); *word &^= bit }

// allocator knows which pages a transaction may write. A page is in at most
// one of three sets: free, which no tree uses; private, which the running
// transaction took from free and alone can reach; and freed, which the
// committed tree uses and the transaction's no longer does. A freed page is
// free once the transaction has committed, and not before: until then the
// committed tree, and the Views reading it, need it as it is.
//
// The file does not say which pages are free. A file opened with a tree in
// it has none known free: free then holds only what commits since gave back,
// and the rest of what no tree uses waits for the tree to be read (see
// [DB.Reclaim]), which makes free all of it.
type allocator struct {
	free, freed, private bitset
	pagesCount           uint32 // pages the file holds; those from it on were never used
	pagesMax             uint32
	low                  uint32 // no page below it is free
	known                bool   // free is every page the committed tree does not use
}

// init is for a file of pagesCount pages, whose tree holds nothing if empty.
func (a *allocator) init(pagesMax, pagesCount uint32, empty bool) {
	assert(a.free == nil)
	assert(pagesCount >= pagesMeta)
	assert(pagesCount <= pagesMax)
	words := (pagesMax + 63) / 64
	a.free, a.freed, a.private = make(bitset, words), make(bitset, words), make(bitset, words)
	a.pagesCount, a.pagesMax, a.low = pagesCount, pagesMax, pagesMeta
	if empty {
		a.learned(true) // no page is used
	}
}

// words is the words of a set that hold a page of the file.
func (a *allocator) words() uint32 {
	assert(a.pagesCount <= a.pagesMax)
	return (a.pagesCount + 63) / 64
}

// unknown is for a committed tree that is not the one the sets were kept
// for: no page is known free.
func (a *allocator) unknown() {
	assert(a.pagesCount >= pagesMeta)
	assert(a.pagesCount <= a.pagesMax)
	clear(a.free)
	clear(a.freed)
	clear(a.private)
	a.low, a.known = pagesMeta, false
}

// use notes count pages from page on as used by the committed tree, while
// that is read to learn what is free. It notes them in freed, which is empty
// between transactions. A page the tree uses twice is damage.
func (a *allocator) use(page, count uint32) error {
	assert(count >= 1)
	assert(!a.known)
	if page < pagesMeta || count > a.pagesCount || page > a.pagesCount-count {
		return corrupt("pages %d to %d are outside the file", page, page+count-1)
	}
	for at := page; at < page+count; at++ {
		if a.freed.get(at) {
			return corrupt("page %d is used twice", at)
		}
		assert(!a.free.get(at)) // a page a commit gave back is none of the tree's
		a.freed.set(at)
	}
	return nil
}

// learned ends the reading of the tree: if it was read whole, every page it
// did not come by is free, and the file is taken to end after the last page
// it did come by. Otherwise free stays what it was.
func (a *allocator) learned(whole bool) {
	assert(!a.known)
	words, last := a.words(), uint32(pagesMeta-1)
	for word := range words {
		assert(a.private[word] == 0)
		if used := a.freed[word]; whole && used != 0 {
			last = word*64 + 63 - uint32(bits.LeadingZeros64(used))
		}
		if whole {
			a.free[word] = ^a.freed[word]
		}
		a.freed[word] = 0
	}
	if !whole {
		return
	}
	// Not the meta pages, and no page after the last one in use: the next
	// commit says the file ends there.
	assert(last < a.pagesCount)
	for page := last + 1; page < words*64; page++ {
		a.free.clear(page)
	}
	for page := range uint32(pagesMeta) {
		a.free.clear(page)
	}
	a.pagesCount, a.low, a.known = last+1, pagesMeta, true
}

// allocate returns the first of count pages in a row for the transaction to
// write: free ones if there are, and otherwise new ones at the end.
func (a *allocator) allocate(count uint32) (uint32, error) {
	assert(count >= 1)
	assert(count <= a.pagesMax)
	page, found := a.run(count)
	if !found {
		if count > a.pagesMax-a.pagesCount {
			return 0, ErrFull
		}
		page = a.pagesCount
		a.pagesCount += count
	}
	for at := page; at < page+count; at++ {
		assert(!a.private.get(at))
		assert(!a.freed.get(at))
		a.free.clear(at)
		a.private.set(at)
	}
	assert(page >= pagesMeta)
	assert(page+count <= a.pagesCount)
	return page, nil
}

// run finds count free pages in a row, the lowest there are.
func (a *allocator) run(count uint32) (page uint32, found bool) {
	assert(count >= 1)
	assert(a.low >= pagesMeta)
	assert(a.low <= a.pagesCount)
	length, first := uint32(0), a.pagesCount
	for at := a.low; at < a.pagesCount; at++ {
		if length == 0 && at%64 == 0 && a.free[at/64] == 0 {
			at += 63 // the loop adds the last
			continue
		}
		if !a.free.get(at) {
			length = 0
			continue
		}
		if first == a.pagesCount {
			first = at
		}
		if length++; length == count {
			a.low = first
			return at + 1 - count, true
		}
	}
	a.low = first
	return 0, false
}

// release gives back count pages from page on, which the transaction's tree
// used and no longer does.
func (a *allocator) release(page, count uint32) {
	assert(page >= pagesMeta)
	assert(count >= 1)
	assert(count <= a.pagesCount)
	assert(page <= a.pagesCount-count)
	for at := page; at < page+count; at++ {
		assert(!a.free.get(at))
		assert(!a.freed.get(at))
		if a.private.get(at) {
			a.private.clear(at)
			a.free.set(at)
			a.low = min(a.low, at)
		} else {
			a.freed.set(at)
		}
	}
}

// commit ends a transaction whose tree is now the committed one.
func (a *allocator) commit() {
	for word := range a.words() {
		assert(a.free[word]&a.freed[word] == 0)
		assert(a.free[word]&a.private[word] == 0)
		a.free[word] |= a.freed[word]
		a.freed[word], a.private[word] = 0, 0
	}
	a.low = pagesMeta
}

// rollback ends a transaction whose tree is dropped.
func (a *allocator) rollback() {
	for word := range a.words() {
		assert(a.free[word]&a.private[word] == 0)
		assert(a.free[word]&a.freed[word] == 0)
		a.free[word] |= a.private[word]
		a.freed[word], a.private[word] = 0, 0
	}
	a.low = pagesMeta
}
