package base

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/stencil-hq/ovnfs/internal/hostfile"
	"github.com/stencil-hq/ovnfs/internal/lowprio"
	"github.com/stencil-hq/ovnfs/internal/search/fsys"
	"github.com/stencil-hq/ovnfs/rules"
)

// request queues snapshot c, whose fence is set, for the next walk; its
// walked closes once that walk ended or c is dropped.
func (l *ledger) request(c *Caches) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	select {
	case <-l.closing:
		c.endWalk()
		return
	default:
	}
	l.waiting = append(l.waiting, c)
	if !l.running {
		l.running = true
		l.walkers.Add(1)
		go l.walker()
	}
}

// again queues snapshot c, which a walk served already, for one more (see
// [Caches.answer]), unless it waits for one or stopped waiting.
func (l *ledger) again(c *Caches) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	select {
	case <-l.closing:
		return
	default:
	}
	if c.dropped || slices.Contains(l.waiting, c) {
		return
	}
	l.waiting = append(l.waiting, c)
	if !l.running {
		l.running = true
		l.walkers.Add(1)
		go l.walker()
	}
}

// drop ends c's wait for a walk: it is released, or its base closes. No walk
// writes to c's directory once drop returns.
func (l *ledger) drop(c *Caches) {
	l.wmu.Lock()
	c.dropped = true
	l.waiting = slices.DeleteFunc(l.waiting, func(o *Caches) bool { return o == c })
	l.wmu.Unlock()
	select {
	case l.poke <- struct{}{}:
	default:
	}
	c.endWalk()
}

// walker runs walks while snapshots wait for one, at the lowest priority the
// OS offers.
func (l *ledger) walker() {
	defer l.walkers.Done()
	runtime.LockOSThread() // never unlocked: the demoted thread ends with the goroutine
	lowprio.Thread()
	for {
		l.wmu.Lock()
		batch := l.waiting
		l.waiting = nil
		if len(batch) == 0 {
			l.running = false
			l.wmu.Unlock()
			return
		}
		l.wmu.Unlock()
		l.walk(batch)
	}
}

// Walks of cache roots share two slots across all folders, so a burst of
// snapshots reads the folders twice at a time at most.
var walkSlots = make(chan struct{}, 2)

// walkWrite is the directories and the files to record that a walk finds
// between two transactions: the database has one writer at a time, which a
// walk is for the time of a commit only.
const walkWrite = 1 << 15

// ledgerWalk is a walk begun at s for the snapshots of batch.
type ledgerWalk struct {
	l       *ledger
	s       int64
	volume  volume
	batch   []*Caches
	live    []int64     // the fences whose rows the walk keeps
	held    *heldRecord // an earlier build's newest record of the folder, nil for none
	files   []foundFile // of the directory being listed
	found   []foundDir  // not written yet
	pending int         // the directories of found and their files
}

// walk records every file below the cache roots of the bases of batch's
// snapshots, all fenced before it begins. It ends early once every snapshot of
// batch was dropped, the ledger closes or the registry stops takes; only a
// walk that ended marks its snapshots walked.
func (l *ledger) walk(batch []*Caches) {
	whole := false
	defer func() {
		l.wmu.Lock()
		for _, c := range batch {
			if whole && !c.dropped {
				if err := os.WriteFile(filepath.Join(c.dir, walkedFile), nil, 0o600); err != nil {
					l.report(fmt.Sprintf("cache snapshot %s: %v", c.id, err))
				}
			}
		}
		l.wmu.Unlock()
		for _, c := range batch {
			c.endWalk()
		}
	}()
	for {
		if l.stopping(batch) {
			return
		}
		select {
		case walkSlots <- struct{}{}:
		case <-l.poke:
			continue
		case <-l.closing:
			return
		case <-l.stop:
			return
		}
		break
	}
	defer func() { <-walkSlots }()
	if l.db == nil {
		return
	}
	s, err := volumeNow(l.clock)
	if err != nil {
		l.report("starting a cache walk: " + err.Error())
		return
	}
	// Before the walk writes: a store opened since it last learned which
	// pages of its file it can write again would grow the file by all the
	// walk writes. The walker's own time, and nothing to do but then.
	if err := l.db.Reclaim(); err != nil {
		l.report("reading the cache ledger: " + err.Error())
		return
	}
	live, err := l.fencesLive()
	if err != nil {
		l.report("reading the cache ledger: " + err.Error())
		return
	}
	// The room of the folder's largest record: not held from walk to walk.
	defer func() { l.looked = nil }()
	w := &ledgerWalk{l: l, s: s, volume: batch[0].fence.volume, batch: batch, live: live, held: l.inherited()}
	roots, ended := l.roots(batch), true
	for _, root := range roots {
		if w.dir(root) {
			ended = false
			break
		}
	}
	// Also of a walk that ends early: the next one need not sum these again.
	err = w.write()
	if err == nil && ended {
		err = l.sweep(roots, s, w.live)
	}
	if err != nil {
		l.report("writing the cache ledger: " + err.Error())
		return
	}
	whole = ended
}

// stopping reports whether a walk for batch is to end early.
func (l *ledger) stopping(batch []*Caches) bool {
	select {
	case <-l.closing:
		return true
	case <-l.stop:
		return true
	default:
	}
	l.wmu.Lock()
	defer l.wmu.Unlock()
	for _, c := range batch {
		if !c.dropped {
			return false
		}
	}
	return true
}

// roots lists the outermost cache roots of the bases of batch's snapshots
// that are directories while every ancestor in the folder is a real one.
func (l *ledger) roots(batch []*Caches) []string {
	var all []string
	for _, c := range batch {
		b := c.owner
		for _, root := range b.fencedRoots {
			if class, _ := b.Class(root); class != rules.Cache {
				continue
			}
			if info, ok := b.folderRoot(root); ok && info.IsDir() {
				all = append(all, root)
			}
		}
	}
	slices.Sort(all)
	all = slices.Compact(all)
	out := all[:0]
	for _, root := range all {
		if len(out) == 0 || !strings.HasPrefix(root, out[len(out)-1]+"/") {
			out = append(out, root)
		}
	}
	return out
}

// dir records the files of directory p, at or below a cache root, then the
// directories in it, and reports whether the walk is to end early.
func (w *ledgerWalk) dir(p string) bool {
	if w.l.stopping(w.batch) {
		return true
	}
	dir := filepath.Join(w.l.folder, filepath.FromSlash(p))
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return false
	}
	var dirs []string
	files := w.files[:0]
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			continue
		}
		var host string // only an overlayfs needs it to tell a file's volume
		if w.volume.layers != nil {
			host = filepath.Join(dir, info.Name())
		}
		if !w.volume.holds(host, info) {
			continue
		}
		if info.IsDir() {
			dirs = append(dirs, info.Name())
			continue
		}
		e, ok := heldEntryOf(info)
		if !ok {
			continue
		}
		// A listing has the change time; only other lstat data needs the path.
		if e.ctime, err = fsys.ChangeTime("", info); err != nil {
			if e.ctime, err = fsys.ChangeTime(filepath.Join(dir, info.Name()), info); err != nil {
				continue
			}
		}
		files = append(files, foundFile{name: info.Name(), e: e})
	}
	w.files = files
	if len(p) <= ledgerPathMax {
		stop, err := w.record(p, dir, files)
		if err != nil {
			w.l.report("writing the cache ledger: " + err.Error())
		}
		if stop || err != nil {
			return true
		}
	}
	for _, name := range dirs {
		if w.dir(p + "/" + name) {
			return true
		}
	}
	return false
}

// record notes the files found in directory p, host directory dir, by name,
// for the walk's next write, and reports whether the walk is to end early. It
// sums each file but those whose newest row is the file at its change time
// now and those an earlier build's record has the sum of, and looks before
// each: one file is the most a walk reads once it is to end.
func (w *ledgerWalk) record(p, dir string, files []foundFile) (stop bool, err error) {
	id, has := w.l.look(p, files)
	if id != 0 {
		return false, w.note(foundDir{id: id}, 1)
	}
	if len(files) == 0 && !has {
		return false, nil
	}
	d := foundDir{dir: p, files: slices.Clone(files), whole: true}
	for i := range d.files {
		f := &d.files[i]
		if f.ok {
			continue
		}
		if f.e.typ != 0 {
			// A special file has no bytes to sum: opening a FIFO would wait for a writer.
			f.ok = true
			continue
		}
		if w.l.stopping(w.batch) {
			d.files, d.whole, stop = d.files[:i], false, true
			break
		}
		if sum, ok := w.held.sum(p+"/"+f.name, f.e); ok {
			f.e.sum, f.ok = sum, true
			continue
		}
		host := filepath.Join(dir, f.name)
		file, err := hostfile.Open(host)
		if err != nil {
			continue
		}
		sum, during, err := sumOf(file, f.e)
		file.Close()
		if err != nil || during != f.e.ctime {
			continue
		}
		f.e.sum, f.ok = sum, true
		ledgerSums.Add(1)
	}
	return stop, w.note(d, 1+len(d.files))
}

// note adds a directory to those of the walk's next write, which it makes
// once they come to walkWrite directories and files.
func (w *ledgerWalk) note(d foundDir, n int) error {
	w.found = append(w.found, d)
	if w.pending += n; w.pending < walkWrite {
		return nil
	}
	return w.write()
}

// write records the directories found since the last write.
func (w *ledgerWalk) write() error {
	if len(w.found) == 0 {
		return nil
	}
	err := w.l.write(w.found, w.s, w.live)
	clear(w.found)
	w.found, w.pending = w.found[:0], 0
	return err
}
