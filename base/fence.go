package base

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/stencil-hq/ovnfs/internal/hostfile"
	"github.com/stencil-hq/ovnfs/internal/search/fsys"
	"github.com/stencil-hq/ovnfs/overlay"
)

// A checkout reads the folder's cache roots (build output, dependency trees)
// where they are. Nothing of them is copied, indexed or deleted again,
// however many files they hold and whatever the filesystem: a root costs a
// checkout what the checkout touches of it. What a checkout sees is fenced at
// the instant its cache snapshot began (see [Caches]):
//
//   - a file or symlink is there while the folder has not changed it since:
//     its change time, which content, metadata and renames move and no tool
//     sets back, is before the fence;
//   - a directory is there unless the folder made it since, where the
//     filesystem records when: entries coming and going change a directory,
//     so its change time says nothing. Once observed, its identity stays
//     even if the host removes it (see [fencedDirs]);
//   - a file the folder rewrites, replaces or removes afterwards leaves
//     the checkout, as an evicted cache entry would. It never changes there,
//     and nothing the folder makes later appears. Another name linked to a
//     file, or unlinked from it, changes no byte of it: the snapshot's record
//     of the files it showed keeps such a file in the checkout (see
//     [Caches.held]).
//
// So a host build never hands a checkout output newer than the checkout's own
// sources, which build tools that trust mtimes, such as cargo, would take for
// their own and link (#58); what a host build takes away, the checkout's
// build makes again, in its upper. Nothing invalidates a checkout either:
// every lookup asks the folder.
//
// A folder file serves its entry as it is, so the entry's identity is the
// file's inode ([ident.State]). That space numbers the state volume's inodes,
// which is why the view exists only where the folder is on that volume;
// elsewhere cache roots start empty, as on another machine. The fence keeps a
// reused inode number from naming two entries: a file made after it is not
// shown. Two names of one file (cargo links an artifact into deps/ and
// beside it) each take an identity of their own instead (see
// [Caches.lookupInfo]).

// fence is where a checkout's view of the folder's cache roots ends.
type fence struct {
	// at is the fence in Unix nanoseconds of the state volume's clock (see
	// [Caches.stamp]); 0 shows cache roots as empty directories.
	at int64
	// volume is the folder's volume, which is the state's: an entry on
	// another, such as a mount point below a cache root, is not shown.
	volume volume
}

// shows reports whether the view shows the folder's entry at host, which
// info, its lstat data, describes.
func (f fence) shows(host string, info os.FileInfo) bool {
	if !f.volume.holds(host, info) {
		return false
	}
	if info.IsDir() {
		born, known := birthTime(host, info)
		return !known || born < f.at
	}
	changed, err := fsys.ChangeTime(host, info)
	return err == nil && changed < f.at
}

// proofTTL is how long a folder directory stays proven real, as long as the
// one-second kernel attribute caches of the frontends: a directory swapped for
// a symlink is refused within that time.
const proofTTL = time.Second

// dirProofs remembers folder directories proven real together with all their
// ancestors. The lstat chain it saves dominated lookups below cache roots (on
// Windows over half of the daemon's time in a no-op cargo build).
type dirProofs struct {
	mu sync.Mutex
	at map[string]time.Time // proof time; a proof covers the directory's ancestors
}

// lowerAncestorsAreDirs reports whether every ancestor of p in the folder is a
// real directory, reusing proofs younger than [proofTTL]. Concurrent changes
// can outlive a check; this is not a containment boundary.
func (b *Base) lowerAncestorsAreDirs(p string) bool {
	now := time.Now()
	ps := &b.proofs
	ps.mu.Lock()
	// A new proof is only as fresh as the ancestor proof it extends.
	stamp := now
	var unproven []string
	for dir := path.Dir(p); dir != "." && dir != ""; dir = path.Dir(dir) {
		if at, ok := ps.at[dir]; ok && now.Sub(at) < proofTTL {
			stamp = at
			break
		}
		unproven = append(unproven, dir)
	}
	ps.mu.Unlock()
	for _, dir := range unproven {
		info, err := os.Lstat(b.lower(dir))
		if err != nil || !info.IsDir() {
			return false
		}
	}
	if len(unproven) == 0 {
		return true
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.at == nil || len(ps.at) >= 1<<16 {
		ps.at = make(map[string]time.Time)
	}
	for _, dir := range unproven {
		ps.at[dir] = stamp
	}
	return true
}

// fenced returns what serves p, at or below cache root root (index node n):
// the folder's entry with its own metadata, where the view's fence shows it.
// The root carries its Capture identity; an entry below it, the State
// identity of its inode. Without a fence a root that is a directory is
// there, empty.
func (v bottom) fenced(p, root string, n uint32) (entry, error) {
	b, f := v.b, v.c.fence
	if f.at == 0 && p != root {
		return entry{}, absent(p)
	}
	if !b.lowerAncestorsAreDirs(p) {
		return v.evicted(p)
	}
	host := b.lower(p)
	info, err := hostfile.Lstat(host)
	if err != nil {
		if os.IsNotExist(err) || isNotDir(err) {
			if f.at != 0 {
				v.c.forget(p)
			}
			return v.evicted(p)
		}
		return entry{}, inView("lstat", p, err)
	}
	if f.at == 0 && !info.IsDir() || f.at != 0 && !v.shows(p, host, info) {
		return v.evicted(p)
	}
	e := entry{host: host, folder: info, n: n, fenced: true}
	if p == root {
		e.info = hostInfo{FileInfo: info, id: captureID(n)}
		if info.IsDir() {
			v.c.seen.dirs.put(captureID(n), p, info)
		}
	} else {
		e.info = v.c.rememberFenced(p, v.c.lookupInfo(info, host, p))
	}
	return e, nil
}

// evicted leaves a previously observed directory usable without ever
// listing its replacement. Files still leave the view when evicted.
func (v bottom) evicted(p string) (entry, error) {
	if info := v.c.seen.dirs.lookup(p); info != nil {
		return entry{info: info, fenced: true}, nil
	}
	return entry{}, absent(p)
}

// shows reports whether the view shows the folder's entry that info, its lstat
// data, describes at host, at view path p below a cache root: the fence does,
// or the record does, for a file past it that is still the one it summed (see
// [Caches.held]).
func (v bottom) shows(p, host string, info os.FileInfo) bool {
	return v.c.fence.shows(host, info) || v.c.held(p, host, info, nil)
}

// fencedDir lists directory p, at or below a cache root: the folder's
// entries the view's fence shows, sorted by name.
func (v bottom) fencedDir(p, dir string) ([]os.FileInfo, error) {
	f := v.c.fence
	if f.at == 0 {
		return []os.FileInfo{}, nil
	}
	if dir == "" {
		return v.c.seen.dirs.merge(p, nil, 0), nil
	}
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) || isNotDir(err) {
			return v.c.seen.dirs.merge(p, nil, 0), nil
		}
		return nil, inView("readdir", p, err)
	}
	liveDirs := 0
	out := make([]os.FileInfo, 0, len(entries))
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			if os.IsNotExist(err) {
				continue // removed during the listing
			}
			return nil, inView("readdir", p, err)
		}
		// Darwin's stat carries everything the fence and State identity
		// need. Linux needs a path only for a directory's statx birth time
		// and a file's overlayfs layer; Windows needs it for junctions and
		// deferred file identities.
		var host string
		if runtime.GOOS == "windows" || runtime.GOOS == "linux" && info.IsDir() || f.volume.layers != nil {
			host = filepath.Join(dir, e.Name())
		}
		if info = hostfile.Linked(info, host); f.shows(host, info) {
			// Windows records only the identities a client asks for, after
			// this listing, so the count cannot prove every name is present.
			if runtime.GOOS != "windows" && info.IsDir() {
				liveDirs++
			}
			out = append(out, v.c.rememberFenced(p+"/"+info.Name(), v.c.listedInfo(info, host, p)))
			continue
		}
		if info.IsDir() {
			continue
		}
		child := p + "/" + info.Name()
		if v.c.held(child, filepath.Join(dir, e.Name()), info, nil) {
			out = append(out, v.c.rememberFenced(child, v.c.listedInfo(info, host, p)))
		}
	}
	return v.c.seen.dirs.merge(p, out, liveDirs), nil
}

// live serves p, at or below virtual local root root (index node n), straight
// from the folder without copying or fencing. The root keeps its Capture
// identity (valid on any volume); deeper entries use the folder's inode and
// show only where the folder is on the state's volume.
func (v bottom) live(p, root string, n uint32) (entry, error) {
	b, vol := v.b, v.c.fence.volume
	if p != root && vol.device == 0 || !b.lowerAncestorsAreDirs(p) {
		return entry{}, absent(p)
	}
	host := b.lower(p)
	info, err := hostfile.Lstat(host)
	if err != nil {
		return entry{}, inView("lstat", p, err)
	}
	if p != root && !vol.holds(host, info) {
		return entry{}, absent(p)
	}
	e := entry{host: host, n: n, live: true}
	if p == root {
		e.info = hostInfo{FileInfo: info, id: captureID(n)}
	} else {
		e.info = v.c.lookupInfo(info, host, p)
	}
	return e, nil
}

// liveDir lists directory p, at or below a virtual local root, straight from
// the folder without fencing, skipping entries on other volumes.
func (v bottom) liveDir(p string) ([]os.FileInfo, error) {
	vol := v.c.fence.volume
	if vol.device == 0 {
		return []os.FileInfo{}, nil
	}
	dir := v.b.lower(p)
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, inView("readdir", p, err)
	}
	out := make([]os.FileInfo, 0, len(entries))
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			if os.IsNotExist(err) {
				continue // removed during the listing
			}
			return nil, inView("readdir", p, err)
		}
		var host string
		if runtime.GOOS == "windows" || vol.layers != nil {
			host = filepath.Join(dir, e.Name())
		}
		if info = hostfile.Linked(info, host); vol.holds(host, info) {
			out = append(out, v.c.listedInfo(info, host, p))
		}
	}
	return out, nil
}

// openFenced opens the regular folder file that e, from [bottom.fenced] of
// p, describes. The folder may have changed it since that lookup: the open
// file must be the one looked up and still shown, its bytes summed through
// the descriptor itself when it is past the fence.
func (v bottom) openFenced(p string, e entry) (overlay.Content, error) {
	file, err := hostfile.Open(e.host)
	if err != nil {
		return nil, inView("open", p, err)
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(e.folder, opened) {
		file.Close()
		return nil, absent(p)
	}
	f := &fencedFile{file: file, path: p, before: v.c.fence.at}
	if !v.c.fence.shows(e.host, opened) && !v.c.held(p, e.host, opened, file) {
		file.Close()
		return nil, absent(p)
	}
	// A read past the fence is whole only as the record has the open file.
	if old, there := v.c.record(p); there && old.same(heldEntryOfOrZero(opened)) {
		f.held = &heldState{entry: old, sum: old.sum}
		at, _ := fsys.FileChangeTime(file)
		f.held.answered.Store(at)
	}
	return f, nil
}

// fencedFile is an open folder file below a cache root. Its entry leaves the
// view when the folder changes it. Once its inode crosses the fence a read
// fails with ESTALE, even if a writer restored the size and mtime, unless the
// record sums the descriptor's bytes to the file it showed (see [Caches.held]).
type fencedFile struct {
	// file is no embedded field: none of its methods may reach the content
	// past the checks below, as its WriteTo would for an io.Copy.
	file   *os.File
	path   string // in the view, for errors
	before int64  // exclusive change-time fence
	// held is set when the record holds the open file; then a read past the
	// fence may still be whole (see [heldState]).
	held *heldState
}

// heldState is what the record holds for an open file: its entry and sum, and
// the change time its reads answered at last, which concurrent reads of one
// handle share.
type heldState struct {
	entry    heldEntry
	sum      [sumSize]byte
	answered atomic.Int64
}

// Read reads at the file's offset; see [fencedFile.intact].
func (f *fencedFile) Read(p []byte) (int, error) {
	n, err := f.file.Read(p)
	if stale := f.intact(); stale != nil {
		return 0, stale
	}
	return n, err
}

// ReadAt reads at off; see [fencedFile.intact].
func (f *fencedFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.file.ReadAt(p, off)
	if stale := f.intact(); stale != nil {
		return 0, stale
	}
	return n, err
}

// Seek moves the offset of Read.
func (f *fencedFile) Seek(offset int64, whence int) (int64, error) {
	return f.file.Seek(offset, whence)
}

// Close releases the folder's file.
func (f *fencedFile) Close() error { return f.file.Close() }

// intact checks the open inode after reading or cloning, before publishing
// any bytes. An unlink that advances ctime invalidates the handle too, unless
// the record holds the file: then it is whole while it is still that entry
// with the bytes the record summed, at the change time answered last or
// summed again from this descriptor (see [Caches.held]).
func (f *fencedFile) intact() error {
	changed, err := fsys.FileChangeTime(f.file)
	if err != nil {
		return &fs.PathError{Op: "read", Path: f.path, Err: syscall.ESTALE}
	}
	if changed < f.before {
		return nil
	}
	if f.held == nil {
		return &fs.PathError{Op: "read", Path: f.path, Err: syscall.ESTALE}
	}
	if changed == f.held.answered.Load() {
		return nil
	}
	if sum, _, err := sumOf(f.file, f.held.entry); err != nil || sum != f.held.sum {
		return &fs.PathError{Op: "read", Path: f.path, Err: syscall.ESTALE}
	}
	f.held.answered.Store(changed)
	return nil
}

// inView returns err, from an operation op on the folder's entry at view path
// p, naming p instead of the host path: a missing entry reads as [absent]
// does, anything else keeps its cause.
func inView(op, p string, err error) error {
	if os.IsNotExist(err) || isNotDir(err) {
		return absent(p)
	}
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		err = pe.Err
	}
	return &fs.PathError{Op: op, Path: p, Err: err}
}
