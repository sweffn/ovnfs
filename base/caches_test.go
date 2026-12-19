package base

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stencil-hq/ovnfs/internal/hostfile"
	"github.com/stencil-hq/ovnfs/internal/ident"
	"github.com/stencil-hq/ovnfs/internal/search/fsys"
	"github.com/stencil-hq/ovnfs/overlay"
	"github.com/stencil-hq/ovnfs/source"
)

// read returns the content of p in view.
func read(t *testing.T, view overlay.Bottom, p string) string {
	t.Helper()
	f, err := view.Open(p)
	if err != nil {
		t.Fatalf("open %s: %v", p, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.NewSectionReader(f, 0, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// names lists directory p of view.
func names(t *testing.T, view overlay.Bottom, p string) []string {
	t.Helper()
	entries, err := view.ReadDir(p)
	if err != nil {
		t.Fatalf("readdir %s: %v", p, err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// gone fails the test unless view shows nothing at each of paths.
func gone(t *testing.T, view overlay.Bottom, why string, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := view.Lstat(p); !os.IsNotExist(err) {
			t.Errorf("%s: %s is in the view (%v)", why, p, err)
		}
	}
}

// TestCacheRootsAreFenced serves a cache root from the folder without copying
// it and fences it at the snapshot: an entry the folder rewrites or removes
// afterwards leaves the view instead of changing in it, nothing the folder
// adds appears, what it left alone stays, and a symlink planted in the folder
// cannot lead the view outside it. A local root is the snapshot's copy
// throughout, and a later snapshot shows the folder as it is then.
func TestCacheRootsAreFenced(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	writeTestFile(t, filepath.Join(dir, "node_modules", "kept", "k.js"), "kept")
	writeTestFile(t, filepath.Join(dir, "node_modules", "gone", "a.js"), "gone")
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=1")
	outside := t.TempDir()
	writeTestFile(t, filepath.Join(outside, "leak"), "outside")
	b, _ := createTestBase(t, repo, nil)
	first := b.TakeCaches("c1")
	first.Wait()
	old := b.Bottom(first)
	if _, err := os.Lstat(filepath.Join(first.tree, "node_modules")); !os.IsNotExist(err) {
		t.Errorf("the snapshot holds a copy of the cache root: %v", err)
	}
	for p, want := range map[string]string{"node_modules/pkg/index.js": "v1", "node_modules/kept/k.js": "kept", ".env": "SECRET=1"} {
		if got := read(t, old, p); got != want {
			t.Errorf("%s = %q, want %q", p, got, want)
		}
	}

	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v2")
	// As an installer extracting an archive does: the mtime says nothing.
	long := time.Now().Add(-24 * time.Hour)
	if err := os.Chtimes(filepath.Join(dir, "node_modules", "pkg", "index.js"), long, long); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "node_modules", "added", "x.js"), "added")
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=2")
	writeTestFile(t, filepath.Join(dir, "new-source"), "new source")
	if err := os.RemoveAll(filepath.Join(dir, "node_modules", "gone")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "node_modules", "escape")); err != nil {
		t.Fatal(err)
	}

	for p, want := range map[string]string{"node_modules/kept/k.js": "kept", ".env": "SECRET=1"} {
		if got := read(t, old, p); got != want {
			t.Errorf("%s = %q after the folder changed other entries, want %q", p, got, want)
		}
	}
	gone(t, old, "rewritten, removed or added after the fence",
		"node_modules/pkg/index.js", "node_modules/gone", "node_modules/gone/a.js", "node_modules/added/x.js",
		"node_modules/escape", "node_modules/escape/leak", "new-source")
	if got := names(t, old, "node_modules"); !slices.Contains(got, "kept") || !slices.Contains(got, "pkg") || slices.Contains(got, "gone") || slices.Contains(got, "escape") {
		t.Errorf("fenced listing = %v, want kept and pkg without gone and escape", got)
	}
	if got := names(t, old, "node_modules/pkg"); len(got) != 0 {
		t.Errorf("the rewritten file is listed: %v", got)
	}
	added := filepath.Join(dir, "node_modules", "added")
	if info, err := os.Lstat(added); err != nil {
		t.Fatal(err)
	} else if _, known := birthTime(added, info); known {
		gone(t, old, "a directory made after the fence", "node_modules/added")
	}

	second := b.TakeCaches("c2")
	view := b.Bottom(second)
	for p, want := range map[string]string{"node_modules/pkg/index.js": "v2", "node_modules/added/x.js": "added", ".env": "SECRET=2"} {
		if got := read(t, view, p); got != want {
			t.Errorf("newer snapshot: %s = %q, want %q", p, got, want)
		}
	}
	gone(t, view, "newer snapshot", "node_modules/gone/a.js")
	if _, err := view.Lstat("node_modules/escape/leak"); err == nil {
		t.Error("a symlink inside a cache root led outside the folder")
	}
	gone(t, old, "after a newer snapshot", "node_modules/pkg/index.js", "node_modules/added/x.js")
}

// A listing can hand out a directory ID without a lookup of that name.
// Its shell survives a host clean, but neither old nor new files do.
func TestFencedDirectoryFromListing(t *testing.T) {
	repo, dir := repository(t)
	root := filepath.Join(dir, "node_modules")
	for _, name := range []string{"a", "m", "z"} {
		writeTestFile(t, filepath.Join(root, name, "old"), "old")
	}
	b, _ := createTestBase(t, repo, nil)
	view := b.Bottom(b.TakeCaches("c1"))
	entries, err := view.ReadDir("node_modules")
	if err != nil {
		t.Fatal(err)
	}
	var id ident.ID
	for _, info := range entries {
		if info.Name() == "m" {
			id, _ = ident.Of(info)
		}
	}
	if id == 0 {
		t.Fatal("listing did not identify m")
	}
	if err := os.RemoveAll(filepath.Join(root, "m")); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(root, "m", "new"), "new")
	if p, ok := view.Locate(id); !ok || p != "node_modules/m" {
		t.Fatalf("evicted directory resolves to %q, %v", p, ok)
	}
	if got := names(t, view, "node_modules"); !slices.Equal(got, []string{"a", "m", "z"}) {
		t.Fatalf("directory listing after eviction: %v", got)
	}
	if got := names(t, view, "node_modules/m"); len(got) != 0 {
		t.Fatalf("evicted directory lists %v", got)
	}
	gone(t, view, "host rebuilt the directory", "node_modules/m/old", "node_modules/m/new")
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if got := names(t, view, "node_modules"); !slices.Contains(got, "m") {
		t.Fatalf("root lost an observed subdirectory: %v", got)
	}
}

// TestFencedFileNeverChangesUnderAReader fails the reads of an open cache
// file after a same-size rewrite with a restored mtime. A replacement can
// invalidate the old descriptor but can never feed it new bytes.
func TestFencedFileNeverChangesUnderAReader(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "target", "rewritten"), "old content")
	writeTestFile(t, filepath.Join(dir, "target", "replaced"), "old content")
	b, _ := createTestBase(t, repo, nil)
	view := b.Bottom(b.TakeCaches("c1"))
	rewritten, err := view.Open("target/rewritten")
	if err != nil {
		t.Fatal(err)
	}
	defer rewritten.Close()
	replaced, err := view.Open("target/replaced")
	if err != nil {
		t.Fatal(err)
	}
	defer replaced.Close()

	p := filepath.Join(dir, "target", "rewritten")
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, p, "new content")
	if err := os.Chtimes(p, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "target", "replaced.tmp"), "new")
	if err := hostfile.Rename(filepath.Join(dir, "target", "replaced.tmp"), filepath.Join(dir, "target", "replaced")); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 64)
	if n, err := rewritten.ReadAt(buf, 0); !errors.Is(err, syscall.ESTALE) {
		t.Errorf("read of a file rewritten in place = %q, %v; want ESTALE", buf[:n], err)
	}
	if n, err := replaced.ReadAt(buf, 0); !errors.Is(err, syscall.ESTALE) && (string(buf[:n]) != "old content" || (err != nil && err != io.EOF)) {
		t.Errorf("read of a replaced file = %q, %v; want the opened bytes or ESTALE", buf[:n], err)
	}
	gone(t, view, "changed after the fence", "target/rewritten", "target/replaced", "target/replaced.tmp")
}

// TestFencedFileStaysWhenTheFolderRelinks keeps a cache-root file in the
// view while the folder only links another name to it or unlinks one: read
// before the link or never read, through an open handle, in listings, and
// after a restart from the snapshot's kept record (t27557; a package tree is
// hard-linked, so a backup or a removed worktree moves every change time).
// Nothing else changes: a file made after the fence stays out, a replaced or
// rewritten file leaves, and a link count that returns to the last one
// answered before the view looks again explains nothing.
func TestFencedFileStaysWhenTheFolderRelinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows stat carries no link count")
	}
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	for _, name := range []string{"index.js", "never-read.js", "net.js", "replaced.js", "both.js", "stored.js", "rewritten.js"} {
		writeTestFile(t, filepath.Join(pkg, name), "v1")
	}
	links := filepath.Join(dir, "links")
	writeTestFile(t, filepath.Join(links, ".keep"), "")
	b, config := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	<-c.walked
	c.Wait()
	view := b.Bottom(c)
	if got := read(t, view, "node_modules/pkg/index.js"); got != "v1" {
		t.Fatalf("index.js before the link = %q", got)
	}
	handle, err := view.Open("node_modules/pkg/net.js")
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()

	for _, name := range []string{"index.js", "never-read.js", "net.js"} {
		if err := os.Link(filepath.Join(pkg, name), filepath.Join(links, name)); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 8)
	if n, err := handle.ReadAt(buf, 0); string(buf[:n]) != "v1" || err != io.EOF {
		t.Errorf("read of a file linked to after the open = %q, %v; want v1, EOF", buf[:n], err)
	}
	for _, name := range []string{"index.js", "never-read.js", "net.js"} {
		if got := read(t, view, "node_modules/pkg/"+name); got != "v1" {
			t.Errorf("%s after the folder linked another name to it = %q, want v1", name, got)
		}
	}

	// The other name goes again: the count differs from the one answered last.
	if err := os.Remove(filepath.Join(links, "index.js")); err != nil {
		t.Fatal(err)
	}
	if got := read(t, view, "node_modules/pkg/index.js"); got != "v1" {
		t.Errorf("index.js after the other name was unlinked = %q, want v1", got)
	}
	writeTestFile(t, filepath.Join(pkg, "added.js"), "added")
	writeTestFile(t, filepath.Join(pkg, "replaced.tmp"), "v2")
	if err := hostfile.Rename(filepath.Join(pkg, "replaced.tmp"), filepath.Join(pkg, "replaced.js")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(pkg, "both.js"), filepath.Join(links, "both.js")); err != nil {
		t.Fatal(err)
	}
	// A rewrite in place that restores the size and mtime, with a link change
	// beside it, still leaves the view: the bytes are not the ones the snapshot summed.
	inPlace := filepath.Join(pkg, "rewritten.js")
	info, err := os.Stat(inPlace)
	if err != nil {
		t.Fatal(err)
	}
	stamp := info.ModTime()
	if err := os.WriteFile(inPlace, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := hostfile.Lchtimes(inPlace, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(inPlace, filepath.Join(links, "rewritten.js")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"index.js", "never-read.js", "net.js", "both.js"} {
		if got := names(t, view, "node_modules/pkg"); !slices.Contains(got, name) {
			t.Errorf("listing after the links lacks %s: %v", name, got)
		}
	}
	// The other name goes again before the view ever looked: the bytes are the same.
	if err := os.Remove(filepath.Join(links, "both.js")); err != nil {
		t.Fatal(err)
	}
	if got := read(t, view, "node_modules/pkg/both.js"); got != "v1" {
		t.Errorf("both.js, linked and unlinked again before the view looked = %q, want v1", got)
	}
	gone(t, view, "added, replaced, or rewritten in place with the size and mtime restored",
		"node_modules/pkg/added.js", "node_modules/pkg/replaced.js", "node_modules/pkg/replaced.tmp", "node_modules/pkg/rewritten.js")
	if got := names(t, view, "node_modules/pkg"); slices.Contains(got, "added.js") || slices.Contains(got, "rewritten.js") || slices.Contains(got, "replaced.js") {
		t.Errorf("listing shows an added, replaced or rewritten file: %v", got)
	}

	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = Open(config, b.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	view = b.Bottom(b.OpenCaches("c1"))
	if err := os.Link(filepath.Join(pkg, "stored.js"), filepath.Join(links, "stored.js")); err != nil {
		t.Fatal(err)
	}
	if got := read(t, view, "node_modules/pkg/stored.js"); got != "v1" {
		t.Errorf("stored.js, linked after a restart and never read before it = %q, want v1", got)
	}
}

// TestFencedFileReadsOnAcrossARelink reads a held cache-root file in order
// while the folder links another name to it: the sum the record takes past
// the fence must not move the reader's offset, or the copy ends early.
func TestFencedFileReadsOnAcrossARelink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows stat carries no link count")
	}
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	writeTestFile(t, filepath.Join(pkg, "index.js"), "0123456789")
	links := filepath.Join(dir, "links")
	writeTestFile(t, filepath.Join(links, ".keep"), "")
	b, _ := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	<-c.walked
	c.Wait()
	handle, err := b.Bottom(c).Open("node_modules/pkg/index.js")
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	buf := make([]byte, 4)
	n, err := handle.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	got := slices.Clone(buf[:n])
	if err := os.Link(filepath.Join(pkg, "index.js"), filepath.Join(links, "index.js")); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(iotest.OneByteReader(handle))
	if err != nil {
		t.Fatal(err)
	}
	if got = append(got, rest...); string(got) != "0123456789" {
		t.Errorf("read in order across a link change = %q, want 0123456789", got)
	}
}

// TestWalkReusesUnchangedSums sums only what changed since the ledger last
// saw it: a second snapshot's walk reads the file relinked and the one touched
// since the first walk, and none of the others, and a second base on the
// same folder, sharing the ledger, reads none at all. Both snapshots then
// hold the relinked file at their own fence.
func TestWalkReusesUnchangedSums(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows stat carries no link count")
	}
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	for _, name := range []string{"same.js", "linked.js", "touched.js"} {
		writeTestFile(t, filepath.Join(pkg, name), "v1")
	}
	links := filepath.Join(dir, "links")
	writeTestFile(t, filepath.Join(links, ".keep"), "")
	ledgers := filepath.Join(t.TempDir(), "held")
	shared := func(c *Config, _ *source.Options) { c.LedgerDir = ledgers }
	b, _ := createTestBase(t, repo, shared)
	before := ledgerSums.Load()
	first := b.TakeCaches("c1")
	<-first.walked
	if n := ledgerSums.Load() - before; n != 3 {
		t.Errorf("first walk summed %d files, want 3", n)
	}
	if err := os.Link(filepath.Join(pkg, "linked.js"), filepath.Join(links, "linked.js")); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(filepath.Join(pkg, "touched.js"), later, later); err != nil {
		t.Fatal(err)
	}
	before = ledgerSums.Load()
	second := b.TakeCaches("c2")
	<-second.walked
	if n := ledgerSums.Load() - before; n != 2 {
		t.Errorf("second walk summed %d files, want the relinked and the touched one", n)
	}
	other, _ := createTestBase(t, repo, shared)
	before = ledgerSums.Load()
	third := other.TakeCaches("c3")
	<-third.walked
	if n := ledgerSums.Load() - before; n != 0 {
		t.Errorf("a walk for another base on the folder summed %d files, want none", n)
	}
	for _, c := range []*Caches{first, second, third} {
		view := c.owner.Bottom(c)
		if got := read(t, view, "node_modules/pkg/linked.js"); got != "v1" {
			t.Errorf("snapshot %s: linked.js = %q, want v1", c.id, got)
		}
	}
}

// TestSnapshotOfAnEarlierBuildKeepsItsRecord reopens a snapshot as a build
// before the ledger left it, with the record of what its walk summed. The
// snapshot still shows a file another name was linked to since its fence,
// and not one rewritten in place since, with its size and mtime as they
// were. The ledger's first walk reads only what the record cannot vouch for:
// those two, a file the record has as another file, and one it lacks.
func TestSnapshotOfAnEarlierBuildKeepsItsRecord(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows stat carries no inode")
	}
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	names := []string{"same.js", "a<b \"c\".js", "relinked.js", "rewritten.js", "other.js", "unrecorded.js"}
	for _, name := range names {
		writeTestFile(t, filepath.Join(pkg, name), "v1 "+name)
	}
	ledgers := filepath.Join(t.TempDir(), "held")
	first, config := createTestBase(t, repo, func(c *Config, _ *source.Options) { c.LedgerDir = ledgers })
	taken := first.TakeCaches("c1")
	<-taken.walked
	fence, snapshot := taken.fence.at, taken.dir
	// What the earlier build's walk recorded, and the state it left.
	sums := make(map[string][sumSize]byte)
	var record []byte
	for _, name := range names {
		row, ok := taken.record("node_modules/pkg/" + name)
		if !ok {
			t.Fatalf("the walk left no row of %s", name)
		}
		sums[name] = row.sum
		switch name {
		case "unrecorded.js":
			continue
		case "other.js":
			row.ino, row.sum = row.ino+1, [sumSize]byte{1}
		}
		line, err := json.Marshal(heldLine{Path: "node_modules/pkg/" + name, Ino: row.ino, Size: row.size, Mtime: row.mtime, Type: row.typ, Sum: hex.EncodeToString(row.sum[:])})
		if err != nil {
			t.Fatal(err)
		}
		record = append(append(record, line...), '\n')
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(ledgers); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(snapshot, walkedFile)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshot, heldFile), record, 0o600); err != nil {
		t.Fatal(err)
	}
	rewritten := filepath.Join(pkg, "rewritten.js")
	info, err := os.Lstat(rewritten)
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, rewritten, "v2 rewritten.js")
	if err := os.Chtimes(rewritten, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(pkg, "relinked.js"), filepath.Join(dir, "another-name")); err != nil {
		t.Fatal(err)
	}

	b, err := Open(config, first.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	before := ledgerSums.Load()
	c := b.OpenCaches("c1")
	<-c.walked
	if n := ledgerSums.Load() - before; n != 4 {
		t.Errorf("the walk read %d files, want 4: the relinked one, the rewritten one, the one the record has as another file and the one it lacks", n)
	}
	if c.fence.at != fence {
		t.Fatalf("the snapshot reopened fenced at %d, taken at %d", c.fence.at, fence)
	}
	view := b.Bottom(c)
	for _, name := range names {
		if name == "rewritten.js" {
			continue
		}
		if got := read(t, view, "node_modules/pkg/"+name); got != "v1 "+name {
			t.Errorf("%s = %q through the snapshot", name, got)
		}
		if row, ok := c.record("node_modules/pkg/" + name); !ok || row.sum != sums[name] {
			t.Errorf("%s: recorded as %x, %v, want the sum of its bytes %x", name, row.sum, ok, sums[name])
		}
	}
	gone(t, view, "rewritten in place past the fence", "node_modules/pkg/rewritten.js")
	// The next snapshot shows the rewritten file, by a sum of its bytes now.
	next := b.TakeCaches("c2")
	<-next.walked
	if row, ok := next.record("node_modules/pkg/rewritten.js"); !ok || row.sum == sums["rewritten.js"] {
		t.Errorf("rewritten.js: row %x, %v, want a sum of its new bytes, not %x", row.sum, ok, sums["rewritten.js"])
	}
	if got := read(t, b.Bottom(next), "node_modules/pkg/rewritten.js"); got != "v2 rewritten.js" {
		t.Errorf("rewritten.js = %q", got)
	}
	// The record goes with the snapshot's directory.
	if err := os.RemoveAll(b.ReleaseCaches("c1")); err != nil {
		t.Fatal(err)
	}
}

// TestReadsOfAFolderRelinkedAtLargeAskForAWalk links another name to more
// files than a snapshot remembers answers for, with no snapshot taken since:
// a read sums each once, the snapshot has the ledger walk again, and after
// that walk no read sums a file, where each would read all of its file again.
func TestReadsOfAFolderRelinkedAtLargeAskForAWalk(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows stat carries no link count")
	}
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	links := filepath.Join(dir, "links")
	writeTestFile(t, filepath.Join(links, ".keep"), "")
	names := make([]string, answersKept+50)
	for i := range names {
		names[i] = fmt.Sprintf("f%04d.js", i)
		writeTestFile(t, filepath.Join(pkg, names[i]), "v1")
	}
	b, _ := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	<-c.walked
	c.Wait()
	for _, name := range names {
		if err := os.Link(filepath.Join(pkg, name), filepath.Join(links, name)); err != nil {
			t.Fatal(err)
		}
	}
	view := b.Bottom(c)
	readAll := func() {
		t.Helper()
		for _, name := range names {
			if got := read(t, view, "node_modules/pkg/"+name); got != "v1" {
				t.Fatalf("%s after the folder linked another name to it = %q, want v1", name, got)
			}
		}
	}
	walked := ledgerSums.Load()
	readAll()
	walking := func() bool {
		c.ledger.wmu.Lock()
		defer c.ledger.wmu.Unlock()
		return c.ledger.running
	}
	for deadline := time.Now().Add(30 * time.Second); ledgerSums.Load()-walked < int64(len(names)) || walking(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("a walk summed %d of the %d relinked files", ledgerSums.Load()-walked, len(names))
		}
	}
	before := heldReads.Load()
	readAll()
	if n := heldReads.Load() - before; n != 0 {
		t.Errorf("reads after the walk summed %d files, want none", n)
	}
}

// TestRetakeDropsTheEarlierRecord takes a snapshot again under a new fence
// without the mark of its earlier walk: rows that walk saw tell nothing of the
// new fence, so the snapshot waits for a walk begun past it.
func TestRetakeDropsTheEarlierRecord(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	b, config := createTestBase(t, repo, nil)
	id := VirtualCachesPrefix + "000000000001"
	<-b.TakeCaches(id).walked
	walked := filepath.Join(config.StateDir, cachesDir, id, walkedFile)
	if _, err := os.Stat(walked); err != nil {
		t.Fatalf("walk left no mark: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Unfenced, the snapshot is taken again when it is next opened.
	if err := os.Remove(filepath.Join(config.StateDir, cachesDir, id, fenceFile)); err != nil {
		t.Fatal(err)
	}
	for range cap(walkSlots) {
		walkSlots <- struct{}{}
	}
	defer func() {
		for range cap(walkSlots) {
			<-walkSlots
		}
	}()
	reopened, err := Open(config, b.Meta())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if c := reopened.OpenCaches(id); c.fence.at == 0 {
		t.Fatal("the unfenced snapshot was not taken again")
	}
	if _, err := os.Stat(walked); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("mark of the earlier walk after the snapshot was taken again: %v", err)
	}
}

// TestCacheRootsOnAnotherVolume starts cache roots empty and copies local
// roots where the folder is not on the state's volume, whose inodes are the
// only ones a view can name.
func TestCacheRootsOnAnotherVolume(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=1")
	b, _ := createTestBase(t, repo, nil)
	c := b.newCaches("c1")
	c.fence = fence{}
	b.serve(c)
	c.take(b)
	view := b.Bottom(c)
	if info, err := view.Lstat("node_modules"); err != nil || !info.IsDir() {
		t.Errorf("cache root = %v, %v; want an empty directory", info, err)
	}
	if got := names(t, view, "node_modules"); len(got) != 0 {
		t.Errorf("cache root = %v, want empty", got)
	}
	gone(t, view, "another volume", "node_modules/pkg", "node_modules/pkg/index.js")
	if got := read(t, view, ".env"); got != "SECRET=1" {
		t.Errorf("local root = %q, want a copy", got)
	}
}

// An incomplete snapshot lists even non-directory roots while every directory
// slot is busy. Either kind of shutdown releases its waiter without recording
// a completed tree; a later open must copy the directory, not serve it empty.
func TestLocalDirectoryTakeQueue(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, ".aws", "item"), "local")
	writeTestFile(t, filepath.Join(dir, ".env"), "local file")
	writeTestFile(t, filepath.Join(dir, "node_modules", "item"), "cache")

	b, config := createTestBase(t, repo, nil)
	other, _ := createTestBase(t, repo, nil)
	stop := make(chan struct{})
	other.config.StopTakes = stop
	for range cap(takeSlots) {
		takeSlots <- struct{}{}
	}
	release := sync.OnceFunc(func() {
		for range cap(takeSlots) {
			<-takeSlots
		}
	})
	defer release()

	promptly := func(what string, f func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s waited for a directory-copy slot", what)
		}
	}
	c, second := b.OpenCaches("c1"), other.OpenCaches("c2")
	promptly("parent listing", func() error {
		infos, err := b.Bottom(c).ReadDir("")
		if err != nil {
			return err
		}
		for _, name := range []string{".aws", ".env", "node_modules"} {
			if !slices.ContainsFunc(infos, func(i os.FileInfo) bool { return i.Name() == name }) {
				return fmt.Errorf("missing %s", name)
			}
		}
		return nil
	})
	promptly("second root listing", func() error { <-second.listed; return nil })
	promptly("base close", b.Close)
	close(stop)
	promptly("registry stop", func() error { second.Wait(); return nil })
	for _, take := range []*Caches{c, second} {
		if _, err := os.Stat(filepath.Join(take.dir, rootsFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("queued snapshot marked complete: %v", err)
		}
	}

	release()
	reopened, err := Open(config, b.Meta())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	retaken := reopened.OpenCaches("c1")
	if got := read(t, reopened.Bottom(retaken), ".aws/item"); got != "local" {
		t.Errorf("retaken local directory: %q", got)
	}
	if _, err := os.Stat(filepath.Join(retaken.tree, "node_modules")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a fenced cache root was copied: %v", err)
	}
}

// TestCacheWalkQueue reads the cache roots for no more snapshots at once than
// there are walk slots, however many are taken together: a queued walk waits,
// and starts once a slot is free. A base's close releases its queued walks.
func TestCacheWalkQueue(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	b, _ := createTestBase(t, repo, nil)
	closed, _ := createTestBase(t, repo, nil)
	for range cap(walkSlots) {
		walkSlots <- struct{}{}
	}
	release := sync.OnceFunc(func() {
		for range cap(walkSlots) {
			<-walkSlots
		}
	})
	defer release()

	var taken []*Caches
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := range 3 {
		wg.Go(func() {
			c := b.TakeCaches(fmt.Sprintf("c%d", i))
			mu.Lock()
			taken = append(taken, c)
			mu.Unlock()
		})
	}
	wg.Wait()
	queued := closed.TakeCaches("q")
	time.Sleep(50 * time.Millisecond)
	for _, c := range taken {
		select {
		case <-c.walked:
			t.Fatalf("snapshot %s walked while every walk slot was busy", c.id)
		default:
		}
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	<-queued.walked
	release()
	for _, c := range taken {
		select {
		case <-c.walked:
		case <-time.After(5 * time.Second):
			t.Fatalf("snapshot %s never walked once the slots were free", c.id)
		}
		// A Windows stat carries no inode, so a walk there holds no records.
		if _, ok := c.record("node_modules/pkg/index.js"); !ok && runtime.GOOS != "windows" {
			t.Errorf("snapshot %s holds no record of a file its fence showed", c.id)
		}
	}
}

// TestReleasedSnapshotStopsItsWalk ends the walk of a snapshot the base stops
// serving, here one still queued for a walk slot: the release returns at
// once, and no mark is left in the directory the caller takes over.
func TestReleasedSnapshotStopsItsWalk(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	b, _ := createTestBase(t, repo, nil)
	for range cap(walkSlots) {
		walkSlots <- struct{}{}
	}
	defer func() {
		for range cap(walkSlots) {
			<-walkSlots
		}
	}()
	c := b.TakeCaches("c1")
	released := make(chan string, 1)
	go func() { released <- b.ReleaseCaches("c1") }()
	var gone string
	select {
	case gone = <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("release waited for a walk slot")
	}
	select {
	case <-c.walked:
	default:
		t.Fatal("the walk of a released snapshot runs on")
	}
	if _, err := os.Stat(filepath.Join(gone, walkedFile)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a released snapshot was marked walked: %v", err)
	}
}

// TestCacheSnapshotsReopenAndRemove keeps a complete snapshot with its fence
// across a restart, takes an incomplete one again with a new fence, serves
// nothing of a local root once its base is closed and releases snapshots for
// removal on request.
func TestCacheSnapshotsReopenAndRemove(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=1")
	writeTestFile(t, filepath.Join(dir, "target", "out"), "one")
	first, config := createTestBase(t, repo, nil)
	first.TakeCaches("c1").Wait()
	first.TakeCaches("c2").Wait()
	if got := read(t, first.Bottom(first.OpenCaches("c1")), ".env"); got != "SECRET=1" {
		t.Errorf("snapshot served again = %q", got)
	}
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=2")
	writeTestFile(t, filepath.Join(dir, "target", "out"), "two")
	if err := os.Remove(filepath.Join(config.StateDir, cachesDir, "c2", rootsFile)); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Bottom(first.OpenCaches("c1")).Lstat(".env"); !os.IsNotExist(err) {
		t.Errorf("a closed base's snapshot still serves: %v", err)
	}
	b, err := Open(config, first.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	reopened := b.Bottom(b.OpenCaches("c1"))
	if got := read(t, reopened, ".env"); got != "SECRET=1" {
		t.Errorf("reopened snapshot = %q, want its own SECRET=1", got)
	}
	gone(t, reopened, "reopened snapshot, rewritten after its fence", "target/out")
	retaken := b.Bottom(b.OpenCaches("c2"))
	if got := read(t, retaken, ".env"); got != "SECRET=2" {
		t.Errorf("reopened incomplete snapshot = %q, want it taken again", got)
	}
	if got := read(t, retaken, "target/out"); got != "two" {
		t.Errorf("reopened incomplete snapshot: target/out = %q, want the folder's at the new fence", got)
	}
	// Released, nothing of the snapshot is held open, so its directory can go.
	if err := os.RemoveAll(b.ReleaseCaches("c1")); err != nil {
		t.Fatal(err)
	}
	if ids, err := b.CachesIDs(); err != nil || !slices.Equal(ids, []string{"c2"}) {
		t.Fatalf("snapshots after removal = %v, %v", ids, err)
	}
}

// TestSnapshotWithoutFenceFileIsFencedWhenComplete reopens a snapshot of a
// build that cloned cache roots into it, which wrote no fence: the checkouts
// reading it see the folder's cache roots as of the snapshot's completion,
// not as of the restart.
func TestSnapshotWithoutFenceFileIsFencedWhenComplete(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "target", "kept"), "kept")
	writeTestFile(t, filepath.Join(dir, "target", "out"), "one")
	first, config := createTestBase(t, repo, nil)
	first.TakeCaches("c1").Wait()
	if err := os.Remove(filepath.Join(config.StateDir, cachesDir, "c1", fenceFile)); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "target", "out"), "two")
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := Open(config, first.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	view := b.Bottom(b.OpenCaches("c1"))
	if got := read(t, view, "target/kept"); got != "kept" {
		t.Errorf("target/kept = %q, want the folder's", got)
	}
	gone(t, view, "rewritten after the snapshot was complete", "target/out")
}

// TestBaseIdentities gives captured entries and roots their Capture identity,
// served from the folder or the capture alike, and the folder's entries below
// a cache root the State identity of their inode; Locate maps each back to
// its path.
func TestBaseIdentities(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, ".env"), "local")
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	b, _ := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	c.Wait()
	view := b.Bottom(c).(bottom)
	writeTestFile(t, filepath.Join(dir, "source.txt"), "changed, served from the capture")
	for _, p := range []string{"", "src", "src/nested.txt", "source.txt", "node_modules"} {
		info, err := view.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		id, ok := ident.Of(info)
		n, _ := b.index.lookup(p)
		if !ok || id != captureID(n) {
			t.Errorf("%q: identity %v, want Capture %d", p, id, n)
		}
		if got, ok := view.Locate(id); !ok || got != p {
			t.Errorf("locate %v = %q, %v; want %q", id, got, ok, p)
		}
	}
	for _, p := range []string{".env", "node_modules/pkg", "node_modules/pkg/index.js"} {
		// Query the ID from the listing first, as WinFsp does. It must
		// resolve before a client makes a separate lookup of the name.
		entries, err := view.ReadDir(path.Dir(p))
		if err != nil {
			t.Fatal(err)
		}
		name := path.Base(p)
		at := slices.IndexFunc(entries, func(info os.FileInfo) bool { return info.Name() == name })
		if at < 0 {
			t.Fatalf("missing %s in listing", p)
		}
		root := dir
		if p == ".env" {
			root = c.tree
		}
		host, err := os.Lstat(filepath.Join(root, filepath.FromSlash(p)))
		if err != nil {
			t.Fatal(err)
		}
		_, ino, err := fileIdentity(host, root, p)
		if err != nil {
			t.Fatal(err)
		}
		if isNTFS(root) {
			ino = ident.NTFSRecord(ino)
		}
		want, fits := ident.New(ident.State, ino)
		if c.goesByPath(host) {
			want, fits = ident.Named(pathHash(p)), true
		}
		listed, ok := ident.Of(entries[at])
		if ok != fits || listed != want {
			t.Fatalf("listed %s has identity %v, %v; want %v, %v", p, listed, ok, want, fits)
		}
		if fits {
			if got, ok := view.Locate(listed); !ok || got != p {
				t.Fatalf("listed %s resolves to %q, %v", p, got, ok)
			}
		}
		info, err := view.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if id, ok := ident.Of(info); ok != fits || id != want {
			t.Errorf("%s: lookup identity %v, %v; want %v, %v", p, id, ok, want, fits)
		}
	}
	hidden, _ := ident.New(ident.Capture, uint64(b.index.nodes))
	if _, ok := view.Locate(hidden); ok {
		t.Error("an identity beyond the capture was located")
	}
}

// A handle READDIR issues for each name of a hard-linked cache file resolves
// after an overlay rename, without a client first looking the name up, and
// stays that name's: removing one name leaves the other's handle resolving.
func TestLocateListedCacheHardlinkAfterWhiteout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows stat reports no link count, so hard-linked names share their inode's identity")
	}
	repo, dir := repository(t)
	a := filepath.Join(dir, "target", "deps", "a")
	writeTestFile(t, a, "artifact")
	if err := os.Link(a, filepath.Join(filepath.Dir(a), "b")); err != nil {
		t.Skipf("cannot create a hard link: %v", err)
	}
	b, _ := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	c.Wait()
	view := b.Bottom(c)
	f, err := overlay.New(t.TempDir(), nil, view, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Rename("target", "moved"); err != nil {
		t.Fatal(err)
	}
	items, err := f.ReadDir("moved/deps")
	if err != nil || len(items) != 2 {
		t.Fatalf("ReadDir = %v, %v", items, err)
	}
	ids := map[string]ident.ID{}
	for _, item := range items {
		id, ok := ident.Of(item)
		if !ok {
			t.Fatalf("listed %s has no identity", item.Name())
		}
		ids["moved/deps/"+item.Name()] = id
	}
	if ids["moved/deps/a"] == ids["moved/deps/b"] {
		t.Fatalf("two names share handle %v", ids["moved/deps/a"])
	}
	for p, id := range ids {
		if got, ok := f.Locate(id); !ok || got != p {
			t.Fatalf("listed handle of %s resolves to %q, %v", p, got, ok)
		}
	}
	if err := f.Remove("moved/deps/a"); err != nil {
		t.Fatal(err)
	}
	if p, ok := f.Locate(ids["moved/deps/a"]); ok {
		t.Fatalf("a removed name's handle resolves to %s", p)
	}
	if p, ok := f.Locate(ids["moved/deps/b"]); !ok || p != "moved/deps/b" {
		t.Fatalf("the other name's handle resolves to %q, %v", p, ok)
	}
}

// TestLinksIntoTheFolderAreRelative serves the absolute target of a link
// below a cache root, when it lies inside the folder, relative to the link, so
// a checkout's link names the checkout's copy; targets outside the folder and
// relative ones stay as stored.
func TestLinksIntoTheFolderAreRelative(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "node_modules", "pkg", "index.js"), "v1")
	b, _ := createTestBase(t, repo, nil)
	outside := t.TempDir()
	for link, target := range map[string]string{
		"node_modules/@x/src":  filepath.Join(b.Meta().Dir, "src"),
		"node_modules/root":    b.Meta().Dir,
		"node_modules/escape":  outside,
		"node_modules/sibling": "pkg",
	} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, link)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, filepath.FromSlash(link))); err != nil {
			t.Fatal(err)
		}
	}
	view := b.Bottom(b.TakeCaches("c1"))
	for link, want := range map[string]string{
		"node_modules/@x/src":  "../../src",
		"node_modules/root":    "..",
		"node_modules/escape":  filepath.ToSlash(outside),
		"node_modules/sibling": "pkg",
	} {
		if got, err := view.Readlink(link); err != nil || got != want {
			t.Errorf("readlink %s = %q, %v; want %q", link, got, err, want)
		}
	}
}

// TestVirtualLocalForwardsLive checks virtual local snapshots (cv_ prefix):
// reads forward straight to the folder without copying or fencing, open files
// keep reading across host edits, standalone local files work even without a
// shared volume, and local-only bases write no cache snapshot directory.
func TestVirtualLocalForwardsLive(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=1")
	writeTestFile(t, filepath.Join(dir, "local", "item"), "v1")
	outside := t.TempDir()
	writeTestFile(t, filepath.Join(outside, "leak"), "outside")
	b, _ := createTestBase(t, repo, func(_ *Config, o *source.Options) {
		prepend(t, o, "local dir & local")
	})
	c := b.TakeCaches(VirtualCachesPrefix + "1")
	c.Wait()
	if ids, err := b.CachesIDs(); err != nil || len(ids) != 0 {
		t.Fatalf("virtual local-only base created snapshot dirs: %v, %v", ids, err)
	}
	view := b.Bottom(c)
	openFile, err := view.Open(".env")
	if err != nil {
		t.Fatal(err)
	}
	defer openFile.Close()

	// Host edits apply live instead of vanishing behind a fence.
	writeTestFile(t, filepath.Join(dir, ".env"), "SECRET=2")
	writeTestFile(t, filepath.Join(dir, "local", "item"), "v2")
	writeTestFile(t, filepath.Join(dir, "local", "added"), "new")
	if err := os.Symlink(outside, filepath.Join(dir, "local", "escape")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32)
	if n, err := openFile.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) || string(buf[:n]) != "SECRET=2" {
		t.Errorf("open virtual local file after host rewrite = %q, %v; want live bytes without ESTALE", buf[:n], err)
	}
	for p, want := range map[string]string{".env": "SECRET=2", "local/item": "v2", "local/added": "new"} {
		if got := read(t, view, p); got != want {
			t.Errorf("%s = %q, want %q", p, got, want)
		}
	}
	if _, err := view.Lstat("local/escape/leak"); err == nil {
		t.Error("symlink inside virtual local root escaped folder")
	}
	for _, p := range []string{".env", "local/item"} {
		info, err := view.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		id, ok := ident.Of(info)
		if !ok {
			t.Fatalf("%s has no identity", p)
		}
		if got, found := view.Locate(id); !found || got != p {
			t.Errorf("Locate(%s) = %q, %v; want %q", p, got, found, p)
		}
	}
	if c.AffectedBy(b, ".env") || c.AffectedBy(b, "local/item") {
		t.Error("virtual snapshot marked stale by local-root edits")
	}

	// Cross-volume: standalone local file keeps working via Capture id; local dir starts empty.
	cross := b.newCaches(VirtualCachesPrefix + "2")
	cross.fence = fence{}
	cross.finish()
	b.serve(cross)
	crossView := b.Bottom(cross)
	if got := read(t, crossView, ".env"); got != "SECRET=2" {
		t.Errorf("cross-volume standalone virtual local file = %q, want SECRET=2", got)
	}
	if got := names(t, crossView, "local"); len(got) != 0 {
		t.Errorf("cross-volume virtual local dir = %v, want empty", got)
	}
	gone(t, crossView, "cross-volume local dir child", "local/item")
}

func TestVirtualLocalCopiesNestedGitAcrossVolumes(t *testing.T) {
	repo, dir := repository(t)
	_, nested := repository(t)
	top := filepath.Join(dir, "nested")
	if err := os.Rename(nested, top); err != nil {
		t.Fatal(err)
	}
	ref := runGit(t, top, "symbolic-ref", "HEAD")
	commit := runGit(t, top, "rev-parse", "HEAD")
	b, _ := createTestBase(t, repo, nil)

	// Model the volume check rejecting the folder, as for cache roots above.
	c := b.newCaches(VirtualCachesPrefix + "1")
	c.fence = fence{}
	view := b.Bottom(b.takeCaches(c))
	if got := read(t, view, "nested/.git/HEAD"); got != "ref: "+ref+"\n" {
		t.Errorf("cross-volume nested HEAD = %q, want ref to %s", got, ref)
	}
	if got := read(t, view, "nested/.git/"+ref); got != commit+"\n" {
		t.Errorf("cross-volume nested ref = %q, want %s", got, commit)
	}
}

// TestCachesAffectedBy marks a snapshot stale only for changes at, below or
// above a cache or local root.
func TestCachesAffectedBy(t *testing.T) {
	repo, dir := repository(t)
	writeTestFile(t, filepath.Join(dir, "a", "node_modules", "x.js"), "x")
	b, _ := createTestBase(t, repo, nil)
	for p, want := range map[string]bool{"": true, "a": true, "a/node_modules": true, "a/node_modules/x.js": true, "source.txt": false, "src/nested.txt": false, "a/b": false} {
		if got := b.CachesAffectedBy(p); got != want {
			t.Errorf("CachesAffectedBy(%q) = %v, want %v", p, got, want)
		}
	}
}

// BenchmarkCacheRootReadDir compares the cost of listing the same dependency
// directory with native metadata alone and through the checkout's cache fence.
func BenchmarkCacheRootReadDir(b *testing.B) {
	repo, dir := repository(b)
	const path = "target/debug/deps"
	const count = 1024
	dir = filepath.Join(dir, filepath.FromSlash(path))
	for i := range count {
		writeTestFile(b, filepath.Join(dir, fmt.Sprintf("libdependency-%05d.rmeta", i)), "x")
	}
	base, _ := createTestBase(b, repo, nil)
	cache := base.TakeCaches("c1")
	cache.Wait()
	view := base.Bottom(cache)
	b.Run("native", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			items, err := fsys.ReadDir(dir)
			if err != nil || len(items) != count {
				b.Fatalf("native listing: %d entries, %v", len(items), err)
			}
		}
	})
	b.Run("fenced", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			items, err := view.ReadDir(path)
			if err != nil || len(items) != count {
				b.Fatalf("fenced listing: %d entries, %v", len(items), err)
			}
		}
	})
}

// TestFencedVanishedRemembersPreFenceMetadata verifies that a cache-root file
// changed or removed on the host after being observed leaves Lstat/ReadDir
// while retaining its pre-fence metadata in Vanished (never leaking the host's
// newer mtime or size), and stops reporting as vanished once hidden/removed in
// the overlay or still visible.
func TestFencedVanishedRemembersPreFenceMetadata(t *testing.T) {
	repo, dir := repository(t)
	hostA := filepath.Join(dir, "target", "deps", "a.rlib")
	hostB := filepath.Join(dir, "target", "deps", "b.rlib")
	writeTestFile(t, hostA, "old-a")
	writeTestFile(t, hostB, "old-b-longer")
	oldTime := time.Now().Add(-time.Hour).Truncate(time.Second)
	for _, p := range []string{hostA, hostB} {
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}
	b, _ := createTestBase(t, repo, nil)
	c := b.TakeCaches("c1")
	c.Wait()
	view := b.Bottom(c)
	f, err := overlay.New(t.TempDir(), nil, view, nil)
	if err != nil {
		t.Fatal(err)
	}

	infoA, err := f.Lstat("target/deps/a.rlib")
	if err != nil {
		t.Fatal(err)
	}
	idA, ok := ident.Of(infoA)
	if !ok {
		t.Fatal("a.rlib has no identity")
	}
	// b.rlib observed via ReadDir only (as NFS READDIRPLUS does).
	items, err := f.ReadDir("target/deps")
	if err != nil {
		t.Fatal(err)
	}
	var idB ident.ID
	for _, item := range items {
		if item.Name() == "b.rlib" {
			idB, ok = ident.Of(item)
		}
	}
	if !ok || idB == 0 {
		t.Fatal("b.rlib has no listed identity")
	}

	// While still shown by the fence, neither is vanished.
	if p, _, ok := f.Vanished(idA); ok {
		t.Fatalf("live a.rlib reported vanished at %q", p)
	}

	// Host rewrites a.rlib in place with newer mtime and different size, and removes b.rlib.
	writeTestFile(t, hostA, "NEW-HOST-A-MUCH-LONGER")
	if err := os.Remove(hostB); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Lstat("target/deps/a.rlib"); !os.IsNotExist(err) {
		t.Fatalf("rewritten a.rlib still visible to Lstat: %v", err)
	}

	// Vanished returns the pre-fence metadata, never the host's newer size/mtime.
	pA, vA, ok := f.Vanished(idA)
	if !ok || pA != "target/deps/a.rlib" {
		t.Fatalf("Vanished(a) = %q, %v; want target/deps/a.rlib, true", pA, ok)
	}
	if vA.Size() != int64(len("old-a")) || !vA.ModTime().Equal(oldTime) {
		t.Fatalf("Vanished(a) metadata = size %d mtime %v; want %d, %v", vA.Size(), vA.ModTime(), len("old-a"), oldTime)
	}
	pB, vB, ok := f.Vanished(idB)
	if !ok || pB != "target/deps/b.rlib" || vB.Size() != int64(len("old-b-longer")) {
		t.Fatalf("Vanished(b) = %q, %v, %v; want target/deps/b.rlib size %d", pB, vB, ok, len("old-b-longer"))
	}

	// TruncateVanished materializes an empty upper file under idA without touching the host.
	mp, minfo, err := f.TruncateVanished(idA)
	if err != nil {
		t.Fatalf("TruncateVanished(a): %v", err)
	}
	if mp != "target/deps/a.rlib" || minfo.Size() != 0 {
		t.Fatalf("TruncateVanished(a) = %q size %d", mp, minfo.Size())
	}
	if got, _ := ident.Of(minfo); got != idA {
		t.Fatalf("TruncateVanished(a) changed identity %v -> %v", idA, got)
	}
	if p, ok := f.Locate(idA); !ok || p != "target/deps/a.rlib" {
		t.Fatalf("Locate after TruncateVanished = %q, %v", p, ok)
	}
	if _, _, ok := f.Vanished(idA); ok {
		t.Fatal("materialized file still reported vanished")
	}
	// Removing it in the checkout makes it stay gone (whiteout/upper removal must not resurrect via Vanished).
	if err := f.Remove("target/deps/a.rlib"); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := f.Vanished(idA); ok {
		t.Fatal("checkout-removed file reported vanished")
	}
	if data, err := os.ReadFile(hostA); err != nil || string(data) != "NEW-HOST-A-MUCH-LONGER" {
		t.Fatalf("host file altered: %q, %v", data, err)
	}

	// Creating another file at b.rlib in the checkout shadows the vanished bottom entry.
	fh, err := f.Create("target/deps/b.rlib")
	if err != nil {
		t.Fatal(err)
	}
	fh.Close()
	if _, _, ok := f.Vanished(idB); ok {
		t.Fatal("upper-shadowed path still reported vanished for old id")
	}
}

// BenchmarkCacheRootLstat measures Lstat of one entry below a cache root, in
// a 30,000-entry folder directory, as NFS LOOKUP and GETATTR issue it.
func BenchmarkCacheRootLstat(b *testing.B) {
	repo, dir := repository(b)
	const entries = 30000
	names := make([]string, entries)
	for i := range names {
		names[i] = fmt.Sprintf("target/debug/deps/f%05d", i)
		writeTestFile(b, filepath.Join(dir, filepath.FromSlash(names[i])), "x")
	}
	base, _ := createTestBase(b, repo, nil)
	view := base.Bottom(base.TakeCaches("c1"))
	for _, p := range names {
		if _, err := view.Lstat(p); err != nil {
			b.Fatal(err)
		}
	}
	i := 0
	for b.Loop() {
		if _, err := view.Lstat(names[i%entries]); err != nil {
			b.Fatal(err)
		}
		i++
	}
}
