//go:build unix

package base

import (
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestWalkPassesSpecialFiles walks a cache root holding a FIFO, and a symlink
// to one, to its end: an entry that is no regular file has no bytes to sum,
// so the walk never opens it, which would wait for a writer that never comes.
func TestWalkPassesSpecialFiles(t *testing.T) {
	repo, dir := repository(t)
	pkg := filepath.Join(dir, "node_modules", "pkg")
	writeTestFile(t, filepath.Join(pkg, "index.js"), "v1")
	fifo := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(pkg, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Symlink(fifo, filepath.Join(pkg, "link")); err != nil {
		t.Fatal(err)
	}
	b, _ := createTestBase(t, repo, nil)
	// ended waits for done, or fails the test and lets the open of a FIFO
	// end, so that the base can close.
	ended := func(what string, done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
			return
		case <-time.After(5 * time.Second):
		}
		t.Errorf("%s waits on a FIFO below a cache root", what)
		for {
			for _, name := range []string{fifo, filepath.Join(pkg, "fifo")} {
				if w, err := unix.Open(name, unix.O_WRONLY|unix.O_NONBLOCK, 0); err == nil {
					unix.Close(w)
				}
			}
			select {
			case <-done:
				t.FailNow()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	c := b.TakeCaches("c1")
	ended("the walk", c.walked)
	for _, p := range []string{"node_modules/pkg/index.js", "node_modules/pkg/fifo", "node_modules/pkg/link"} {
		if _, ok := c.record(p); !ok {
			t.Errorf("walk holds no record of %s", p)
		}
	}

	// Linked to another name, the FIFO crosses the fence: the record holds it.
	if err := unix.Link(filepath.Join(pkg, "fifo"), filepath.Join(dir, "fifo2")); err != nil {
		t.Fatal(err)
	}
	looked := make(chan struct{})
	var err error
	go func() {
		defer close(looked)
		_, err = b.Bottom(c).Lstat("node_modules/pkg/fifo")
	}()
	ended("a lookup", looked)
	if err != nil {
		t.Errorf("lookup of a FIFO linked to after the fence: %v", err)
	}
}
