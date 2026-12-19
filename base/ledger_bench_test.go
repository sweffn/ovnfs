package base

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
)

// The benchmarks below use a ledger the size of one node_modules: benchDirs
// directories of benchFiles files, about what `bun install` leaves in a
// mid-sized monorepo. They reach the store only through the ledger's own
// calls, as the walker and the readers do.
const (
	benchDirs  = 2000
	benchFiles = 15
	benchFence = 1000
)

func benchDir(d int) string { return fmt.Sprintf("node_modules/pkg%04d", d) }

// benchWalk records every directory with its files changed at ctime, as a
// walk begun at s that keeps the rows of the fence at benchFence does: a
// write for every walkWrite directories and files, then the pages let go.
func benchWalk(b *testing.B, l *ledger, folder int, ctime, s int64) {
	var found []foundDir
	pending := 0
	write := func() {
		if err := l.write(found, s, []int64{benchFence}); err != nil {
			b.Error(err)
		}
		l.unmap()
		found, pending = found[:0], 0
	}
	for d := range benchDirs {
		files := make([]foundFile, benchFiles)
		for f := range files {
			files[f] = fileOf(fmt.Sprintf("f%02d", f), uint64(folder<<32|d*benchFiles+f+1), ctime, byte(f+1))
		}
		found = append(found, foundDir{dir: benchDir(d), files: files, whole: true})
		if pending += 1 + benchFiles; pending >= walkWrite {
			write()
		}
	}
	write()
}

// benchLedgers opens n folders' ledgers in one state directory, each walked
// once before the fence's snapshot was taken.
func benchLedgers(b *testing.B, n int) []*ledger {
	dir := b.TempDir()
	ls := make([]*ledger, n)
	for i := range ls {
		l := acquireLedger(dir, fmt.Sprintf("/folder%d", i), func(msg string) { b.Error(msg) }, nil)
		b.Cleanup(func() {
			if l.refs > 0 {
				l.release()
			}
		})
		benchWalk(b, l, i, benchFence-100, benchFence)
		ls[i] = l
	}
	return ls
}

// benchLookups asks the ledger, from as many goroutines as -cpu gives, for
// the row a snapshot fenced at benchFence uses of a file picked at random,
// which is what a read of a relinked file costs.
func benchLookups(b *testing.B, l *ledger) {
	paths := make([]string, 0, benchDirs*benchFiles)
	for d := range benchDirs {
		for f := range benchFiles {
			paths = append(paths, fmt.Sprintf("%s/f%02d", benchDir(d), f))
		}
	}
	var seed atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rng := rand.New(rand.NewPCG(seed.Add(1), 7))
		for pb.Next() {
			p := paths[rng.IntN(len(paths))]
			if e, ok := l.at(p, benchFence); !ok || e.sum[0] == 0 {
				b.Errorf("at(%s) found no row", p)
				return
			}
		}
	})
}

// BenchmarkLedgerAt is lookups with no walk running.
func BenchmarkLedgerAt(b *testing.B) {
	benchLookups(b, benchLedgers(b, 1)[0])
}

// BenchmarkLedgerAtDuringWalks is the same lookups while walks that find
// every file changed follow one another, the most a walk can write.
func BenchmarkLedgerAtDuringWalks(b *testing.B) {
	l := benchLedgers(b, 1)[0]
	stop := make(chan struct{})
	var wg sync.WaitGroup
	walks := 0
	wg.Go(func() {
		for s := int64(benchFence + 10); ; s += 10 {
			select {
			case <-stop:
				return
			default:
			}
			benchWalk(b, l, 0, s-1, s)
			walks++
		}
	})
	benchLookups(b, l)
	b.StopTimer()
	close(stop)
	wg.Wait()
	b.ReportMetric(float64(walks)/b.Elapsed().Seconds(), "walks/s")
}

// BenchmarkLedgerWalks is one such walk in each of several folders at once:
// an operation is all of them done.
func BenchmarkLedgerWalks(b *testing.B) {
	for _, n := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("folders=%d", n), func(b *testing.B) {
			ls := benchLedgers(b, n)
			b.ResetTimer()
			for i := range b.N {
				s := int64(benchFence + 10*(i+1))
				var wg sync.WaitGroup
				for f, l := range ls {
					wg.Go(func() { benchWalk(b, l, f, s-1, s) })
				}
				wg.Wait()
			}
		})
	}
}
