package reader

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/buffer"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	"golang.org/x/sys/unix"
)

// onDisk opens the file with the disk tier under folder. The pool has no RAM to
// speak of, so everything goes to disk at once.
func (f testFile) onDisk(t *testing.T, folder string, diskLimit int64, opts ...Option) (*StreamingReader, *buffer.Pool) {
	t.Helper()
	pool := buffer.NewPool(buffer.PoolConfig{Name: "test", MemoryBudget: 1, DiskLimit: diskLimit})
	t.Cleanup(func() { _ = pool.Close() })
	return f.open(t, append([]Option{WithDiskBuffer(true), WithDiskPath(folder), withBufferPool(pool)}, opts...)...), pool
}

func withBufferPool(pool *buffer.Pool) Option { return func(c *Config) { c.pool = pool } }

// allocated is what the files under folder really occupy.
func allocated(folder string) (bytes int64) {
	_ = filepath.WalkDir(folder, func(path string, d fs.DirEntry, err error) error {
		var st unix.Stat_t
		if err == nil && !d.IsDir() && unix.Stat(path, &st) == nil {
			bytes += st.Blocks * 512
		}
		return nil
	})
	return bytes
}

// Several readers together want four times the limit. The pool evicts what was
// read, a later read downloads it again, and every byte stays right.
func TestDiskLimitHoldsForAllReadersTogether(t *testing.T) {
	const (
		readers  = 4
		segments = 32
		segment  = 250_000 // not a multiple of the page size
		limit    = 8 << 20
		// A hole returns whole pages only. A page shared with a neighbour that is
		// still there stays, so the filesystem needs a little more than the limit.
		slack = 1 << 20
	)
	run := func(t *testing.T, limit int64) (peak, peakAllocated int64, stats buffer.PoolStats, again int64) {
		f := newTestFile(t, segments, segment)
		folder := t.TempDir()
		_, pool := f.onDisk(t, folder, limit)
		var open []*StreamingReader
		for range readers {
			open = append(open, f.open(t, WithDiskBuffer(true), WithDiskPath(folder), withBufferPool(pool), WithMaxConnections(4)))
		}

		stop, sampled := make(chan struct{}), make(chan struct{})
		var most, mostAllocated atomic.Int64
		go func() {
			defer close(sampled)
			for {
				most.Store(max(most.Load(), pool.Stats().DiskInUse))
				mostAllocated.Store(max(mostAllocated.Load(), allocated(folder)))
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
			}
		}()
		readAll := func() {
			var wg sync.WaitGroup
			for _, reader := range open {
				wg.Go(func() {
					buf := make([]byte, 100_000)
					for off := int64(0); off < f.size; {
						n, err := reader.ReadAtContext(t.Context(), buf[:min(int64(len(buf)), f.size-off)], off)
						if n == 0 || !bytes.Equal(buf[:n], nntpd.Pattern(off, n)) {
							t.Errorf("read at %d = %d wrong bytes, error %v", off, n, err)
							return
						}
						off += int64(n)
					}
				})
			}
			wg.Wait()
		}
		readAll()
		first := f.server.Bodies.Load()
		readAll()
		again = f.server.Bodies.Load() - first
		close(stop)
		<-sampled
		return most.Load(), mostAllocated.Load(), pool.Stats(), again
	}

	t.Run("with the limit", func(t *testing.T) {
		peak, peakAllocated, stats, again := run(t, limit)
		t.Logf("limit %d, peak %d, allocated %d, %d reclaims of %d bytes, %d downloads again", limit, peak, peakAllocated, stats.DiskPunches, stats.BytesReclaimed, again)
		if peak > limit {
			t.Errorf("%d bytes were on disk, over the limit of %d", peak, limit)
		}
		var filesystem unix.Statfs_t
		if err := unix.Statfs(os.TempDir(), &filesystem); err != nil {
			t.Fatal(err)
		}
		// Others report st_blocks late, or in blocks larger than a page.
		if filesystem.Type != unix.TMPFS_MAGIC {
			t.Logf("st_blocks not checked: %s is no tmpfs", os.TempDir())
		} else if peakAllocated > limit+slack {
			t.Errorf("the files occupied %d bytes, over the limit of %d with %d of slack", peakAllocated, limit, slack)
		}
		if stats.DiskPunches == 0 || again == 0 {
			t.Errorf("%d reclaims and %d repeated downloads, want both", stats.DiskPunches, again)
		}
	})
	t.Run("without it", func(t *testing.T) {
		peak, _, _, again := run(t, 0)
		if peak <= limit || again != 0 {
			t.Fatalf("peak %d with %d repeated downloads: this test would pass without a limit", peak, again)
		}
	})
}

// A reader pins a segment and then looks at its state. An eviction that starts in
// between must not leave it reading a hole, which is zeros and no error.
func TestEvictionNeverServesAHole(t *testing.T) {
	const segments = 4
	f := newTestFile(t, segments, 8<<10)
	reader, _ := f.onDisk(t, t.TempDir(), 0, WithPrefetchAhead(0))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					reader.cache.evictBatch([]int{0, 1, 2, 3})
				}
			}
		})
	}
	var reads atomic.Int64
	for i := range 8 {
		wg.Go(func() {
			buf := make([]byte, 512)
			for n := i; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				off := int64(n%(segments*16)) * 512
				if _, err := reader.ReadAtContext(t.Context(), buf, off); err != nil {
					continue // evicted again before it could be read
				}
				reads.Add(1)
				if !bytes.Equal(buf, nntpd.Pattern(off, len(buf))) {
					t.Errorf("wrong bytes at %d, first ones %x", off, buf[:8])
					return
				}
			}
		})
	}
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	if reads.Load() == 0 {
		t.Fatal("nothing was read")
	}
	t.Logf("%d reads, %d evictions", reads.Load(), reader.stats.Evictions.Load())
}

// The disk of the buffer is full. The error says so, and once there is room again
// the same reader goes on.
func TestFullDiskIsALocalError(t *testing.T) {
	f := newTestFile(t, 4, testSegment)
	folder := t.TempDir()
	reader, _ := f.onDisk(t, folder, 0, WithMaxConnections(1), WithPrefetchAhead(0), func(c *Config) { c.RetryDelay = time.Millisecond })
	restore := fillDisk(t, folder)

	buf := make([]byte, 1000)
	_, err := reader.ReadAtContext(t.Context(), buf, testSegment)
	if !nntp.IsLocalWriteError(err) || nntp.IsContentMissingError(err) || nntp.IsYencDecodeError(err) {
		t.Fatalf("error = %v, want a local write error", err)
	}
	if got := f.server.Bodies.Load(); got != int64(reader.config.MaxRetries) {
		t.Errorf("%d downloads, want %d: it may pass, so the reader tries again", got, reader.config.MaxRetries)
	}

	restore()
	if _, err := reader.ReadAtContext(t.Context(), buf, testSegment); err != nil {
		t.Fatalf("read after the disk has room again: %v", err)
	}
	if !bytes.Equal(buf, nntpd.Pattern(testSegment, len(buf))) {
		t.Fatal("wrong bytes after the disk had room again")
	}
}

// fillDisk puts /dev/full in place of the buffer file under folder, so that every
// write to it fails with ENOSPC.
func fillDisk(t *testing.T, folder string) (restore func()) {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip("no /proc")
	}
	for _, entry := range fds {
		link, _ := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if !strings.HasPrefix(link, folder) {
			continue
		}
		fd := 0
		for _, digit := range entry.Name() {
			fd = fd*10 + int(digit-'0')
		}
		saved, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		full, err := unix.Open("/dev/full", unix.O_RDWR|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := unix.Dup3(full, fd, unix.O_CLOEXEC); err != nil {
			t.Fatal(err)
		}
		_ = unix.Close(full)
		restore = sync.OnceFunc(func() {
			if err := unix.Dup3(saved, fd, unix.O_CLOEXEC); err != nil {
				t.Error(err)
			}
			_ = unix.Close(saved)
		})
		t.Cleanup(restore)
		return restore
	}
	t.Fatalf("no open file under %s", folder)
	return nil
}
