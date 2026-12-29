package reader

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	appconfig "github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
)

const testSegment = 64 << 10

// testFile is a file posted to a fake news server. Its bytes are nntpd.Pattern.
type testFile struct {
	server   *nntpd.Server
	client   *nntp.Client
	segments []SegmentMeta
	size     int64
}

func newTestFile(t *testing.T, count int, segBytes int64) testFile {
	t.Helper()
	appconfig.SetConfigPath(t.TempDir())
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	f := testFile{server: server, size: int64(count) * segBytes}
	for i := range count {
		start := int64(i) * segBytes
		id := fmt.Sprintf("<part-%d@test>", i)
		server.AddArticle(id, nntpd.Encode(nntpd.Pattern(start, int(segBytes)), "movie.mkv", i+1, f.size, start))
		f.segments = append(f.segments, SegmentMeta{MessageID: id, Number: i + 1, Bytes: segBytes, StartOffset: start, EndOffset: start + segBytes - 1})
	}
	host, port := server.Addr()
	f.client, err = nntp.NewClient(&appconfig.Config{Usenet: appconfig.Usenet{
		Providers: []appconfig.UsenetProvider{{Host: host, Port: port, MaxConnections: 16}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.client.Close() })
	return f
}

func (f testFile) open(t *testing.T, opts ...Option) *StreamingReader {
	t.Helper()
	stream, err := NewStreamingReader(t.Context(), f.client, f.segments, append([]Option{WithDiskPath(t.TempDir())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

// openInMemory opens the file with 2 connections and 8 segments of read-ahead,
// which is a window of 10 segments.
func (f testFile) openInMemory(t *testing.T, pool *memoryPool) *StreamingReader {
	t.Helper()
	return f.open(t, WithMaxConnections(2), WithReadAhead(8*testSegment), withMemoryPool(pool))
}

func withMemoryPool(pool *memoryPool) Option { return func(c *Config) { c.memoryPool = pool } }

// testStream reads like one client: every read has the context of its request.
type testStream struct {
	t      *testing.T
	reader *StreamingReader
	ctx    context.Context
	end    context.CancelFunc
	buf    []byte
}

func newTestStream(t *testing.T, reader *StreamingReader) *testStream {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	return &testStream{t: t, reader: reader, ctx: ctx, end: cancel, buf: make([]byte, testSegment/2)}
}

// start begins to read. The segment has its room before the read-ahead starts. If the
// read-ahead came first, it would be one more: see
// TestReaderGetsItsSegmentDespiteAFullWindow.
func (s *testStream) start() {
	s.t.Helper()
	if err := s.reader.fetcher.Fetch(s.ctx, 0); err != nil {
		s.t.Fatal(err)
	}
	s.read(0, 1)
}

// read checks the bytes of [from, to).
func (s *testStream) read(from, to int64, after ...func()) {
	s.t.Helper()
	for off := from; off < to; {
		n, err := s.reader.ReadAtContext(s.ctx, s.buf[:min(int64(len(s.buf)), to-off)], off)
		if n == 0 && err != nil {
			s.t.Fatalf("read at %d: %v", off, err)
		}
		if !bytes.Equal(s.buf[:n], nntpd.Pattern(off, n)) {
			s.t.Fatalf("wrong bytes in [%d, %d)", off, off+int64(n))
		}
		off += int64(n)
		for _, f := range after {
			f()
		}
	}
}

func (s *testStream) readSegment(idx int) {
	s.t.Helper()
	s.read(int64(idx)*testSegment, int64(idx+1)*testSegment)
}

func (p *memoryPool) inUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used
}

func (m *segmentMemory) inUse() int64 {
	m.pool.mu.Lock()
	defer m.pool.mu.Unlock()
	return m.used
}

// eventually waits longer than waitForTestCondition: the machine may be busy.
func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !condition(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func wantAtMost(t *testing.T, what string, got, limit int64) {
	t.Helper()
	if got > limit {
		t.Fatalf("%s = %d, want at most %d", what, got, limit)
	}
}

// The whole point of the window: once it is full, nothing is downloaded until the
// reader moves on, and nothing is ever dropped to download it again.
func TestMemoryWindowHoldsTheReadAheadBack(t *testing.T) {
	const window = 10
	f := newTestFile(t, 40, testSegment)
	pool := newMemoryPool(0)
	reader := f.openInMemory(t, pool)
	stream := newTestStream(t, reader)

	stream.start()
	eventually(t, "a full window", func() bool { return f.server.CompletedBodies.Load() >= window })
	time.Sleep(3 * memoryRecheck)
	if got := f.server.Bodies.Load(); got != window {
		t.Fatalf("%d segments were downloaded for a reader that stands still, want %d", got, window)
	}
	wantAtMost(t, "memory", pool.inUse(), window*testSegment)

	stream.read(0, f.size, func() { wantAtMost(t, "memory", pool.inUse(), window*testSegment) })
	if got := f.server.Bodies.Load(); got != int64(len(f.segments)) {
		t.Errorf("%d downloads for %d segments", got, len(f.segments))
	}
	// Nothing needs room any more, and what was read is gone all the same.
	wantAtMost(t, "memory after the last read", pool.inUse(), testSegment)
	_ = reader.Close()
	if got := pool.inUse(); got != 0 {
		t.Errorf("a closed reader still holds %d bytes", got)
	}
}

// The read-ahead can fill the window before the segment it runs ahead of has room.
// The reader must still get that segment, and takes no more than its room on top.
func TestReaderGetsItsSegmentDespiteAFullWindow(t *testing.T) {
	const window = 10
	f := newTestFile(t, 40, testSegment)
	pool := newMemoryPool(0)
	reader := f.openInMemory(t, pool)
	stream := newTestStream(t, reader)

	reader.cache.markReading(stream.ctx, 0, 1)()
	reader.fetcher.QueuePrefetchRange(stream.ctx, 1, window)
	eventually(t, "a full window", func() bool { return f.server.CompletedBodies.Load() >= window })
	stream.read(0, 1)
	time.Sleep(3 * memoryRecheck)
	if got := f.server.Bodies.Load(); got != window+1 {
		t.Fatalf("%d segments were downloaded, want %d", got, window+1)
	}
	wantAtMost(t, "memory", pool.inUse(), (window+1)*testSegment)
}

// A read-ahead can be held up between getting its room and its download. When a
// reader has fetched, read and left the segment by then, nobody needs it again.
func TestLateReadAheadDownloadsNothingTwice(t *testing.T) {
	f := newTestFile(t, 10, testSegment)
	pool := newMemoryPool(0)
	// One connection means no read-ahead but the one below.
	reader := f.open(t, WithMaxConnections(1), WithReadAhead(8*testSegment), withMemoryPool(pool))
	stream := newTestStream(t, reader)
	stream.readSegment(0)
	release, ok := reader.cache.admitPrefetch(stream.ctx, 1)
	if !ok {
		t.Fatal("no room for the read-ahead")
	}
	stream.readSegment(1)
	stream.readSegment(2)
	if err := reader.fetcher.fetch(stream.ctx, 1, release); !errors.Is(err, errReadAheadDropped) {
		t.Errorf("the late read-ahead ended with %v", err)
	}
	if got := f.server.Bodies.Load(); got != 3 {
		t.Errorf("%d downloads for 3 segments", got)
	}
	wantAtMost(t, "memory", pool.inUse(), testSegment)
	stream.read(0, f.size) // seeking back still works
}

// The reader used the room of the read-ahead, and then the segment had to make room.
// Another download would take memory that nobody granted.
func TestLateReadAheadNeedsItsRoom(t *testing.T) {
	f := newTestFile(t, 10, testSegment)
	pool := newMemoryPool(0)
	reader := f.open(t, WithMaxConnections(1), WithReadAhead(8*testSegment), withMemoryPool(pool))
	stream := newTestStream(t, reader)
	stream.read(0, 1)
	release, ok := reader.cache.admitPrefetch(stream.ctx, 1)
	if !ok {
		t.Fatal("no room for the read-ahead")
	}
	stream.readSegment(1)
	if reader.cache.reclaim([]int{1}, 1, true) == 0 {
		t.Fatal("segment 1 did not make room")
	}
	before := pool.inUse()
	if err := reader.fetcher.fetch(stream.ctx, 1, release); !errors.Is(err, errReadAheadDropped) {
		t.Errorf("the late read-ahead ended with %v", err)
	}
	wantAtMost(t, "memory", pool.inUse(), before)
}

// Between two attempts the memory stays taken. Others could use it up otherwise, and
// the second attempt would exceed the limit.
func TestRetryKeepsItsRoom(t *testing.T) {
	f := newTestFile(t, 2, testSegment)
	pool := newMemoryPool(0)
	cache := f.openInMemory(t, pool).cache
	cache.MarkFetching(0)
	defer cache.admit(t.Context(), 0)()
	writer := cache.StreamWriter(0)
	if _, err := writer.Write(make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
	writer.Discard()
	if got := pool.inUse(); got != testSegment {
		t.Errorf("%d bytes in use between two attempts, want %d", got, testSegment)
	}
	cache.discardPartial(0)
	if got := pool.inUse(); got != 0 {
		t.Errorf("%d bytes in use after the last attempt", got)
	}
}

// A reader can come back for a segment just when its read-ahead gives up. It must
// neither fail nor wait out the delay before a retry.
func TestReaderOutlivesAReadAheadThatGaveUp(t *testing.T) {
	f := newTestFile(t, 4, testSegment)
	reader := f.open(t, WithMaxConnections(1), withMemoryPool(newMemoryPool(0)), func(c *Config) { c.MaxRetries = 1 })
	fetcher := reader.fetcher
	promise := &fetchPromise{cancel: func() {}, done: make(chan struct{}), users: 1}
	fetcher.inFlight[2] = promise

	stream := newTestStream(t, reader)
	var wg sync.WaitGroup
	wg.Go(func() {
		if n, err := reader.ReadAtContext(stream.ctx, stream.buf, 2*testSegment); n != len(stream.buf) || err != nil {
			t.Errorf("read = (%d, %v)", n, err)
		}
	})
	eventually(t, "the reader to join", func() bool {
		fetcher.inFlightMu.Lock()
		defer fetcher.inFlightMu.Unlock()
		return promise.users == 2
	})
	fetcher.inFlightMu.Lock()
	promise.err, promise.finished = errReadAheadDropped, true
	delete(fetcher.inFlight, 2)
	close(promise.done)
	fetcher.inFlightMu.Unlock()
	wg.Wait()
}

// A download can end well and its segment still be gone: it had to make room at once.
// Whoever waited for that download then waited for a segment nobody was fetching.
func TestJoinedDownloadWhoseSegmentIsGone(t *testing.T) {
	f := newTestFile(t, 4, testSegment)
	reader := f.open(t, WithMaxConnections(1), withMemoryPool(newMemoryPool(0)))
	fetcher := reader.fetcher
	promise := &fetchPromise{cancel: func() {}, done: make(chan struct{}), users: 1}
	fetcher.inFlight[2] = promise

	reader.cache.PinRange(2, 2)
	defer reader.cache.UnpinRange(2, 2)
	fetched := make(chan error, 1)
	go func() { fetched <- fetcher.Fetch(t.Context(), 2) }()
	eventually(t, "the reader to join", func() bool {
		fetcher.inFlightMu.Lock()
		defer fetcher.inFlightMu.Unlock()
		return promise.users == 2
	})
	fetcher.inFlightMu.Lock()
	promise.finished = true
	delete(fetcher.inFlight, 2)
	close(promise.done)
	fetcher.inFlightMu.Unlock()
	if err := <-fetched; err != nil {
		t.Fatal(err)
	}
	if state := reader.cache.GetState(2); state != StateOnDisk {
		t.Errorf("the fetch succeeded, but the segment is in state %d", state)
	}
}

// Between the fetch and the copy, another reader can give a segment up whose bytes it
// could not read.
func TestReadFetchesASegmentThatWasGivenUp(t *testing.T) {
	f := newTestFile(t, 4, testSegment)
	reader := f.open(t, WithMaxConnections(1), withMemoryPool(newMemoryPool(0)))
	reader.cache.PinRange(2, 2)
	defer reader.cache.UnpinRange(2, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	buf := make([]byte, 1000)
	n, err := reader.readFromCache(ctx, buf, 2*testSegment, 2, 2)
	if n != len(buf) || err != nil || !bytes.Equal(buf, nntpd.Pattern(2*testSegment, n)) {
		t.Fatalf("read = (%d, %v)", n, err)
	}
}

func TestMemoryModeTouchesNoDisk(t *testing.T) {
	f := newTestFile(t, 20, testSegment)
	folder := filepath.Join(t.TempDir(), "streams")
	reader := f.open(t, WithDiskPath(folder), WithMaxConnections(2), WithReadAhead(8*testSegment), withMemoryPool(newMemoryPool(0)))
	newTestStream(t, reader).read(0, f.size)
	if _, err := os.Stat(folder); !os.IsNotExist(err) {
		t.Fatalf("the streams folder exists (%v)", err)
	}
}

// What was read is gone, so a seek back downloads again. That is the price of
// having no disk tier.
func TestSeekBackInMemoryDownloadsAgain(t *testing.T) {
	f := newTestFile(t, 40, testSegment)
	reader := f.openInMemory(t, newMemoryPool(0))
	first := newTestStream(t, reader)
	first.read(0, 20*testSegment)
	first.end()

	before := f.server.Bodies.Load()
	second := newTestStream(t, reader)
	second.readSegment(5)
	if f.server.Bodies.Load() == before {
		t.Error("segment 5 was still in memory after it was read")
	}
	second.read(6*testSegment, f.size)
}

// All streams of a file share one reader. Neither may push out what the other one
// has read ahead.
func TestDistantStreamsDoNotEvictEachOther(t *testing.T) {
	const (
		ahead = 10
		each  = 16
	)
	f := newTestFile(t, 80, testSegment)
	pool := newMemoryPool(0)
	reader := f.openInMemory(t, pool)
	head, tail := newTestStream(t, reader), newTestStream(t, reader)
	for i := range each {
		head.readSegment(i)
		tail.readSegment(40 + i)
		// Each may hold the segment it waits for on top of its window.
		wantAtMost(t, "memory of two streams", pool.inUse(), 2*(ahead+1)*testSegment)
	}
	if got, most := f.server.Bodies.Load(), int64(2*(each+ahead)); got > most {
		t.Errorf("%d downloads, want at most %d: something was downloaded twice", got, most)
	}
}

// To decrypt the start of a segment takes the last block of the one before, which
// was read to its end by then.
func TestEncryptedStreamDownloadsNothingTwice(t *testing.T) {
	f := newTestFile(t, 20, testSegment)
	key, iv := bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{9}, aes.BlockSize)
	content := nntpd.Pattern(0, int(f.size))
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(content, content)
	for i, segment := range f.segments {
		f.server.AddArticle(segment.MessageID, nntpd.Encode(content[segment.StartOffset:segment.EndOffset+1], "movie.mkv", i+1, f.size, segment.StartOffset))
	}
	reader := f.openInMemory(t, newMemoryPool(0))
	reader.encryption = EncryptionConfig{Enabled: true, Key: key, IV: iv}
	newTestStream(t, reader).read(0, f.size)
	if got := f.server.Bodies.Load(); got != int64(len(f.segments)) {
		t.Errorf("%d downloads for %d segments", got, len(f.segments))
	}
}

func TestFollowingStreamSharesTheSegments(t *testing.T) {
	const distance = 3
	f := newTestFile(t, 40, testSegment)
	reader := f.openInMemory(t, newMemoryPool(0))
	follower, leader := newTestStream(t, reader), newTestStream(t, reader)
	follower.read(0, 1)
	for i := range f.segments {
		if i+distance < len(f.segments) {
			leader.readSegment(i + distance)
		}
		follower.readSegment(i)
	}
	if got := f.server.Bodies.Load(); got != int64(len(f.segments)) {
		t.Errorf("%d downloads for %d segments", got, len(f.segments))
	}
}

// A reader never waits for memory, or two of them could wait for each other.
func TestReaderNeverWaitsForMemory(t *testing.T) {
	f := newTestFile(t, 20, testSegment)
	pool := newMemoryPool(testSegment / 4)
	reader := f.openInMemory(t, pool)
	var wg sync.WaitGroup
	for range 3 {
		stream := newTestStream(t, reader)
		wg.Go(func() {
			for off := int64(0); off < f.size; off += int64(len(stream.buf)) {
				n, err := reader.ReadAtContext(stream.ctx, stream.buf, off)
				if n != len(stream.buf) || !bytes.Equal(stream.buf, nntpd.Pattern(off, n)) {
					t.Errorf("read at %d = (%d, %v)", off, n, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// What one stream reads is what a paused one needs next. With the memory used up,
// keeping all of it would add the window of the paused stream on top of the limit.
func TestPausedStreamDoesNotLiftTheLimit(t *testing.T) {
	const budget = 4
	f := newTestFile(t, 40, testSegment)
	pool := newMemoryPool(budget * testSegment)
	reader := f.openInMemory(t, pool)
	newTestStream(t, reader).start()
	eventually(t, "a full budget", func() bool { return f.server.CompletedBodies.Load() >= budget })

	var peak int64
	newTestStream(t, reader).read(0, f.size, func() { peak = max(peak, pool.inUse()) })
	wantAtMost(t, "memory of two streams", peak, (budget+2*2)*testSegment)
	if peak <= budget*testSegment {
		t.Errorf("the memory never exceeded the budget, so this proves nothing")
	}
}

func TestIdleFileGivesItsMemoryUp(t *testing.T) {
	const window = 10
	idle, busy := newTestFile(t, 40, testSegment), newTestFile(t, 40, testSegment)
	pool := newMemoryPool((window + 2) * testSegment)
	idleReader := idle.openInMemory(t, pool)
	idleStream := newTestStream(t, idleReader)
	idleStream.start()
	eventually(t, "a full window of the idle file", func() bool { return idle.server.CompletedBodies.Load() == window })

	positions := &idleReader.cache.positions
	positions.mu.Lock()
	for i := range positions.list {
		positions.list[i].used = time.Now().Add(-2 * memoryIdleAfter)
	}
	positions.mu.Unlock()

	busyStream := newTestStream(t, busy.openInMemory(t, pool))
	busyStream.start()
	eventually(t, "the memory of the idle file", func() bool {
		return idleReader.cache.memory.inUse() <= 2*testSegment && busy.server.CompletedBodies.Load() == window
	})
	wantAtMost(t, "memory", pool.inUse(), pool.budget)
	busyStream.read(0, busy.size)
	idleStream.read(0, idle.size)
}

// Memory of a download that failed halfway belongs to no segment. Nothing else
// would ever free it.
func TestFailedDownloadLeavesNoMemoryBehind(t *testing.T) {
	f := newTestFile(t, 4, testSegment)
	f.server.AddArticle(f.segments[1].MessageID, nntpd.Encode(nntpd.Pattern(testSegment, 1000), "movie.mkv", 2, f.size, testSegment))
	f.server.AddArticle(f.segments[2].MessageID, nil) // 430
	pool := newMemoryPool(0)
	reader := f.open(t, WithMaxConnections(1), WithPrefetchAhead(0), withMemoryPool(pool), func(c *Config) { c.RetryDelay = time.Millisecond })
	for _, idx := range []int64{1, 2} {
		if _, err := reader.ReadAtContext(t.Context(), make([]byte, 10), idx*testSegment); err == nil {
			t.Fatalf("segment %d was read without an error", idx)
		}
	}
	if got := pool.inUse(); got != 0 {
		t.Fatalf("%d bytes are still in use", got)
	}
}

func TestMemoryWindow(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		name                 string
		connections          int
		readAhead, segment   int64
		prefetch             int
		wantWindow, wantHeld int64
	}{
		{"usual articles", 15, 16 * mb, 768 << 10, 32, 15*768<<10 + 16*mb, 36},
		{"large articles hit the cap", 32, 64 * mb, 4 * mb, 32, 128 * mb, 32},
		{"a larger read_ahead lifts the cap", 8, 256 * mb, 4 * mb, 64, 256 * mb, 64},
		{"tiny articles hit the queue", 8, 64 * mb, 64 << 10, 256, 64*mb + 512<<10, 256},
		{"never less than two articles", 1, 1 * mb, 200 * mb, 32, 400 * mb, 2},
		{"no read-ahead", 8, 0, 1 * mb, 0, 2 * mb, 0},
		{"read-ahead in segments", 8, 0, 1 * mb, 8, 10 * mb, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{MaxConnections: tc.connections, ReadAhead: tc.readAhead, PrefetchAhead: tc.prefetch}
			window, ahead := config.memoryWindow([]SegmentMeta{{Bytes: 100}, {Bytes: tc.segment}})
			if window != tc.wantWindow || int64(ahead) != tc.wantHeld {
				t.Fatalf("window = %d bytes, %d segments ahead, want %d and %d", window, ahead, tc.wantWindow, tc.wantHeld)
			}
		})
	}
}
