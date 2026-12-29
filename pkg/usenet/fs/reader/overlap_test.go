package reader

import (
	"bytes"
	"context"
	"testing"

	"github.com/rs/zerolog"
	appconfig "github.com/sirrobot01/decypharr/internal/config"
)

// A read must never report more bytes than the caller's buffer holds: the copy
// loops above it slice with that count and panic.
func TestReadFromCacheRejectsOverlappingSegments(t *testing.T) {
	appconfig.SetConfigPath(t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stats := &ReaderStats{}
	cache, err := NewSegmentCache(ctx, []SegmentMeta{{Bytes: 4}, {Bytes: 4}, {Bytes: 8}}, Config{DiskPath: t.TempDir()}, stats, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	// Segment 1 is a zero-filled slot, so segment 2 starts over at offset 0.
	cache.segOffsets = []int64{0, 4, 0, 8}
	for idx, size := range map[int]int{0: 4, 2: 8} {
		if err := cache.Put(idx, bytes.Repeat([]byte{'x'}, size)); err != nil {
			t.Fatal(err)
		}
	}
	cache.states[1].Store(uint32(StateOnDisk))
	fetcher := newSegmentFetcher(ctx, nil, cache, Config{MaxConnections: 1}, stats, zerolog.Nop())
	t.Cleanup(fetcher.Close)
	sr := &StreamingReader{cache: cache, fetcher: fetcher, stats: stats, logger: zerolog.Nop()}

	p := make([]byte, 8)
	n, err := sr.readFromCache(ctx, p, 0, 0, 2)
	if n > len(p) {
		t.Fatalf("read reported %d bytes for a %d-byte buffer", n, len(p))
	}
	if err == nil {
		t.Fatal("overlapping segments were read without an error")
	}
}
