package parser

import (
	"context"
	"fmt"
	"io"
	"sort"

	"golang.org/x/sync/errgroup"
)

// articleReaderAt is a zero-prefetch random-access view over a segment
// layout. Every body read goes through ArticleSource, so archive listing
// shares the same deduplication, cache, and concurrency budget as
// classification.
type articleReaderAt struct {
	ctx    context.Context
	source ArticleSource
	layout *segmentLayout
	// workers caps the concurrent article loads of one read; it matches the
	// job's broker slots.
	workers int
}

// ReadAt loads the articles under p concurrently.
func (r *articleReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative archive read offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.layout.size {
		return 0, io.EOF
	}
	end := min(off+int64(len(p)), r.layout.size)
	ends := r.layout.ends
	first := sort.Search(len(ends), func(i int) bool { return ends[i] > off })
	last := sort.Search(len(ends), func(i int) bool { return ends[i] >= end })

	// Each article is copied while it is held. Holding all of them until the last
	// one is there could need more memory than the budget has.
	lengths := make([]int64, last-first+1)
	g, ctx := errgroup.WithContext(r.ctx)
	g.SetLimit(max(r.workers, 1))
	for i := range lengths {
		g.Go(func() error {
			segment := r.layout.segments[first+i]
			start := ends[first+i] - segment.Bytes
			return readSegmentData(ctx, r.source, segment, func(data []byte) error {
				lengths[i] = int64(len(data))
				if lengths[i] == segment.Bytes {
					copy(p[max(start-off, 0):end-off], data[max(off-start, 0):])
				}
				return nil
			})
		})
	}
	if err := g.Wait(); err != nil {
		return 0, err
	}

	read := 0
	for i, length := range lengths {
		segment := r.layout.segments[first+i]
		if length != segment.Bytes {
			return read, fmt.Errorf("archive segment %s has %d of %d decoded bytes", segment.MessageID, length, segment.Bytes)
		}
		read = int(min(ends[first+i], end) - off)
	}
	if read != len(p) {
		return read, io.EOF
	}
	return read, nil
}
