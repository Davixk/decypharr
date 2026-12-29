package reader

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/buffer"
)

const (
	// maxMemoryWindow bounds the window of one stream, unless read_ahead itself
	// asks for more. It only matters for large articles.
	maxMemoryWindow = 128 << 20

	// memoryIdleAfter is how long all streams of a file must not have read before
	// their window may go to other files that found buffer_memory used up.
	memoryIdleAfter = 10 * time.Second

	// memoryRecheck bounds a wait for room, for the one way room appears without a
	// notification: an ended stream loses its claim after a while.
	memoryRecheck = 500 * time.Millisecond
)

// memoryWindow returns how many bytes one stream may hold in RAM, being downloaded
// or not read yet, and how many segments of read-ahead that is.
//
// An article only counts as a whole, so with a window of read_ahead bytes alone,
// large ones would leave connections idle. The window therefore holds one article
// per connection, and read_ahead on top as the part that is ready to read.
func (c Config) memoryWindow(segments []SegmentMeta) (window int64, ahead int) {
	segBytes := int64(1)
	for i := range segments {
		segBytes = max(segBytes, segments[i].Bytes)
	}
	if c.ReadAhead <= 0 || c.PrefetchAhead <= 0 {
		// Room for a read across the border of two segments.
		return int64(c.PrefetchAhead+2) * segBytes, c.PrefetchAhead
	}
	window = int64(max(c.MaxConnections, 1))*segBytes + c.ReadAhead
	window = min(window, max(c.ReadAhead, maxMemoryWindow))
	window = max(window, 2*segBytes)
	return window, min(int(window/segBytes), prefetchQueueDepth)
}

// memoryPool bounds the RAM of all files together (usenet.buffer_memory).
type memoryPool struct {
	mu      sync.Mutex
	budget  int64 // 0 = unlimited
	used    int64
	members map[*segmentMemory]struct{}
	changed chan struct{} // closed and replaced whenever there may be room
}

func newMemoryPool(budget int64) *memoryPool {
	return &memoryPool{
		budget:  budget,
		members: make(map[*segmentMemory]struct{}),
		changed: make(chan struct{}),
	}
}

func (p *memoryPool) setBudget(budget int64) {
	p.mu.Lock()
	p.budget = max(budget, 0)
	p.notifyLocked()
	p.mu.Unlock()
}

func (p *memoryPool) notify() {
	p.mu.Lock()
	p.notifyLocked()
	p.mu.Unlock()
}

func (p *memoryPool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// reclaim takes about want bytes for a file that needs them: first what no stream
// is heading for, then the windows of files nobody is reading at the moment.
func (p *memoryPool) reclaim(want int64, except *segmentMemory) (freed int64) {
	members := p.files()
	for _, m := range members {
		if freed < want {
			freed += m.cache.reclaim(m.held(), want-freed, false)
		}
	}
	for _, m := range members {
		if freed < want && m != except && m.cache.positions.idleFor(memoryIdleAfter) {
			freed += m.cache.reclaim(m.held(), want-freed, true)
		}
	}
	return freed
}

// reclaimAhead takes about want bytes of what streams have in memory for later.
func (p *memoryPool) reclaimAhead(want int64) (freed int64) {
	for _, m := range p.files() {
		if freed < want {
			freed += m.cache.reclaim(m.held(), want-freed, true)
		}
	}
	return freed
}

func (p *memoryPool) files() []*segmentMemory {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Collect(maps.Keys(p.members))
}

// overdraft is how far segments that readers wait for may exceed the budget: two for
// each stream, because a small read touches at most two.
func (p *memoryPool) overdraft(segBytes int64) (bytes int64) {
	for _, m := range p.files() {
		bytes += int64(m.cache.positions.count()) * 2 * segBytes
	}
	return bytes
}

// segmentMemory stores the segments of one file in RAM, and nowhere else. Every
// segment has memory of its own, which goes back to the system the moment the
// segment is released.
type segmentMemory struct {
	pool   *memoryPool
	cache  *SegmentCache
	window int64

	// mu is held shared while bytes are copied, so that memory cannot be unmapped
	// under a copy.
	mu     sync.RWMutex
	slabs  map[int]*[]byte
	closed bool

	// Guarded by pool.mu. used counts the slabs and the reservations.
	used     int64
	reserved map[int]int64
}

func newSegmentMemory(pool *memoryPool, cache *SegmentCache, window int64) *segmentMemory {
	m := &segmentMemory{
		pool:     pool,
		cache:    cache,
		window:   window,
		slabs:    make(map[int]*[]byte),
		reserved: make(map[int]int64),
	}
	pool.mu.Lock()
	pool.members[m] = struct{}{}
	pool.mu.Unlock()
	return m
}

func (m *segmentMemory) slotSize(segIdx int) int64 {
	return m.cache.segOffsets[segIdx+1] - m.cache.segOffsets[segIdx]
}

// WriteAt stores p, which must start inside a segment the caller is fetching. What
// exceeds the segment is dropped.
func (m *segmentMemory) WriteAt(p []byte, off int64) (int, error) {
	segIdx := m.cache.binarySearchSegment(off)
	if off < 0 || segIdx >= m.cache.segCount {
		return 0, buffer.ErrOutOfRange
	}
	m.mu.RLock()
	slab, closed := m.slabs[segIdx], m.closed
	m.mu.RUnlock()
	if closed {
		return 0, buffer.ErrClosed
	}
	if slab == nil {
		if err := m.allocate(segIdx); err != nil {
			return 0, err
		}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if slab = m.slabs[segIdx]; slab == nil {
		return 0, buffer.ErrClosed
	}
	copy((*slab)[off-m.cache.segOffsets[segIdx]:], p)
	return len(p), nil
}

func (m *segmentMemory) allocate(segIdx int) error {
	size := m.slotSize(segIdx)
	slab := buffer.Alloc(int(size))
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		buffer.Free(slab)
		return buffer.ErrClosed
	}
	m.slabs[segIdx] = slab
	m.mu.Unlock()

	m.pool.mu.Lock()
	if _, ok := m.reserved[segIdx]; ok {
		delete(m.reserved, segIdx) // already counted
	} else {
		m.used += size
		m.pool.used += size
	}
	m.pool.mu.Unlock()
	return nil
}

// ReadAt reads from one segment.
func (m *segmentMemory) ReadAt(p []byte, off int64) (int, error) {
	segIdx := m.cache.binarySearchSegment(off)
	if off < 0 || segIdx >= m.cache.segCount {
		return 0, buffer.ErrOutOfRange
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	slab := m.slabs[segIdx]
	at := off - m.cache.segOffsets[segIdx]
	if slab == nil || at+int64(len(p)) > int64(len(*slab)) {
		return 0, buffer.ErrNotPresent
	}
	return copy(p, (*slab)[at:]), nil
}

// Discard releases the segments that start in [off, off+length).
func (m *segmentMemory) Discard(off, length int64) error {
	var released []*[]byte
	m.mu.Lock()
	for segIdx, slab := range m.slabs {
		if start := m.cache.segOffsets[segIdx]; start >= off && start < off+length {
			released = append(released, slab)
			delete(m.slabs, segIdx)
		}
	}
	m.mu.Unlock()
	m.free(released)
	return nil
}

func (m *segmentMemory) free(slabs []*[]byte) {
	if len(slabs) == 0 {
		return
	}
	var bytes int64
	for _, slab := range slabs {
		bytes += int64(len(*slab))
		buffer.Free(slab)
	}
	m.pool.mu.Lock()
	m.used -= bytes
	m.pool.used -= bytes
	m.pool.notifyLocked()
	m.pool.mu.Unlock()
}

// held lists the segments in memory.
func (m *segmentMemory) held() []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	segments := make([]int, 0, len(m.slabs))
	for segIdx := range m.slabs {
		segments = append(segments, segIdx)
	}
	return segments
}

func (m *segmentMemory) Close() error {
	m.mu.Lock()
	m.closed = true
	released := make([]*[]byte, 0, len(m.slabs))
	for _, slab := range m.slabs {
		released = append(released, slab)
	}
	clear(m.slabs)
	m.mu.Unlock()
	m.free(released)

	m.pool.mu.Lock()
	for _, bytes := range m.reserved {
		m.used -= bytes
		m.pool.used -= bytes
	}
	clear(m.reserved)
	delete(m.pool.members, m)
	m.pool.notifyLocked()
	m.pool.mu.Unlock()
	return nil
}

// admit reserves the memory of a segment before its download starts. Nothing is
// downloaded without it, so a full window holds the read-ahead back until a reader
// has moved on.
//
// A segment a reader waits for (force) takes what it needs. It could otherwise wait
// for memory that is only freed once that same read is done. But such segments stay
// when another stream of the file is going to need them, for example a paused one.
// So that they don't add up, the budget has a fixed overdraft, and beyond it the
// read-ahead of any stream has to go.
func (m *segmentMemory) admit(ctx context.Context, segIdx int, force bool) (release func(), ok bool) {
	size := m.slotSize(segIdx)
	nothingLeft := false
	for {
		if !force && !m.cache.positions.wants(segIdx) {
			return nil, false
		}
		windows := int64(max(m.cache.positions.count(), 1)) * m.window

		m.pool.mu.Lock()
		if _, pending := m.reserved[segIdx]; pending {
			m.pool.mu.Unlock()
			return func() {}, true
		}
		var overWindow, overBudget int64
		if m.used > 0 {
			overWindow = m.used + size - windows
		}
		if m.pool.budget > 0 {
			overBudget = m.pool.used + size - m.pool.budget
		}
		if overWindow <= 0 && overBudget <= 0 {
			m.reserveLocked(segIdx, size)
			m.pool.mu.Unlock()
			return m.releaser(segIdx), true
		}
		changed := m.pool.changed
		m.pool.mu.Unlock()

		var freed int64
		if overWindow > 0 {
			freed += m.cache.reclaim(m.held(), overWindow, false)
		}
		if overBudget > freed {
			freed += m.pool.reclaim(overBudget-freed, m)
		}
		switch {
		case freed > 0:
			continue
		case force:
			overdraft := m.pool.overdraft(size)
			m.pool.mu.Lock()
			excess := m.pool.used + size - m.pool.budget - overdraft
			if m.pool.budget == 0 || excess <= 0 || nothingLeft {
				if _, pending := m.reserved[segIdx]; !pending {
					m.reserveLocked(segIdx, size)
				}
				m.pool.mu.Unlock()
				return m.releaser(segIdx), true
			}
			m.pool.mu.Unlock()
			nothingLeft = m.pool.reclaimAhead(excess) == 0
			continue
		case m.cache.positions.count() == 0:
			return nil, false // nobody is reading, so nobody would make room
		}
		select {
		case <-changed:
		case <-time.After(memoryRecheck):
		case <-ctx.Done():
			return nil, false
		}
	}
}

// hasRoomFor reports whether a segment has a reservation that is not used yet.
func (m *segmentMemory) hasRoomFor(segIdx int) bool {
	m.pool.mu.Lock()
	defer m.pool.mu.Unlock()
	_, ok := m.reserved[segIdx]
	return ok
}

func (m *segmentMemory) reserveLocked(segIdx int, size int64) {
	m.reserved[segIdx] = size
	m.used += size
	m.pool.used += size
}

// releaser returns a reservation that no download turned into memory.
func (m *segmentMemory) releaser(segIdx int) func() {
	return func() {
		m.pool.mu.Lock()
		defer m.pool.mu.Unlock()
		if size, ok := m.reserved[segIdx]; ok {
			delete(m.reserved, segIdx)
			m.used -= size
			m.pool.used -= size
			m.pool.notifyLocked()
		}
	}
}
