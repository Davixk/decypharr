package buffer

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// Pool is the buffer service: it owns a RAM budget and a disk limit shared
// across every Buffer it hands out, plus the eviction policy that enforces
// them. Instantiate one per workload (e.g. one for DFS, one for usenet) so the
// two have independent budgets and can't starve each other.
//
// Memory: per-Buffer Config.MemorySize is a ceiling on one stream's hot
// working set; the Pool's MemoryBudget caps the *sum* of resident block RAM
// across all its Buffers. When the budget is exhausted a Buffer evicts its own
// trailing (LRU) blocks before caching new ones, and writes fall through to
// disk rather than growing RAM (self-eviction; no cross-Buffer LRU).
//
// Disk: the Pool tracks the total on-disk present bytes across its Buffers.
// When that exceeds DiskLimit a background worker punches holes behind each
// Buffer's read head (keeping a BackWindow of recent history) until the total
// is back under the limit. This is what bounds a cache directory even when a
// single huge file is being streamed and never closed — the case whole-file
// eviction can't handle. DiskLimit == 0 disables the disk backstop entirely.
//
// The worker only reacts to a breach. An owner that must stay under the limit,
// because the filesystem ends there, reserves room before it writes: see
// Buffer.ReserveDisk.
type Pool struct {
	name       string
	memBudget  atomic.Int64 // RAM ceiling across Buffers; 0 = unlimited
	diskLimit  atomic.Int64 // on-disk present bytes ceiling; 0 = unlimited
	backWindow int64        // bytes retained behind a read head before punching

	memInUse  atomic.Int64 // sum of resident block RAM across Buffers
	diskInUse atomic.Int64 // sum of on-disk present bytes across Buffers

	reserveMu    sync.Mutex   // serializes admission, so two callers cannot take the same room
	diskReserved atomic.Int64 // admitted by reserveDisk and not released yet

	mu      sync.RWMutex
	buffers map[*Buffer]struct{}

	evictSig chan struct{}
	stopCh   chan struct{}
	worker   sync.Once
	wg       sync.WaitGroup
	closed   atomic.Bool

	statsPunches   atomic.Int64
	statsReclaimed atomic.Int64
}

// PoolConfig configures a Pool.
type PoolConfig struct {
	// Name labels the pool for logging/metrics ("dfs", "usenet").
	Name string

	// MemoryBudget caps the sum of resident block RAM across all Buffers in
	// this pool. 0 = unlimited.
	MemoryBudget int64

	// DiskLimit caps the sum of on-disk present bytes across all Buffers. When
	// exceeded, the pool punches holes behind read heads to reclaim disk.
	// 0 = no disk backstop.
	DiskLimit int64

	// BackWindow is how many bytes behind a Buffer's read head the disk
	// backstop preserves before punching (short seek-backs stay local). Only
	// meaningful when DiskLimit > 0.
	BackWindow int64
}

// PoolStats reports pool-wide counters.
type PoolStats struct {
	MemoryInUse    int64
	MemoryBudget   int64
	DiskInUse      int64
	DiskLimit      int64
	Buffers        int
	DiskPunches    int64
	BytesReclaimed int64
}

// NewPool creates a Pool. If DiskLimit > 0 it starts a background worker that
// reclaims disk by punching behind read heads when the limit is breached.
func NewPool(cfg PoolConfig) *Pool {
	if cfg.BackWindow < 0 {
		cfg.BackWindow = 0
	}
	p := &Pool{
		name:       cfg.Name,
		backWindow: cfg.BackWindow,
		buffers:    make(map[*Buffer]struct{}),
		evictSig:   make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
	}
	p.SetLimits(cfg.MemoryBudget, cfg.DiskLimit)
	return p
}

// SetLimits replaces the RAM budget and the disk limit. 0 = unlimited. What is
// already over a lowered limit goes away with the next writes. Not safe to call
// concurrently with Close.
func (p *Pool) SetLimits(memoryBudget, diskLimit int64) {
	p.memBudget.Store(max(memoryBudget, 0))
	p.diskLimit.Store(max(diskLimit, 0))
	if diskLimit > 0 {
		p.worker.Do(func() {
			p.wg.Add(1)
			go p.diskEvictLoop()
		})
	}
}

// NewBuffer creates a Buffer bound to this pool. Its RAM and disk usage count
// against the pool's budgets.
func (p *Pool) NewBuffer(cfg Config) (*Buffer, error) {
	b, err := newBuffer(p, cfg)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.buffers[b] = struct{}{}
	p.mu.Unlock()
	return b, nil
}

// remove unregisters a Buffer from the pool. Called from Buffer.Close.
func (p *Pool) remove(b *Buffer) {
	p.mu.Lock()
	delete(p.buffers, b)
	p.mu.Unlock()
}

// Stats returns a snapshot of the pool's counters.
func (p *Pool) Stats() PoolStats {
	p.mu.RLock()
	n := len(p.buffers)
	p.mu.RUnlock()
	return PoolStats{
		MemoryInUse:    p.memInUse.Load(),
		MemoryBudget:   p.memBudget.Load(),
		DiskInUse:      p.diskInUse.Load(),
		DiskLimit:      p.diskLimit.Load(),
		Buffers:        n,
		DiskPunches:    p.statsPunches.Load(),
		BytesReclaimed: p.statsReclaimed.Load(),
	}
}

// Close stops the disk worker and closes every Buffer still registered. Safe
// to call when callers already own their Buffers' lifetimes — Buffer.Close is
// idempotent.
func (p *Pool) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(p.stopCh)
	p.wg.Wait()
	p.mu.Lock()
	bufs := make([]*Buffer, 0, len(p.buffers))
	for b := range p.buffers {
		bufs = append(bufs, b)
	}
	p.mu.Unlock()
	var firstErr error
	for _, b := range bufs {
		if err := b.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// --- RAM admission ----------------------------------------------------------

// wouldExceedMemory reports whether caching one more block would push the
// pool's resident total past the budget.
func (p *Pool) wouldExceedMemory() bool {
	b := p.memBudget.Load()
	return b > 0 && p.memInUse.Load()+int64(blockSize) > b
}

func (p *Pool) addBlock() { p.memInUse.Add(int64(blockSize)) }
func (p *Pool) dropBytes(n int64) {
	if n > 0 {
		p.memInUse.Add(-n)
	}
}

// --- Disk accounting + backstop ---------------------------------------------

// addDisk records newly-present on-disk bytes and pokes the backstop if the
// limit is now exceeded.
func (p *Pool) addDisk(n int64) {
	if n <= 0 {
		return
	}
	v := p.diskInUse.Add(n)
	if limit := p.diskLimit.Load(); limit > 0 && v > limit {
		p.signalDiskEvict()
	}
}

// subDisk records on-disk bytes that are no longer present (punched, discarded,
// or a closed Buffer's residual).
func (p *Pool) subDisk(n int64) {
	if n > 0 {
		p.diskInUse.Add(-n)
	}
}

func (p *Pool) signalDiskEvict() {
	select {
	case p.evictSig <- struct{}{}:
	default:
	}
}

func (p *Pool) diskEvictLoop() {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopCh:
			return
		case <-p.evictSig:
			p.reclaimDisk()
		}
	}
}

// reclaimDisk punches holes behind every Buffer's read head (keeping the
// BackWindow) until the pool is back under DiskLimit or there is nothing left
// to safely reclaim. Each pass snapshots the buffer set so it never holds the
// pool lock across a punch syscall.
func (p *Pool) reclaimDisk() {
	limit := p.diskLimit.Load()
	if limit <= 0 {
		return
	}
	for p.diskInUse.Load() > limit {
		p.mu.RLock()
		bufs := make([]*Buffer, 0, len(p.buffers))
		for b := range p.buffers {
			bufs = append(bufs, b)
		}
		p.mu.RUnlock()
		if len(bufs) == 0 {
			return
		}
		var reclaimed int64
		for _, b := range bufs {
			reclaimed += b.reclaimDisk(p.diskInUse.Load()-limit, p.backWindow)
			if p.diskInUse.Load() <= limit {
				return
			}
		}
		if reclaimed == 0 {
			// All remaining data is within the buffers' back-windows; nothing
			// can be reclaimed without disrupting active playback. Accept the
			// bounded overshoot and stop until the next signal.
			return
		}
	}
}

// reserveDisk admits n bytes that are about to be written, so that the pool stays
// under DiskLimit instead of being brought back under it. Whatever is over is
// reclaimed first, through Config.Reclaim, from the Buffers with the most on disk.
//
// Without force it gives up when only data that readers are about to need is left.
// With force it takes that too, and admits the bytes even if nothing is left to
// take, because everything is being read or written right now: a reader waits for
// them, and it may hold the very data another one would have to wait for.
//
// release returns the reservation once the bytes are written. Until then they can
// count twice, which errs on the side of the limit.
func (p *Pool) reserveDisk(n int64, force bool) (release func(), ok bool) {
	limit := p.diskLimit.Load()
	if limit <= 0 || n <= 0 {
		return func() {}, true
	}
	p.reserveMu.Lock()
	defer p.reserveMu.Unlock()

	over := func() int64 { return p.diskInUse.Load() + p.diskReserved.Load() + n - limit }
	if over() > 0 {
		// Take some more than needed. Neighbouring ranges are then punched as one,
		// and only whole pages of a punched range go back to the filesystem.
		p.reclaimFor(over, limit/16, false)
	}
	if force && over() > 0 {
		p.reclaimFor(over, 0, true)
	}
	if over() > 0 && !force {
		return nil, false
	}
	p.diskReserved.Add(n)
	return sync.OnceFunc(func() { p.diskReserved.Add(-n) }), true
}

// reclaimFor asks the Buffers for over()+extra bytes until over() is satisfied or
// they have nothing left to give.
func (p *Pool) reclaimFor(over func() int64, extra int64, active bool) {
	type candidate struct {
		b     *Buffer
		bytes int64
	}
	p.mu.RLock()
	bufs := make([]candidate, 0, len(p.buffers))
	for b := range p.buffers {
		if b.cfg.Reclaim != nil {
			bufs = append(bufs, candidate{b, b.diskBytes.Load()})
		}
	}
	p.mu.RUnlock()
	slices.SortFunc(bufs, func(x, y candidate) int { return cmp.Compare(y.bytes, x.bytes) })

	want := over() + extra
	for _, c := range bufs {
		if want <= 0 {
			return
		}
		freed := c.b.cfg.Reclaim(want, active)
		if freed > 0 {
			p.statsPunches.Add(1)
			p.statsReclaimed.Add(freed)
		}
		want -= freed
	}
}
