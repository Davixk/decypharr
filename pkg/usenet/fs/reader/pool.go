package reader

import (
	"sync"

	"github.com/sirrobot01/decypharr/internal/buffer"
	"github.com/sirrobot01/decypharr/internal/config"
)

// usenet owns its streaming-buffer pool here rather than the buffer package
// owning a "usenet" singleton — the buffer package stays generic. The pool is
// created once with the configured usenet budgets and shared across every
// SegmentCache. Each stream bounds its own disk use with the sliding-window sweep
// (see SegmentCache.sweepWindow). The pool's disk limit, off by default, bounds
// the sum of them.
var (
	bufPoolOnce sync.Once
	bufPool     *buffer.Pool

	// usenetMemoryPool is its counterpart without the disk tier.
	usenetMemoryPool = sync.OnceValue(func() *memoryPool {
		return newMemoryPool(config.Get().Usenet.BufferMemoryBytes())
	})
)

func usenetBufferPool() *buffer.Pool {
	bufPoolOnce.Do(func() {
		bufPool = buffer.NewPool(buffer.PoolConfig{Name: "usenet"})
		applyBufferLimits(bufPool, config.Get().Usenet)
	})
	return bufPool
}

// ConfigureBuffers applies the configured limits to the shared pools. They outlive
// a restart from the settings page, so creating them is not enough. It returns the
// limits now in force.
func ConfigureBuffers(cfg config.Usenet) buffer.PoolStats {
	usenetMemoryPool().setBudget(cfg.BufferMemoryBytes())
	pool := usenetBufferPool()
	applyBufferLimits(pool, cfg)
	return pool.Stats()
}

// applyBufferLimits sets the limits of cfg on pool. A disk limit that cannot be
// read counts as none, which usenet.New reports.
func applyBufferLimits(pool *buffer.Pool, cfg config.Usenet) {
	diskLimit, _ := cfg.BufferDiskLimitBytes()
	pool.SetLimits(cfg.BufferMemoryBytes(), diskLimit)
}
