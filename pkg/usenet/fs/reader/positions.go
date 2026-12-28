package reader

import (
	"context"
	"slices"
	"sync"
	"time"
)

// positions tracks where the streams of one file are. They share one reader, so
// what one of them is done with can be what another one needs next. A stream is
// recognized by the Done channel of its request context, like a prefetchScope.
type positions struct {
	ahead int // segments of read-ahead

	mu   sync.Mutex
	list []position
}

type position struct {
	done        <-chan struct{} // nil for reads without a cancelable context
	first, last int             // segments of the latest read
	ahead       int
	used        time.Time
}

// contains reports whether the stream needs a segment next. That includes the ones
// it read last, because the next read may start in them.
func (p position) contains(segIdx int) bool {
	return segIdx >= p.first && segIdx <= p.last+p.ahead
}

func (p position) ended() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// expired gives an ended stream the grace its downloads have. Players and mounts
// ask for a file in many short requests.
func (p position) expired() bool {
	return p.ended() && time.Since(p.used) >= prefetchLingerDuration
}

type positionSet []position

func (s positionSet) contains(segIdx int) bool {
	return slices.ContainsFunc(s, func(p position) bool { return p.contains(segIdx) })
}

// move records the latest read of the stream behind ctx, and reports whether it
// went on to other segments. A request that goes on where an ended one stopped
// takes its place.
func (p *positions) move(ctx context.Context, first, last int) bool {
	next := position{done: ctx.Done(), first: first, last: last, ahead: p.ahead, used: time.Now()}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneLocked()
	at := slices.IndexFunc(p.list, func(known position) bool { return known.done == next.done })
	if at < 0 {
		at = slices.IndexFunc(p.list, func(known position) bool {
			return known.ended() && first >= known.first-1 && first <= known.last+known.ahead+1
		})
	}
	if at < 0 {
		p.list = append(p.list, next)
		return true
	}
	known := p.list[at]
	p.list[at] = next
	return known.first != first || known.last != last
}

// touch restarts the grace of a stream at the end of a read.
func (p *positions) touch(ctx context.Context) {
	done := ctx.Done()
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.list {
		if p.list[i].done == done {
			p.list[i].used = time.Now()
		}
	}
}

func (p *positions) pruneLocked() {
	p.list = slices.DeleteFunc(p.list, position.expired)
}

func (p *positions) snapshot() positionSet {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneLocked()
	return slices.Clone(p.list)
}

func (p *positions) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneLocked()
	return len(p.list)
}

// wants reports whether reading ahead a segment still makes sense. After a seek,
// the queue is full of segments for the request that has ended.
func (p *positions) wants(segIdx int) bool {
	open := false
	for _, pos := range p.snapshot() {
		if pos.ended() {
			continue
		}
		if pos.contains(segIdx) {
			return true
		}
		open = true
	}
	return !open
}

// idleFor reports whether no stream has read for d.
func (p *positions) idleFor(d time.Duration) bool {
	return !slices.ContainsFunc(p.snapshot(), func(pos position) bool { return time.Since(pos.used) < d })
}
