package utils

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Priority orders the callers waiting for a Limiter's next token.
type Priority int

const (
	// PriorityHigh is for calls that shrink the work or serve a reader: deletes,
	// placement releases, link unlocks.
	PriorityHigh Priority = iota
	PriorityNormal
	// PriorityLow is for bulk background work that can wait for a quiet moment.
	PriorityLow

	priorityCount
)

// Limiter paces calls at a fixed rate and serves the highest priority first,
// oldest first within a priority. Idle time is saved up as a small burst.
//
// 🔴 A CALLER THAT STOPS WAITING COSTS NOTHING. go.uber.org/ratelimit reserves a
// slot the moment Take is called, so a caller that gives up still spends the
// token it never used. Once callers arrive about as fast as tokens do, every
// token goes to a caller that already left, nobody is ever served again, and the
// queue cannot drain. Measured in production as 28,093 give-ups in two hours,
// still climbing after new work had stopped.
type Limiter struct {
	perRequest time.Duration
	maxSlack   time.Duration

	mu      sync.Mutex
	last    time.Time // when the last token was due
	waiting [priorityCount][]chan struct{}
	armed   bool // a timer will serve the next waiter
}

// NewLimiter allows rate calls per period, plus a burst of up to slack calls
// after idling.
func NewLimiter(rate int, per time.Duration, slack int) *Limiter {
	perRequest := per / time.Duration(rate)
	return &Limiter{perRequest: perRequest, maxSlack: time.Duration(slack) * perRequest}
}

// Wait blocks until the caller may proceed or ctx is done. It spends a token
// only when it returns nil.
func (l *Limiter) Wait(ctx context.Context, priority Priority) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	priority = min(max(priority, PriorityHigh), PriorityLow)
	turn := make(chan struct{})

	l.mu.Lock()
	l.waiting[priority] = append(l.waiting[priority], turn)
	l.serve()
	l.mu.Unlock()

	select {
	case <-turn:
		return nil
	case <-ctx.Done():
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	index := slices.Index(l.waiting[priority], turn)
	if index < 0 {
		// Served while leaving. The token is spent, so the caller may use it.
		return nil
	}
	l.waiting[priority] = slices.Delete(l.waiting[priority], index, index+1)
	return ctx.Err()
}

// Take implements ratelimit.Limiter for callers that cannot stop waiting.
func (l *Limiter) Take() time.Time {
	_ = l.Wait(context.Background(), PriorityNormal)
	return time.Now()
}

// serve hands out every token that is due and arms a timer for the next one.
// The caller holds mu.
func (l *Limiter) serve() {
	for !l.armed {
		queue := l.nextQueue()
		if queue == nil {
			return
		}
		now := time.Now()
		due := now
		if !l.last.IsZero() {
			due = l.last.Add(l.perRequest)
			if earliest := now.Add(-l.maxSlack); due.Before(earliest) {
				due = earliest
			}
		}
		if wait := due.Sub(now); wait > 0 {
			l.armed = true
			time.AfterFunc(wait, func() {
				l.mu.Lock()
				defer l.mu.Unlock()
				l.armed = false
				l.serve()
			})
			return
		}
		l.last = due
		close((*queue)[0])
		*queue = slices.Delete(*queue, 0, 1)
	}
}

func (l *Limiter) nextQueue() *[]chan struct{} {
	for priority := range l.waiting {
		if len(l.waiting[priority]) > 0 {
			return &l.waiting[priority]
		}
	}
	return nil
}
