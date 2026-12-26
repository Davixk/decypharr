package utils

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// A caller that gives up must not spend a token. When it does, enough of them
// use up the whole rate and nobody is served again.
func TestLimiterChargesNothingForAnAbandonedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := NewLimiter(60, time.Minute, 0) // one a second
		if err := limiter.Wait(t.Context(), PriorityNormal); err != nil {
			t.Fatal(err)
		}
		for range 300 {
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if limiter.Wait(ctx, PriorityNormal) == nil {
					t.Error("served before a token was due")
				}
			}()
		}
		time.Sleep(500 * time.Millisecond)

		start := time.Now()
		if err := limiter.Wait(t.Context(), PriorityNormal); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited != 500*time.Millisecond {
			t.Fatalf("waited %s behind callers that had left, want 500ms", waited)
		}
	})
}

func TestLimiterServesByPriorityThenAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := NewLimiter(60, time.Minute, 0)
		_ = limiter.Wait(t.Context(), PriorityNormal)

		served := make(chan string, 4)
		for _, call := range []struct {
			name     string
			priority Priority
		}{{"low", PriorityLow}, {"normal 1", PriorityNormal}, {"normal 2", PriorityNormal}, {"high", PriorityHigh}} {
			go func() {
				_ = limiter.Wait(t.Context(), call.priority)
				served <- call.name
			}()
			synctest.Wait()
		}
		for _, want := range []string{"high", "normal 1", "normal 2", "low"} {
			if got := <-served; got != want {
				t.Fatalf("served %q, want %q", got, want)
			}
		}
	})
}

func TestLimiterKeepsItsRateAndSavesABurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := NewLimiter(60, time.Minute, 5)
		spend := func(calls int) time.Duration {
			start := time.Now()
			for range calls {
				limiter.Take()
			}
			return time.Since(start)
		}
		if took := spend(11); took != 10*time.Second {
			t.Fatalf("11 calls took %s from a cold start, want 10s", took)
		}
		time.Sleep(time.Hour)
		if took := spend(6); took != 0 {
			t.Fatalf("the saved burst took %s, want none", took)
		}
		if took := spend(3); took != 3*time.Second {
			t.Fatalf("3 calls after the burst took %s, want 3s", took)
		}
	})
}
