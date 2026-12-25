package request

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"go.uber.org/ratelimit"
)

type countingLimiter struct{ takes atomic.Int64 }

func (l *countingLimiter) Take() time.Time {
	l.takes.Add(1)
	return time.Now()
}

// answers serves the given statuses in order, repeating the last one. A 429
// carries retryAfter when it is set.
func answers(t *testing.T, retryAfter string, statuses ...int) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	calls := new(atomic.Int64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(calls.Add(1))
		status := statuses[min(n, len(statuses))-1]
		if status == http.StatusTooManyRequests && retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	return server, calls
}

func get(ctx context.Context, t *testing.T, client *Client, url string) error {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	return err
}

func TestLongRetryAfterStopsEveryClientOfTheKey(t *testing.T) {
	// RealDebrid's main client does not retry a 429. It must raise the cooldown
	// all the same.
	for name, first := range map[string][]ClientOption{
		"client that retries 429": {WithMaxRetries(3)},
		"client that does not":    {WithMaxRetries(3), WithRetryableStatus()},
	} {
		t.Run(name, func(t *testing.T) {
			server, calls := answers(t, "300", http.StatusTooManyRequests)
			throttle := new(Throttle)
			begin := time.Now()

			_ = get(t.Context(), t, New(append(first, WithThrottle(throttle))...), server.URL)
			if got := calls.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1; a five minute pause must not be retried into", got)
			}

			err := get(t.Context(), t, New(WithThrottle(throttle)), server.URL)
			var throttled *ThrottledError
			if !errors.As(err, &throttled) || throttled.RetryAfter < 4*time.Minute {
				t.Fatalf("second client error = %v, want a ThrottledError of about 5m", err)
			}
			// The add path holds a grab on this type and refuses anything else.
			if !errors.Is(err, customerror.RateLimitedError) {
				t.Fatalf("error = %v, want RateLimitedError", err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1; the second client did not see the cooldown", got)
			}
			if elapsed := time.Since(begin); elapsed > 2*time.Second {
				t.Fatalf("took %s, want an immediate answer", elapsed)
			}
		})
	}
}

func TestLongRetryAfterGiveUpKeepsItsDiagnostics(t *testing.T) {
	server, _ := answers(t, "300", http.StatusTooManyRequests)
	err := get(t.Context(), t, New(), server.URL)
	var throttled *ThrottledError
	if !errors.As(err, &throttled) || throttled.RetryAfter != 5*time.Minute {
		t.Fatalf("error = %v, want a ThrottledError of 5m", err)
	}
	if !strings.Contains(err.Error(), "status 429") {
		t.Fatalf("the give-up lost its status: %v", err)
	}
}

// A pause of a second is an ordinary wait, not a reason to fail a read.
func TestShortRetryAfterIsWaitedOut(t *testing.T) {
	server, calls := answers(t, "1", http.StatusTooManyRequests, http.StatusOK)
	throttle := new(Throttle)
	_ = get(t.Context(), t, New(WithRetryableStatus(), WithThrottle(throttle)), server.URL)

	begin := time.Now()
	if err := get(t.Context(), t, New(WithRetryableStatus(), WithThrottle(throttle)), server.URL); err != nil {
		t.Fatalf("second client error = %v, want it to wait and succeed", err)
	}
	if elapsed := time.Since(begin); elapsed < 700*time.Millisecond {
		t.Fatalf("the second client waited %s, want about 1s", elapsed)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

func TestWaitingOutAPauseCanBeCancelled(t *testing.T) {
	throttle := new(Throttle)
	throttle.Trip("example.invalid", 5*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	begin := time.Now()
	err := get(ctx, t, New(WithThrottle(throttle)), "http://example.invalid/")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("an abandoned request waited %s", elapsed)
	}
}

func TestRetriesPassTheRateLimiter(t *testing.T) {
	server, calls := answers(t, "", http.StatusTooManyRequests)
	limiter := new(countingLimiter)
	_ = get(t.Context(), t, New(WithMaxRetries(1), WithRateLimiter(limiter)), server.URL)
	if calls.Load() != 2 || limiter.takes.Load() != 2 {
		t.Fatalf("the limiter was charged %d times for %d requests, want 2 and 2", limiter.takes.Load(), calls.Load())
	}
}

// A retry waits for its token under the same ceiling as a first attempt. An
// unbounded Take() there would bring back the parked workers.
func TestARetrysTokenWaitIsBounded(t *testing.T) {
	server, calls := answers(t, "", http.StatusBadGateway)
	client := New(
		WithMaxRetries(1),
		WithRateLimiter(ratelimit.New(1, ratelimit.Per(time.Hour))),
		WithRateWaitCeiling(100*time.Millisecond),
	)
	done := make(chan error, 1)
	go func() { done <- get(t.Context(), t, client, server.URL) }()
	select {
	case err := <-done:
		if !errors.Is(err, customerror.RateLimitedError) {
			t.Fatalf("error = %v, want RateLimitedError", err)
		}
		if !strings.Contains(err.Error(), "status 502") {
			t.Fatalf("the answer that caused the retry was lost: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a retry is still queued for a token")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1; the retry went out without a token", got)
	}
}

func TestACooldownBelongsToOneHost(t *testing.T) {
	cdn, _ := answers(t, "300", http.StatusTooManyRequests)
	api, calls := answers(t, "", http.StatusOK)
	client := New(WithThrottle(new(Throttle)))
	_ = get(t.Context(), t, client, cdn.URL)
	if err := get(t.Context(), t, client, api.URL); err != nil || calls.Load() != 1 {
		t.Fatalf("a busy CDN stopped the provider API: %v", err)
	}
}

func TestTripNeverShortensACooldown(t *testing.T) {
	throttle := new(Throttle)
	throttle.Trip("host", time.Hour)
	if throttle.Trip("host", time.Minute) {
		t.Fatal("a shorter pause moved the deadline")
	}
	if got := throttle.Remaining("host"); got < 59*time.Minute {
		t.Fatalf("Remaining() = %s, want about 1h", got)
	}
	throttle.Trip("host", 24*time.Hour)
	if got := throttle.Remaining("host"); got > maxThrottle {
		t.Fatalf("Remaining() = %s, want at most %s", got, maxThrottle)
	}
}

func TestRetryAfterHeader(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"":                  0,
		"-5":                0,
		"soon":              0,
		"7":                 7 * time.Second,
		"99999999999999999": maxThrottle,
	} {
		resp := &http.Response{Header: http.Header{"Retry-After": {value}}}
		if got := retryAfter(resp); got != want {
			t.Errorf("retryAfter(%q) = %s, want %s", value, got, want)
		}
	}
	date := time.Now().Add(time.Minute).UTC().Format(http.TimeFormat)
	if got := retryAfter(&http.Response{Header: http.Header{"Retry-After": {date}}}); got < 50*time.Second || got > time.Minute {
		t.Errorf("retryAfter(date) = %s, want about 1m", got)
	}
}
