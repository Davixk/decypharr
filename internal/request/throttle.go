package request

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
)

// maxThrottle bounds one cooldown, so a bad Retry-After value cannot stop a
// provider until restart.
const maxThrottle = 2 * time.Hour

// Throttle holds the cooldowns of one API key. Providers count their limits per
// key, so every client that uses the key shares one Throttle.
//
// A cooldown belongs to the host that asked for it. The same clients also read
// from download CDNs, and a busy CDN must not stop the provider's API.
type Throttle struct {
	mu    sync.Mutex
	until map[string]time.Time // by host
}

// Trip starts a cooldown of d for host and reports whether it moved the
// deadline. It never shortens a cooldown that is already running.
func (t *Throttle) Trip(host string, d time.Duration) bool {
	if t == nil || d <= 0 {
		return false
	}
	deadline := time.Now().Add(min(d, maxThrottle))
	t.mu.Lock()
	defer t.mu.Unlock()
	if !deadline.After(t.until[host]) {
		return false
	}
	if t.until == nil {
		t.until = make(map[string]time.Time)
	}
	t.until[host] = deadline
	return true
}

// Remaining returns how long the cooldown of host has left.
func (t *Throttle) Remaining(host string) time.Duration {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(time.Until(t.until[host]), 0)
}

// ThrottledError is a RateLimitedError that knows how long the provider asked
// us to pause. RetryAfter is zero when it gave no duration.
type ThrottledError struct {
	RetryAfter time.Duration
}

func (e *ThrottledError) Error() string {
	if e.RetryAfter <= 0 {
		return customerror.RateLimitedError.Error()
	}
	return fmt.Sprintf("%s, retry in %s", customerror.RateLimitedError.Error(), e.RetryAfter.Round(time.Second))
}

// Unwrap keeps the type the add path reads to hold a grab instead of refusing it.
func (e *ThrottledError) Unwrap() error {
	return customerror.RateLimitedError
}

// retryAfter reads the Retry-After header of resp. It returns zero when the
// header is missing or invalid.
func retryAfter(resp *http.Response) time.Duration {
	value := resp.Header.Get("Retry-After")
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		// Capped before the multiplication, which a huge value would overflow.
		return time.Duration(min(max(seconds, 0), int(maxThrottle/time.Second))) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(time.Until(at), 0)
	}
	return 0
}
