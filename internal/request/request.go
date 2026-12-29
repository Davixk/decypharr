package request

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/netbind"
	"github.com/sirrobot01/decypharr/internal/utils"
	"go.uber.org/ratelimit"
	"golang.org/x/net/proxy"
)

var (
	once     sync.Once
	instance *Client
)

type ClientOption func(*Client)

// Client represents an HTTP client with additional capabilities
type Client struct {
	client          *retryablehttp.Client
	httpClient      *http.Client // underlying http client
	rateLimiter     ratelimit.Limiter
	throttle        *Throttle
	rateWaitCeiling time.Duration
	// rateWaitsAbandoned counts give-ups so the log can say how many, not just
	// that one happened. Exposed via RateWaitsAbandoned for callers that want it.
	rateWaitsAbandoned atomic.Int64
	rateWaitLogger     *logger.RateLimitedLogger
	headers            map[string]string
	headersMu          sync.RWMutex
	maxRetries         int
	timeout            time.Duration
	skipTLSVerify      bool
	retryableStatus    map[int]struct{}
	logger             zerolog.Logger
	proxy              string
}

// WithMaxRetries sets the maximum number of retry attempts
func WithMaxRetries(maxRetries int) ClientOption {
	return func(c *Client) {
		c.maxRetries = maxRetries
	}
}

// WithTimeout sets the request timeout
func WithTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		c.timeout = timeout
	}
}

// defaultRateWaitCeiling bounds how long ANY single call will queue for a
// rate-limit token before giving up with a typed transient error.
//
// Sized against the *arr, not the provider: the qBittorrent add runs the
// provider walk synchronously, sonarr gives up at 60s, and a chain can visit
// more than one provider. Ten seconds keeps the worst realistic case inside
// that budget while still absorbing ordinary pacing, which at 250/min is a
// 240ms gap — three orders of magnitude below this.
//
// Zero disables the ceiling, for callers that genuinely want to wait.
const defaultRateWaitCeiling = 10 * time.Second

// WithRateWaitCeiling overrides how long a call may queue for a token.
func WithRateWaitCeiling(d time.Duration) ClientOption {
	return func(c *Client) {
		c.rateWaitCeiling = d
	}
}

// WithThrottle shares a cooldown with the other clients of one API key.
func WithThrottle(throttle *Throttle) ClientOption {
	return func(c *Client) {
		c.throttle = throttle
	}
}

// WithRateLimiter sets a rate limiter
func WithRateLimiter(rl ratelimit.Limiter) ClientOption {
	return func(c *Client) {
		c.rateLimiter = rl
	}
}

// WithHeaders sets default headers
func WithHeaders(headers map[string]string) ClientOption {
	return func(c *Client) {
		c.headersMu.Lock()
		c.headers = headers
		c.headersMu.Unlock()
	}
}

func (c *Client) SetHeader(key, value string) {
	c.headersMu.Lock()
	c.headers[key] = value
	c.headersMu.Unlock()
}

func WithLogger(logger zerolog.Logger) ClientOption {
	return func(c *Client) {
		c.logger = logger
	}
}

func WithTransport(transport *http.Transport) ClientOption {
	return func(c *Client) {
		c.httpClient.Transport = transport
	}
}

// WithRetryableStatus adds status codes that should trigger a retry
func WithRetryableStatus(statusCodes ...int) ClientOption {
	return func(c *Client) {
		c.retryableStatus = make(map[int]struct{}) // reset the map
		for _, code := range statusCodes {
			c.retryableStatus[code] = struct{}{}
		}
	}
}

func WithProxy(proxyURL string) ClientOption {
	return func(c *Client) {
		c.proxy = proxyURL
	}
}

// priorityLimiter is a rate limiter whose callers can be ranked and can leave.
type priorityLimiter interface {
	Wait(ctx context.Context, priority utils.Priority) error
}

type priorityKey struct{}

// WithPriority ranks the requests made with ctx against the others waiting for
// the same rate limit. Without it a request has utils.PriorityNormal.
func WithPriority(ctx context.Context, priority utils.Priority) context.Context {
	return context.WithValue(ctx, priorityKey{}, priority)
}

func priorityOf(ctx context.Context) utils.Priority {
	if priority, ok := ctx.Value(priorityKey{}).(utils.Priority); ok {
		return priority
	}
	return utils.PriorityNormal
}

type retriedKey struct{}

// Retried reports whether resp answers a repeated attempt. An earlier attempt
// may then have reached the server, so the answer does not prove that a request
// with side effects had none. Without that information it reports true.
func Retried(resp *http.Response) bool {
	if resp == nil || resp.Request == nil {
		return true
	}
	retried, ok := resp.Request.Context().Value(retriedKey{}).(*atomic.Bool)
	return !ok || retried.Load()
}

// notSentError marks a request that never left this process.
type notSentError struct{ error }

func (e notSentError) Unwrap() error { return e.error }

// NotSent reports whether err means that not even a first attempt was sent.
func NotSent(err error) bool {
	var mark notSentError
	return errors.As(err, &mark)
}

// awaitTurn blocks until this client may send one request to the provider. Every
// attempt passes it, first tries and retries alike: an unmetered retry spends
// the provider budget the limiter exists to protect.
func (c *Client) awaitTurn(ctx context.Context, host string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var ceiling <-chan time.Time
	if c.rateWaitCeiling > 0 {
		timer := time.NewTimer(c.rateWaitCeiling)
		defer timer.Stop()
		ceiling = timer.C
	}

	// The provider asked this API key to pause. A pause that ends within the
	// ceiling is waited out, like any other wait in here. A longer one is
	// reported at once: waiting cannot help, and sending spends the lockout.
	for wait := c.throttle.Remaining(host); wait > 0; wait = c.throttle.Remaining(host) {
		if c.rateWaitCeiling > 0 && wait > c.rateWaitCeiling {
			return &ThrottledError{RetryAfter: wait}
		}
		pause := time.NewTimer(wait)
		select {
		case <-pause.C:
		case <-ctx.Done():
			pause.Stop()
			return ctx.Err()
		case <-ceiling:
			pause.Stop()
			return &ThrottledError{RetryAfter: c.throttle.Remaining(host)}
		}
	}

	if c.rateLimiter == nil {
		return nil
	}
	// Then wait for a rate-limit token.
	//
	// 🔴 THE WAIT HAS A CEILING, BECAUSE CANCELLATION ALONE CANNOT END IT.
	//
	// Most provider calls are built with http.NewRequest and carry
	// context.Background(), so there is nothing to cancel. On fork.77, 151 of 176
	// workers were asleep waiting for one provider's tokens. The pool was
	// exhausted, the synchronous qBittorrent add handler was never serviced, and
	// the *arrs saw a dead download client while the process idled at 0.28% CPU.
	//
	// A ceiling turns that unbounded park into a fast, typed answer. If we are
	// this far behind the configured rate, the provider is not going to accept
	// this request in time to matter, and RateLimitedError is exactly what the
	// situation is. The classifier already treats it as transient and HOLDS the
	// entry, so nothing is refused on the strength of our own congestion.
	ready := make(chan struct{})
	if limiter, ok := c.rateLimiter.(priorityLimiter); ok {
		// Leaves the queue with the caller, so a caller that gives up does not
		// spend a token on a request it will never send.
		waitCtx, leave := context.WithCancel(ctx)
		defer leave()
		go func() {
			if limiter.Wait(waitCtx, priorityOf(ctx)) == nil {
				close(ready)
			}
		}()
	} else {
		// Take cannot be cancelled. Its goroutine stays behind until its turn.
		go func() {
			c.rateLimiter.Take()
			close(ready)
		}()
	}

	select {
	case <-ready:
	case <-ctx.Done():
		return ctx.Err()
	case <-ceiling:
		// 🔊 NEVER SILENT. A bounded wait that gives up quietly just moves
		// the invisibility: the fork.77 and fork.78 hangs were undetectable
		// from inside this process until an *arr complained, and the only
		// reason they were understood at all is that someone took a
		// goroutine dump.
		//
		// This line is the signal that the ceiling is doing work — which
		// also means it is the signal that something upstream is wrong,
		// because at ordinary pacing it can never fire. Rate-limited per
		// host so a congested provider reports once a minute rather than
		// once per abandoned call, and counted so the log says how many
		// gave up rather than merely that one did.
		abandoned := c.rateWaitsAbandoned.Add(1)
		// Guarded because a Client built outside New() has no logger, and a
		// nil collaborator that panics on the failure path is worse than the
		// failure it was added to report.
		if c.rateWaitLogger != nil {
			c.rateWaitLogger.Warn("rate-wait-ceiling:"+host).
				Str("host", host).
				Dur("ceiling", c.rateWaitCeiling).
				Int64("abandoned_total", abandoned).
				Msg("Gave up queueing for a rate-limit token; the entry is being held rather than refused. " +
					"At healthy pacing this never fires — if it repeats, this provider is over-subscribed")
		}

		return fmt.Errorf("%w: waited %s for a rate-limit token without reaching the front of the queue",
			customerror.RateLimitedError, c.rateWaitCeiling)
	}
	return nil
}

// Do performs an HTTP request with retries for certain status codes
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	// Apply headers
	c.headersMu.RLock()
	if c.headers != nil {
		for key, value := range c.headers {
			req.Header.Set(key, value)
		}
	}
	c.headersMu.RUnlock()

	if err := c.awaitTurn(req.Context(), req.URL.Host); err != nil {
		return nil, notSentError{err}
	}
	req = req.WithContext(context.WithValue(req.Context(), retriedKey{}, new(atomic.Bool)))

	// Convert to retryablehttp request
	retryReq, err := retryablehttp.FromRequest(req)
	if err != nil {
		return nil, fmt.Errorf("creating retryable request: %w", err)
	}

	return c.client.Do(retryReq)
}

// MakeRequest performs an HTTP request and returns the response body as bytes
func (c *Client) MakeRequest(req *http.Request) ([]byte, error) {
	res, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	defer func() {
		if err := res.Body.Close(); err != nil {
			c.logger.Printf("Failed to close response body: %v", err)
		}
	}()

	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP error %d: %s", res.StatusCode, string(bodyBytes))
	}

	return bodyBytes, nil
}

func (c *Client) Get(url string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("creating GET request: %w", err)
	}

	return c.Do(req)
}

// zerologAdapter bridges zerolog to the retryablehttp.Logger interface so that
// retry events (including 429 backoffs) appear in decypharr's structured log.
type zerologAdapter struct{ log zerolog.Logger }

func (z zerologAdapter) Printf(format string, args ...interface{}) {
	z.log.Debug().Msgf(format, args...)
}

// retryAfterBackoff extends DefaultBackoff with Retry-After header support.
// When a 429 response carries a Retry-After header decypharr waits exactly as
// long as the server requests instead of using jittered exponential backoff.
func retryAfterBackoff(min, max time.Duration, attemptNum int, resp *http.Response) time.Duration {
	if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
		if wait := retryAfter(resp); wait > 0 {
			if wait > max {
				return max
			}
			return wait
		}
	}
	return retryablehttp.DefaultBackoff(min, max, attemptNum, resp)
}

// classSpecs adapts the config's string-keyed bindings to netbind's Class keys.
// The indirection keeps netbind free of a config dependency, so it stays
// testable without a loaded configuration.
func classSpecs(raw map[string]string) map[netbind.Class]string {
	out := make(map[netbind.Class]string, len(raw))
	for name, spec := range raw {
		out[netbind.Class(name)] = spec
	}
	return out
}

// New creates a new HTTP client with the specified options
func New(options ...ClientOption) *Client {
	client := &Client{
		maxRetries:      5,
		rateWaitCeiling: defaultRateWaitCeiling,
		rateWaitLogger:  logger.NewRateLimitedLogger(),
		skipTLSVerify:   true,
		retryableStatus: map[int]struct{}{
			http.StatusTooManyRequests:     {},
			http.StatusInternalServerError: {},
			http.StatusBadGateway:          {},
			http.StatusServiceUnavailable:  {},
			http.StatusGatewayTimeout:      {},
		},
		logger:  logger.New("request"),
		timeout: 60 * time.Second,
		proxy:   "",
		headers: make(map[string]string),
	}

	// Create default http client
	client.httpClient = &http.Client{
		Timeout: client.timeout,
	}

	// Apply options before configuring transport
	for _, option := range options {
		option(client)
	}

	client.httpClient.Timeout = client.timeout

	// Check if transport was set by WithTransport option
	if client.httpClient.Transport == nil {
		// Every HTTP client in decypharr is built here, so binding the dialer
		// at this one point covers all of them. The class is `default`; a
		// dial resolves the binding fresh each time, so a reconnected tunnel is
		// picked up and a vanished one FAILS the dial rather than silently
		// leaving on the ordinary route.
		binder := netbind.New(classSpecs(config.Get().NetworkBinding.Bindings()))
		transport := &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: client.skipTLSVerify,
			},
			DialContext:           binder.DialContext(netbind.ClassDefault, 30*time.Second, 15*time.Second),
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   10,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ForceAttemptHTTP2:     true,
		}

		// Configure proxy if needed
		SetProxy(transport, client.proxy)

		// Set the transport to the client
		client.httpClient.Transport = transport
	}

	// Create retryablehttp client
	retryClient := retryablehttp.NewClient()
	retryClient.HTTPClient = client.httpClient
	retryClient.RetryMax = client.maxRetries
	retryClient.RetryWaitMin = 1 * time.Second
	retryClient.RetryWaitMax = 30 * time.Second
	retryClient.Logger = zerologAdapter{log: client.logger}
	retryClient.Backoff = retryAfterBackoff

	retryClient.PrepareRetry = func(req *http.Request) error {
		if retried, ok := req.Context().Value(retriedKey{}).(*atomic.Bool); ok {
			retried.Store(true)
		}
		return client.awaitTurn(req.Context(), req.URL.Host)
	}

	// Custom retry policy based on retryable status codes
	retryClient.CheckRetry = func(ctx context.Context, resp *http.Response, err error) (bool, error) {
		// Don't retry on context errors
		if ctx.Err() != nil {
			return false, ctx.Err()
		}

		// 🔴 THE STATUS LIST IS AUTHORITATIVE. IT USED TO BE ADDITIVE, WHICH
		// MADE IT IMPOSSIBLE TO TURN A RETRY OFF.
		//
		// DefaultRetryPolicy was consulted FIRST and retries 429 and 5xx on its
		// own, so the configured list could only ever ADD codes. Removing 429
		// from a client's list — the obvious way to stop retrying a rate limit —
		// changed nothing at all, and did so silently.
		//
		// That mattered because retrying a 429 is actively harmful on
		// RealDebrid: its limit is global across every endpoint and refused
		// requests count toward it, so each retry spends the budget that decides
		// the next answer. Measured live, an add refusal comes back in ~0.15s
		// while decypharr took a median 205s to record the verdict — six
		// requests separated by a backoff capped at 30s, holding a worker
		// through the short bursts of capacity it was waiting for.
		//
		// A transport failure has no status to consult, so DefaultRetryPolicy
		// still decides those. A response that arrived is judged ONLY by the
		// configured list — which by default still carries 429 and the 5xx set,
		// so every client that does not override it behaves exactly as before.
		if resp == nil || err != nil {
			shouldRetry, defaultErr := retryablehttp.DefaultRetryPolicy(ctx, resp, err)
			if defaultErr != nil {
				return false, defaultErr
			}
			return shouldRetry, nil
		}

		// Heard on every client, also on one that does not retry a 429: the other
		// clients of this key share the limit and must stop too.
		pause := time.Duration(0)
		if resp.StatusCode == http.StatusTooManyRequests {
			pause = retryAfter(resp)
			if client.throttle.Trip(resp.Request.URL.Host, pause) {
				client.logger.Warn().
					Str("host", resp.Request.URL.Host).
					Dur("retry_after", pause).
					Msg("Provider asked for a pause; holding every request this API key makes to it")
			}
		}

		if _, ok := client.retryableStatus[resp.StatusCode]; ok {
			// The pause cannot end within one retry wait, so another attempt
			// would only be refused again.
			if pause > retryClient.RetryWaitMax {
				return false, &ThrottledError{RetryAfter: pause}
			}
			return true, nil
		}
		return false, nil
	}

	// SURFACE THE STATUS THE LIBRARY THROWS AWAY.
	//
	// retryablehttp's default give-up path drains and closes the response and
	// returns `giving up after N attempt(s)` carrying NO status at all. That is
	// by design on its side, and it cost three separate diagnoses here: an
	// operator staring at 12,123 identical warnings had no way to tell a 429
	// (self-inflicted rate limit — the interesting case) from a 503 (provider
	// outage) from a transport failure.
	//
	// The body snippet is bounded because a provider error page can be large
	// and this is a log line, not a payload. What matters is the status and the
	// first line of whatever it said.
	retryClient.ErrorHandler = func(resp *http.Response, err error, attempts int) (*http.Response, error) {
		if resp == nil {
			return nil, fmt.Errorf("request failed after %d attempt(s): %w", attempts, err)
		}
		defer resp.Body.Close()
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		detail := strings.TrimSpace(string(snippet))
		if detail == "" {
			detail = "(empty body)"
		}
		giveUp := fmt.Errorf("%s %s gave up after %d attempt(s): status %d: %s",
			resp.Request.Method, resp.Request.URL, attempts, resp.StatusCode, detail)
		rateLimited := resp.StatusCode == http.StatusTooManyRequests
		if err != nil && !(rateLimited && errors.Is(err, customerror.RateLimitedError)) {
			// Why the retries stopped early: the caller left, or no token came.
			giveUp = fmt.Errorf("%w: %w", err, giveUp)
		}

		// AND TYPE THE ONE STATUS A CALLER MUST BE ABLE TO ACT ON.
		//
		// 429 is in retryableStatus, so a rate-limited request is retried to
		// exhaustion and only ever reaches its caller through this handler —
		// which means the provider-side switch statements that map status codes
		// to typed errors NEVER SEE IT. Every one of them lands on its default
		// branch and produces an untyped string.
		//
		// That is exactly how a rate limit became a refused grab: the add path
		// classifies a failure by TYPE to decide whether to hold the entry or
		// fail it back to the *arr, the type was absent, and "I could not
		// classify this" means refuse. So a self-inflicted 429 — the most
		// transient condition in the system, clearing in seconds — was answered
		// with a permanent-looking 400 and the release was lost.
		//
		// Typed HERE rather than per provider because this is the only place
		// that still knows the status. Doing it in five provider packages would
		// mean five switches that are all unreachable for this case.
		if rateLimited {
			return nil, fmt.Errorf("%w: %w", &ThrottledError{RetryAfter: retryAfter(resp)}, giveUp)
		}
		return nil, giveUp
	}

	client.client = retryClient

	return client
}

func Default() *Client {
	once.Do(func() {
		instance = New()
	})
	return instance
}

func SetProxy(transport *http.Transport, proxyURL string) {
	if proxyURL != "" {
		if strings.HasPrefix(proxyURL, "socks5://") {
			// Handle SOCKS5 proxy
			socksURL, err := url.Parse(proxyURL)
			if err == nil {
				auth := &proxy.Auth{}
				if socksURL.User != nil {
					auth.User = socksURL.User.Username()
					password, _ := socksURL.User.Password()
					auth.Password = password
				}

				dialer, err := proxy.SOCKS5("tcp", socksURL.Host, auth, proxy.Direct)
				if err == nil {
					transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
						return dialer.Dial(network, addr)
					}
				}
			}
		} else {
			_proxy, err := url.Parse(proxyURL)
			if err == nil {
				transport.Proxy = http.ProxyURL(_proxy)
			}
		}
	} else {
		transport.Proxy = http.ProxyFromEnvironment
	}
}

// RateWaitsAbandoned reports how many calls have given up queueing for a
// rate-limit token on this client.
//
// Zero is the healthy value and stays zero at ordinary pacing. A rising count
// means this client is asking faster than its configured rate for long enough
// to matter, which is the condition that exhausted the worker pool twice before
// anything bounded it.
func (c *Client) RateWaitsAbandoned() int64 {
	return c.rateWaitsAbandoned.Load()
}
