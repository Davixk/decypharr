package manager

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"errors"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// 🔴 THE LOAD REPRODUCTION. THE ONLY THING THAT HAS EVER BROKEN PRODUCTION.
//
// Three builds — fork.77, fork.78 and fork.79 — passed CI and then took the
// write path down within two minutes of deploying. CI was green for every one
// of them, because nothing in it exercises THE TOKEN QUEUE UNDER SUSTAINED
// ARRIVAL PRESSURE, and that is the only condition that has ever failed.
//
// Every unit test in this package has ONE caller. The defect needs hundreds
// against one bucket, so no amount of the tests we already had could find it:
//
//	fork.77  removed the retry backoff that was accidentally rationing arrivals
//	         -> every worker piled into AllDebrid's token queue -> add hangs
//	fork.78  skipped AllDebrid at cap
//	         -> the same pile landed on RealDebrid's queue -> add hangs
//	fork.79  bounded each caller's wait at 10s
//	         -> RD active rose 16 -> 74/100, and the add STILL timed out at 25s
//
// That last one is the interesting failure and the reason this harness exists.
// A 10s ceiling cannot produce a 25s timeout unless the bound is not doing what
// its author believed, so the harness has to reproduce the SHAPE — many callers,
// one real limiter, a provider that refuses — rather than any one symptom.
//
// ⚠️ SCALED, AND DELIBERATELY SO. Real ceiling 10s and real limits would make
// this a minute-long test. The structure is what reproduces the bug, not the
// magnitudes: one shared limiter, arrivals faster than it issues, and a
// synchronous add that must answer anyway. Every number below is scaled by the
// same factor and the assertion is stated relative to the ceiling, not in
// absolute seconds.
const (
	// loadReproCeiling stands in for the production 10s token-wait ceiling.
	loadReproCeiling = 300 * time.Millisecond
	// loadReproConcurrency stands in for the worker pool. Production had 176
	// and 367 goroutines in the two dumps.
	loadReproConcurrency = 60
)

// loadDebridClient is a provider whose calls go through a REAL request.Client
// with a REAL rate limiter to a server that refuses — the production stack for
// the part that matters.
type loadDebridClient struct {
	fakeDebridClient
	http    *request.Client
	baseURL string
	calls   atomic.Int64
	served  atomic.Int64 // calls that got a token and an answer
}

// waiting is how many calls are queued for a token right now. It is exact only
// while the bubble is idle, so call synctest.Wait first.
func (c *loadDebridClient) waiting() int64 {
	return c.calls.Load() - c.served.Load() - c.http.RateWaitsAbandoned()
}

func (c *loadDebridClient) do() error {
	c.calls.Add(1)
	req, err := http.NewRequest(http.MethodPost, c.baseURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return err
	}
	c.served.Add(1)
	return fmt.Errorf("provider refused the add")
}

func (c *loadDebridClient) SubmitMagnet(t *debridTypes.Torrent) (*debridTypes.Torrent, error) {
	return nil, c.do()
}

func (c *loadDebridClient) GetAvailableSlots() (int, error) {
	if err := c.do(); err != nil {
		return 0, err
	}
	return 100, nil
}

func newLoadFixture(t *testing.T) (*Manager, *loadDebridClient) {
	return newLoadFixtureWithCeiling(t, loadReproCeiling)
}

// newLoadFixtureWithCeiling lets a test choose how long a token wait may run.
// The async-window test needs a ceiling LONGER than the window, or the resolver
// finishes first and the window bounds nothing — which is exactly how the first
// version of that test passed with the window disabled.
func newLoadFixtureWithCeiling(t *testing.T, ceiling time.Duration) (*Manager, *loadDebridClient) {
	return newLoadFixtureOpts(t, ceiling, 0)
}

// newLoadFixtureOpts adds a provider RESPONSE DELAY.
//
// The window test needs resolution to reliably outlast the window. The token
// queue alone does not promise that: a caller can reach the front as soon as the
// ones ahead of it give up. The first version of that test passed with the window
// DISABLED, and the negative control is what exposed it. A slow provider makes
// "resolution outlasts the window" certain.
func newLoadFixtureOpts(t *testing.T, ceiling, serverDelay time.Duration) (*Manager, *loadDebridClient) {
	t.Helper()

	transport := servePipes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Instant by default: measured against the live account, RealDebrid
		// refuses an add in ~0.15s — it is not slow, and every second the add
		// path spends is ours.
		if serverDelay > 0 {
			time.Sleep(serverDelay)
		}
		w.WriteHeader(http.StatusTooManyRequests)
	}))

	client := &loadDebridClient{
		fakeDebridClient: fakeDebridClient{
			cfg:      config.Debrid{Name: "loadrd", Provider: "realdebrid"},
			recorder: &fallbackCallRecorder{},
		},
		baseURL: "http://provider.invalid",
	}

	// The manager fixture is built FIRST because it establishes the config path;
	// request.New reads the global config and would otherwise try to create one
	// in the working directory.
	m := newSyncRefusalManager(t, &client.fakeDebridClient)

	client.http = request.New(
		request.WithTransport(transport),
		// Arrivals must outrun the bucket, which is the whole condition.
		// Built as utils.ParseRateLimit builds "10/second" for a provider.
		request.WithRateLimiter(utils.NewLimiter(10, time.Second, 1)),
		request.WithRateWaitCeiling(ceiling),
		request.WithRetryableStatus(),
		request.WithTimeout(30*time.Second),
	)
	m.clients.Store("loadrd", client)
	m.capacityHold = newCapacityHoldQueue()
	m.jobQueue = NewJobQueue(context.Background(), 1, func(context.Context, *Job) {})
	t.Cleanup(m.jobQueue.Close)
	// 🛑 Registered LAST so it runs FIRST among this fixture's cleanups: past
	// the sync window an add's resolver keeps running after AddNewTorrent
	// returns, and the config.Reset registered by newSyncRefusalManager would
	// otherwise race the resolvers still reading config. A test's own cleanup
	// that stops its arrival workers is registered later still, so it runs
	// before this one and no add can start while the group drains.
	t.Cleanup(m.addResolvers.Wait)
	return m, client
}

func loadRequest(hash string) *ImportRequest {
	req := fallbackTestRequest("", false, nil)
	req.Magnet.InfoHash = hash
	req.Arr = &arr.Arr{Name: "sonarr"}
	return req
}

// THE CONTRACT: an add costs at most ONE bounded token wait, however many
// arrivals are queued ahead of it and however fast more keep coming.
//
// Not "succeeds" — refused or held are both fine, and under this much pressure
// held is the right answer. The *arr's question is only ever "did you take
// this", and it stops waiting long before it stops caring.
//
// It runs on virtual time, which moves only while every goroutine waits. So the
// measured time is only what the add chose to wait for, and a busy machine adds
// nothing to it. The sync window is left at its default, far beyond the ceiling,
// so it cannot hide a longer wait. An add blocked on a mutex that is held across
// a wait stops the virtual clock, so that fault shows as a test timeout.
func TestAddStaysResponsiveUnderSustainedArrivalPressure(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		m, client := newLoadFixture(t)

		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := range loadReproConcurrency {
			wg.Go(func() {
				for seq := 0; ; seq++ {
					select {
					case <-stop:
						return
					default:
					}
					_ = m.AddNewTorrent(context.Background(), loadRequest(fmt.Sprintf("%040x", i*100000+seq)))
				}
			})
		}
		t.Cleanup(func() { close(stop); wg.Wait() })

		// Let the queue build to the state the dumps captured, and stop between two
		// tokens, where nothing else is about to happen.
		time.Sleep(2050 * time.Millisecond)
		synctest.Wait()
		waiting, served := client.waiting(), client.served.Load()

		start := time.Now()
		err := m.AddNewTorrent(context.Background(), loadRequest("00000000000000000000000000000000deadbeef"))
		elapsed := time.Since(start)
		synctest.Wait()

		// 🎯 THE ASSERTION, stated against the ceiling and exact.
		//
		// One add walks one provider, so it may wait for one token. Production saw
		// 2.5x the ceiling and the *arr gave up: a capacity probe waited in the same
		// queue as the submit, and each wait was bounded but their sum was not.
		if elapsed > loadReproCeiling {
			t.Fatalf("an add took %v under load, want at most the %v one token wait may run (add error: %v). "+
				"It waits more than once, or behind the arrivals: %d calls were served meanwhile, %d were queued ahead of it",
				elapsed, loadReproCeiling, err, client.served.Load()-served, waiting)
		}
		// Checked last, so an add stuck behind the arrivals is reported as that.
		if waiting != loadReproConcurrency {
			t.Fatalf("%d calls were queued for a token ahead of the add, want all %d; there was no pressure to answer under",
				waiting, loadReproConcurrency)
		}
	})
}

// 🎯 THE (c) CONTRACT: the handler answers on ITS OWN clock, not the provider's.
//
// The three production hangs all had the same shape — the *arr's connection was
// held open for the provider walk, so provider trouble became *arr-visible
// outage. Bounding the token wait made the walk finish; it did not stop the
// *arr from waiting for it.
//
// With the window in place the add returns regardless of what the providers are
// doing, and resolution continues in the background. The window here is set
// SHORTER than the provider can possibly answer, so this exercises the
// background path specifically rather than happening to be fast.
//
// It runs on virtual time, which moves only while every goroutine waits. So the
// measured time is what the handler chose to wait for, whatever the machine is
// doing, and the crowd costs nothing on that clock unless the add queues behind it.
func TestAddAnswersWithinTheSyncWindowUnderLoad(t *testing.T) {
	originalWindow := addSyncWindow
	addSyncWindow = 50 * time.Millisecond
	t.Cleanup(func() { addSyncWindow = originalWindow })

	inBubble(t, func(t *testing.T) {
		// Both the provider and the token ceiling must outlast the window, or the
		// resolver answers first and this test proves nothing — the negative
		// control caught exactly that.
		m, client := newLoadFixtureOpts(t, 2*time.Second, 400*time.Millisecond)

		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := range loadReproConcurrency {
			wg.Go(func() {
				for seq := 0; ; seq++ {
					select {
					case <-stop:
						return
					default:
					}
					_ = m.AddNewTorrent(context.Background(), loadRequest(fmt.Sprintf("%040x", 500000+i*100000+seq)))
				}
			})
		}
		t.Cleanup(func() { close(stop); wg.Wait() })

		time.Sleep(1500 * time.Millisecond)
		if client.calls.Load() < loadReproConcurrency {
			t.Fatalf("only %d provider calls so far; there is no load to answer under", client.calls.Load())
		}

		start := time.Now()
		err := m.AddNewTorrent(context.Background(), loadRequest("00000000000000000000000000000000cafebabe"))
		elapsed := time.Since(start)

		// Accepted, because no verdict arrived inside the window.
		if err != nil {
			t.Fatalf("the add was refused (%v) despite no provider answering within the window; a verdict we did "+
				"not receive is not a verdict about the release", err)
		}
		if elapsed != addSyncWindow {
			t.Fatalf("the add took %v, want exactly the %v window. The handler is still waiting on the provider walk, "+
				"which is the shape that took the write path down three times", elapsed, addSyncWindow)
		}
	})
}

// 🛑 A REFUSAL AFTER ACKNOWLEDGEMENT LEAVES A FAILED ROW, NEVER A VANISHED ONE.
//
// The synchronous refusal works by leaving nothing behind — the *arr takes its
// next candidate and there is no corpse. Past the window that becomes the worst
// available outcome: the *arr was told the grab was accepted, so deleting the
// reservation makes its download disappear with no record anywhere.
//
// It runs on virtual time, so the provider always answers after the window.
func TestPostAcknowledgementRefusalLeavesAFailedRow(t *testing.T) {
	originalWindow := addSyncWindow
	addSyncWindow = 30 * time.Millisecond
	t.Cleanup(func() { addSyncWindow = originalWindow })

	inBubble(t, func(t *testing.T) {
		// Refuses — a CONTENT refusal, the shape that would normally delete the row
		// — but only after the window has closed.
		client := &fakeDebridClient{
			cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
			recorder: &fallbackCallRecorder{},
			submitFn: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
				time.Sleep(200 * time.Millisecond)
				return nil, errors.New("torrent is not cached and uncached downloads are disabled")
			},
		}
		m := newSyncRefusalManager(t, client)
		m.capacityHold = newCapacityHoldQueue()
		m.jobQueue = NewJobQueue(context.Background(), 1, func(context.Context, *Job) {})
		t.Cleanup(m.jobQueue.Close)

		req := fallbackTestRequest("", false, nil)
		if err := m.AddNewTorrent(context.Background(), req); err != nil {
			t.Fatalf("the add should have been acknowledged: %v", err)
		}

		// Let the background resolution reach its verdict.
		m.addResolvers.Wait()

		entry, err := m.queue.GetTorrent(req.Magnet.InfoHash)
		if err != nil || entry == nil {
			t.Fatal("the row was DELETED after the arr was told the grab was accepted. The arr now believes it " +
				"has a download that exists nowhere, and will wait on it forever")
		}
		if entry.State != storage.EntryStateError {
			t.Fatalf("the row never reached a failed state; it is %q/%q, so the arr has no way to learn the "+
				"release was refused", entry.State, entry.Status)
		}
	})
}
