package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/retry"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"go.uber.org/ratelimit"
)

// cachedLinkClient mints through a REAL account.Manager, so a minted URL stays
// cached until something invalidates it, exactly as in production. Half of the
// "dead until restart" bug lived in that cache.
type cachedLinkClient struct {
	fakeDebridClient
	accounts *account.Manager
	mu       sync.Mutex
	urls     []string // URL for the n-th mint; the last one repeats
	mintErr  func(n int32) error
	mints    atomic.Int32
	deletes  atomic.Int32
}

func newCachedLinkClient(t *testing.T, urls ...string) *cachedLinkClient {
	t.Helper()
	// account.NewManager reads the config singleton; point it somewhere writable
	// first, or a run that starts with these tests aborts the process.
	config.SetConfigPath(t.TempDir())
	return &cachedLinkClient{
		fakeDebridClient: fakeDebridClient{cfg: config.Debrid{Name: "prov"}},
		accounts: account.NewManager(config.Debrid{Name: "prov", DownloadAPIKeys: []string{"token"}},
			ratelimit.NewUnlimited(), zerolog.Nop()),
		urls: urls,
	}
}

func (c *cachedLinkClient) GetDownloadLink(ctx context.Context, id string, file *debridTypes.File) (debridTypes.DownloadLink, error) {
	return c.accounts.GetDownloadLink(ctx, id, file, func(_ context.Context, acc *account.Account, _ string, f *debridTypes.File) (debridTypes.DownloadLink, error) {
		n := c.mints.Add(1)
		if c.mintErr != nil {
			if err := c.mintErr(n); err != nil {
				return debridTypes.DownloadLink{}, err
			}
		}
		c.mu.Lock()
		url := c.urls[min(int(n), len(c.urls))-1]
		c.mu.Unlock()
		return debridTypes.DownloadLink{
			Debrid: "prov", Token: acc.Token, Filename: f.Name, Link: f.Link, DownloadLink: url, Generated: time.Now(),
		}, nil
	})
}

func (c *cachedLinkClient) DeleteLink(dl debridTypes.DownloadLink) error {
	c.deletes.Add(1)
	return c.accounts.DeleteDownloadLink(dl, nil)
}

// refusalCDN serves payload on every path except those mapped to a GET status.
// HEAD always answers 200, so a URL can pass validation and then die under the
// stream, which is the production ordering.
func refusalCDN(t *testing.T, payload []byte, getStatus map[string]int) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if code, ok := getStatus[r.URL.Path]; ok {
				w.WriteHeader(code)
				return
			}
		}
		http.ServeContent(w, r, "Movie.mkv", time.Time{}, bytes.NewReader(payload))
	}))
	t.Cleanup(server.Close)
	return server
}

// newRefusalStreamManager wires a real link.Service whose destructive and
// re-insertion hooks FAIL the test if a CDN refusal ever reaches them.
func newRefusalStreamManager(t *testing.T, client *cachedLinkClient, server *httptest.Server) *Manager {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	clients := xsync.NewMap[string, debrid.Client]()
	clients.Store("prov", client)
	forbidCtx := func(name string) func(context.Context, *storage.Entry) error {
		return func(context.Context, *storage.Entry) error { t.Errorf("%s ran on a CDN refusal", name); return nil }
	}
	forbid := func(name string) func(*storage.Entry) error {
		return func(*storage.Entry) error { t.Errorf("%s ran on a CDN refusal", name); return nil }
	}
	m := &Manager{streamClient: server.Client(), config: &config.Config{}, logger: zerolog.Nop()}
	m.linkService = link.New(clients, nil,
		link.Repairer(forbidCtx("re-insertion")),
		link.Reacquirer(func(context.Context, *storage.Entry, []string) error {
			t.Error("ReacquireEntryElsewhere ran on a CDN refusal")
			return nil
		}),
		link.BadMarker(forbid("the bad-marker")),
		nil,
		link.Pruner(forbid("the pruner")),
		server.Client(), 0, func() time.Duration { return 30 * time.Second }, zerolog.Nop())
	return m
}

func refusalEntry(hash string, size int64) *storage.Entry {
	entry := probeTorrentEntry(hash, "Refusal")
	entry.Files["file.mkv"].Size = size
	return entry
}

// 🔴 A URL that passed validation and then 404s (or 403s) on GET, before the
// first byte, is invalidated and replaced in the SAME call: the client gets its
// bytes, not an error.
func TestStreamRemintsAValidatedURLThatIsRefusedBeforeTheFirstByte(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			payload := []byte(strings.Repeat("payload-", 64))
			server := refusalCDN(t, payload, map[string]int{"/first": status})
			client := newCachedLinkClient(t, server.URL+"/first", server.URL+"/second")
			m := newRefusalStreamManager(t, client, server)
			entry := refusalEntry(strings.Repeat("a", 40), int64(len(payload)))

			var out bytes.Buffer
			readyCalls := 0
			err := m.streamHTTP(context.Background(), entry, "file.mkv", 0, int64(len(payload))-1, false, &out,
				func(*StreamMetadata) error { readyCalls++; return nil })
			if err != nil {
				t.Fatalf("a validated URL refused with %d failed the read instead of being re-minted: %v", status, err)
			}
			if !bytes.Equal(out.Bytes(), payload) {
				t.Fatalf("served %d bytes, want the %d-byte payload from the re-minted URL", out.Len(), len(payload))
			}
			if readyCalls != 1 {
				t.Fatalf("onReady called %d times, want exactly 1 (headers must be committed once)", readyCalls)
			}
			if got := client.mints.Load(); got != 2 {
				t.Fatalf("minted %d links, want 2", got)
			}
			if got := client.deletes.Load(); got != 1 {
				t.Fatalf("the refused URL was invalidated %d times, want 1", got)
			}
			if entry.Bad {
				t.Fatal("a CDN refusal marked the entry Bad")
			}
		})
	}
}

// After anything has reached the client, a retry could corrupt the response,
// so the error stands. The link is still invalidated, so the client's NEXT
// request mints a fresh URL instead of being served the dead one again.
func TestStreamRefusedAfterBytesIsNotRetriedButIsInvalidated(t *testing.T) {
	payload := []byte(strings.Repeat("x", 128))
	server := refusalCDN(t, payload, nil)
	client := newCachedLinkClient(t, server.URL+"/first", server.URL+"/second")
	m := newRefusalStreamManager(t, client, server)
	entry := refusalEntry(strings.Repeat("b", 40), int64(len(payload)))

	calls := 0
	refusedMidway := func(_ context.Context, _ string, _ string, _ *storage.File, _ string, _, _ int64, _ bool, w io.Writer, _ StreamReadyFunc) error {
		calls++
		_, _ = w.Write(payload[:16])
		return retry.Unrecoverable(StreamError{Err: &upstreamStatusError{
			status: http.StatusNotFound, err: errors.New("unexpected HTTP status 404 for full request")}})
	}
	var out bytes.Buffer
	err := m.streamHTTPWith(context.Background(), entry, "file.mkv", 0, int64(len(payload))-1, false, &out, nil, refusedMidway)
	if err == nil {
		t.Fatal("a refusal after bytes were delivered was swallowed")
	}
	if calls != 1 {
		t.Fatalf("streamed %d times, want 1: no retry once bytes reached the client", calls)
	}
	if got := client.deletes.Load(); got != 1 {
		t.Fatalf("the refused URL was invalidated %d times, want 1", got)
	}

	// The next request re-mints rather than reusing the refused URL.
	dl, err := m.linkService.GetLink(context.Background(), entry, "file.mkv")
	if err != nil || dl.DownloadLink != server.URL+"/second" {
		t.Fatalf("next GetLink = (%q, %v), want the freshly minted /second", dl.DownloadLink, err)
	}
}

// 410 keeps its meaning on the stream path: the one upstream dead verdict. It is
// neither retried nor turned into an invalidation.
func TestStream410StaysTheDeadVerdictAndIsNotRetried(t *testing.T) {
	payload := []byte(strings.Repeat("y", 128))
	server := refusalCDN(t, payload, map[string]int{"/gone": http.StatusGone})
	client := newCachedLinkClient(t, server.URL+"/gone", server.URL+"/second")
	m := newRefusalStreamManager(t, client, server)
	entry := refusalEntry(strings.Repeat("c", 40), int64(len(payload)))

	var out bytes.Buffer
	err := m.streamHTTP(context.Background(), entry, "file.mkv", 0, int64(len(payload))-1, false, &out, nil)
	if !customerror.IsContentPermanentlyGone(err) {
		t.Fatalf("410 on the stream path = %v, want the permanent content-gone verdict", err)
	}
	if out.Len() != 0 || client.mints.Load() != 1 || client.deletes.Load() != 0 {
		t.Fatalf("410 was retried or invalidated: bytes=%d mints=%d deletes=%d", out.Len(), client.mints.Load(), client.deletes.Load())
	}
}

// 🔴 The repair payload probe reads through the account cache, so a refused
// cached URL measured OUR cache, not the provider. It re-mints once and reads
// the content's real health.
func TestRepairProbeRemintsARefusedCachedURLAndReadsHealthy(t *testing.T) {
	payload := []byte(strings.Repeat("z", 4096))
	server := refusalCDN(t, payload, map[string]int{"/dead": http.StatusNotFound})
	client := newCachedLinkClient(t, server.URL+"/dead", server.URL+"/fresh")
	_, r := newProbeFixture(t, client)
	entry := probeTorrentEntry("probehash", "Probe.Entry")

	res := r.verifyPayload(context.Background(), fileResult{name: "file.mkv"}, "provider",
		func(ctx context.Context) (int64, error) {
			return r.readTorrentPayload(ctx, entry, entry.Files["file.mkv"], "file.mkv", client)
		})
	if !res.healthy || res.broken {
		t.Fatalf("probe = %+v, want healthy: the content is alive and only our cached URL was refused", res)
	}
	if client.mints.Load() != 2 || client.deletes.Load() != 1 {
		t.Fatalf("mints=%d deletes=%d, want one invalidation and one re-mint", client.mints.Load(), client.deletes.Load())
	}
}

// And a failed re-mint never converts the refused cached URL into a broken
// verdict: the probe reports the original refusal, which is indeterminate.
// Unrestrict's HosterUnavailable is a dead-content verdict to verifyPayload, so
// passing the re-mint error through would have done exactly that.
func TestRepairProbeFailedRemintStaysIndeterminate(t *testing.T) {
	payload := []byte(strings.Repeat("z", 4096))
	server := refusalCDN(t, payload, map[string]int{"/dead": http.StatusNotFound})
	client := newCachedLinkClient(t, server.URL+"/dead")
	client.mintErr = func(n int32) error {
		if n > 1 {
			return fmt.Errorf("%w: hoster flapping", customerror.HosterUnavailableError)
		}
		return nil
	}
	_, r := newProbeFixture(t, client)
	entry := probeTorrentEntry("probehash2", "Probe.Entry")

	res := r.verifyPayload(context.Background(), fileResult{name: "file.mkv"}, "provider",
		func(ctx context.Context) (int64, error) {
			return r.readTorrentPayload(ctx, entry, entry.Files["file.mkv"], "file.mkv", client)
		})
	if res.broken || res.healthy {
		t.Fatalf("probe = %+v, want indeterminate: a refused cached URL plus a failed re-mint is not a verdict", res)
	}
}
