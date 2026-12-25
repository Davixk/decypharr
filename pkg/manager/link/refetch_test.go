package link

import (
	"context"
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
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"go.uber.org/ratelimit"
)

// THE CACHE IS HALF THE BUG, SO THESE TESTS USE THE REAL ONE.
//
// Production: "failed to get download link: 404" once a minute, for hours, on
// content alive on the provider, cured every time by a restart. The account
// cache served the same minted URL for the life of the process; the HEAD 404'd;
// the 404 was classified PERMANENT and memoised against that URL with no
// expiry; and every later read was answered from the memo without anyone ever
// asking the provider for a new URL.
//
// cachingMintClient routes every mint through a real account.Manager, so a URL
// stays cached until something actually invalidates it, exactly as in
// production.
type cachingMintClient struct {
	countingClient
	accounts *account.Manager

	mu   sync.Mutex
	mint func(file *debridTypes.File, n int32) string // URL for the n-th mint (1-based)

	mints   atomic.Int32
	deletes atomic.Int32
	// torrent, when set, is the provider's current view (stale-input refresh).
	torrent *debridTypes.Torrent
}

func newCachingMintClient(t *testing.T, mint func(file *debridTypes.File, n int32) string) *cachingMintClient {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	return &cachingMintClient{
		accounts: account.NewManager(config.Debrid{Name: "provider", DownloadAPIKeys: []string{"token"}},
			ratelimit.NewUnlimited(), zerolog.Nop()),
		mint: mint,
	}
}

func (c *cachingMintClient) GetDownloadLink(ctx context.Context, id string, file *debridTypes.File) (debridTypes.DownloadLink, error) {
	return c.accounts.GetDownloadLink(ctx, id, file, func(_ context.Context, acc *account.Account, _ string, f *debridTypes.File) (debridTypes.DownloadLink, error) {
		n := c.mints.Add(1)
		c.mu.Lock()
		url := c.mint(f, n)
		c.mu.Unlock()
		return debridTypes.DownloadLink{
			Debrid: "provider", Token: acc.Token, Filename: f.Name, Link: f.Link, DownloadLink: url,
			Generated: time.Now(),
		}, nil
	})
}

func (c *cachingMintClient) DeleteLink(dl debridTypes.DownloadLink) error {
	c.deletes.Add(1)
	return c.accounts.DeleteDownloadLink(dl, nil)
}

func (c *cachingMintClient) GetTorrent(string) (*debridTypes.Torrent, error) {
	c.torrentCalls.Add(1)
	return c.torrent, nil
}

// cdn answers each path with the status its handler chooses, and counts HEADs.
type cdn struct {
	*httptest.Server
	mu     sync.Mutex
	status map[string]int
	heads  atomic.Int32
}

func newCDN(t *testing.T, status map[string]int) *cdn {
	t.Helper()
	c := &cdn{status: status}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			c.heads.Add(1)
		}
		c.mu.Lock()
		code, ok := c.status[r.URL.Path]
		c.mu.Unlock()
		if !ok {
			code = http.StatusOK
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *cdn) set(path string, code int) {
	c.mu.Lock()
	c.status[path] = code
	c.mu.Unlock()
}

// forbiddenHooks fails the test if any destructive or re-insertion hook runs.
// A 404 is never by itself a death signal in this system; the measured ones are
// HTTP 451, `links: 0` and absence from the provider listing.
func forbiddenHooks(t *testing.T) (repairer, reacquirer func(context.Context, *storage.Entry) error, badMarker, pruner func(*storage.Entry) error) {
	return func(context.Context, *storage.Entry) error {
			t.Errorf("re-insertion (handleBadLink reinsert) ran on a CDN 404")
			return nil
		}, func(context.Context, *storage.Entry) error {
			t.Errorf("ReacquireEntryElsewhere ran on a CDN 404")
			return nil
		}, func(*storage.Entry) error {
			t.Errorf("the bad-marker ran on a CDN 404")
			return nil
		}, func(*storage.Entry) error {
			t.Errorf("the pruner ran on a CDN 404")
			return nil
		}
}

func newRefetchService(t *testing.T, client *cachingMintClient, server *cdn) *Service {
	t.Helper()
	repairer, reacquirer, badMarker, pruner := forbiddenHooks(t)
	svc := newLinkServiceWith(t, &client.countingClient, repairer, reacquirer, badMarker, pruner)
	svc.clients.Store("provider", client)
	svc.httpClient = server.Client()
	return svc
}

// 🔴 A cached minted URL that HEAD-404s is replaced by a freshly minted one,
// validated, and served — in the same call.
func TestCachedMintedURLThatHEAD404sIsRemintedAndServed(t *testing.T) {
	server := newCDN(t, map[string]int{"/dead": http.StatusNotFound})
	client := newCachingMintClient(t, func(_ *debridTypes.File, n int32) string {
		if n == 1 {
			return server.URL + "/dead"
		}
		return server.URL + "/fresh"
	})
	svc := newRefetchService(t, client, server)
	entry := linkLifecycleEntry(strings.Repeat("1", 40), "provider", "id-1")

	// The account cache already holds the URL that has since died (a previous
	// read, or the periodic link refresh, put it there).
	file := &debridTypes.File{Link: entry.Providers["provider"].Files["Movie.mkv"].Link, Name: "Movie.mkv"}
	if _, err := client.GetDownloadLink(context.Background(), "id-1", file); err != nil {
		t.Fatalf("warm the account cache: %v", err)
	}

	dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil {
		t.Fatalf("a dead cached URL failed the read instead of being re-minted: %v\n\nThis is the production loop: "+
			"the account cache keeps serving the same URL and every read fails until a restart", err)
	}
	if dl.DownloadLink != server.URL+"/fresh" {
		t.Fatalf("served %q, want the freshly minted URL", dl.DownloadLink)
	}
	if got := client.mints.Load(); got != 2 {
		t.Fatalf("minted %d links, want exactly 2 (the warm one and one re-mint)", got)
	}

	// And the fresh URL is now what the cache serves, without another mint.
	if dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err != nil || dl.DownloadLink != server.URL+"/fresh" {
		t.Fatalf("second read = (%q, %v), want the re-minted URL from cache", dl.DownloadLink, err)
	}
	if got := client.mints.Load(); got != 2 {
		t.Fatalf("second read minted again (%d mints); the re-minted URL should have been cached", got)
	}
	if entry.Bad {
		t.Fatal("a CDN 404 marked the entry Bad")
	}
}

// 🔴 After a validation failure, a later read is NOT answered from a cached
// permanent error. Here the CDN refuses the URL twice (the read in hand and its
// one re-mint), then recovers. The old code memoised the first 404 as permanent,
// so the recovered URL could never be served again until a restart.
func TestAValidationFailureIsNotServedFromTheMemoForever(t *testing.T) {
	server := newCDN(t, map[string]int{"/flaky": http.StatusNotFound})
	client := newCachingMintClient(t, func(*debridTypes.File, int32) string { return server.URL + "/flaky" })
	svc := newRefetchService(t, client, server)
	entry := linkLifecycleEntry(strings.Repeat("2", 40), "provider", "id-2")

	if _, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err == nil {
		t.Fatal("setup: the CDN refuses every URL, yet the read succeeded")
	}

	server.set("/flaky", http.StatusOK)
	dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil {
		t.Fatalf("the CDN recovered but the read still failed: %v\n\nA failure memoised without expiry is "+
			"exactly the 'until restart' symptom", err)
	}
	if dl.DownloadLink != server.URL+"/flaky" {
		t.Fatalf("served %q", dl.DownloadLink)
	}
}

// 🔴 A fresh mint that is ALSO refused returns a RETRYABLE error, never a
// permanent or content-gone one, and never reaches a destructive hook. The
// forbidden hooks fail the test if they run.
func TestAFreshMintThatAlso404sIsRetryableAndNeverDestructive(t *testing.T) {
	server := newCDN(t, map[string]int{"/a": http.StatusNotFound, "/b": http.StatusNotFound})
	client := newCachingMintClient(t, func(_ *debridTypes.File, n int32) string {
		if n%2 == 1 {
			return server.URL + "/a"
		}
		return server.URL + "/b"
	})
	svc := newRefetchService(t, client, server)
	entry := linkLifecycleEntry(strings.Repeat("3", 40), "provider", "id-3")

	_, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err == nil {
		t.Fatal("every URL is refused, yet the read succeeded")
	}
	linkErr := GetLinkError(err)
	if linkErr == nil || !linkErr.ShouldRetry() {
		t.Fatalf("error = %v (link error %+v), want a RETRYABLE link error: a refused URL says nothing about the content", err, linkErr)
	}
	if customerror.IsContentPermanentlyGone(err) {
		t.Fatalf("a CDN 404 surfaced as a permanent content verdict: %v", err)
	}
	if entry.Bad {
		t.Fatal("a CDN 404 marked the entry Bad")
	}
	if got := client.mints.Load(); got != 2 {
		t.Fatalf("minted %d links, want exactly 2: one cold mint and one bounded re-mint", got)
	}
	if got := client.torrentCalls.Load(); got != 1 {
		t.Fatalf("the provider's file link was re-read %d times, want 1 (the stale-input check before giving up)", got)
	}

	// Neither refused URL is memoised, so the next read mints again rather than
	// being answered from a cached failure.
	_, _ = svc.GetLink(context.Background(), entry, "Movie.mkv")
	if got := client.mints.Load(); got != 4 {
		t.Fatalf("second read made %d mints in total, want 4: a refused URL must not be memoised", got)
	}
}

// When every URL minted from our stored file link is refused because the
// provider ROTATED that file link, the stale-input refresh is what turns the
// read into bytes. It runs before the retryable give-up.
func TestAFreshMintThatAlso404sTriesTheRefreshedProviderLinkFirst(t *testing.T) {
	server := newCDN(t, map[string]int{"/stale": http.StatusNotFound})
	const rotated = "https://example.invalid/ROTATED"
	client := newCachingMintClient(t, func(f *debridTypes.File, _ int32) string {
		if f.Link == rotated {
			return server.URL + "/good"
		}
		return server.URL + "/stale"
	})
	client.torrent = &debridTypes.Torrent{Id: "id-4", Files: map[string]debridTypes.File{
		"Movie.mkv": {Id: "file-rotated", Name: "Movie.mkv", Link: rotated, Size: 100},
	}}
	svc := newRefetchService(t, client, server)
	var persisted atomic.Int32
	svc.linkPersister = func(*storage.Entry, string, string) error { persisted.Add(1); return nil }
	entry := linkLifecycleEntry(strings.Repeat("4", 40), "provider", "id-4")

	dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil {
		t.Fatalf("the provider rotated the file link and the refresh should have served the read: %v", err)
	}
	if dl.DownloadLink != server.URL+"/good" {
		t.Fatalf("served %q, want the URL minted from the rotated link", dl.DownloadLink)
	}
	if persisted.Load() != 1 {
		t.Fatalf("rotated link persisted %d times, want 1", persisted.Load())
	}
}

// No failure lives for the life of the process: a memoised permanent failure
// expires after failureTTL and the URL is checked again.
func TestAMemoisedFailureExpires(t *testing.T) {
	server := newCDN(t, map[string]int{"/u": http.StatusUnauthorized}) // 401: permanent at validation
	client := newCachingMintClient(t, func(*debridTypes.File, int32) string { return server.URL + "/u" })
	svc := newRefetchService(t, client, server)
	svc.failureTTL = 500 * time.Millisecond
	entry := linkLifecycleEntry(strings.Repeat("5", 40), "provider", "id-5")

	if _, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err == nil {
		t.Fatal("setup: 401 resolved")
	}
	server.set("/u", http.StatusOK)
	heads := server.heads.Load()
	if _, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err == nil {
		t.Fatal("within the failure TTL the memoised failure should still answer")
	}
	if server.heads.Load() != heads {
		t.Fatal("a fresh failure memo did not short-circuit the HEAD")
	}

	time.Sleep(600 * time.Millisecond)
	if _, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err != nil {
		t.Fatalf("the memoised failure outlived its TTL: %v", err)
	}
}

// A validated URL is not trusted forever either: after successTTL it is
// HEADed again, so a link that died after validation is re-minted even if no
// stream ever reported it.
func TestAValidatedURLIsRecheckedAfterItsTTL(t *testing.T) {
	server := newCDN(t, map[string]int{})
	client := newCachingMintClient(t, func(_ *debridTypes.File, n int32) string {
		if n == 1 {
			return server.URL + "/first"
		}
		return server.URL + "/second"
	})
	svc := newRefetchService(t, client, server)
	svc.successTTL = 200 * time.Millisecond
	entry := linkLifecycleEntry(strings.Repeat("6", 40), "provider", "id-6")

	if dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv"); err != nil || dl.DownloadLink != server.URL+"/first" {
		t.Fatalf("setup: (%q, %v)", dl.DownloadLink, err)
	}
	server.set("/first", http.StatusNotFound)

	time.Sleep(300 * time.Millisecond)
	dl, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil {
		t.Fatalf("re-check after the success TTL: %v", err)
	}
	if dl.DownloadLink != server.URL+"/second" {
		t.Fatalf("served %q after its success memo expired and the CDN started refusing it; want a re-mint", dl.DownloadLink)
	}
}

// Invalidate clears both caches: the next GetLink mints and HEADs again.
func TestInvalidateClearsBothCaches(t *testing.T) {
	server := newCDN(t, map[string]int{})
	client := newCachingMintClient(t, func(_ *debridTypes.File, n int32) string {
		if n == 1 {
			return server.URL + "/first"
		}
		return server.URL + "/second"
	})
	svc := newRefetchService(t, client, server)
	entry := linkLifecycleEntry(strings.Repeat("7", 40), "provider", "id-7")

	first, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	svc.Invalidate(first)
	if _, ok := svc.validated.Load(first.DownloadLink); ok {
		t.Fatal("Invalidate left the URL in the validation memo")
	}
	second, err := svc.GetLink(context.Background(), entry, "Movie.mkv")
	if err != nil || second.DownloadLink != server.URL+"/second" {
		t.Fatalf("after Invalidate = (%q, %v), want a freshly minted URL", second.DownloadLink, err)
	}
}

// A refetchable verdict means "this URL is used up, mint another"; a retryable
// one says nothing about the URL. Neither may be memoised, or the verdict
// outlives the condition it described.
func TestStoreValidationNeverMemoisesRefetchableOrRetryable(t *testing.T) {
	svc := &Service{validated: xsync.NewMap[string, validationResult](), successTTL: time.Minute, failureTTL: time.Minute}
	for _, code := range []string{"404", "403", "410", "400", "link_expired", "429", "503", "500"} {
		svc.storeValidation("https://cdn.example/"+code, ErrorCodeToLinkError(code))
		if _, ok := svc.validated.Load("https://cdn.example/" + code); ok {
			t.Errorf("code %s was memoised", code)
		}
	}
	svc.storeValidation("https://cdn.example/401", ErrorCodeToLinkError("401"))
	if res, ok := svc.validated.Load("https://cdn.example/401"); !ok || res.expires.IsZero() {
		t.Error("a permanent failure was not memoised with an expiry")
	}
}
