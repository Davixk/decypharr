package realdebrid

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// addClient retries like the production client: lost connections only.
func addClient(t *testing.T, handler http.HandlerFunc) *RealDebrid {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := newRealDebridAt(server.URL)
	client.client = request.New(
		request.WithMaxRetries(1),
		request.WithRetryableStatus(),
		request.WithThrottle(&request.Throttle{}),
	)
	return client
}

var addKinds = map[string]*utils.Magnet{
	"magnet": {Link: "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"},
	"file":   {File: []byte("torrent")},
}

// Only an answer that rules out a new transfer may carry the mark. The add path
// skips its search for a lost transfer on the strength of it.
func TestAddFailureSaysWhetherATransferCanExist(t *testing.T) {
	for kind, magnet := range addKinds {
		for _, test := range []struct {
			status     int
			notCreated bool
			sentinel   error
		}{
			{status: 451, notCreated: true},
			{status: 400, notCreated: true},
			{status: 401, notCreated: true},
			{status: 429, notCreated: true, sentinel: customerror.RateLimitedError},
			{status: 509, notCreated: true, sentinel: customerror.TooManyActiveDownloadsError},
			{status: 408},
			{status: 500},
			{status: 502},
			{status: 503},
			{status: 504},
		} {
			t.Run(kind+" "+http.StatusText(test.status), func(t *testing.T) {
				client := addClient(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(test.status) })
				_, err := client.SubmitMagnet(&types.Torrent{Magnet: magnet})
				if err == nil {
					t.Fatalf("status %d was accepted", test.status)
				}
				if got := customerror.IsAddNotCreated(err); got != test.notCreated {
					t.Fatalf("status %d: marked as not created = %v, want %v (%v)", test.status, got, test.notCreated, err)
				}
				if test.sentinel != nil && !errors.Is(err, test.sentinel) {
					t.Fatalf("status %d lost its type: %v", test.status, err)
				}
			})
		}
	}
}

// The first attempt reached RealDebrid and only its answer was lost. The refusal
// of the second attempt says nothing about the first.
func TestRefusalOfARepeatedAddProvesNothing(t *testing.T) {
	for kind, magnet := range addKinds {
		t.Run(kind, func(t *testing.T) {
			var requests atomic.Int32
			client := addClient(t, func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) > 1 {
					w.WriteHeader(http.StatusUnavailableForLegalReasons)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
			})
			_, err := client.SubmitMagnet(&types.Torrent{Magnet: magnet})
			if got := requests.Load(); got != 2 {
				t.Fatalf("%d requests, want the lost one and its repeat", got)
			}
			if err == nil || customerror.IsAddNotCreated(err) {
				t.Fatalf("err = %v, want an unmarked failure: the first attempt may have created the transfer", err)
			}
		})
	}
}

// While RealDebrid has us paused the add stays here, so it created nothing.
func TestUnsentAddCreatedNothing(t *testing.T) {
	var requests atomic.Int32
	client := addClient(t, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "600")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	for range 2 {
		_, err := client.SubmitMagnet(&types.Torrent{Magnet: addKinds["magnet"]})
		if !customerror.IsAddNotCreated(err) || !errors.Is(err, customerror.RateLimitedError) {
			t.Fatalf("err = %v, want a rate limit that created nothing", err)
		}
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("%d requests reached the provider, want only the first", got)
	}
}
