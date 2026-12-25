package arr

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// arrHealthServer answers the health probe only for the given API key.
func arrHealthServer(t *testing.T, token string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/health" || r.Header.Get("X-Api-Key") != token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server
}

func newDiscoverStorage(t *testing.T, arrs ...*Arr) *Storage {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().UseAuth = false
	return newSyncTestStorage(arrs...)
}

// With auth off, a poll carrying wrong non-empty credentials must neither
// rewrite the stored arr nor act under the credentials it made up. Other
// goroutines read the stored arr meanwhile; -race covers the write.
func TestWrongCredentialsLeaveStoredArrAlone(t *testing.T) {
	server := arrHealthServer(t, "arr-api-key")
	uncached := true
	stored := NewWithOptions("whisparr", server.URL, "arr-api-key", Options{
		Source: SourceAuto, SelectedDebrid: "realdebrid", DownloadUncached: &uncached,
	})
	s := newDiscoverStorage(t, stored)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				if a := s.Get("whisparr"); a.Host != server.URL || a.Token != "arr-api-key" {
					t.Errorf("reader saw host=%q token=%q", a.Host, a.Token)
					return
				}
			}
		}
	})
	for _, shim := range []string{"qbit", "sabnzbd"} {
		got, err := AuthenticateClient(s, nil, shim, "test", "whisparr", server.URL, "wrong-key")
		if err != nil {
			t.Fatalf("%s: %v", shim, err)
		}
		if got != stored {
			t.Errorf("%s: acted for host=%q token=%q, want the stored arr", shim, got.Host, got.Token)
		}
	}
	close(stop)
	readers.Wait()
	if s.Get("whisparr") != stored {
		t.Fatal("stored arr was replaced")
	}
}

func TestValidCredentialsReplaceStoredArrWithPolicyKept(t *testing.T) {
	server := arrHealthServer(t, "rotated-key")
	stored := NewWithOptions("whisparr", server.URL, "old-key", Options{Source: SourceAuto, SelectedDebrid: "realdebrid"})
	s := newDiscoverStorage(t, stored)

	got, err := AuthenticateClient(s, nil, "qbit", "test", "whisparr", server.URL, "rotated-key")
	if err != nil {
		t.Fatal(err)
	}
	if got.Token != "rotated-key" || got.SelectedDebrid != "realdebrid" || s.Get("whisparr") != got {
		t.Fatalf("rotated credentials not adopted: %+v", got)
	}
	if stored.Token != "old-key" {
		t.Fatal("the previous arr was mutated in place")
	}
}
