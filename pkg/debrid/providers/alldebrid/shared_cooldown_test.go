package alldebrid

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Once one client is told to pause, the others using that API key must not send
// requests into the lockout.
func TestARateLimitPausesEveryClientOfTheKey(t *testing.T) {
	calls := map[string]func(*AllDebrid) error{
		"main": func(c *AllDebrid) error { return c.UpdateTorrent(&types.Torrent{Id: "7"}) },
		"repair": func(c *AllDebrid) error {
			return c.CheckFile(context.Background(), "hash", "https://example.invalid/f")
		},
		"link": func(c *AllDebrid) error {
			_, err := c.GetDownloadLink(context.Background(), "7", &types.File{Name: "a.mkv", Link: "https://example.invalid/f"})
			return err
		},
	}
	for first := range calls {
		t.Run(first+" is refused", func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.Header().Set("Retry-After", "300")
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer server.Close()
			client, err := New(config.Debrid{Name: "p", Provider: "alldebrid", APIKey: "key", DownloadAPIKeys: []string{"key"}}, nil)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			client.Host = server.URL

			_ = calls[first](client)
			if got := requests.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1", got)
			}
			for name, call := range calls {
				if err := call(client); !errors.Is(err, customerror.RateLimitedError) {
					t.Errorf("%s: error = %v, want RateLimitedError", name, err)
				}
			}
			if got := requests.Load(); got != 1 {
				t.Fatalf("requests = %d, want 1; a client ignored the pause", got)
			}
		})
	}
}
