package alldebrid

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// The provider never answers here, so only the caller's context can end the
// request.
func TestCancellationReachesTheProviderRequest(t *testing.T) {
	tests := map[string]func(context.Context, *AllDebrid) error{
		"mint": func(ctx context.Context, client *AllDebrid) error {
			_, err := client.GetDownloadLink(ctx, "id", &types.File{Name: "a.mkv", Link: "https://example.invalid/f"})
			return err
		},
		"check": func(ctx context.Context, client *AllDebrid) error {
			return client.CheckFile(ctx, "hash", "https://example.invalid/f")
		},
	}
	for name, call := range tests {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{}, 8)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				started <- struct{}{}
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			client, err := New(config.Debrid{Name: "ad", Provider: "alldebrid", APIKey: "key", DownloadAPIKeys: []string{"token"}}, nil)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			client.Host = server.URL

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- call(ctx, client) }()

			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("the request never reached the provider")
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("error = %v, want context.Canceled", err)
				}
			case <-time.After(time.Second):
				t.Fatal("the request outlived its caller")
			}
		})
	}
}
