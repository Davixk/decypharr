package torbox

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The provider never answers here, so only the caller's context can end the
// request.
func TestCancellationReachesTheProviderRequest(t *testing.T) {
	tests := map[string]func(context.Context, *Torbox) error{
		"check": func(ctx context.Context, client *Torbox) error { return client.CheckFile(ctx, "hash", "torbox://17/1") },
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
			client := newTorboxAt(server.URL)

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
