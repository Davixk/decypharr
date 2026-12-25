package debridlink

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Callers delete an accepted torrent or fail a queued download on these
// errors, so an answer about the torrent and a failed request must differ.
func TestCheckStatusSeparatesVerdictsFromFailedRequests(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{name: "not cached", status: 200, body: `{"success":true,"value":[{"id":"7","status":4}]}`, want: customerror.TorrentNotCachedError},
		{name: "missing", status: 404, body: `{}`, want: customerror.TorrentNotFoundError},
		{name: "missing with empty list", status: 200, body: `{"success":true,"value":[]}`, want: customerror.TorrentNotFoundError},
		{name: "server error", status: http.StatusInternalServerError, body: `{}`},
		{name: "rate limit", status: http.StatusTooManyRequests, body: `{}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()
			client := newTestDebridLink()
			client.Host = server.URL
			_, err := client.CheckStatus(&types.Torrent{Id: "7", Name: "release", Files: map[string]types.File{}})
			if err == nil {
				t.Fatal("CheckStatus() error = nil")
			}
			if test.want != nil && !errors.Is(err, test.want) {
				t.Fatalf("CheckStatus() error = %v, want %v", err, test.want)
			}
			if test.want == nil && (customerror.IsTerminalTorrentError(err) || errors.Is(err, customerror.TorrentNotFoundError)) {
				t.Fatalf("a failed request reads as an answer about the torrent: %v", err)
			}
		})
	}
}
