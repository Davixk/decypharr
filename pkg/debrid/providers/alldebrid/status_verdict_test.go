package alldebrid

import (
	"errors"
	"net/http"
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
		{name: "not cached", status: 200, body: `{"status":"success","data":{"magnets":[{"id":7,"statusCode":1}]}}`, want: customerror.TorrentNotCachedError},
		{name: "failed", status: 200, body: `{"status":"success","data":{"magnets":[{"id":7,"statusCode":7}]}}`, want: customerror.TorrentFailedError},
		{name: "missing", status: 200, body: `{"status":"success","data":{"magnets":[]}}`, want: customerror.TorrentNotFoundError},
		{name: "server error", status: http.StatusInternalServerError, body: `{}`},
		{name: "rate limit", status: http.StatusTooManyRequests, body: `{}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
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
