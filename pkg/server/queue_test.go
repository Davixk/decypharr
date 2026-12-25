package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/server/qbit"
	"github.com/sirrobot01/decypharr/pkg/server/sabnzbd"
)

// An arr drops its tracked downloads when the client answers with an empty list.
// A queue that could not be read must answer 500 instead.
func TestQueueReadFailuresReachHTTPClients(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().UseAuth = false
	mgr := manager.New()
	t.Cleanup(func() { _ = mgr.Stop() })
	waitCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := mgr.WaitForRestore(waitCtx); err != nil {
		t.Fatalf("wait for boot restore: %v", err)
	}
	server := &Server{manager: mgr}
	qbitRoutes := qbit.New(mgr).Routes()
	sabRoutes := sabnzbd.New(mgr).Routes()
	if err := mgr.Storage().Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, method, path string
		handler            http.Handler
	}{
		{"web queue", http.MethodGet, "/api/torrents", http.HandlerFunc(server.handleGetTorrents)},
		{"qbit queue", http.MethodGet, "/torrents/info", qbitRoutes},
		{"qbit add tags", http.MethodPost, "/torrents/addTags?hashes=all&tags=x", qbitRoutes},
		{"qbit remove tags", http.MethodPost, "/torrents/removeTags?hashes=all&tags=x", qbitRoutes},
		{"sab queue", http.MethodGet, "/api/?mode=queue", sabRoutes},
		{"sab history", http.MethodGet, "/api/?mode=history", sabRoutes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			tc.handler.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
			if response.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500: %s", response.Code, response.Body.String())
			}
		})
	}
}
