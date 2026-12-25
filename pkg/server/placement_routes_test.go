package server

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// TestSwitchRefusalStatus pins what the switch route answers for each refusal
// SwitchTorrent can return, in the wrapped shape it actually returns them.
//
// 🔴 A closed target is 409: the provider is configured and the request is
// well-formed, it is just closed to new placements right now. A 500 would read
// as a server fault and a 400 as a typo in the target name.
func TestSwitchRefusalStatus(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"closed target", fmt.Errorf("%w: alldebrid", manager.ErrSwitchTargetClosed), http.StatusConflict},
		{"already on target", storage.ErrAlreadyOnDebrid, http.StatusConflict},
		{"unknown target", fmt.Errorf("%w: nope", manager.ErrSwitchTargetUnknown), http.StatusBadRequest},
		{"unsupported entry", fmt.Errorf("%w: x", manager.ErrSwitchUnsupported), http.StatusBadRequest},
		{"anything else", errors.New("boom"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		if got := switchRefusalStatus(tc.err); got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, got, tc.want)
		}
	}
	if !errors.Is(manager.ErrSwitchTargetClosed, manager.ErrProviderClosed) {
		t.Error("ErrSwitchTargetClosed no longer wraps ErrProviderClosed")
	}
}

// The placement routes are checked against the routing table itself rather than
// by executing handlers: no server test can build a real manager, and what needs
// pinning here is the registration and the shape of each match.
//
// 🔴 THE ONE THAT MATTERS: `DELETE /api/torrents/{category}/{hash}` deletes a
// whole entry and releases EVERY placement. `DELETE …/placements/{provider}`
// drops exactly one. Those two must never resolve to each other, or a request
// meant to free one stale copy would wipe the copy the library reads.
func TestPlacementRoutesResolveToTheirOwnPatterns(t *testing.T) {
	mux, ok := (&Server{}).WebRoutes().(*chi.Mux)
	if !ok {
		t.Fatal("WebRoutes no longer returns a *chi.Mux; this test needs another way to read the table")
	}

	cases := []struct {
		method, path, wantPattern string
	}{
		{"GET", "/api/torrents/abc123/placements", "/api/torrents/{hash}/placements"},
		{"DELETE", "/api/torrents/abc123/placements/AllDebrid", "/api/torrents/{hash}/placements/{provider}"},
		{"POST", "/api/torrents/abc123/switch", "/api/torrents/{hash}/switch"},
		{"GET", "/api/migrations/job-1", "/api/migrations/{id}"},
		{"POST", "/api/maintenance/clear-bad", "/api/maintenance/clear-bad"},
		{"POST", "/api/maintenance/reparse-nzb", "/api/maintenance/reparse-nzb"},
		{"POST", "/api/maintenance/reparse-nzb/restore", "/api/maintenance/reparse-nzb/restore"},
		// The whole-entry delete is still where it was, and still distinct.
		{"DELETE", "/api/torrents/radarr/abc123", "/api/torrents/{category}/{hash}"},
	}
	for _, tc := range cases {
		rctx := chi.NewRouteContext()
		if got := mux.Find(rctx, tc.method, tc.path); got != tc.wantPattern {
			t.Errorf("%s %s resolved to %q, want %q", tc.method, tc.path, got, tc.wantPattern)
		}
	}
}
