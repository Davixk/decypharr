package server

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

type clearBadRequest struct {
	InfoHashes []string `json:"infohashes"`
	// DryRun defaults to TRUE: only an explicit false writes.
	DryRun *bool `json:"dry_run"`
}

// dryRun is true unless the body says "dry_run": false explicitly. An omitted
// field, a null and true all mean "read only".
func (r clearBadRequest) dryRun() bool {
	return r.DryRun == nil || *r.DryRun
}

// handleClearBad serves POST /api/maintenance/clear-bad. It clears the Bad flag
// on exactly the listed infohashes (matched exactly as given) and resets their
// repair health records, so the next sweep re-probes them. See
// manager.ClearBadEntries for why there is no "clear all".
func (s *Server) handleClearBad(w http.ResponseWriter, r *http.Request) {
	var req clearBadRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	dryRun := req.dryRun()
	report, err := s.manager.ClearBadEntries(req.InfoHashes, dryRun)
	switch {
	case errors.Is(err, manager.ErrClearBadEmpty), errors.Is(err, manager.ErrClearBadTooMany):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, report, http.StatusOK)
}
