package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"strings"

	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// A multipart upload is kept in temporary files, a JSON body in memory. Variables
// for tests.
var (
	maxReparseUpload int64 = 2 << 30
	maxReparseJSON   int64 = 256 << 20
)

// maxReparseNZB is far above any real NZB.
const maxReparseNZB = 128 << 20

// reparseRequest is the JSON body, or the "request" field of a multipart form.
type reparseRequest struct {
	NZOIDs []string `json:"nzo_ids"`
	// NZBs maps an nzo_id to its NZB document.
	NZBs map[string]string `json:"nzbs"`
	// DryRun defaults to TRUE: only an explicit false writes.
	DryRun    *bool                              `json:"dry_run"`
	Overrides map[string]manager.ReparseOverride `json:"overrides"`
	// Source is "stored" for a repair without NZBs, or empty.
	Source string `json:"source"`
}

// handleReparseNZB serves POST /api/maintenance/reparse-nzb. It parses the NZBs of
// exactly the listed usenet entries again and replaces their stored file maps. See
// manager.ReparseNZBs and usenet.Reparse for what it never does and what it
// refuses.
//
// The NZBs come as a multipart form with one file <nzo_id>.nzb per entry and the
// options as JSON in the field "request", or as "nzbs" in a JSON body. An entry
// listed in nzo_ids without an NZB uses a source that is still on disk.
//
// "source": "stored" builds the maps again from the articles that the stored ones
// list, for the whole request or in the overrides of one entry. That repairs wrong
// sizes, but it cannot bring back missing volumes: such an entry stays as it is, and
// the size_check of its files says short. It is never used unasked.
//
// From either source, a posted file whose articles do not add up to the size that its
// yEnc header declares is a parse_error, and nothing is written.
//
// "archived" says for every entry what the NZB archive has after the run: new (the
// NZB that was sent), kept (the one from before) or none. A dry run archives nothing,
// nor does a run from the stored map, which has no NZB.
func (s *Server) handleReparseNZB(w http.ResponseWriter, r *http.Request) {
	req, cleanup, err := readReparseRequest(w, r)
	defer cleanup()
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("the upload is larger than %d bytes; send it in parts", tooLarge.Limit), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	report, err := s.manager.ReparseNZBs(r.Context(), req)
	writeReparseReport(w, report, report != nil, err)
}

func readReparseRequest(w http.ResponseWriter, r *http.Request) (req manager.ReparseRequest, cleanup func(), err error) {
	cleanup = func() {}
	var body reparseRequest
	req.Uploads = map[string]func() ([]byte, error){}
	upload := func(id string, load func() ([]byte, error)) error {
		if req.Uploads[id] != nil {
			return fmt.Errorf("two NZBs for %q", id)
		}
		req.Uploads[id] = load
		req.IDs = append(req.IDs, id)
		return nil
	}

	if mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mediaType == "multipart/form-data" {
		r.Body = http.MaxBytesReader(w, r.Body, maxReparseUpload)
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			return req, cleanup, fmt.Errorf("invalid multipart form: %w", err)
		}
		cleanup = func() { _ = r.MultipartForm.RemoveAll() }
		for field, values := range r.MultipartForm.Value {
			if field != "request" || len(values) != 1 {
				return req, cleanup, fmt.Errorf(`unexpected form field %q; options go as JSON into one field "request"`, field)
			}
			if err := decodeReparseJSON(strings.NewReader(values[0]), &body); err != nil {
				return req, cleanup, err
			}
			if len(body.NZBs) > 0 {
				return req, cleanup, errors.New(`send each NZB as a file, not in "nzbs"`)
			}
		}
		for _, files := range r.MultipartForm.File {
			for _, header := range files {
				id, ok := strings.CutSuffix(header.Filename, ".nzb")
				if !ok || id == "" {
					return req, cleanup, fmt.Errorf("file %q is not named <nzo_id>.nzb", header.Filename)
				}
				if err := upload(id, func() ([]byte, error) { return readReparseUpload(header) }); err != nil {
					return req, cleanup, err
				}
			}
		}
	} else {
		if err := decodeReparseJSON(http.MaxBytesReader(w, r.Body, maxReparseJSON), &body); err != nil {
			return req, cleanup, err
		}
		for id, document := range body.NZBs {
			if id == "" || document == "" {
				return req, cleanup, errors.New("every NZB needs an nzo_id and content")
			}
			if err := upload(id, func() ([]byte, error) { return []byte(document), nil }); err != nil {
				return req, cleanup, err
			}
		}
	}

	req.IDs = append(req.IDs, body.NZOIDs...)
	req.Overrides = body.Overrides
	req.Source = body.Source
	req.DryRun = body.DryRun == nil || *body.DryRun
	return req, cleanup, nil
}

// decodeReparseJSON refuses unknown fields: an override in the wrong place must
// not look as if it had been applied.
func decodeReparseJSON(body io.Reader, into any) error {
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func readReparseUpload(header *multipart.FileHeader) ([]byte, error) {
	if header.Size > maxReparseNZB {
		return nil, fmt.Errorf("%d bytes is too large for an NZB", header.Size)
	}
	if header.Size == 0 {
		// Never falls back to a source on disk.
		return nil, errors.New("the file is empty")
	}
	file, err := header.Open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(file)
}

// handleRestoreReparsedNZB serves POST /api/maintenance/reparse-nzb/restore. It
// undoes a reparse from the journal its report named.
//
// Body: {"journal": "<file name>", "nzo_ids": ["<optional>"], "dry_run": true, "force": false}.
func (s *Server) handleRestoreReparsedNZB(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Journal string   `json:"journal"`
		NZOIDs  []string `json:"nzo_ids"`
		DryRun  *bool    `json:"dry_run"`
		Force   bool     `json:"force"`
	}
	if err := decodeReparseJSON(http.MaxBytesReader(w, r.Body, 1<<20), &body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	report, err := s.manager.RestoreReparsedNZBs(manager.RestoreReparsedRequest{
		Journal: body.Journal,
		IDs:     body.NZOIDs,
		DryRun:  body.DryRun == nil || *body.DryRun,
		Force:   body.Force,
	})
	writeReparseReport(w, report, report != nil && len(report.Results) > 0, err)
}

// writeReparseReport answers with the report. An error after some entries were
// written comes with the report of those.
func writeReparseReport(w http.ResponseWriter, report any, partial bool, err error) {
	switch {
	case err == nil:
		utils.JSONResponse(w, report, http.StatusOK)
	case errors.Is(err, manager.ErrReparseEmpty), errors.Is(err, manager.ErrReparseTooMany),
		errors.Is(err, manager.ErrReparseSource), errors.Is(err, usenet.ErrInvalidReparseJournal):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, manager.ErrReparseRunning):
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, os.ErrNotExist):
		http.Error(w, err.Error(), http.StatusNotFound)
	case partial:
		utils.JSONResponse(w, map[string]any{"error": err.Error(), "report": report}, http.StatusInternalServerError)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
