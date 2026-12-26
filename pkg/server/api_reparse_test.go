package server

import (
	"bytes"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

type formPart struct{ field, file, content string }

func reparseForm(t *testing.T, parts ...formPart) *http.Request {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, part := range parts {
		var err error
		if part.file == "" {
			err = form.WriteField(part.field, part.content)
		} else if w, createErr := form.CreateFormFile(part.field, part.file); createErr != nil {
			err = createErr
		} else {
			_, err = w.Write([]byte(part.content))
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/api/maintenance/reparse-nzb", &body)
	r.Header.Set("Content-Type", form.FormDataContentType())
	return r
}

func reparseJSON(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/api/maintenance/reparse-nzb", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestReparseRequestForms(t *testing.T) {
	const override = `"overrides":{"b":{"force":true}}`
	for _, tc := range []struct {
		name    string
		request *http.Request
		dryRun  bool
	}{
		{"files", reparseForm(t, formPart{"nzb", "a.nzb", "A"}, formPart{"nzb", "b.nzb", "B"}, formPart{"request", "", `{"nzo_ids":["c"],"dry_run":false,` + override + `}`}), false},
		{"files, default", reparseForm(t, formPart{"x", "a.nzb", "A"}, formPart{"y", "b.nzb", "B"}, formPart{"request", "", `{"nzo_ids":["c"],` + override + `}`}), true},
		{"JSON", reparseJSON(`{"nzbs":{"a":"A","b":"B"},"nzo_ids":["c"],"dry_run":false,` + override + `}`), false},
		{"JSON, default", reparseJSON(`{"nzbs":{"a":"A","b":"B"},"nzo_ids":["c"],` + override + `}`), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, cleanup, err := readReparseRequest(httptest.NewRecorder(), tc.request)
			defer cleanup()
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(req.IDs)
			if !slices.Equal(req.IDs, []string{"a", "b", "c"}) || len(req.Uploads) != 2 {
				t.Fatalf("IDs %q, %d uploads", req.IDs, len(req.Uploads))
			}
			for id, want := range map[string]string{"a": "A", "b": "B"} {
				if got, err := req.Uploads[id](); err != nil || string(got) != want {
					t.Errorf("upload %s = %q, %v", id, got, err)
				}
			}
			if req.DryRun != tc.dryRun {
				t.Errorf("dry run = %v, want %v", req.DryRun, tc.dryRun)
			}
			if req.Overrides["a"] != (manager.ReparseOverride{}) || req.Overrides["b"] != (manager.ReparseOverride{Force: true}) {
				t.Errorf("overrides = %+v", req.Overrides)
			}
		})
	}
	for name, request := range map[string]*http.Request{
		"JSON":  reparseJSON(`{"nzo_ids":["a","b"],"source":"stored","overrides":{"b":{"source":"stored"}}}`),
		"files": reparseForm(t, formPart{"request", "", `{"nzo_ids":["a","b"],"source":"stored","overrides":{"b":{"source":"stored"}}}`}),
	} {
		req, cleanup, err := readReparseRequest(httptest.NewRecorder(), request)
		defer cleanup()
		if err != nil || !req.DryRun || req.Source != usenet.ReparseSourceStored || req.Overrides["b"].Source != usenet.ReparseSourceStored || req.Overrides["a"].Source != "" {
			t.Errorf("%s: %+v, %v", name, req, err)
		}
	}
	// Nothing but files is a dry run too.
	req, cleanup, err := readReparseRequest(httptest.NewRecorder(), reparseForm(t, formPart{"nzb", "a.nzb", "A"}))
	defer cleanup()
	if err != nil || !req.DryRun {
		t.Errorf("files alone: dry run = %v, %v", req.DryRun, err)
	}
}

func TestReparseRequestRefusals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request *http.Request
		want    string
	}{
		{"force in the wrong place", reparseJSON(`{"nzo_ids":["a"],"force":true}`), "unknown field"},
		{"unknown override", reparseJSON(`{"nzo_ids":["a"],"overrides":{"a":{"allow":true}}}`), "unknown field"},
		{"truncated", reparseJSON(`{"nzo_ids":["a"]`), "invalid JSON"},
		{"empty document", reparseJSON(`{"nzbs":{"a":""}}`), "content"},
		{"release name without extension", reparseForm(t, formPart{"nzb", "a", "A"}), "<nzo_id>.nzb"},
		{"no ID", reparseForm(t, formPart{"nzb", ".nzb", "A"}), "<nzo_id>.nzb"},
		{"twice", reparseForm(t, formPart{"nzb", "a.nzb", "A"}, formPart{"nzb", "a.nzb", "B"}), "two NZBs"},
		{"option as a field", reparseForm(t, formPart{"nzb", "a.nzb", "A"}, formPart{"dry_run", "", "false"}), "unexpected form field"},
		{"documents in a form", reparseForm(t, formPart{"request", "", `{"nzbs":{"a":"A"}}`}), "as a file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{}).handleReparseNZB(w, tc.request) // a manager would be needed to go on
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), tc.want) {
				t.Errorf("%d %q, want 400 with %q", w.Code, w.Body.String(), tc.want)
			}
		})
	}

	// An empty file must not turn into "use what is on disk".
	req, cleanup, err := readReparseRequest(httptest.NewRecorder(), reparseForm(t, formPart{"nzb", "a.nzb", ""}))
	defer cleanup()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := req.Uploads["a"](); err == nil {
		t.Error("an empty file was accepted")
	}
	if _, err := readReparseUpload(&multipart.FileHeader{Filename: "a.nzb", Size: maxReparseNZB + 1}); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("oversized file: %v", err)
	}
}

func TestReparseRequestHasASizeLimit(t *testing.T) {
	upload, body := maxReparseUpload, maxReparseJSON
	t.Cleanup(func() { maxReparseUpload, maxReparseJSON = upload, body })
	document := strings.Repeat("x", 4096)
	for name, tc := range map[string]struct {
		limit   *int64
		request func() *http.Request
	}{
		"JSON":  {&maxReparseJSON, func() *http.Request { return reparseJSON(`{"nzbs":{"a":"` + document + `"}}`) }},
		"files": {&maxReparseUpload, func() *http.Request { return reparseForm(t, formPart{"nzb", "a.nzb", document}) }},
	} {
		maxReparseUpload, maxReparseJSON = upload, body
		_, cleanup, err := readReparseRequest(httptest.NewRecorder(), tc.request())
		cleanup()
		if err != nil {
			t.Errorf("%s below the limit: %v", name, err)
		}
		*tc.limit = 4096
		w := httptest.NewRecorder()
		(&Server{}).handleReparseNZB(w, tc.request())
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s: status %d %q, want 413", name, w.Code, w.Body.String())
		}
	}
}

func TestReparseReportStatus(t *testing.T) {
	for _, tc := range []struct {
		err     error
		partial bool
		want    int
	}{
		{nil, true, http.StatusOK},
		{manager.ErrReparseEmpty, false, http.StatusBadRequest},
		{manager.ErrReparseTooMany, false, http.StatusBadRequest},
		{fmt.Errorf("%w: x", usenet.ErrInvalidReparseJournal), false, http.StatusBadRequest},
		{fmt.Errorf("%w: x", manager.ErrReparseSource), false, http.StatusBadRequest},
		{manager.ErrReparseRunning, false, http.StatusConflict},
		{fmt.Errorf("journal: %w", os.ErrNotExist), false, http.StatusNotFound},
		{errors.New("disk full"), false, http.StatusInternalServerError},
		{errors.New("disk full"), true, http.StatusInternalServerError},
	} {
		w := httptest.NewRecorder()
		writeReparseReport(w, map[string]string{"journal": "j"}, tc.partial, tc.err)
		if w.Code != tc.want {
			t.Errorf("%v: status %d, want %d", tc.err, w.Code, tc.want)
		}
		if named := strings.Contains(w.Body.String(), `"journal"`); named != tc.partial {
			t.Errorf("%v: the report is in the answer = %v, want %v", tc.err, named, tc.partial)
		}
	}
}
