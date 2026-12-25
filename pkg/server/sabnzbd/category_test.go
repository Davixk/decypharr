package sabnzbd

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

func multipartAdd(t *testing.T, query url.Values, fields map[string]string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for key, value := range fields {
		if err := writer.WriteField(key, value); err != nil {
			t.Fatal(err)
		}
	}
	part, err := writer.CreateFormFile("name", "Release.nzb")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write([]byte("not an nzb"))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/?"+query.Encode(), &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	return req
}

// Arrs name the category "cat" on addfile and addurl. The add handlers must
// see the arr that category resolves to, with its policy: modeContext used to
// replace it with a bare default after authentication had resolved it.
func TestAddHandlersSeeTheResolvedArr(t *testing.T) {
	s, m := newSABAuthHarness(t)
	uncached := true
	m.Arr().AddOrUpdate(arr.NewWithOptions("tv", "https://arr.example.test", "arr-token", arr.Options{
		Source: arr.SourceManual, DownloadUncached: &uncached, SelectedDebrid: "realdebrid", FallbackOnFailure: true,
	}))

	// The production middleware stack, ending in a probe instead of handleAPI.
	var seen *arr.Arr
	var category, mode string
	router := chi.NewRouter()
	router.Use(s.categoryContext, s.authContext)
	router.Route("/api", func(r chi.Router) {
		r.Use(s.modeContext)
		r.HandleFunc("/", func(_ http.ResponseWriter, r *http.Request) {
			seen, category, mode = getArrFromContext(r.Context()), getCategory(r.Context()), getMode(r.Context())
		})
	})

	form := func(values url.Values) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/api/", bytes.NewBufferString(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return req
	}
	for name, tc := range map[string]struct {
		req  *http.Request
		mode string
	}{
		"addfile, query":     {multipartAdd(t, url.Values{"mode": {"addfile"}, "cat": {"tv"}}, nil), "addfile"},
		"addfile, multipart": {multipartAdd(t, nil, map[string]string{"mode": "addfile", "cat": "tv"}), "addfile"},
		"addurl, query":      {httptest.NewRequest(http.MethodPost, "/api/?mode=addurl&cat=tv", nil), "addurl"},
		"addurl, form":       {form(url.Values{"mode": {"addurl"}, "cat": {"tv"}}), "addurl"},
		"category wins":      {httptest.NewRequest(http.MethodPost, "/api/?mode=addurl&category=tv&cat=other", nil), "addurl"},
	} {
		t.Run(name, func(t *testing.T) {
			seen, category, mode = nil, "", ""
			router.ServeHTTP(httptest.NewRecorder(), tc.req)
			if category != "tv" || mode != tc.mode {
				t.Fatalf("category = %q, mode = %q; want tv, %s", category, mode, tc.mode)
			}
			if seen != m.Arr().Get("tv") {
				t.Fatalf("handler saw %+v, want the stored arr with its policy", seen)
			}
		})
	}
}

// With auth on, an add is checked against the arr its category names, through
// the real routes.
func TestAddAuthenticatesAgainstTheCatArr(t *testing.T) {
	s, m := newSABAuthHarness(t)
	config.Get().UseAuth = true
	m.Arr().AddOrUpdate(arr.NewWithOptions("tv", "http://tv.example.test", "tv-token", arr.Options{Source: arr.SourceManual}))
	m.Arr().AddOrUpdate(arr.NewWithOptions("movies", "http://movies.example.test", "movies-token", arr.Options{Source: arr.SourceManual}))

	add := func(host, token string) int {
		recorder := httptest.NewRecorder()
		s.Routes().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/api/?"+url.Values{
			"mode": {"addurl"}, "cat": {"tv"}, "ma_username": {host}, "ma_password": {token},
		}.Encode(), nil))
		return recorder.Code
	}
	// No "name", so an authenticated add stops at 400 before any download.
	if got := add("http://tv.example.test", "tv-token"); got != http.StatusBadRequest {
		t.Errorf("own credentials: status = %d, want 400 (authenticated, URL missing)", got)
	}
	if got := add("http://movies.example.test", "movies-token"); got != http.StatusUnauthorized {
		t.Errorf("another arr's credentials: status = %d, want 401", got)
	}
}
