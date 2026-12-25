package arr

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

func newDecodeTestArr(t *testing.T, name string, handler http.HandlerFunc) *Arr {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return NewWithOptions(name, server.URL, "token", Options{Source: SourceManual})
}

// A listing cut short must never pass for a complete, shorter library.
func TestTruncatedLibraryListingIsAnError(t *testing.T) {
	for _, body := range []string{`[{"id":1,"movieFile":{"id":2,"path":"/a.mkv"}}`, `[{"id":1,"movieFile":{"id":2,"path":"/a.mkv"}},`, `[`} {
		a := newDecodeTestArr(t, "radarr", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(body))
		})
		if contents, err := a.GetMedia(context.Background(), ""); err == nil {
			t.Errorf("truncated listing %q returned %d items and no error", body, len(contents))
		}
		var data []Movie
		if _, err := a.RequestCtx(context.Background(), http.MethodGet, "api/v3/movie", nil, &data); err == nil {
			t.Errorf("truncated reply %q decoded without an error", body)
		}
	}
}

func TestEmptyReplyIsAccepted(t *testing.T) {
	a := newDecodeTestArr(t, "radarr", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	var data []Movie
	if _, err := a.RequestCtx(context.Background(), http.MethodGet, "api/v3/movie", nil, &data); err != nil {
		t.Fatalf("empty reply: %v", err)
	}
	if contents, err := a.GetMedia(context.Background(), ""); err != nil || len(contents) != 0 {
		t.Fatalf("empty listing = %v, %v", contents, err)
	}
}

// ARR-DELETE acts on these file ids, so a series whose file listing is refused
// must contribute nothing rather than the previous series' files.
func TestGetMediaNeverCarriesFilesBetweenSeries(t *testing.T) {
	a := newDecodeTestArr(t, "sonarr", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v3/series":
			_, _ = w.Write([]byte(`[{"id":1,"title":"One"},{"id":2,"title":"Two"}]`))
		case r.URL.Path == "/api/v3/episodefile" && r.URL.Query().Get("seriesId") == "1":
			_, _ = w.Write([]byte(`[{"id":11,"seriesId":1,"seasonNumber":3,"path":"/library/one.mkv","size":5}]`))
		case r.URL.Path == "/api/v3/episode" && r.URL.Query().Get("seriesId") == "1":
			_, _ = w.Write([]byte(`[{"id":101,"episodeFileId":11}]`))
		case r.URL.Path == "/api/v3/episode":
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	})
	contents, err := a.GetMedia(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(contents) != 1 || contents[0].Id != 1 || len(contents[0].Files) != 1 {
		t.Fatalf("contents = %+v, want only series 1", contents)
	}
	want := ContentFile{FileId: 11, Path: "/library/one.mkv", Id: 1, EpisodeId: 101, SeasonNumber: 3, Size: 5}
	if got := contents[0].Files[0]; got != want {
		t.Fatalf("file = %+v, want %+v", got, want)
	}
}
