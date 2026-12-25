package webdav

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// scrambledRelease is an encrypted file whose stored map does not say so, as an
// older parser wrote it. It has the right size, so only its time can tell a client
// that a repair changed the bytes.
type scrambledRelease struct {
	mgr      *manager.Manager
	id       string
	document []byte
}

func newScrambledRelease(t *testing.T) *scrambledRelease {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	archive, err := os.ReadFile(filepath.Join("..", "..", "usenet", "archive", "testdata", "7z-aes-tail", "movie.7z"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	const articleSize = 10000
	parts := (len(archive) + articleSize - 1) / articleSize
	var document strings.Builder
	fmt.Fprintf(&document, `<?xml version="1.0" encoding="UTF-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"><head><meta type="password">secret</meta></head>`+
		`<file poster="p" date="1700000000" subject="&quot;movie.7z&quot; yEnc (1/%d)"><groups><group>alt.test</group></groups><segments>`, parts)
	for part := range parts {
		offset := part * articleSize
		encoded := nntpd.Encode(archive[offset:min(offset+articleSize, len(archive))], "movie.7z", part+1, int64(len(archive)), int64(offset))
		server.AddArticle(fmt.Sprintf("<p%d@webdav>", part+1), encoded)
		fmt.Fprintf(&document, `<segment bytes="%d" number="%d">p%d@webdav</segment>`, len(encoded), part+1, part+1)
	}
	document.WriteString(`</segments></file></nzb>`)
	host, port := server.Addr()
	cfg := config.Get()
	cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}

	r := &scrambledRelease{mgr: manager.New(), document: []byte(document.String())}
	t.Cleanup(func() { _ = r.mgr.Stop() })
	u := r.mgr.Usenet()
	nzb, groups, err := u.Parse(t.Context(), "Release.nzb", r.document, "")
	if err != nil {
		t.Fatal(err)
	}
	if nzb, err = u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatal(err)
	}
	if err := u.NZBStorage().DeleteNZB(nzb.ID); err != nil {
		t.Fatal(err)
	}
	file := &nzb.Files[0]
	nzb.Status = usenet.NZBStatusCompleted
	file.IsEncrypted, file.EncryptionKey, file.EncryptionIV = false, nil, nil
	last := &file.Segments[len(file.Segments)-1]
	last.Bytes, last.EndOffset = last.Bytes-2, file.Size-1
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	r.id = nzb.ID
	added := time.Unix(1_700_000_000, 0).UTC()
	if err := r.mgr.Storage().AddOrUpdate(&storage.Entry{
		Protocol: config.ProtocolNZB, InfoHash: nzb.ID, Name: "Release", OriginalFilename: "Release", ActiveProvider: "usenet",
		AddedOn: added, Size: file.Size, Bytes: file.Size, IsComplete: true, State: storage.EntryStatePausedUP,
		Files: map[string]*storage.File{file.Name: {Name: file.Name, Size: file.Size, InfoHash: nzb.ID, AddedOn: added}},
	}); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *scrambledRelease) repair(t *testing.T) manager.ReparseResult {
	t.Helper()
	report, err := r.mgr.ReparseNZBs(t.Context(), manager.ReparseRequest{IDs: []string{r.id},
		Uploads: map[string]func() ([]byte, error){r.id: func() ([]byte, error) { return r.document, nil }}})
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 {
		t.Fatalf("repair: %+v, %v", report, err)
	}
	return report.Results[0]
}

var lastModified = regexp.MustCompile(`<d:href>([^<]*)</d:href>.*?<d:getlastmodified>([^<]*)</d:getlastmodified>`)

// A client must see another time on every way to ask for it, and the same one from
// then on: rclone drops its cached file whenever the time differs.
func TestARepairedFileHasANewerTimeThatStays(t *testing.T) {
	r := newScrambledRelease(t)
	const file = "/__all__/Release/Release.mkv"
	var body []byte
	shown := func() time.Time {
		t.Helper()
		router := chi.NewRouter()
		NewHandler(r.mgr).registerRoutes(router)
		times := map[string]string{}
		for source, target := range map[string]string{"listing": "/__all__/Release", "file": file} {
			for _, match := range lastModified.FindAllStringSubmatch(propfind(t, router, target, map[string]string{"listing": "1", "file": "0"}[source]).Body.String(), -1) {
				if match[1] == file {
					times["PROPFIND of the "+source] = match[2]
				}
			}
		}
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			response := httptest.NewRecorder()
			router.ServeHTTP(response, httptest.NewRequest(method, file, nil))
			times[method] = response.Header().Get("Last-Modified")
			if method == http.MethodGet {
				body = response.Body.Bytes()
			}
		}
		at, err := time.Parse(http.TimeFormat, times[http.MethodHead])
		if err != nil {
			t.Fatal(err)
		}
		if len(times) != 4 {
			t.Fatalf("times = %q", times)
		}
		for source, value := range times {
			if value != times[http.MethodHead] {
				t.Fatalf("%s says %q, HEAD %q", source, value, times[http.MethodHead])
			}
		}
		return at
	}

	before := shown()
	if bytes.HasPrefix(body, []byte{0x1a, 0x45, 0xdf, 0xa3}) {
		t.Fatal("the old map serves plain bytes; it proves nothing")
	}
	r.repair(t)
	after := shown()
	if after.Sub(before) < time.Second {
		t.Fatalf("dated %v after the repair, %v before", after, before)
	}
	if !bytes.HasPrefix(body, []byte{0x1a, 0x45, 0xdf, 0xa3}) {
		t.Errorf("served %x..., want the magic of an MKV", body[:8])
	}
	for range 3 {
		if got := shown(); !got.Equal(after) {
			t.Fatalf("the time moved from %v to %v", after, got)
		}
		// A restart, with everything read from disk again.
		if err := r.mgr.Stop(); err != nil {
			t.Fatal(err)
		}
		r.mgr = manager.New()
	}
	if got := shown(); !got.Equal(after) {
		t.Errorf("the time moved from %v to %v with a restart", after, got)
	}
}
