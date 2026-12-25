package realdebrid

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	json "github.com/bytedance/sonic"
	"github.com/rs/zerolog"
	"go.uber.org/ratelimit"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Real RAR4 archives written by RAR 6.23; see pkg/debrid/common/rar/rarar_test.go.
const rarFixtureDir = "../../common/rar/testdata"

type fakeSelected struct {
	path string
	size int64
}

// mintedFile is what /unrestrict/link answers for one restricted link.
type mintedFile struct {
	filename string
	filesize int64
	fixture  string // served at the download URL; may be empty
}

type fakeRD struct {
	t       *testing.T
	server  *httptest.Server
	info    torrentInfo
	minted  map[string]mintedFile
	mints   atomic.Int64
	fixture string
}

// newFakeRD serves /torrents/info for one torrent, /unrestrict/link for its
// links, and the minted download URLs from real fixture bytes with Range
// support, so UpdateTorrent runs the production mapping end to end.
func newFakeRD(t *testing.T, status string, selected []fakeSelected, links []string) *fakeRD {
	t.Helper()
	f := &fakeRD{t: t, minted: map[string]mintedFile{}}
	f.info = torrentInfo{
		ID:       "O6BBRWR7GWAP2",
		Filename: "1001_recept",
		Hash:     "d7c6c3bd00000000000000000000000000000000",
		Status:   status,
		Links:    links,
	}
	for i, s := range selected {
		f.info.Files = append(f.info.Files, struct {
			ID       int    `json:"id"`
			Path     string `json:"path"`
			Bytes    int64  `json:"bytes"`
			Selected int    `json:"selected"`
		}{ID: i + 1, Path: "/" + s.path, Bytes: s.size, Selected: 1})
		f.info.Bytes += s.size
	}

	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/torrents/info/"):
			body, _ := json.Marshal(f.info)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		case strings.HasPrefix(r.URL.Path, "/unrestrict/link"):
			_ = r.ParseForm()
			link := r.PostForm.Get("link")
			m, ok := f.minted[link]
			if !ok {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			f.mints.Add(1)
			body, _ := json.Marshal(UnrestrictResponse{
				Id:       "dl-" + filepath.Base(link),
				Filename: m.filename,
				Filesize: m.filesize,
				Link:     link,
				Download: f.server.URL + "/dl/" + m.fixture,
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		case strings.HasPrefix(r.URL.Path, "/dl/"):
			data, err := os.ReadFile(filepath.Join(rarFixtureDir, filepath.Base(r.URL.Path)))
			if err != nil {
				http.NotFound(w, r)
				return
			}
			http.ServeContent(w, r, "archive.rar", time.Time{}, bytes.NewReader(data))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeRD) client(unpack bool) *RealDebrid {
	r := newRealDebridAt(f.server.URL)
	dc := config.Debrid{Name: "test-realdebrid", UnpackRar: unpack, DownloadAPIKeys: []string{"download-token"}}
	r.config = dc
	r.accountsManager = account.NewManager(dc, ratelimit.NewUnlimited(), zerolog.Nop())
	r.rarSemaphore = make(chan struct{}, 2)
	r.autoExpiresLinksAfter = time.Hour
	return r
}

func (f *fakeRD) update(r *RealDebrid) *types.Torrent {
	f.t.Helper()
	tor := &types.Torrent{Id: f.info.ID}
	if err := r.UpdateTorrent(tor); err != nil {
		f.t.Fatalf("UpdateTorrent: %v", err)
	}
	return tor
}

func fileNames(files map[string]types.File) []string {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(rarFixtureDir, name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

// The production specimen shape: two selected files, one link, unpack_rar off
// (production's config). The archive stays exposed as before, and the two real
// files are reported as held-but-unmapped instead of vanishing silently.
func TestPackedArchiveUnpackOffReportsMismatch(t *testing.T) {
	f := newFakeRD(t, "downloaded",
		[]fakeSelected{{"movie.avi", 26292}, {"movie.fra.ac3", 5172}},
		[]string{"https://real-debrid.com/d/ARCHIVE000001"})
	tor := f.update(f.client(false))

	if got, want := fileNames(tor.Files), []string{"1001_recept.rar"}; !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
	if tor.MappingMismatch != types.MappingMismatchPackedArchive {
		t.Fatalf("MappingMismatch = %q, want %q", tor.MappingMismatch, types.MappingMismatchPackedArchive)
	}
	if want := []string{"movie.avi", "movie.fra.ac3"}; !slices.Equal(tor.UnmappedFiles, want) {
		t.Fatalf("UnmappedFiles = %v, want %v", tor.UnmappedFiles, want)
	}
	if f.mints.Load() != 0 {
		t.Fatalf("minted %d links with unpack_rar off, want 0", f.mints.Load())
	}
}

// unpack_rar on, stored RAR4: the inner files map to the exact bytes inside the
// single link, AND the whole-archive name is still there, so no name that a
// placement exposed before can disappear from it.
func TestPackedArchiveStoredUnpackKeepsArchiveAndAddsInnerFiles(t *testing.T) {
	link := "https://real-debrid.com/d/ARCHIVE000001"
	f := newFakeRD(t, "downloaded",
		[]fakeSelected{{"movie.avi", 26292}, {"movie.fra.ac3", 5172}},
		[]string{link})
	f.minted[link] = mintedFile{filename: "1001_recept.rar", filesize: 31577, fixture: "stored_rar4.rar"}
	tor := f.update(f.client(true))

	if got, want := fileNames(tor.Files), []string{"1001_recept.rar", "movie.avi", "movie.fra.ac3"}; !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v", got, want)
	}
	if tor.MappingMismatch != "" || tor.UnmappedFiles != nil {
		t.Fatalf("mismatch = %q %v, want none", tor.MappingMismatch, tor.UnmappedFiles)
	}
	archive := readFixture(t, "stored_rar4.rar")
	for _, name := range []string{"movie.avi", "movie.fra.ac3"} {
		file := tor.Files[name]
		if file.Link != link || file.ByteRange == nil {
			t.Fatalf("%s: link=%q range=%v, want the archive link with a byte range", name, file.Link, file.ByteRange)
		}
		got := archive[file.ByteRange[0] : file.ByteRange[1]+1]
		if !bytes.Equal(got, readFixture(t, name)) {
			t.Fatalf("%s: byte range %v does not hold the file's bytes", name, *file.ByteRange)
		}
	}
	if whole := tor.Files["1001_recept.rar"]; whole.Link != link || whole.ByteRange != nil {
		t.Fatalf("archive alias = %+v, want the whole link with no byte range", whole)
	}
}

// 🔴 unpack_rar on, COMPRESSED RAR4: the inner entries must not be mapped. A
// byte range into deflated data would be served as the file.
func TestPackedArchiveCompressedIsNotMapped(t *testing.T) {
	link := "https://real-debrid.com/d/ARCHIVE000001"
	f := newFakeRD(t, "downloaded",
		[]fakeSelected{{"movie.avi", 26292}, {"movie.fra.ac3", 5172}},
		[]string{link})
	f.minted[link] = mintedFile{filename: "1001_recept.rar", filesize: 995, fixture: "compressed_rar4.rar"}
	tor := f.update(f.client(true))

	if got, want := fileNames(tor.Files), []string{"1001_recept.rar"}; !slices.Equal(got, want) {
		t.Fatalf("files = %v, want %v (compressed entries must stay unmapped)", got, want)
	}
	if tor.MappingMismatch != types.MappingMismatchPackedArchive {
		t.Fatalf("MappingMismatch = %q, want %q", tor.MappingMismatch, types.MappingMismatchPackedArchive)
	}
	if want := []string{"movie.avi", "movie.fra.ac3"}; !slices.Equal(tor.UnmappedFiles, want) {
		t.Fatalf("UnmappedFiles = %v, want %v", tor.UnmappedFiles, want)
	}
}

// More selected files than links on a DOWNLOADED torrent used to return an
// empty map with no word. It must be reported as a mismatch.
func TestSelectedExceedsLinksReportsMismatch(t *testing.T) {
	f := newFakeRD(t, "downloaded",
		[]fakeSelected{{"e01.mkv", 100}, {"e02.mkv", 200}, {"e03.mkv", 300}},
		[]string{"https://real-debrid.com/d/LINK000000001", "https://real-debrid.com/d/LINK000000002"})
	tor := f.update(f.client(false))

	if len(tor.Files) != 0 {
		t.Fatalf("files = %v, want none (no safe mapping exists)", fileNames(tor.Files))
	}
	if tor.MappingMismatch != types.MappingMismatchSelectedExceedsLinks {
		t.Fatalf("MappingMismatch = %q, want %q", tor.MappingMismatch, types.MappingMismatchSelectedExceedsLinks)
	}
	if want := []string{"e01.mkv", "e02.mkv", "e03.mkv"}; !slices.Equal(tor.UnmappedFiles, want) {
		t.Fatalf("UnmappedFiles = %v, want %v", tor.UnmappedFiles, want)
	}
}

// A torrent still downloading has no links yet. That is not a mismatch.
func TestDownloadingWithoutLinksIsNotAMismatch(t *testing.T) {
	f := newFakeRD(t, "downloading",
		[]fakeSelected{{"e01.mkv", 100}, {"e02.mkv", 200}}, nil)
	tor := f.update(f.client(false))

	if len(tor.Files) != 0 || tor.MappingMismatch != "" || tor.UnmappedFiles != nil {
		t.Fatalf("files=%v mismatch=%q unmapped=%v, want empty and no mismatch", fileNames(tor.Files), tor.MappingMismatch, tor.UnmappedFiles)
	}
}

// Links are mapped to selected files by position. When a link resolves to a
// different file (name AND size), the mint must refuse instead of serving it.
func TestPositionalMisassignmentIsRefusedAtMint(t *testing.T) {
	link1 := "https://real-debrid.com/d/LINK000000001"
	link2 := "https://real-debrid.com/d/LINK000000002"
	f := newFakeRD(t, "downloaded",
		[]fakeSelected{{"e01.mkv", 100}, {"e02.mkv", 200}},
		[]string{link1, link2})
	// RealDebrid's link order disagrees with the file order.
	f.minted[link1] = mintedFile{filename: "e02.mkv", filesize: 200}
	f.minted[link2] = mintedFile{filename: "e01.mkv", filesize: 100}
	r := f.client(false)
	tor := f.update(r)

	file := tor.Files["e01.mkv"]
	if file.Link != link1 {
		t.Fatalf("e01.mkv link = %q, want positional %q", file.Link, link1)
	}
	_, err := r.GetDownloadLink(context.Background(), tor.Id, &file)
	if !errors.Is(err, types.ErrProviderFileMappingMismatch) {
		t.Fatalf("GetDownloadLink(misassigned) error = %v, want ErrProviderFileMappingMismatch", err)
	}
}

// One difference alone (RealDebrid rewrote a character in the name) must not
// block a read.
func TestMintAcceptsNameOnlyDifference(t *testing.T) {
	link := "https://real-debrid.com/d/LINK000000001"
	f := newFakeRD(t, "downloaded", []fakeSelected{{"what?.mkv", 100}}, []string{link})
	f.minted[link] = mintedFile{filename: "what_.mkv", filesize: 100}
	r := f.client(false)
	tor := f.update(r)

	file := tor.Files["what?.mkv"]
	if _, err := r.GetDownloadLink(context.Background(), tor.Id, &file); err != nil {
		t.Fatalf("GetDownloadLink error = %v, want nil", err)
	}

	f2 := newFakeRD(t, "downloaded", []fakeSelected{{"a.mkv", 100}}, []string{link})
	f2.minted[link] = mintedFile{filename: "renamed.mkv", filesize: 100}
	r2 := f2.client(false)
	tor2 := f2.update(r2)
	file2 := tor2.Files["a.mkv"]
	if _, err := r2.GetDownloadLink(context.Background(), tor2.Id, &file2); err != nil {
		t.Fatalf("GetDownloadLink(same size, other name) error = %v, want nil", err)
	}
}
