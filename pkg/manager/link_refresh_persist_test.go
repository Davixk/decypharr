package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// 🔴 A STALE-LINK REFRESH MUST PERSIST THE LINK, NOT CONDEMN THE ENTRY.
//
// The link service persisted a refreshed provider link through its single
// "saver" hook, and initLinkService wired that hook to persistLinkEntryBad. So
// every successful refresh wrote Bad = true to the stored row: the read in hand
// served, the in-memory entry still said healthy, and the next reload refused
// every read with 410 and made the entry prune-eligible. The link package's own
// test injected a counting saver and passed, because a test that supplies its
// own hook cannot see what production wires into it.
//
// This test goes through the REAL wiring (initLinkService) and the REAL store,
// then reloads the row.
func TestStaleLinkRefreshThroughRealWiringPersistsLinkNotBad(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("e", 40)
	seed := lifecycleEntry(hash, "prov", "prov-id")
	seed.Category = "radarr"
	snapshot := persistLifecycleEntry(t, m, seed)

	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(cdn.Close)

	const rotated = "https://example.invalid/ROTATED"
	client := &lifecycleDebridClient{
		name: "prov",
		// The provider's current truth: the file link has rotated.
		get: func(string) (*debridTypes.Torrent, error) {
			return &debridTypes.Torrent{
				Id: "prov-id",
				Files: map[string]debridTypes.File{
					"Movie.mkv": {Id: "file-rotated", Name: "Movie.mkv", Size: 100, Link: rotated},
				},
			}, nil
		},
		// Minting from the stale stored link 404s; from the rotated one it works.
		getLink: func(_ string, file *debridTypes.File) (debridTypes.DownloadLink, error) {
			if file.Link != rotated {
				return debridTypes.DownloadLink{}, fmt.Errorf("404: HTTP 404 Not Found")
			}
			return debridTypes.DownloadLink{
				Debrid: "prov", Link: rotated, DownloadLink: cdn.URL, Filename: file.Name, Size: file.Size,
			}, nil
		},
	}
	m.clients.Store("prov", client)
	m.streamClient = cdn.Client()
	m.initLinkService()

	if _, err := m.linkService.GetLink(context.Background(), snapshot, "Movie.mkv"); err != nil {
		t.Fatalf("a rotated provider link did not resolve after refresh: %v", err)
	}

	stored, err := m.storage.Get(hash)
	if err != nil {
		t.Fatalf("reload entry: %v", err)
	}
	if stored.Bad {
		t.Fatal("a successful stale-link refresh marked the STORED entry Bad. The next reload refuses every read " +
			"with 410 and the repair sweep treats it as broken, so live content becomes prune-eligible")
	}
	file := stored.Providers["prov"].Files["Movie.mkv"]
	if file.Link != rotated || file.Id != "file-rotated" {
		t.Fatalf("stored provider file = {Link:%q Id:%q}, want the rotated {Link:%q Id:%q}; without it every reload "+
			"brings the stale link back and costs another failed mint", file.Link, file.Id, rotated, "file-rotated")
	}
	if stored.Category != "radarr" || stored.Name != "Movie.mkv" {
		t.Fatalf("link persistence touched unrelated fields: category=%q name=%q", stored.Category, stored.Name)
	}
}
