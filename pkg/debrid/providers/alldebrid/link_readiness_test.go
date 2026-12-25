package alldebrid

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func readyMagnet(files string) string {
	return `{"status":"success","data":{"magnets":[{"id":7,"filename":"release","statusCode":4,"files":` + files + `}]}}`
}

// AllDebrid says "Ready" shortly before it publishes the links.
func TestCheckStatusWaitsForFileLinks(t *testing.T) {
	const complete = `[{"n":"movie.mkv","s":900,"l":"https://alldebrid.com/f/a"},{"n":"extras","e":[{"n":"b.mkv","s":900,"l":"https://alldebrid.com/f/b"}]}]`
	tests := map[string]string{
		"no files yet":       `[]`,
		"no link yet":        `[{"n":"movie.mkv","s":900}]`,
		"nested link absent": `[{"n":"movie.mkv","s":900,"l":"https://alldebrid.com/f/a"},{"n":"extras","e":[{"n":"b.mkv","s":900}]}]`,
		"empty folder":       `[{"n":"extras","e":[]}]`,
	}
	for name, early := range tests {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int32
			ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) < 3 {
					writeTestJSON(t, w, readyMagnet(early))
					return
				}
				writeTestJSON(t, w, readyMagnet(complete))
			})
			ad.linkWaits = []time.Duration{time.Millisecond, time.Millisecond}

			torrent, err := ad.CheckStatus(&types.Torrent{Id: "7"})
			if err != nil {
				t.Fatalf("CheckStatus() error = %v", err)
			}
			if torrent.Status != types.TorrentStatusDownloaded || len(torrent.Files) != 2 {
				t.Fatalf("status = %q with %d files, want downloaded with 2", torrent.Status, len(torrent.Files))
			}
			for _, f := range torrent.Files {
				if f.Link == "" {
					t.Errorf("file %q completed without a link", f.Name)
				}
			}
		})
	}
}

// The wait is bounded, and running out of it says nothing about the magnet.
func TestCheckStatusGivesUpOnMissingLinksAsTransient(t *testing.T) {
	var requests atomic.Int32
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writeTestJSON(t, w, readyMagnet(`[]`))
	})
	ad.linkWaits = []time.Duration{time.Millisecond}

	torrent, err := ad.CheckStatus(&types.Torrent{Id: "7"})
	if !customerror.IsBackendTimeout(err) {
		t.Fatalf("CheckStatus() error = %v, want a transient backend timeout", err)
	}
	if customerror.IsTerminalTorrentError(err) || customerror.IsContentPermanentlyGone(err) {
		t.Fatalf("missing links read as a verdict on the torrent: %v", err)
	}
	if torrent.Status == types.TorrentStatusDownloaded {
		t.Fatal("a magnet without links was reported as downloaded")
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2", got)
	}
}

// A file the config filters out is never served, so its missing link must not
// hold back the files that are.
func TestFilteredFileDoesNotBlockReadiness(t *testing.T) {
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, readyMagnet(`[{"n":"movie.mkv","s":900,"l":"https://alldebrid.com/f/a"},{"n":"readme.exe","s":1}]`))
	})
	ad.linkWaits = []time.Duration{}

	torrent, err := ad.CheckStatus(&types.Torrent{Id: "7"})
	if err != nil {
		t.Fatalf("CheckStatus() error = %v", err)
	}
	if torrent.Status != types.TorrentStatusDownloaded || len(torrent.Files) != 1 {
		t.Fatalf("status = %q with %d files, want downloaded with 1", torrent.Status, len(torrent.Files))
	}
}

// List rows carry no files. Judging them by their links would empty the library.
func TestListedMagnetsStayDownloadedWithoutFiles(t *testing.T) {
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, `{"status":"success","data":{"magnets":[{"id":7,"filename":"release","statusCode":4}]}}`)
	})
	torrents, err := ad.GetTorrents()
	if err != nil || len(torrents) != 1 {
		t.Fatalf("GetTorrents() = %d torrents, %v", len(torrents), err)
	}
	if torrents[0].Status != types.TorrentStatusDownloaded {
		t.Fatalf("status = %q, want downloaded", torrents[0].Status)
	}
}
