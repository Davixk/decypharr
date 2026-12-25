package alldebrid

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func uploadTestTorrent() *types.Torrent {
	return &types.Torrent{
		Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	}
}

// AllDebrid refuses one magnet inside an HTTP 200 "success" envelope. Reading
// only the envelope recorded the refusal as an accepted add with ID 0.
func TestPerMagnetRefusalInsideSuccessIsAnError(t *testing.T) {
	tests := []struct {
		name string
		body string
		text string
		is   error
	}{
		{
			name: "invalid magnet",
			body: `{"status":"success","data":{"magnets":[{"magnet":"x","error":{"code":"MAGNET_INVALID_URI","message":"Magnet is not valid"}}]}}`,
			text: "MAGNET_INVALID_URI",
		},
		{
			name: "stored magnet cap keeps its type so the add is held",
			body: `{"status":"success","data":{"magnets":[{"magnet":"x","error":{"code":"MAGNET_TOO_MANY","message":"Magnets limit reached"}}]}}`,
			text: "MAGNET_TOO_MANY",
			is:   customerror.ProviderAddQuotaExhaustedError,
		},
		{
			name: "active magnet cap keeps its type so the add is held",
			body: `{"status":"success","data":{"magnets":[{"magnet":"x","error":{"code":"MAGNET_TOO_MANY_ACTIVE","message":"full"}}]}}`,
			text: "MAGNET_TOO_MANY_ACTIVE",
			is:   customerror.TooManyActiveDownloadsError,
		},
		{
			name: "no id and no error",
			body: `{"status":"success","data":{"magnets":[{"magnet":"x"}]}}`,
			text: "no magnet ID",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
				writeTestJSON(t, w, test.body)
			})
			torrent, err := ad.SubmitMagnet(uploadTestTorrent())
			if err == nil {
				t.Fatalf("SubmitMagnet() accepted a refused magnet with ID %q", torrent.Id)
			}
			if !strings.Contains(err.Error(), test.text) {
				t.Fatalf("error = %q, want it to name %q", err, test.text)
			}
			if test.is != nil && !errors.Is(err, test.is) {
				t.Fatalf("error = %v, want type %v", err, test.is)
			}
		})
	}
}

func TestTorrentFileWithoutIDIsAnError(t *testing.T) {
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, `{"status":"success","data":{"files":[{"file":"x"}]}}`)
	})
	if _, err := ad.SubmitMagnet(&types.Torrent{Magnet: &utils.Magnet{File: []byte("torrent-data")}}); err == nil {
		t.Fatal("SubmitMagnet() accepted a torrent file AllDebrid returned no ID for")
	}
}

func TestInvalidMagnetIDIsTorrentNotFound(t *testing.T) {
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, `{"status":"error","error":{"code":"MAGNET_INVALID_ID","message":"This magnet ID does not exists"}}`)
	})
	_, err := ad.GetTorrent("42")
	if !errors.Is(err, customerror.TorrentNotFoundError) {
		t.Fatalf("GetTorrent() error = %v, want TorrentNotFoundError", err)
	}
	if !strings.Contains(err.Error(), "MAGNET_INVALID_ID") {
		t.Fatalf("provider code lost: %v", err)
	}
	if customerror.IsContentPermanentlyGone(err) {
		t.Fatal("a missing magnet ID must not read as a content death verdict")
	}
}

// AllDebrid documents 503 as a rate-limit answer. Each client must ask again.
func TestClientsRetry503(t *testing.T) {
	tests := []struct {
		name string
		body string
		call func(*AllDebrid) error
	}{
		{
			name: "main",
			body: `{"status":"success","data":{"magnets":[]}}`,
			call: func(ad *AllDebrid) error { _, err := ad.GetTorrents(); return err },
		},
		{
			name: "repair",
			body: `{"status":"success","data":{"infos":[{}]}}`,
			call: func(ad *AllDebrid) error {
				return ad.CheckFile(context.Background(), "", "https://alldebrid.com/f/movie")
			},
		},
		{
			name: "download account",
			body: `{"status":"success","data":{"link":"https://download.example/movie.mkv"}}`,
			call: func(ad *AllDebrid) error {
				_, err := ad.GetDownloadLink(context.Background(), "1", &types.File{Name: "movie.mkv", Link: "https://alldebrid.com/f/movie"})
				return err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				writeTestJSON(t, w, test.body)
			}))
			defer server.Close()

			ad, err := New(config.Debrid{
				Name:            "ad",
				Provider:        "alldebrid",
				APIKey:          "main-token",
				DownloadAPIKeys: []string{"download-token"},
			}, nil)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			ad.Host = server.URL

			if err := test.call(ad); err != nil {
				t.Fatalf("a single 503 failed the call: %v", err)
			}
			if got := requests.Load(); got != 2 {
				t.Fatalf("requests = %d, want 2", got)
			}
		})
	}
}

// completionDate is 0 until a magnet finishes. Read as a Unix time it is 1970,
// which every age check treats as decades old.
func TestUnfinishedMagnetIsNotDated1970(t *testing.T) {
	ad := newTestAllDebrid(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != "" {
			writeTestJSON(t, w, `{"status":"success","data":{"magnets":[{"id":1,"statusCode":1,"uploadDate":1700000000,"completionDate":0}]}}`)
			return
		}
		writeTestJSON(t, w, `{"status":"success","data":{"magnets":[
			{"id":1,"statusCode":1,"uploadDate":1700000000,"completionDate":0},
			{"id":2,"statusCode":4,"uploadDate":1700000000,"completionDate":1700000100},
			{"id":3,"statusCode":1}
		]}}`)
	})

	torrents, err := ad.GetAllTorrents()
	if err != nil {
		t.Fatalf("GetAllTorrents() error = %v", err)
	}
	want := []time.Time{time.Unix(1700000000, 0), time.Unix(1700000100, 0), {}}
	for i, torrent := range torrents {
		if !torrent.Added.Equal(want[i]) {
			t.Errorf("torrent %s Added = %v, want %v", torrent.Id, torrent.Added, want[i])
		}
	}

	torrent, err := ad.GetTorrent("1")
	if err != nil {
		t.Fatalf("GetTorrent() error = %v", err)
	}
	if !torrent.Added.Equal(want[0]) {
		t.Errorf("GetTorrent Added = %v, want the upload date %v", torrent.Added, want[0])
	}
}
