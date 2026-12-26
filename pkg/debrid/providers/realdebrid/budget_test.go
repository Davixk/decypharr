package realdebrid

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// recordingLimiter grants every call and remembers how it was ranked.
type recordingLimiter struct {
	mu    sync.Mutex
	ranks []utils.Priority
}

func (l *recordingLimiter) Take() time.Time { return time.Now() }

func (l *recordingLimiter) Wait(_ context.Context, priority utils.Priority) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ranks = append(l.ranks, priority)
	return nil
}

func budgetClient(t *testing.T, handler http.HandlerFunc) (*RealDebrid, *recordingLimiter) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	limiter := &recordingLimiter{}
	client := newRealDebridAt(server.URL)
	client.client = request.New(request.WithMaxRetries(0), request.WithRateLimiter(limiter))
	client.accountsManager = account.NewManager(
		config.Debrid{Name: "realdebrid", DownloadAPIKeys: []string{"token"}}, limiter, zerolog.Nop())
	return client, limiter
}

// What shrinks the work or serves a reader goes first, the bulk sync goes last.
func TestRequestsAreRankedByWhatWaitsForThem(t *testing.T) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/unrestrict/link/":
			fmt.Fprint(w, `{"download":"https://cdn.example/a.mkv","link":"https://real-debrid.com/d/ABCDEFGHIJKLM"}`)
		case "/torrents":
			fmt.Fprint(w, `[]`)
		default:
			fmt.Fprint(w, `{}`)
		}
	}
	for name, test := range map[string]struct {
		call func(*RealDebrid) error
		want utils.Priority
	}{
		"delete": {func(r *RealDebrid) error { return r.DeleteTorrent("1") }, utils.PriorityHigh},
		"unlock": {func(r *RealDebrid) error {
			_, err := r.GetDownloadLink(t.Context(), "1", &types.File{Name: "a.mkv", Link: "https://real-debrid.com/d/ABCDEFGHIJKLM"})
			return err
		}, utils.PriorityHigh},
		"profile": {func(r *RealDebrid) error { _, err := r.GetProfile(); return err }, utils.PriorityHigh},
		"listing": {func(r *RealDebrid) error { _, err := r.ListStatuses([]string{"1"}); return err }, utils.PriorityNormal},
		"sync":    {func(r *RealDebrid) error { return r.UpdateTorrent(&types.Torrent{Id: "1"}) }, utils.PriorityLow},
	} {
		t.Run(name, func(t *testing.T) {
			client, limiter := budgetClient(t, handler)
			if err := test.call(client); err != nil {
				t.Fatal(err)
			}
			if len(limiter.ranks) != 1 || limiter.ranks[0] != test.want {
				t.Fatalf("ranked %v, want one request at %d", limiter.ranks, test.want)
			}
		})
	}
}

// RealDebrid may return fewer rows than asked for, and config.Limit cuts the
// library listing short. Neither may hide a torrent from its status poll.
func TestListStatusesReadsPastShortPages(t *testing.T) {
	const total, page = 23, 5
	var requests atomic.Int32
	client, _ := budgetClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		var rows []string
		for i := offset; i < min(offset+page, total); i++ {
			rows = append(rows, fmt.Sprintf(`{"id":"%d","status":"downloading","progress":%d,"speed":7,"seeders":3,"added":"2026-01-01T00:00:00Z"}`, i, i))
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, "[%s]", strings.Join(rows, ","))
	})
	client.config.Limit = page

	rows, err := client.ListStatuses([]string{"2", "22"})
	if err != nil {
		t.Fatal(err)
	}
	if got := rows["22"]; got == nil || got.Progress != 22 || got.Speed != 7 || got.Seeders != 3 {
		t.Fatalf("row 22 = %+v, want its progress, speed and seeders", got)
	}

	requests.Store(0)
	if rows, err = client.ListStatuses([]string{"2"}); err != nil || rows["2"] == nil {
		t.Fatalf("row 2 = %v, %v", rows["2"], err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("read %d pages for a torrent on the first one", got)
	}

	if rows, err = client.ListStatuses([]string{"gone"}); err != nil || len(rows) != 0 {
		t.Fatalf("a torrent that is not listed = %v, %v, want no row and no error", rows, err)
	}
}

func TestProfileSurvivesAFailedRefresh(t *testing.T) {
	var requests atomic.Int32
	client, _ := budgetClient(t, func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) > 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"username":"owner"}`)
	})
	if _, err := client.GetProfile(); err != nil {
		t.Fatal(err)
	}
	client.profile.expiresAt = time.Now().Add(-time.Second)
	for range 3 {
		profile, err := client.GetProfile()
		if err != nil || profile.Username != "owner" {
			t.Fatalf("GetProfile() = %+v, %v after a failed refresh, want the previous profile", profile, err)
		}
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("sent %d requests, want the first one and a single refresh", got)
	}
}

// An empty link is a missing parameter to RealDebrid: HTTP 400, code 1.
func TestUnlockNeverSendsAnEmptyLink(t *testing.T) {
	const link = "https://real-debrid.com/d/ABCDEFGHIJKLM"
	for name, test := range map[string]struct {
		links   string
		wantErr bool
	}{
		"finished torrent":   {`["` + link + `"]`, false},
		"no link exists yet": {`[]`, true},
	} {
		t.Run(name, func(t *testing.T) {
			var sent []string
			client, _ := budgetClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/torrents/info/7" {
					fmt.Fprintf(w, `{"id":"7","status":"downloaded","files":[{"id":1,"path":"/a.mkv","bytes":5,"selected":1}],"links":%s}`, test.links)
					return
				}
				sent = append(sent, r.FormValue("link"))
				if r.FormValue("link") == "" {
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(w, `{"error":"parameter_missing","error_code":1}`)
					return
				}
				fmt.Fprintf(w, `{"download":"https://cdn.example/a.mkv","link":%q,"filename":"a.mkv","filesize":5}`, link)
			})
			got, err := client.GetDownloadLink(t.Context(), "7", &types.File{Id: "1", Name: "a.mkv", Size: 5})
			if (err != nil) != test.wantErr {
				t.Fatalf("GetDownloadLink() = %+v, %v", got, err)
			}
			for _, link := range sent {
				if link == "" {
					t.Fatal("sent an unlock without a link")
				}
			}
		})
	}
}
