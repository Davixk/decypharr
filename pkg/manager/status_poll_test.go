package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/realdebrid"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"go.uber.org/ratelimit"
)

const (
	fakeRDBudget = 250 // requests a minute, as RealDebrid documents
	queueTick    = 30 * time.Second
	fakeRDSize   = 1 << 30
)

// fakeRD is a RealDebrid that enforces its request budget: past it every request
// is answered with 429, and refused requests count too.
type fakeRD struct {
	mu       sync.Mutex
	torrents []*fakeRDTorrent // newest first, as RealDebrid lists them
	pageMax  int              // caps a page below the requested limit
	sent     []fakeRDRequest
	refused  int
}

type fakeRDRequest struct {
	at   time.Time
	kind string
}

type fakeRDTorrent struct {
	id       string
	unlisted bool // answers /info but is missing from the listing
	// state returns the status, the percentage and the seeders. Nil means a
	// torrent with no seeders that never moves.
	state func() (string, float64, int)
}

func (t *fakeRDTorrent) row(withFiles bool) map[string]any {
	status, progress, seeders := "downloading", 0.0, 0
	if t.state != nil {
		status, progress, seeders = t.state()
	}
	row := map[string]any{
		"id": t.id, "hash": t.id, "filename": t.id, "bytes": fakeRDSize, "status": status,
		"progress": progress, "seeders": seeders, "added": time.Now().Format(time.RFC3339), "links": []string{},
	}
	if status == "downloaded" {
		row["links"] = []string{"https://real-debrid.com/d/ABCDEFGHIJKLM"}
	}
	if withFiles {
		row["files"] = []map[string]any{{"id": 1, "path": "/movie.mkv", "bytes": fakeRDSize, "selected": 1}}
	}
	return row
}

func (f *fakeRD) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	route := strings.TrimPrefix(r.URL.Path, "/rest/1.0")
	now := time.Now()
	f.sent = append(f.sent, fakeRDRequest{now, route})
	if f.countSince(now.Add(-time.Minute)) > fakeRDBudget {
		f.refused++
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	find := func() int {
		for i, torrent := range f.torrents {
			if torrent.id == path.Base(route) {
				return i
			}
		}
		return -1
	}
	reply := func(body any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}
	switch {
	case route == "/user":
		reply(map[string]any{"username": "owner"})
	case route == "/torrents":
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if f.pageMax > 0 {
			limit = min(limit, f.pageMax)
		}
		rows := []map[string]any{}
		for _, torrent := range f.torrents {
			if !torrent.unlisted {
				rows = append(rows, torrent.row(false))
			}
		}
		offset = min(offset, len(rows))
		reply(rows[offset:min(offset+limit, len(rows))])
	case strings.HasPrefix(route, "/torrents/info/"):
		if i := find(); i >= 0 {
			reply(f.torrents[i].row(true))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	case strings.HasPrefix(route, "/torrents/delete/"):
		if i := find(); i >= 0 {
			f.torrents = append(f.torrents[:i:i], f.torrents[i+1:]...)
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeRD) countSince(start time.Time) int {
	count := 0
	for i := len(f.sent) - 1; i >= 0 && f.sent[i].at.After(start); i-- {
		count++
	}
	return count
}

// peak is the largest number of requests in any minute since start.
func (f *fakeRD) peak(start time.Time) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	peak, first := 0, 0
	for i, sent := range f.sent {
		for sent.at.Sub(f.sent[first].at) >= time.Minute {
			first++
		}
		if !sent.at.Before(start) {
			peak = max(peak, i-first+1)
		}
	}
	return peak
}

// times returns when requests to route were sent, as offsets from start.
func (f *fakeRD) times(route string, start time.Time) []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	var times []time.Duration
	for _, sent := range f.sent {
		if sent.kind == route {
			times = append(times, sent.at.Sub(start))
		}
	}
	return times
}

// countingLimiter counts the callers that left without a token.
type countingLimiter struct {
	*utils.Limiter
	abandoned atomic.Int64
}

func (l *countingLimiter) Wait(ctx context.Context, priority utils.Priority) error {
	err := l.Limiter.Wait(ctx, priority)
	if err != nil {
		l.abandoned.Add(1)
	}
	return err
}

type pollFixture struct {
	*testing.T
	m       *Manager
	rd      *realdebrid.RealDebrid
	fake    *fakeRD
	limiter *countingLimiter
	start   time.Time
}

// runPollTest runs fn in a bubble with a queue of torrents placed on fake, each
// added age ago.
func runPollTest(t *testing.T, fake *fakeRD, age time.Duration, fn func(*pollFixture)) {
	inBubble(t, func(t *testing.T) {
		m := newActionLifecycleFixture(t, 2)
		limiter := &countingLimiter{Limiter: utils.ParseRateLimit("250/minute").(*utils.Limiter)}
		transport := servePipes(t, fake)
		transport.DialTLSContext = transport.DialContext
		rd, err := realdebrid.New(config.Debrid{Name: "rd", APIKey: "key"},
			map[string]ratelimit.Limiter{"main": limiter}, request.WithTransport(transport))
		if err != nil {
			t.Fatal(err)
		}
		m.clients = xsync.NewMap[string, debrid.Client]()
		m.clients.Store("rd", rd)
		f := &pollFixture{T: t, m: m, rd: rd, fake: fake, limiter: limiter, start: time.Now()}
		for _, torrent := range fake.torrents {
			f.enqueue(torrent.id, age)
		}
		fn(f)
		time.Sleep(time.Minute) // let running requests and actions end
	})
}

func (f *pollFixture) enqueue(id string, age time.Duration) {
	f.Helper()
	entry := &storage.Entry{
		Protocol: config.ProtocolTorrent, InfoHash: id, Name: id, SavePath: f.TempDir(),
		State: storage.EntryStateDownloading, Status: debridTypes.TorrentStatusDownloading,
		Action: config.DownloadActionNone, SkipMultiSeason: true, DownloadUncached: true,
		Size: fakeRDSize, AddedOn: time.Now().Add(-age), ActiveProvider: "rd",
		// As an uncached add leaves it: RealDebrid has no links until it is done.
		Providers: map[string]*storage.ProviderEntry{"rd": {
			Provider: "rd", ID: id, Status: debridTypes.TorrentStatusDownloading,
			Files: map[string]*storage.ProviderFile{"movie.mkv": {Id: "1", Path: "movie.mkv"}},
		}},
		Files: map[string]*storage.File{"movie.mkv": {Name: "movie.mkv", InfoHash: id, Size: fakeRDSize}},
	}
	if err := f.m.queue.Add(entry); err != nil {
		f.Fatal(err)
	}
}

// run plays the scheduler: a queue tick every 30 seconds and a stall sweep every
// five minutes.
func (f *pollFixture) run(d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(queueTick) {
		go f.m.processQueuedEntries()
		if elapsed := time.Since(f.start); elapsed > 0 && elapsed%(5*time.Minute) == 0 {
			go f.m.pruneStalledDownloads(context.Background(), stallSettings(nil))
		}
	}
	synctest.Wait()
}

func (f *pollFixture) row(id string) *storage.Entry {
	f.Helper()
	entry, err := f.m.queue.GetTorrent(id)
	if err != nil {
		f.Fatalf("read queue row %s: %v", id, err)
	}
	return entry
}

func (f *pollFixture) downloading() int {
	f.Helper()
	rows, err := f.m.queue.ListFilter("", config.ProtocolTorrent, storage.EntryStateDownloading, nil, "", true)
	if err != nil {
		f.Fatal(err)
	}
	waiting := 0
	for _, row := range rows {
		if row.Status == debridTypes.TorrentStatusDownloading {
			waiting++
		}
	}
	return waiting
}

func (f *pollFixture) wantNoCongestion() {
	f.Helper()
	f.Logf("peak %d requests a minute, %d refused, %d give-ups", f.fake.peak(f.start), f.fake.refused, f.limiter.abandoned.Load())
	if f.fake.refused > 0 || f.limiter.abandoned.Load() > 0 {
		f.Errorf("%d requests refused and %d gave up waiting for a token, want none", f.fake.refused, f.limiter.abandoned.Load())
	}
}

func stalledTorrents(n int) []*fakeRDTorrent {
	torrents := make([]*fakeRDTorrent, n)
	for i := range torrents {
		torrents[i] = &fakeRDTorrent{id: fmt.Sprintf("%040d", i)}
	}
	return torrents
}

// movesAfter downloads at two percent a minute from the given moment on.
func movesAfter(wait time.Duration) func() (string, float64, int) {
	var start time.Time
	return func() (string, float64, int) {
		if start.IsZero() {
			start = time.Now()
		}
		percent := 2 * (time.Since(start) - wait).Minutes()
		switch {
		case percent <= 0:
			return "downloading", 0, 0
		case percent >= 100:
			return "downloaded", 100, 0
		default:
			return "downloading", percent, 5
		}
	}
}

func TestPollingALargeStalledQueueStaysFarBelowTheBudget(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(300)}
	fake.torrents[250].state = func() (string, float64, int) { return "downloading", 42, 3 }
	runPollTest(t, fake, 0, func(f *pollFixture) {
		f.run(10 * time.Minute)
		f.wantNoCongestion()
		if peak := f.fake.peak(f.start); peak > 10 {
			f.Errorf("300 torrents cost %d requests a minute, want a handful", peak)
		}
		if got := f.row(fake.torrents[250].id); got.Progress != 0.42 || got.Seeders != 3 {
			f.Errorf("progress = %v with %d seeders, want the listed 0.42 and 3", got.Progress, got.Seeders)
		}
		if got := f.downloading(); got != 300 {
			f.Errorf("%d rows still downloading, want all 300", got)
		}
	})
}

// Every caller here polls one torrent at a time, whatever asks for it, so the
// limiter stays saturated for as long as the test runs.
func TestADeleteDoesNotWaitBehindSaturatedPolling(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(300)}
	runPollTest(t, fake, 0, func(f *pollFixture) {
		ctx, stop := context.WithCancel(f.Context())
		defer stop()
		for _, torrent := range fake.torrents {
			go func() {
				for ctx.Err() == nil {
					_, _ = f.rd.CheckStatus(&debridTypes.Torrent{Id: torrent.id, DownloadUncached: true})
				}
			}()
		}
		time.Sleep(2 * time.Minute)
		if f.limiter.abandoned.Load() == 0 {
			f.Fatal("premise: the limiter is not saturated")
		}

		victim := fake.torrents[0].id
		asked := time.Now()
		if err := f.m.releasePlacementWithRetry(f.Context(), f.row(victim)); err != nil {
			f.Fatalf("release: %v", err)
		}
		if took := time.Since(asked); took > time.Second {
			f.Fatalf("the release took %s, want the next free token", took)
		}
	})
}

func TestAShortListingNeverMarksATorrentGone(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(40), pageMax: 7}
	fake.torrents[39].state = func() (string, float64, int) { return "downloading", 42, 3 }
	hidden := fake.torrents[20]
	hidden.unlisted = true
	runPollTest(t, fake, 0, func(f *pollFixture) {
		gone := strings.Repeat("f", 40)
		f.enqueue(gone, 0)
		f.run(3 * time.Minute)
		f.wantNoCongestion()
		if got := f.downloading(); got != 40 {
			f.Errorf("%d rows still downloading, want 40", got)
		}
		if got := f.row(fake.torrents[39].id).Progress; got != 0.42 {
			f.Errorf("the torrent on the last page has progress %v, want 0.42", got)
		}
		if got := f.row(hidden.id); got.State != storage.EntryStateDownloading {
			f.Errorf("a torrent missing from the listing became %q: %s", got.State, got.LastError)
		}
		// The premise: a torrent RealDebrid itself does not know still fails.
		if got := f.row(gone); got.State != storage.EntryStateError {
			f.Errorf("a deleted torrent is %q, want it failed", got.State)
		}
	})
}

func TestAnEmptyListingDoesNotStartARequestStorm(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(300)}
	for _, torrent := range fake.torrents {
		torrent.unlisted = true
	}
	runPollTest(t, fake, 0, func(f *pollFixture) {
		f.run(10 * time.Minute)
		f.wantNoCongestion()
		if peak := f.fake.peak(f.start); peak > fakeRDBudget/2 {
			f.Errorf("confirming unlisted torrents cost %d requests a minute", peak)
		}
		if got := f.downloading(); got != 300 {
			f.Errorf("%d rows still downloading, want all 300", got)
		}
	})
}

func TestPollGapDoublesWhileStalledAndResetsOnProgress(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(1)}
	const movesAt = 14 * time.Minute
	fake.torrents[0].state = movesAfter(movesAt)
	runPollTest(t, fake, 0, func(f *pollFixture) {
		for time.Since(f.start) < 20*time.Minute { // no stall sweep: it asks by itself
			go f.m.processQueuedEntries()
			time.Sleep(queueTick)
		}
		synctest.Wait()
		times := f.fake.times("/torrents", f.start)
		want := []time.Duration{0, 30 * time.Second, 90 * time.Second, 210 * time.Second, 450 * time.Second, 750 * time.Second, 1050 * time.Second}
		if len(times) < len(want)+3 {
			f.Fatalf("polled at %v", times)
		}
		for i := range want {
			if got := times[i].Round(time.Second); got != want[i] {
				f.Fatalf("poll %d at %s, want %s (all: %v)", i, got, want[i], times)
			}
		}
		for i := len(want); i < len(times); i++ {
			if gap := (times[i] - times[i-1]).Round(time.Second); gap != queueTick {
				f.Fatalf("gap of %s after progress, want every tick (all: %v)", gap, times)
			}
		}
	})
}

// Torrents become 30 minutes old, the sample window, 25 minutes into the test.
// The sweep at that moment has to fail the dead one, and to spare the one that
// started moving since its last scheduled poll.
func TestBackoffDoesNotMoveTheStallPrune(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(2)}
	dead, revived := fake.torrents[0].id, fake.torrents[1].id
	// It jumps to 40% half a minute before the sweep, between two scheduled polls,
	// so no honest reading calls it stalled.
	var once sync.Once
	var origin time.Time
	fake.torrents[1].state = func() (string, float64, int) {
		once.Do(func() { origin = time.Now() })
		if time.Since(origin) >= 24*time.Minute+30*time.Second {
			return "downloading", 40, 9
		}
		return "downloading", 0, 0
	}
	runPollTest(t, fake, 5*time.Minute, func(f *pollFixture) {
		sweep := func() { f.m.pruneStalledDownloads(f.Context(), stallSettings(nil)) }
		for time.Since(f.start) < 25*time.Minute {
			go f.m.processQueuedEntries()
			if elapsed := time.Since(f.start); elapsed > 0 && elapsed%(5*time.Minute) == 0 {
				go sweep()
			}
			time.Sleep(queueTick)
		}
		synctest.Wait()
		if got := f.row(dead); got.State != storage.EntryStateDownloading {
			f.Fatalf("pruned before the threshold: %s", got.LastError)
		}
		if f.row(revived).Progress != 0 {
			f.Fatal("premise: the row already knows about the progress")
		}
		sweep()
		if got := f.row(dead); got.State != storage.EntryStateError {
			f.Errorf("the dead torrent is %q at the threshold, want it failed", got.State)
		}
		if got := f.row(revived); got.State != storage.EntryStateDownloading {
			f.Errorf("a torrent at 40%% was failed on a stale row: %s", got.LastError)
		}
	})
}

// The production shape: a restart resumes a full queue in which most torrents are
// dead. The dead ones have to be released, the others have to finish, and nobody
// may give up waiting for a token on the way.
func TestASaturatedQueueDrainsByItself(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(300)}
	const alive = 60
	for i := range alive {
		fake.torrents[i*5].state = movesAfter(0)
	}
	// Past the sample window for all, short of the hard limit for all.
	runPollTest(t, fake, 45*time.Minute, func(f *pollFixture) {
		for _, torrent := range fake.torrents {
			go func() {
				_ = f.m.processTorrentJob(context.Background(), &Job{Entry: f.row(torrent.id), ResumeExisting: true})
			}()
		}
		f.run(55 * time.Minute) // ten sweeps of 25, and 50 minutes of downloading
		for i, torrent := range stalledTorrents(300) {
			if i%5 == 0 && i < alive*5 {
				if _, err := f.m.storage.Get(torrent.id); err != nil {
					f.Errorf("torrent %d kept moving but did not complete: %v", i, err)
				}
			} else if got := f.row(torrent.id); got.State != storage.EntryStateError {
				f.Errorf("dead torrent %d is %q, want it failed and released", i, got.State)
			}
		}
		if got := f.downloading(); got != 0 {
			f.Errorf("%d rows never left the queue", got)
		}
		f.wantNoCongestion()
		steady := time.Now()
		f.run(5 * time.Minute)
		if peak := f.fake.peak(steady.Add(time.Minute)); peak != 0 {
			f.Errorf("an empty queue still costs %d requests a minute", peak)
		}
	})
}

// A placement written while the torrent was downloading has no links. They have
// to be there when the file becomes readable.
func TestACompletedTorrentGetsItsLinks(t *testing.T) {
	fake := &fakeRD{torrents: stalledTorrents(1)}
	fake.torrents[0].state = func() (string, float64, int) { return "downloaded", 100, 0 }
	runPollTest(t, fake, 0, func(f *pollFixture) {
		f.run(time.Minute)
		entry, err := f.m.storage.Get(fake.torrents[0].id)
		if err != nil {
			f.Fatal(err)
		}
		if got := entry.Providers["rd"].Files["movie.mkv"].Link; got != "https://real-debrid.com/d/ABCDEFGHIJKLM" {
			f.Fatalf("the finished file has link %q", got)
		}
	})
}
