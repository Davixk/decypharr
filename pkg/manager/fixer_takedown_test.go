package manager

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// TestAnsweredTransientAcrossEveryDebridLeavesNoDurableDamage is the regression
// test for the half of the outage problem the ceiling guard did not cover.
//
// A provider that never ANSWERS was already safe: IsBackendTimeout short-circuits
// and the entry is left alone. A provider that answers with a FAILURE was not.
// Every such answer — a submit refused, a status poll that came back incomplete,
// a 503 mid-outage — was recorded as that debrid's permanent failure for this
// entry, and once every debrid had one recorded the entry itself was condemned
// (Bad) and persisted. An hour of provider trouble therefore left durable damage
// across the library that nothing afterwards could distinguish from content that
// had genuinely died.
//
// The cycle count is the point: this runs the whole cascade repeatedly, exactly
// as an outage would, and NOTHING may accumulate.
func TestAnsweredTransientAcrossEveryDebridLeavesNoDurableDamage(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("7", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "alpha", "alpha-old"))

	// Both providers answer, and both answer with an outage-class failure.
	for _, name := range []string{"alpha", "beta"} {
		client := &lifecycleDebridClient{name: name}
		client.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			return nil, fmt.Errorf("realdebrid API error: Status: 503 || Code: 19")
		}
		m.clients.Store(name, client)
	}
	m.fixer.providerOrder = []string{"alpha", "beta"}

	for cycle := 1; cycle <= 5; cycle++ {
		result, err := m.fixer.FixTorrent(context.Background(), snapshot)
		if err == nil || result == nil || result.Success {
			t.Fatalf("cycle %d: FixTorrent = (%+v, %v), want a failed repair", cycle, result, err)
		}
		if result.AttemptsCount != 2 {
			t.Fatalf("cycle %d: attempted %d debrids, want 2 — a marker was written and excluded one",
				cycle, result.AttemptsCount)
		}
		if customerror.IsContentPermanentlyGone(err) {
			t.Fatalf("cycle %d: an outage was reported as a permanent content verdict: %v", cycle, err)
		}
		if !customerror.IsRetriableError(err) {
			t.Fatalf("cycle %d: an outage was reported as non-retryable: %v", cycle, err)
		}
	}

	current, getErr := m.storage.Get(hash)
	if getErr != nil {
		t.Fatalf("Get entry: %v", getErr)
	}
	if current.Bad {
		t.Fatal("repeated outage-class failures condemned the entry; a provider having a bad day says nothing about the content")
	}
	for _, name := range []string{"alpha", "beta"} {
		if m.fixer.IsFailedToReinsert(hash, name) {
			t.Fatalf("outage-class failure wrote the per-debrid marker for %q; that marker excludes a healthy debrid from repairing this entry", name)
		}
	}
}

// TestConfirmedTakedownCondemnsTheEntry is the other side of the split: the
// guarantee above must not be so broad that nothing is ever condemned. A
// provider stating the content itself is legally gone IS a durable verdict and
// must reach the durable flag.
func TestConfirmedTakedownCondemnsTheEntry(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("8", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "alpha", "alpha-old"))

	client := &lifecycleDebridClient{name: "alpha"}
	client.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return nil, customerror.NewContentTakedownError(fmt.Errorf("infringing_file (code 35)"))
	}
	m.clients.Store("alpha", client)
	m.fixer.providerOrder = []string{"alpha"}

	result, err := m.fixer.FixTorrent(context.Background(), snapshot)
	if err == nil || result == nil || result.Success {
		t.Fatalf("FixTorrent = (%+v, %v), want a failed repair", result, err)
	}

	current, getErr := m.storage.Get(hash)
	if getErr != nil {
		t.Fatalf("Get entry: %v", getErr)
	}
	if !current.Bad {
		t.Fatal("a confirmed legal takedown on every debrid did not condemn the entry")
	}
	if !m.fixer.IsFailedToReinsert(hash, "alpha") {
		t.Fatal("a confirmed content verdict did not write the per-debrid marker")
	}
}

// TestResetFailureStateClearsThePerDebridMarkers is the regression test for the
// key-shape mismatch.
//
// Markers are written and read as "infohash:debrid"; ResetFailureState deleted
// the bare "infohash", a key nothing writes and nothing reads. So every marker
// was permanent for the life of the process, and the one event meant to clear
// them — a re-insertion that succeeded, this function's only caller — cleared
// nothing. Worse, the exclusion could never lift itself: clearing required a
// success on a debrid the marker had already removed from the attempt order.
func TestResetFailureStateClearsThePerDebridMarkers(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("9", 40)
	other := strings.Repeat("a", 40)

	for _, name := range []string{"alpha", "beta"} {
		m.fixer.failedToReinsert.Store(failureMarkerKey(hash, name), struct{}{})
	}
	// A different entry's marker must survive: the reset is scoped to one
	// infohash, and a prefix scan that is too eager would wipe the library's.
	m.fixer.failedToReinsert.Store(failureMarkerKey(other, "alpha"), struct{}{})

	m.fixer.ResetFailureState(hash)

	for _, name := range []string{"alpha", "beta"} {
		if m.fixer.IsFailedToReinsert(hash, name) {
			t.Fatalf("ResetFailureState left the %q marker in place; it is keyed %q and the reset deleted something else",
				name, failureMarkerKey(hash, name))
		}
	}
	if !m.fixer.IsFailedToReinsert(other, "alpha") {
		t.Fatal("ResetFailureState cleared an unrelated entry's marker")
	}
}

// TestSuccessfulReinsertionClearsTheMarkers pins the same fix end to end, at the
// call site that actually matters: a repair that SUCCEEDS must wipe the slate,
// or a debrid excluded once stays excluded for the process's lifetime.
func TestSuccessfulReinsertionClearsTheMarkers(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("b", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "alpha", "alpha-old"))

	// Left over from an earlier confirmed verdict against a debrid that is not
	// in this repair's path.
	m.fixer.failedToReinsert.Store(failureMarkerKey(hash, "gamma"), struct{}{})

	client := &lifecycleDebridClient{name: "alpha"}
	client.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return completedRemote(hash, "alpha", "alpha-new"), nil
	}
	m.clients.Store("alpha", client)
	m.fixer.providerOrder = []string{"alpha"}

	result, err := m.fixer.FixTorrent(context.Background(), snapshot)
	if err != nil || result == nil || !result.Success {
		t.Fatalf("FixTorrent = (%+v, %v), want a successful repair", result, err)
	}
	if m.fixer.IsFailedToReinsert(hash, "gamma") {
		t.Fatal("a successful re-insertion did not clear the entry's per-debrid markers")
	}
}

// TestReacquireElsewhereWithNoOtherDebridDoesNotCondemn covers the zero-attempt
// path the takedown route can reach: with a single debrid configured, skipping
// the active one leaves nothing to try. An empty attempt order is not "every
// provider says this is dead", and reading it as such would let the fixer
// condemn an entry without asking anybody anything.
func TestReacquireElsewhereWithNoOtherDebridDoesNotCondemn(t *testing.T) {
	m := newProviderLifecycleManager(t)
	hash := strings.Repeat("c", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "alpha", "alpha-old"))

	client := &lifecycleDebridClient{name: "alpha"}
	m.clients.Store("alpha", client)
	m.fixer.providerOrder = []string{"alpha"}

	if err := m.ReacquireEntryElsewhere(context.Background(), snapshot, []string{snapshot.ActiveProvider}); err == nil {
		t.Fatal("re-acquiring with no other debrid configured reported success")
	}

	current, getErr := m.storage.Get(hash)
	if getErr != nil {
		t.Fatalf("Get entry: %v", getErr)
	}
	if current.Bad {
		t.Fatal("a zero-attempt re-acquisition condemned the entry")
	}
}

// 🔴 A TAKEDOWN NEEDS EVERY OTHER PROVIDER'S ANSWER. The active debrid answers 451
// on a read. The entry is condemned and pruned only when every other debrid has
// definitively refused the content; one that could not be heard keeps it alive.
func TestTakedownCondemnsOnlyWhenEveryOtherProviderRefused(t *testing.T) {
	var (
		notCached = customerror.NewProviderRefusal(errors.New("torrent: Movie not cached"))
		gone      = customerror.NewContentGoneError(nil)
		outage    = errors.New("realdebrid API error: Status: 503")
		timeout   = customerror.NewBackendTimeoutError(nil)
	)
	for _, tc := range []struct {
		name      string
		others    map[string]error // what each other debrid answers a submission
		closed    []string
		absent    []string // configured, but its client never started
		condemned bool
	}{
		{name: "503 and timeout", others: map[string]error{"b": outage, "c": timeout}},
		{name: "refusal and 503", others: map[string]error{"b": notCached, "c": outage}},
		{name: "timeout and refusal", others: map[string]error{"b": timeout, "c": notCached}},
		{name: "rate limit and refusal", others: map[string]error{"b": customerror.RateLimitedError, "c": notCached}},
		{name: "refusal and absent", others: map[string]error{"b": notCached, "c": notCached}, absent: []string{"c"}},
		{name: "two refusals", others: map[string]error{"b": notCached, "c": notCached}, condemned: true},
		{name: "gone and refusal", others: map[string]error{"b": gone, "c": notCached}, condemned: true},
		{name: "no other debrid", condemned: true},
		{name: "refusal and closed", others: map[string]error{"b": notCached, "c": nil}, closed: []string{"c"}, condemned: true},
		{name: "only a closed debrid", others: map[string]error{"b": nil}, closed: []string{"b"}, condemned: true},
		{name: "503 and closed", others: map[string]error{"b": outage, "c": nil}, closed: []string{"c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				f := newTakedownFixture(t, tc.closed)
				for _, name := range slices.Sorted(maps.Keys(tc.others)) {
					f.add(name, func() error { return tc.others[name] })
					if slices.Contains(tc.absent, name) {
						f.m.clients.Delete(name)
					}
				}
				f.read(t)
				f.requireCondemned(t, tc.condemned)
				for _, name := range tc.closed {
					if got := f.submits[name]; got != 0 {
						t.Errorf("closed debrid %s received %d magnets", name, got)
					}
				}

				if !tc.condemned && tc.closed == nil && tc.absent == nil {
					// The question stayed open, so a read asks again once the
					// debrids have rested. Until then their last word stands.
					for name := range tc.others {
						tc.others[name] = notCached
					}
					f.read(t)
					f.requireCondemned(t, false)
					time.Sleep(reaskBackoffMin)
					f.read(t)
					f.requireCondemned(t, true)
				}
			})
		})
	}
}

// 🔴 A HELD ENTRY IS NOT A REQUEST STORM. Every read of it wants an answer from the
// undecided debrid; only one per window may ask, and the window doubles to 6h.
func TestHeldTakedownAsksEachDebridOncePerWindow(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		f := newTakedownFixture(t, nil)
		f.add("b", func() error { return errors.New("503") })
		f.add("c", func() error { return customerror.NewProviderRefusal(errors.New("not cached")) })

		asks := 0
		readAsks := func(want int) {
			t.Helper()
			asks += want
			f.read(t)
			f.requireCondemned(t, false)
			if b, c := f.submits["b"], f.submits["c"]; b != asks || c != asks {
				t.Fatalf("debrids asked %d and %d times, want %d", b, c, asks)
			}
		}
		readAsks(1)
		for _, window := range []time.Duration{
			10 * time.Minute, 20 * time.Minute, 40 * time.Minute, 80 * time.Minute,
			160 * time.Minute, 320 * time.Minute, 6 * time.Hour, 6 * time.Hour,
		} {
			for range 5 {
				readAsks(0)
				time.Sleep((window - time.Second) / 5)
			}
			readAsks(0)
			time.Sleep(time.Second + time.Millisecond)
			readAsks(1)
		}

		// Another entry has its own window, and a sweep's repair does not wait.
		other := persistLifecycleEntry(t, f.m, lifecycleEntry(strings.Repeat("e", 40), "a", "a-other"))
		if err := f.m.ReacquireEntryElsewhere(context.Background(), other, []string{"a"}); err == nil || errors.Is(err, link.ErrRefusedEverywhere) {
			t.Errorf("ReacquireEntryElsewhere = %v, want an open question", err)
		}
		if err := f.m.ReinsertEntry(context.Background(), f.entry(t)); err == nil {
			t.Error("ReinsertEntry succeeded")
		}
		if got := f.submits["b"]; got != asks+2 {
			t.Errorf("b was asked %d times, want %d", got, asks+2)
		}

		// Left alone long enough, the entry starts over.
		time.Sleep(2*reaskBackoffMax + time.Minute)
		f.read(t)
		before := f.submits["b"]
		time.Sleep(reaskBackoffMin)
		f.read(t)
		if got := f.submits["b"]; got != before+1 {
			t.Errorf("b was asked %d times in the first window after a long rest, want 1", got-before)
		}
	})
}

// A debrid that refused has answered, so its refusal stands while it rests: the
// last file of a taken-down release concludes without asking again.
func TestRestingDebridsRefusalStands(t *testing.T) {
	f := newTakedownFixture(t, nil)
	f.add("b", func() error { return customerror.NewProviderRefusal(errors.New("not cached")) })
	entry := f.entry(t)
	file := *entry.Files["Movie.mkv"]
	file.Name = "Extra.mkv"
	entry.Files["Extra.mkv"] = &file
	entry.Providers["a"].Files["Extra.mkv"] = &storage.ProviderFile{Id: "extra", Link: "https://example.invalid/extra"}
	if err := f.m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	f.read(t) // both files
	f.requireCondemned(t, true)
	if got := f.submits["b"]; got != 1 {
		t.Errorf("b was asked %d times, want 1", got)
	}
}

// A resting debrid that comes to hold the content serves it at once: activating a
// copy asks nothing.
func TestRestingDebridStillServesACopy(t *testing.T) {
	f := newTakedownFixture(t, nil)
	f.add("b", func() error { return errors.New("503") })
	f.read(t)
	f.hold(t, "b", debridTypes.TorrentStatusDownloaded)
	if err := f.m.ReacquireEntryElsewhere(context.Background(), f.entry(t), []string{"a"}); err != nil {
		t.Errorf("ReacquireEntryElsewhere = %v, want the copy activated", err)
	}
	if got := f.entry(t).ActiveProvider; got != "b" || f.submits["b"] != 1 {
		t.Errorf("active on %q after %d asks, want b after 1", got, f.submits["b"])
	}
}

// A closed debrid that already holds the content serves it: the copy is activated
// with no new placement. Until that copy is known to be unusable the entry lives.
func TestTakedownActivatesTheCopyOnAClosedDebrid(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    debridTypes.TorrentStatus
		linkErr   error
		absent    bool
		serves    bool
		condemned bool
	}{
		{name: "downloaded copy", status: debridTypes.TorrentStatusDownloaded, serves: true},
		{name: "copy is taken down too", status: debridTypes.TorrentStatusDownloaded, linkErr: customerror.NewContentTakedownError(nil), condemned: true},
		{name: "copy still downloading", status: debridTypes.TorrentStatusDownloading, condemned: true},
		{name: "client never started", status: debridTypes.TorrentStatusDownloaded, absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTakedownFixture(t, []string{"c"})
			f.add("b", func() error { return customerror.NewProviderRefusal(errors.New("not cached")) })
			f.add("c", func() error { return nil })
			f.linkErr["c"] = tc.linkErr
			cdn := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			t.Cleanup(cdn.Close)
			f.cdn = cdn.URL
			f.hold(t, "c", tc.status)
			if tc.absent {
				f.m.clients.Delete("c")
			}

			entry := f.entry(t)
			for name := range entry.Files {
				got, err := f.m.linkService.GetLink(context.Background(), entry, name)
				if served := err == nil && !got.Empty(); served != tc.serves {
					t.Errorf("GetLink = (%+v, %v), want served = %t", got, err, tc.serves)
				}
			}
			f.requireCondemned(t, tc.condemned)
			if active := f.entry(t).ActiveProvider; tc.serves && active != "c" {
				t.Errorf("active provider = %q, want the closed debrid's copy", active)
			}
			if got := f.submits["c"]; got != 0 {
				t.Errorf("closed debrid received %d magnets", got)
			}
		})
	}
}

// Two debrids that both accept the magnet and both answer 451 on the link have
// each refused it. The read must conclude, not bounce the entry between them, and
// a third debrid still has to be asked.
func TestTakedownOnEveryDebridConcludes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		third     error
		condemned bool
	}{
		{"both took it down", nil, true},
		{"third refuses", customerror.NewProviderRefusal(errors.New("not cached")), true},
		{"third is down", errors.New("503"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTakedownFixture(t, nil)
			f.add("b", func() error { return nil }) // accepts the magnet
			if tc.third != nil {
				f.add("c", func() error { return tc.third })
			}
			f.read(t)
			f.requireCondemned(t, tc.condemned)
			if got := f.submits["a"]; got != 0 {
				t.Errorf("the magnet went back to the debrid that took it down %d times", got)
			}
		})
	}
}

// takedownFixture is one entry active on debrid "a" behind the production link
// service and fixer. Every debrid answers 451 when asked for a link, unless
// linkErr says otherwise.
type takedownFixture struct {
	m       *Manager
	hash    string
	submits map[string]int
	mints   int
	linkErr map[string]error
	cdn     string // where a served link points
	pruned  int
}

func newTakedownFixture(t *testing.T, closed []string) *takedownFixture {
	t.Helper()
	m := newProviderLifecycleManager(t)
	m.config = &config.Config{}
	for _, name := range closed {
		no := false
		m.config.Debrids = append(m.config.Debrids, config.Debrid{Name: name, AcceptNewPlacements: &no})
	}
	cfg := config.Get()
	prune, threshold := cfg.Repair.Prune, cfg.DebridTakedownThreshold
	cfg.Repair.Prune, cfg.DebridTakedownThreshold = true, 1
	t.Cleanup(func() { cfg.Repair.Prune, cfg.DebridTakedownThreshold = prune, threshold })

	f := &takedownFixture{m: m, hash: strings.Repeat("f", 40), submits: map[string]int{}, linkErr: map[string]error{}}
	m.fixer.providerOrder = nil
	f.add("a", func() error { return errors.New("already took it down") })
	persistLifecycleEntry(t, m, lifecycleEntry(f.hash, "a", "a-old"))
	m.linkService = link.New(m.clients, nil,
		link.Repairer(m.ReinsertEntryForRead), link.Reacquirer(m.ReacquireEntryElsewhere),
		link.BadMarker(m.persistLinkEntryBad), nil,
		link.Pruner(func(*storage.Entry) error { f.pruned++; return nil }),
		http.DefaultClient, 0, func() time.Duration { return 30 * time.Second }, zerolog.Nop())
	return f
}

func (f *takedownFixture) add(name string, submitErr func() error) {
	f.m.fixer.providerOrder = append(f.m.fixer.providerOrder, name)
	f.m.clients.Store(name, &lifecycleDebridClient{
		name: name,
		submit: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			f.submits[name]++
			if err := submitErr(); err != nil {
				return nil, err
			}
			return completedRemote(f.hash, name, name+"-new"), nil
		},
		getLink: func(string, *debridTypes.File) (debridTypes.DownloadLink, error) {
			f.mints++
			if err, ok := f.linkErr[name]; ok && err != nil {
				return debridTypes.DownloadLink{}, err
			} else if ok {
				return debridTypes.DownloadLink{Debrid: name, Token: "token", Filename: "file.mkv", Link: f.cdn, DownloadLink: f.cdn}, nil
			}
			return debridTypes.DownloadLink{}, customerror.NewContentTakedownError(nil)
		},
	})
}

// hold gives the entry a second placement, on a provider it is not active on.
func (f *takedownFixture) hold(t *testing.T, provider string, status debridTypes.TorrentStatus) {
	t.Helper()
	entry := f.entry(t)
	placement := *entry.Providers[entry.ActiveProvider]
	placement.Provider, placement.ID, placement.Status = provider, provider+"-held", status
	entry.Providers[provider] = &placement
	if err := f.m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
}

func (f *takedownFixture) entry(t *testing.T) *storage.Entry {
	t.Helper()
	entry, err := f.m.storage.Get(f.hash)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

// read opens the entry's file the way the mount does.
func (f *takedownFixture) read(t *testing.T) {
	t.Helper()
	entry := f.entry(t)
	for name := range entry.Files {
		if _, err := f.m.linkService.GetLink(context.Background(), entry, name); !customerror.IsContentTakedown(err) {
			t.Fatalf("GetLink = %v, want the takedown", err)
		}
	}
}

func (f *takedownFixture) requireCondemned(t *testing.T, want bool) {
	t.Helper()
	entry := f.entry(t)
	if got := f.pruned == 1; entry.Bad != want || got != want || f.pruned > 1 {
		t.Fatalf("bad = %t, pruned = %d; want condemned = %t", entry.Bad, f.pruned, want)
	}
}

// 🔴 A BROKEN ENTRY IS NOT A REQUEST STORM EITHER. The debrid serves no link and fails
// the re-insertion without a verdict about the content. The reader comes back every few
// seconds, for hours.
func TestReadsOfABrokenEntryLetTheDebridRest(t *testing.T) {
	failed := fmt.Errorf("torrent has error status: error: %w", customerror.TorrentFailedError)
	for _, tc := range []struct {
		name   string
		answer error
		asks   []time.Duration // when each ask is due, after the first
	}{
		{"failed on the provider", failed, []time.Duration{10 * time.Minute, 30 * time.Minute, 70 * time.Minute, 150 * time.Minute}},
		{"rate limited", customerror.RateLimitedError, []time.Duration{
			time.Minute, 3 * time.Minute, 7 * time.Minute, 15 * time.Minute, 31 * time.Minute, 61 * time.Minute, 91 * time.Minute, 121 * time.Minute, 151 * time.Minute,
		}},
		{"rate limited for longer", &request.ThrottledError{RetryAfter: 50 * time.Minute}, []time.Duration{50 * time.Minute, 100 * time.Minute, 150 * time.Minute}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				f := newTakedownFixture(t, nil)
				answer := tc.answer
				f.m.fixer.providerOrder = nil
				f.add("a", func() error { return answer })
				f.linkErr["a"] = customerror.HosterUnavailableError

				read := func() error {
					_, err := f.m.linkService.GetLink(context.Background(), f.entry(t), "Movie.mkv")
					return err
				}
				const every, length = 5 * time.Second, 160 * time.Minute
				start := time.Now()
				for time.Since(start) < length {
					if err := read(); err == nil || !customerror.IsRetriableError(err) || customerror.IsContentPermanentlyGone(err) {
						t.Fatalf("after %s: GetLink = %v, want a failure that may pass", time.Since(start), err)
					}
					want := 1
					for _, due := range tc.asks {
						// A failed read is remembered for a minute, so an ask may be that late.
						if time.Since(start) >= due+time.Minute+every {
							want++
						}
					}
					if got := f.submits["a"]; got < want || got > len(tc.asks)+1 {
						t.Fatalf("after %s: the magnet was submitted %d times, want %d", time.Since(start), got, want)
					}
					time.Sleep(every)
				}
				if most := int(length/time.Minute) + 1; f.mints > most {
					t.Errorf("the debrid was asked for a link %d times in %s, want at most %d", f.mints, length, most)
				}
				f.requireCondemned(t, false)

				// The repair run does not wait.
				before := f.submits["a"]
				if err := f.m.ReinsertEntry(context.Background(), f.entry(t)); err == nil {
					t.Fatal("ReinsertEntry succeeded")
				}
				if got := f.submits["a"]; got != before+1 {
					t.Fatalf("the repair run submitted %d times, want 1", got-before)
				}
				answer = nil
				if err := f.m.ReinsertEntry(context.Background(), f.entry(t)); err != nil {
					t.Fatal(err)
				}
				// One that worked ends the rest, so the next break is repaired at once.
				if rests, _ := f.m.fixer.reasks.resting(f.hash, "a"); rests {
					t.Error("the debrid still rests after a repair that worked")
				}
			})
		})
	}
}
