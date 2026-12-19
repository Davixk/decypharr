package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// accept_new_placements=false closes a provider to NEW placements while it
// keeps serving what it holds. These tests pin both halves: every path that
// creates a placement refuses a closed provider, and every read keeps working.
//
// Each fixture gives the manager its OWN config carrying the closure, while the
// fake clients' captured config.Debrid stays open. That split is deliberate: it
// is the production situation for a hot field (the client was built before the
// toggle), so a gate that read client.Config() would pass nothing here.

func placementConfig(closed ...string) *config.Config {
	shut := map[string]bool{}
	for _, name := range closed {
		shut[name] = true
	}
	no := false
	cfg := &config.Config{}
	for _, name := range []string{"primary", "backup", "ad", "rd", "source", "target"} {
		d := config.Debrid{Name: name, Provider: name}
		if shut[name] {
			d.AcceptNewPlacements = &no
		}
		cfg.Debrids = append(cfg.Debrids, d)
	}
	return cfg
}

func chainManager(closed ...string) (*Manager, *fakeDebridClient, *fakeDebridClient) {
	recorder := &fallbackCallRecorder{}
	// Ample free slots, so a provider is only ever skipped because it is CLOSED.
	// The default fake reports exactly one; a test making two adds would then
	// see the first add's provider refused for capacity and pass for the wrong
	// reason — which is what a negative control caught here.
	plenty := func() (int, error) { return 100, nil }
	primary := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", DownloadUncached: boolPointer(true), Priority: 1},
		recorder: recorder,
		slotsFn:  plenty,
	}
	backup := &fakeDebridClient{
		cfg:      config.Debrid{Name: "backup", DownloadUncached: boolPointer(true), Priority: 2},
		recorder: recorder,
		slotsFn:  plenty,
	}
	m := fallbackTestManager(primary, backup)
	m.config = placementConfig(closed...)
	return m, primary, backup
}

// ---- the arr/API add chain ----

func TestAddChainExcludesClosedProvider(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selected string
		fallback bool
	}{
		{"no selection", "", false},
		{"closed provider selected, fallback on", "primary", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, primary, backup := chainManager("primary")

			torrent, err := m.SendToDebrid(context.Background(), fallbackTestRequest(tc.selected, tc.fallback, boolPointer(true)))
			if err != nil {
				t.Fatalf("SendToDebrid: %v", err)
			}
			if torrent.Debrid != "backup" {
				t.Fatalf("placed on %q, want backup: a closed provider must not be in the chain", torrent.Debrid)
			}
			if submit, _, _ := primary.counts(); submit != 0 {
				t.Fatalf("closed provider received %d submissions", submit)
			}
			if submit, _, _ := backup.counts(); submit != 1 {
				t.Fatalf("open provider received %d submissions, want 1", submit)
			}
		})
	}
}

func TestClosedSelectedProviderRefusesTheAdd(t *testing.T) {
	m, primary, backup := chainManager("primary")

	_, err := m.SendToDebrid(context.Background(), fallbackTestRequest("primary", false, boolPointer(true)))
	if err == nil {
		t.Fatal("an arr pinned to a closed provider with fallback off was allowed to add")
	}
	if !errors.Is(err, ErrProviderClosed) || !strings.Contains(err.Error(), "closed to new placements") {
		t.Fatalf("refusal does not say the provider is closed: %v", err)
	}
	if strings.Contains(err.Error(), "not configured") {
		t.Fatalf("a closed provider was reported as unconfigured: %v", err)
	}
	for name, client := range map[string]*fakeDebridClient{"primary": primary, "backup": backup} {
		if submit, _, _ := client.counts(); submit != 0 {
			t.Fatalf("%s received %d submissions for a refused add", name, submit)
		}
	}
	if got := refusalReason(err); !strings.Contains(got, "closed to new placements") {
		t.Fatalf("the arr-facing reason hides the closure: %q", got)
	}
}

func TestEveryProviderClosedRefusesTheAdd(t *testing.T) {
	m, _, _ := chainManager("primary", "backup")

	_, err := m.SendToDebrid(context.Background(), fallbackTestRequest("", false, boolPointer(true)))
	if !errors.Is(err, ErrProviderClosed) {
		t.Fatalf("all providers closed, err = %v; want a closed-to-new-placements refusal", err)
	}
}

// The full grab path: a closed pinned provider is a clean synchronous REFUSAL
// (the arr takes its next candidate), never a capacity hold and never a corpse.
func TestClosedSelectedProviderRefusesTheGrabCleanly(t *testing.T) {
	client := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
		recorder: &fallbackCallRecorder{},
	}
	m := newSyncRefusalManager(t, client)
	m.config = placementConfig("primary")
	m.capacityHold = newCapacityHoldQueue()

	req := fallbackTestRequest("primary", false, nil)
	err := m.AddNewTorrent(context.Background(), req)
	if err == nil || !strings.Contains(err.Error(), "closed to new placements") {
		t.Fatalf("AddNewTorrent = %v, want a refusal naming the closure", err)
	}
	if got := m.capacityHold.len(); got != 0 {
		t.Fatalf("closed-provider refusal was held for capacity (%d held); closure is not a capacity condition", got)
	}
	if entry, getErr := m.queue.GetTorrent(req.Magnet.InfoHash); getErr == nil && entry != nil {
		t.Fatalf("refused grab left a queue row (state=%q)", entry.State)
	}
	if submit, _, _ := client.counts(); submit != 0 {
		t.Fatalf("closed provider received %d submissions", submit)
	}
}

// HOT: the toggle is read live at the decision, while the client keeps the
// config it was built with. No rebuild, no restart.
func TestClosingIsSeenByTheNextAddWithoutRebuild(t *testing.T) {
	m, primary, _ := chainManager()
	live := m.config

	first, err := m.SendToDebrid(context.Background(), fallbackTestRequest("", false, boolPointer(true)))
	if err != nil || first.Debrid != "primary" {
		t.Fatalf("open: placed on %v (err %v), want primary", first, err)
	}
	// Control for the fixture itself: while open, primary keeps taking adds,
	// so a later skip can only be the closure.
	if again, err := m.SendToDebrid(context.Background(), fallbackTestRequest("", false, boolPointer(true))); err != nil || again.Debrid != "primary" {
		t.Fatalf("open, second add: placed on %v (err %v), want primary", again, err)
	}

	updated := *live
	updated.Debrids = append([]config.Debrid(nil), live.Debrids...)
	no := false
	updated.Debrids[0].AcceptNewPlacements = &no // "primary"
	if live.RequiresRestart(&updated) {
		t.Fatal("closing a provider was classified restart-required")
	}
	live.ApplyRuntime(&updated)

	second, err := m.SendToDebrid(context.Background(), fallbackTestRequest("", false, boolPointer(true)))
	if err != nil || second.Debrid != "backup" {
		t.Fatalf("after a live close: placed on %v (err %v), want backup", second, err)
	}
	if submit, _, _ := primary.counts(); submit != 2 {
		t.Fatalf("primary received %d submissions, want exactly the 2 made while open", submit)
	}
}

func TestChainDiagnosisAndRegistryReportClosure(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	m, _, _ := chainManager("primary")
	m.arr = arr.NewStorage()
	m.arr.AddOrUpdate(&arr.Arr{Name: "sonarr", Host: "http://sonarr.invalid", Token: "t", SelectedDebrid: "primary"})
	m.arr.AddOrUpdate(&arr.Arr{Name: "radarr", Host: "http://radarr.invalid", Token: "t"})

	pinned := m.DiagnoseDebridChain("sonarr")
	if len(pinned.Chain) != 0 || !pinned.SelectedClosed || !pinned.SelectedFound {
		t.Fatalf("pinned-to-closed chain = %+v; want empty chain, selected found and closed", pinned)
	}
	open := m.DiagnoseDebridChain("radarr")
	if strings.Join(open.Chain, ",") != "backup" || strings.Join(open.Closed, ",") != "primary" {
		t.Fatalf("unpinned chain=%v closed=%v; want chain [backup], closed [primary]", open.Chain, open.Closed)
	}

	byName := map[string]bool{}
	for _, info := range m.RegisteredDebridClients() {
		byName[info.Name] = info.AcceptNewPlacements
	}
	if byName["primary"] || !byName["backup"] {
		t.Fatalf("GET /api/debrids accept_new_placements = %v; want primary false, backup true", byName)
	}
}

// ---- capacity-hold admission ----

func TestCapacityAdmissionNeverCountsAClosedProvider(t *testing.T) {
	ad := &slotsClient{slots: 50}
	rd := &slotsClient{slots: 3}
	m := newCapacityFixture(t, map[string]debrid.Client{"ad": ad, "rd": rd})
	m.config = placementConfig("ad")
	for i := range 10 {
		m.holdForCapacity(heldJob(fmt.Sprintf("held-%d", i)))
	}

	m.admitHeldFromProviderCapacity()

	if got := m.capacityHold.len(); got != 7 {
		t.Fatalf("held = %d, want 7: only the open provider's 3 slots may admit, the closed one's 50 must not", got)
	}
	if got := ad.asked(); got != 0 {
		t.Fatalf("closed provider was asked for slots %d times; it is not eligible and costs no request", got)
	}
}

func TestCapacityAdmissionAdmitsNothingWhenEveryProviderIsClosed(t *testing.T) {
	ad := &slotsClient{err: debridTypes.ErrAvailableSlotsUnknown}
	m := newCapacityFixture(t, map[string]debrid.Client{"ad": ad})
	m.config = placementConfig("ad")
	for i := range 5 {
		m.holdForCapacity(heldJob(fmt.Sprintf("held-%d", i)))
	}

	m.admitHeldFromProviderCapacity()
	m.releaseHeldEntryOnSlotFree()

	if got := m.capacityHold.len(); got != 5 {
		t.Fatalf("held = %d, want 5: with every provider closed nothing may be released into the add path", got)
	}
}

// ---- repair re-insertion ----

func TestReinsertionNeverTargetsAClosedProvider(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("ad")
	m.fixer.providerOrder = []string{"ad", "rd"}
	hash := strings.Repeat("c", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "ad", "ad-old"))

	var adSubmits int
	var mu sync.Mutex
	ad := &lifecycleDebridClient{name: "ad"}
	ad.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		mu.Lock()
		adSubmits++
		mu.Unlock()
		return completedRemote(hash, "ad", "ad-new"), nil
	}
	rd := &lifecycleDebridClient{name: "rd"}
	rd.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return completedRemote(hash, "rd", "rd-new"), nil
	}
	m.clients.Store("ad", ad)
	m.clients.Store("rd", rd)

	// The entry's CURRENT active provider is the closed one: re-inserting
	// there first is exactly the traffic that kept growing it.
	if order := m.fixer.buildAttemptOrder(snapshot, false); strings.Join(order, ",") != "rd" {
		t.Fatalf("attempt order = %v, want [rd]", order)
	}

	res, err := m.fixer.FixTorrent(context.Background(), snapshot, false)
	if err != nil || res == nil || !res.Success || res.NewDebrid != "rd" {
		t.Fatalf("FixTorrent = (%+v, %v), want success on rd", res, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if adSubmits != 0 {
		t.Fatalf("closed provider received %d re-insertion submissions", adSubmits)
	}
}

// countingSubmit returns a submit func that records how often it ran and
// answers with result/err.
func countingSubmit(result func() (*debridTypes.Torrent, error)) (func(*debridTypes.Torrent) (*debridTypes.Torrent, error), func() int) {
	var mu sync.Mutex
	n := 0
	return func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			mu.Lock()
			n++
			mu.Unlock()
			return result()
		}, func() int {
			mu.Lock()
			defer mu.Unlock()
			return n
		}
}

// withPlacement adds a placement on provider to entry, in the given status.
func withPlacement(entry *storage.Entry, provider, id string, status debridTypes.TorrentStatus) *storage.Entry {
	entry.Providers[provider] = &storage.ProviderEntry{
		Provider: provider,
		ID:       id,
		Status:   status,
		Files: map[string]*storage.ProviderFile{
			"Movie.mkv": {Id: "file-" + id, Link: "https://example.invalid/" + id},
		},
	}
	return entry
}

// Every way of reaching SubmitMagnet on a closed target is refused: a forced
// re-insert (even over a completed copy), a target with no copy, and a target
// whose copy is not complete (prepareMove only activates downloaded copies).
func TestMoveTorrentNeverSubmitsToAClosedTarget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		copy     debridTypes.TorrentStatus // "" = no copy on the target
		reinsert bool
	}{
		{"forced re-insert, no copy", "", true},
		{"forced re-insert over a completed copy", debridTypes.TorrentStatusDownloaded, true},
		{"no copy", "", false},
		{"incomplete copy", debridTypes.TorrentStatusDownloading, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newProviderLifecycleManager(t)
			m.config = placementConfig("target")
			hash := strings.Repeat("d", 40)
			entry := lifecycleEntry(hash, "source", "source-old")
			if tc.copy != "" {
				withPlacement(entry, "target", "target-copy", tc.copy)
			}
			snapshot := persistLifecycleEntry(t, m, entry)
			submit, submits := countingSubmit(func() (*debridTypes.Torrent, error) {
				return completedRemote(hash, "target", "target-new"), nil
			})
			m.clients.Store("source", &lifecycleDebridClient{name: "source"})
			m.clients.Store("target", &lifecycleDebridClient{name: "target", submit: submit})

			ok, err := m.fixer.MoveTorrent(snapshot, "target", tc.reinsert)
			if ok || !errors.Is(err, ErrProviderClosed) {
				t.Fatalf("MoveTorrent onto a closed target = (%v, %v), want ErrProviderClosed", ok, err)
			}
			if n := submits(); n != 0 {
				t.Fatalf("a closed target received %d submissions", n)
			}
			current, _ := m.storage.Get(hash)
			if current.ActiveProvider != "source" {
				t.Fatalf("active provider moved to %q on a refused move", current.ActiveProvider)
			}
		})
	}
}

// ACTIVATING a completed copy the entry already holds is not a placement: it
// submits nothing and takes no slot, so it is allowed on a closed provider.
func TestMoveTorrentActivatesAnExistingCopyOnAClosedTarget(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("target")
	hash := strings.Repeat("d", 40)
	entry := withPlacement(lifecycleEntry(hash, "source", "source-old"), "target", "target-copy", debridTypes.TorrentStatusDownloaded)
	snapshot := persistLifecycleEntry(t, m, entry)
	submit, submits := countingSubmit(func() (*debridTypes.Torrent, error) {
		return completedRemote(hash, "target", "target-new"), nil
	})
	m.clients.Store("source", &lifecycleDebridClient{name: "source"})
	m.clients.Store("target", &lifecycleDebridClient{name: "target", submit: submit})

	ok, err := m.fixer.MoveTorrent(snapshot, "target", false)
	if !ok || err != nil {
		t.Fatalf("activating an existing copy on a closed provider = (%v, %v), want success", ok, err)
	}
	if n := submits(); n != 0 {
		t.Fatalf("activation submitted %d times; activating a held copy must create nothing", n)
	}
	current, _ := m.storage.Get(hash)
	if current.ActiveProvider != "target" || current.Providers["target"].ID != "target-copy" {
		t.Fatalf("active=%q target=%+v; want the existing copy activated", current.ActiveProvider, current.Providers["target"])
	}
}

// End to end through repair: the active provider is broken and refusing, and
// the closed provider already holds a completed copy. Serving from that copy
// beats a broken entry.
func TestRepairActivatesAnExistingCopyOnAClosedProvider(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("ad")
	m.fixer.providerOrder = []string{"ad", "rd"}
	hash := strings.Repeat("6", 40)
	entry := withPlacement(lifecycleEntry(hash, "rd", "rd-old"), "ad", "ad-copy", debridTypes.TorrentStatusDownloaded)
	snapshot := persistLifecycleEntry(t, m, entry)

	adSubmit, adSubmits := countingSubmit(func() (*debridTypes.Torrent, error) {
		return completedRemote(hash, "ad", "ad-new"), nil
	})
	rdSubmit, _ := countingSubmit(func() (*debridTypes.Torrent, error) {
		return nil, fmt.Errorf("realdebrid API error: Status: 503 || Code: 19")
	})
	m.clients.Store("ad", &lifecycleDebridClient{name: "ad", submit: adSubmit})
	m.clients.Store("rd", &lifecycleDebridClient{name: "rd", submit: rdSubmit})

	res, err := m.fixer.FixTorrent(context.Background(), snapshot, false)
	if err != nil || res == nil || !res.Success || res.NewDebrid != "ad" {
		t.Fatalf("FixTorrent = (%+v, %v), want success by activating the existing ad copy", res, err)
	}
	if n := adSubmits(); n != 0 {
		t.Fatalf("the closed provider received %d submissions; only activation is allowed", n)
	}
	current, _ := m.storage.Get(hash)
	if current.ActiveProvider != "ad" || current.Bad {
		t.Fatalf("active=%q bad=%v; want the held ad copy serving", current.ActiveProvider, current.Bad)
	}
}

func TestAttemptOrderAdmitsAClosedProviderOnlyForActivation(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("ad", "target")
	m.fixer.providerOrder = []string{"ad", "target", "rd"}

	// ad: closed AND active (repair would re-insert there) -> out, even
	//     though it holds a completed copy.
	// target: closed, not active, copy still downloading -> out.
	// rd: open -> in.
	entry := lifecycleEntry(strings.Repeat("5", 40), "ad", "ad-old")
	withPlacement(entry, "target", "target-copy", debridTypes.TorrentStatusDownloading)
	if order := m.fixer.buildAttemptOrder(entry, false); strings.Join(order, ",") != "rd" {
		t.Fatalf("attempt order = %v, want [rd]", order)
	}

	// target's copy completes -> now activatable, so it is in.
	entry.Providers["target"].Status = debridTypes.TorrentStatusDownloaded
	if order := m.fixer.buildAttemptOrder(entry, false); strings.Join(order, ",") != "target,rd" {
		t.Fatalf("attempt order = %v, want [target rd]", order)
	}
}

// ---- a skipped provider is never a "confirmed gone" ----

func goneSubmit() func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
	return func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return nil, customerror.NewContentGoneError(fmt.Errorf("the provider says the content is gone"))
	}
}

func takedownSubmit() func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
	return func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return nil, customerror.NewContentTakedownError(fmt.Errorf("infringing_file (code 35)"))
	}
}

func assertNotCondemned(t *testing.T, m *Manager, hash string, res *FixResult, err error, unconfirmed string) {
	t.Helper()
	if err == nil || res == nil || res.Success {
		t.Fatalf("FixTorrent = (%+v, %v), want a failed repair", res, err)
	}
	if customerror.IsContentPermanentlyGone(err) || customerror.IsContentTakedown(err) {
		t.Fatalf("a verdict missing a provider's answer was reported as permanent: %v", err)
	}
	if !customerror.IsRetriableError(err) {
		t.Fatalf("an inconclusive repair was reported as non-retryable: %v", err)
	}
	if !strings.Contains(err.Error(), unconfirmed+" never confirmed") {
		t.Fatalf("error does not name the unasked provider %q: %v", unconfirmed, err)
	}
	current, getErr := m.storage.Get(hash)
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}
	if current.Bad {
		t.Fatalf("entry condemned (Bad) while %q was skipped and never asked; one provider's word became a durable verdict", unconfirmed)
	}
}

// 🔴 The case that motivated the rule: AllDebrid closed and active, RealDebrid
// says gone. Before the rule, AD's skip read as agreement and the entry was
// marked Bad on RealDebrid's word alone.
func TestClosedActiveProviderNeverCountsAsConfirmedGone(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("ad")
	m.fixer.providerOrder = []string{"ad", "rd"}
	hash := strings.Repeat("4", 40)
	snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "ad", "ad-old"))
	adSubmit, adSubmits := countingSubmit(func() (*debridTypes.Torrent, error) {
		return nil, customerror.NewContentGoneError(fmt.Errorf("must never be asked"))
	})
	m.clients.Store("ad", &lifecycleDebridClient{name: "ad", submit: adSubmit})
	m.clients.Store("rd", &lifecycleDebridClient{name: "rd", submit: goneSubmit()})

	res, err := m.fixer.FixTorrent(context.Background(), snapshot, false)

	assertNotCondemned(t, m, hash, res, err, "ad")
	if n := adSubmits(); n != 0 {
		t.Fatalf("the closed provider was asked by resubmission %d times", n)
	}
	if !m.fixer.IsFailedToReinsert(hash, "rd") {
		t.Fatal("rd's own gone answer was not recorded; it is still evidence, just not enough on its own")
	}
	if m.fixer.IsFailedToReinsert(hash, "ad") {
		t.Fatal("a skipped provider was recorded as having confirmed the content gone")
	}
}

// Same rule when the closed provider is not the active one and holds no copy,
// for both kinds of content verdict the open provider can give. The takedown
// case also pins that the inconclusive result never CARRIES the verdict: a
// wrapped takedown would classify as one to customerror.IsContentTakedown.
func TestClosedProviderWithoutACopyNeverCountsAsConfirmedGone(t *testing.T) {
	for name, answer := range map[string]func(*debridTypes.Torrent) (*debridTypes.Torrent, error){
		"rd says gone":       goneSubmit(),
		"rd says taken down": takedownSubmit(),
	} {
		t.Run(name, func(t *testing.T) {
			m := newProviderLifecycleManager(t)
			m.config = placementConfig("ad")
			m.fixer.providerOrder = []string{"ad", "rd"}
			hash := strings.Repeat("3", 40)
			snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "rd", "rd-old"))
			m.clients.Store("ad", &lifecycleDebridClient{name: "ad"})
			m.clients.Store("rd", &lifecycleDebridClient{name: "rd", submit: answer})

			res, err := m.fixer.FixTorrent(context.Background(), snapshot, false)

			assertNotCondemned(t, m, hash, res, err, "ad")
		})
	}
}

// The rule must not make the verdict unreachable: when every configured
// provider HAS confirmed — now, or earlier (its marker) — the entry is still
// condemned, closed or not.
func TestEveryConfiguredProviderConfirmingStillCondemns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		closed []string
		prior  string // provider whose gone-answer was recorded by an earlier run
	}{
		{"both open, both say gone", nil, ""},
		{"closed provider confirmed gone earlier", []string{"ad"}, "ad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newProviderLifecycleManager(t)
			m.config = placementConfig(tc.closed...)
			m.fixer.providerOrder = []string{"ad", "rd"}
			hash := strings.Repeat("2", 40)
			snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "rd", "rd-old"))
			if tc.prior != "" {
				m.fixer.failedToReinsert.Store(failureMarkerKey(hash, tc.prior), struct{}{})
			}
			m.clients.Store("ad", &lifecycleDebridClient{name: "ad", submit: goneSubmit()})
			m.clients.Store("rd", &lifecycleDebridClient{name: "rd", submit: goneSubmit()})

			if res, err := m.fixer.FixTorrent(context.Background(), snapshot, false); err == nil || res.Success {
				t.Fatalf("FixTorrent = (%+v, %v), want a failed repair", res, err)
			}
			current, _ := m.storage.Get(hash)
			if !current.Bad {
				t.Fatal("every configured provider confirmed the content gone, yet the entry was not condemned")
			}
		})
	}
}

// ---- provider switch ----

func TestSwitchOntoAClosedProviderIsRefused(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("target")
	hash := strings.Repeat("e", 40)
	persistLifecycleEntry(t, m, lifecycleEntry(hash, "source", "source-old"))
	m.clients.Store("source", &lifecycleDebridClient{name: "source"})
	m.clients.Store("target", &lifecycleDebridClient{name: "target"}) // submit would error "unexpected"

	job, err := m.SwitchTorrent(context.Background(), hash, "target", false, false)
	if job != nil || !errors.Is(err, ErrSwitchTargetClosed) || !errors.Is(err, ErrProviderClosed) {
		t.Fatalf("SwitchTorrent onto closed target = (%v, %v), want ErrSwitchTargetClosed", job, err)
	}
	if n := m.migrationJobs.Size(); n != 0 {
		t.Fatalf("%d migration jobs were created for a refused switch", n)
	}
}

// Switching AWAY from a closed provider is the migration itself.
func TestSwitchAwayFromAClosedProviderStillWorks(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("source")
	hash := strings.Repeat("f", 40)
	persistLifecycleEntry(t, m, lifecycleEntry(hash, "source", "source-old"))
	target := &lifecycleDebridClient{name: "target"}
	target.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
		return completedRemote(hash, "target", "target-new"), nil
	}
	m.clients.Store("source", &lifecycleDebridClient{name: "source"})
	m.clients.Store("target", target)

	job, err := m.SwitchTorrent(context.Background(), hash, "target", true, false)
	if err != nil {
		t.Fatalf("SwitchTorrent away from a closed provider: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		current, getErr := m.GetMigrationJob(job.ID)
		if getErr == nil && current.CompletedAt != nil {
			if current.Status != storage.SwitcherStatusCompleted {
				t.Fatalf("migration off a closed provider failed: %s", current.Error)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("migration did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ---- reads never notice ----

func TestReadsOnAClosedProviderKeepWorking(t *testing.T) {
	m := newProviderLifecycleManager(t)
	m.config = placementConfig("ad")

	headServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(headServer.Close)
	m.streamClient = headServer.Client()

	hash := strings.Repeat("7", 40)
	entry := lifecycleEntry(hash, "ad", "ad-id")
	// A second, completed placement on an open provider, so the closed one's
	// can be dropped (a drop never removes the last or the active placement).
	entry.Providers["rd"] = &storage.ProviderEntry{
		Provider: "rd",
		ID:       "rd-id",
		Status:   debridTypes.TorrentStatusDownloaded,
		Files: map[string]*storage.ProviderFile{
			"Movie.mkv": {Id: "file-rd-id", Link: "https://example.invalid/rd-id"},
		},
	}
	snapshot := persistLifecycleEntry(t, m, entry)

	ad := &lifecycleDebridClient{name: "ad"}
	ad.getLink = func(id string, file *debridTypes.File) (debridTypes.DownloadLink, error) {
		return debridTypes.DownloadLink{
			Debrid:       "ad",
			Filename:     file.Name,
			Link:         file.Link,
			DownloadLink: headServer.URL + "/" + id,
			Generated:    time.Now(),
			ExpiresAt:    time.Now().Add(time.Hour),
		}, nil
	}
	rd := &lifecycleDebridClient{name: "rd"}
	m.clients.Store("ad", ad)
	m.clients.Store("rd", rd)
	m.initLinkService()

	// 1. Link mint on the closed provider's active placement.
	link, err := m.GetDownloadLink(context.Background(), snapshot, "Movie.mkv")
	if err != nil || link.Debrid != "ad" {
		t.Fatalf("link mint on a closed provider = (%+v, %v); closed must never mean unreadable", link, err)
	}

	// 2. The refresh loop sees the closed provider's copy as PRESENT.
	remote := completedRemote(hash, "ad", "ad-id")
	_, removals, _, err := m.detectTorrentChanges("ad",
		map[string]*debridTypes.Torrent{hash: remote},
		map[string]*debridTypes.Torrent{"ad-id": remote},
		presenceOf(remote))
	if err != nil || len(removals) != 0 {
		t.Fatalf("refresh scheduled %d removals (err %v) on a closed provider; closed is not absent", len(removals), err)
	}

	// 3. The placements view still lists it, and it stays ACTIVE.
	report, _, err := m.EntryPlacements(hash)
	if err != nil || report == nil {
		t.Fatalf("EntryPlacements: %v", err)
	}
	current, _ := m.storage.Get(hash)
	if current.ActiveProvider != "ad" {
		t.Fatalf("active provider moved to %q; a closed provider's entries keep their placement", current.ActiveProvider)
	}

	// 4. Dropping a placement on the closed provider still works: drops are
	//    how a migration finishes, and they create nothing.
	if err := m.storage.AddOrUpdate(func() *storage.Entry {
		e, _ := m.storage.Get(hash)
		if err := e.ActivatePlacement("rd"); err != nil {
			t.Fatalf("ActivatePlacement: %v", err)
		}
		return e
	}()); err != nil {
		t.Fatalf("re-point active: %v", err)
	}
	if err := m.DropPlacement(hash, "ad"); err != nil {
		t.Fatalf("DropPlacement on a closed provider: %v", err)
	}
	if got := ad.deleted(); len(got) != 1 || got[0] != "ad-id" {
		t.Fatalf("closed provider deletions = %v, want [ad-id]", got)
	}
}
