package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

// ONE SIGHTING NEVER DELETES. These tests run the sweep's real per-entry pipeline
// (CHECK, PRUNE, ARR-DELETE) against a real NNTP socket and an arr that counts its
// calls, with every destructive knob on.

// reconfirmFixture is one usenet entry with an arr link.
type reconfirmFixture struct {
	m      *Manager
	r      *Repair
	server *fakeNewsServer
	arrSrv *fakeArrServer
	name   string
	hash   string
	key    string
}

func newReconfirmFixture(t *testing.T, name string) *reconfirmFixture {
	t.Helper()
	m, r, _, server, _ := newLiveNZBFixture(t, name)
	arrSrv := newFakeArrServer(t)
	m.arr.AddOrUpdate(arr.NewWithOptions("radarr", arrSrv.server.URL, "test-token", arr.Options{}))
	hash := "nzb-" + name
	return &reconfirmFixture{m: m, r: r, server: server, arrSrv: arrSrv, name: name, hash: hash,
		key: storage.DeadObservationKey(hash, "movie.mkv")}
}

// sweep runs one destructive pass over the entry.
func (f *reconfirmFixture) sweep(t *testing.T) *storage.RepairRun {
	t.Helper()
	item, err := f.m.storage.GetEntryItem(f.name)
	if err != nil {
		t.Fatalf("GetEntryItem: %v", err)
	}
	run := &storage.RepairRun{ID: "run-" + f.name, Status: storage.RepairRunRunning}
	c := &candidate{name: f.name, item: item, arrName: "radarr", arrKind: storage.ArrKindRadarr,
		contentMap: map[string]arr.ContentFile{"movie.mkv": {Id: 555, FileId: 777, Name: "movie.mkv"}}}
	err = f.r.probeAndHealCandidates(context.Background(), run, map[string]*candidate{f.name: c}, []string{f.name},
		newHealCache(), RepairRunOptions{}, repairActions{prune: true, arrDelete: true}, f.r.newDeletionBudget(run.ID))
	if err != nil {
		t.Fatalf("probeAndHealCandidates: %v", err)
	}
	return run
}

func (f *reconfirmFixture) health(t *testing.T) *storage.EntryHealth {
	t.Helper()
	h, err := f.m.storage.GetEntryHealth(f.name)
	if err != nil {
		t.Fatalf("GetEntryHealth: %v", err)
	}
	return h
}

// age moves the pending sighting into the past, as if the clock had advanced.
func (f *reconfirmFixture) age(t *testing.T, by time.Duration) {
	t.Helper()
	h := f.health(t)
	seen, ok := h.DeadObservations[f.key]
	if !ok {
		t.Fatalf("no pending sighting to age: %+v", h.DeadObservations)
	}
	seen.First, seen.Last = seen.First.Add(-by), seen.Last.Add(-by)
	h.DeadObservations[f.key] = seen
	if err := f.m.storage.SaveEntryHealth(h); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
}

func (f *reconfirmFixture) requireUntouched(t *testing.T, when string) {
	t.Helper()
	if !entryExists(t, f.m, f.hash) {
		t.Fatalf("%s: PRUNE deleted the entry", when)
	}
	if got := f.arrSrv.totalCalls(); got != 0 {
		t.Fatalf("%s: the arr received %d calls", when, got)
	}
}

func TestOneUsenetDeathNeitherPrunesNorArrDeletes(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		mode         int32
	}{
		{"SegmentMissing", "usenet_segment_missing", newsStatMissing},
		{"PayloadMissing", "usenet_payload_missing", newsBodyMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReconfirmFixture(t, tc.name)
			f.server.mode.Store(tc.mode)

			run := f.sweep(t)
			f.requireUntouched(t, "after one sighting")
			h := f.health(t)
			if h.Status != storage.HealthBroken || h.BrokenFiles[0].Reason != tc.reason {
				t.Fatalf("health = %s %+v, want broken/%s: the verdict itself must not change", h.Status, h.BrokenFiles, tc.reason)
			}
			for _, component := range []string{componentPrune, componentArrDelete} {
				if got := h.ActionSkips[component]; got != reasonAwaitingReconfirmation {
					t.Errorf("%s skip = %q, want %q", component, got, reasonAwaitingReconfirmation)
				}
			}
			if s := run.Stats; s.AwaitingReconfirmation != 1 || s.PruneSkippedNotEligible != 0 || s.ArrSkippedNoLink != 0 || s.Deletions != 0 {
				t.Errorf("stats = %+v, want exactly one entry awaiting reconfirmation", s)
			}

			// Again inside the interval: still one incident.
			f.age(t, 5*time.Hour)
			f.sweep(t)
			f.requireUntouched(t, "after a second sighting only 5h later")
		})
	}
}

func TestSecondUsenetDeathAfterTheIntervalActs(t *testing.T) {
	f := newReconfirmFixture(t, "Confirmed")
	f.server.mode.Store(newsStatMissing)
	f.sweep(t)
	f.requireUntouched(t, "after one sighting")

	f.age(t, 7*time.Hour)
	run := f.sweep(t)
	if entryExists(t, f.m, f.hash) || run.Stats.Pruned != 1 {
		t.Fatalf("a twice-confirmed death was not pruned (stats %+v)", run.Stats)
	}
	if got := f.arrSrv.deleteCalls(); got != 1 {
		t.Fatalf("arr deletes = %d, want 1", got)
	}
}

func TestAliveOrUndecidedProbeResetsThePendingDeath(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   int32
		status storage.HealthStatus
	}{
		{"Healthy", newsAlive, storage.HealthHealthy},
		{"Undecided", newsDown, storage.HealthUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReconfirmFixture(t, "Reset"+tc.name)
			f.server.mode.Store(newsStatMissing)
			f.sweep(t)
			f.age(t, 48*time.Hour)

			f.server.mode.Store(tc.mode)
			f.sweep(t)
			h := f.health(t)
			if h.Status != tc.status || len(h.DeadObservations) != 0 {
				t.Fatalf("health = %s, observations = %+v; want %s and none", h.Status, h.DeadObservations, tc.status)
			}

			f.server.mode.Store(newsStatMissing)
			f.sweep(t)
			f.requireUntouched(t, "the first sighting after a reset")
		})
	}
}

// FixBroken and the post-stop pass act on stored records without probing. Time
// passing over one sighting is not a second one, and a record from before
// observations existed has none at all.
func TestStoredDeathIsNotConfirmedByElapsedTime(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		f := newReconfirmFixture(t, map[bool]string{false: "Elapsed", true: "Legacy"}[legacy])
		f.server.mode.Store(newsStatMissing)
		f.sweep(t)
		f.age(t, 30*24*time.Hour)
		h := f.health(t)
		if legacy {
			h.DeadObservations = nil
		}
		var mu sync.Mutex
		f.r.actOnDeadEntry(context.Background(), &storage.RepairRun{ID: "fix"}, &mu, f.name, h,
			repairActions{prune: true, arrDelete: true}, nil)
		f.requireUntouched(t, "acting on a stored verdict")
	}
}

// The gate covers debrid verdicts too: the probe asks the provider directly and
// skips the read path's stale-link retry, so one bad answer there deleted as well.
func TestOneDebridDeathNeitherPrunesNorArrDeletes(t *testing.T) {
	m, r, arrSrv, _ := newRepairCapFixture(t, 0)
	seedBrokenEntry(t, m, "debrid-once", "DebridOnce")
	for _, reason := range []string{"provider_content_gone", "empty_download_link", "provider_no_link_after_refresh",
		"debrid_takedown", "provider_payload_missing", reasonProviderReportsDead + ":Expired", "case_variant:usenet_payload_missing", "added_later"} {
		h, err := m.storage.GetEntryHealth("DebridOnce")
		if err != nil {
			t.Fatalf("GetEntryHealth: %v", err)
		}
		h.BrokenFiles[0].Reason = reason
		h.DeadObservations = nil
		h.ObserveDead(storage.DeadObservationKey("debrid-once", "file.mkv"), observedByCheck, time.Now())
		var mu sync.Mutex
		r.actOnDeadEntry(context.Background(), &storage.RepairRun{ID: "run"}, &mu, "DebridOnce", h,
			repairActions{prune: true, arrDelete: true}, nil)
		if !entryExists(t, m, "debrid-once") || arrSrv.totalCalls() != 0 {
			t.Fatalf("%s deleted on one sighting (arr calls %d)", reason, arrSrv.totalCalls())
		}
	}
}

// ENUMERATE and CHECK visit a provider-reported-dead entry in the same run. A CHECK
// that cannot decide must not reset ENUMERATE's clock every night; a CHECK that
// finds the file alive must.
func TestEnumeratedDeathSurvivesAnUndecidedCheckOnly(t *testing.T) {
	client := &enumClient{torrents: []*debridTypes.Torrent{deadTorrent("enumhash", "placement-enumhash", "Expired")}}
	m, r := newEnumerateFixture(t, map[string]debrid.Client{"prov": client})
	entry := seedEnumerateEntry(t, m, "enumhash", "Enum.Entry", "prov", "placement-enumhash")
	folder := entry.GetFolder()

	runEnumerate(t, r, repairActions{prune: true})
	if !entryExists(t, m, "enumhash") {
		t.Fatal("ENUMERATE pruned on its first sighting")
	}
	h, err := m.storage.GetEntryHealth(folder)
	if err != nil {
		t.Fatalf("GetEntryHealth: %v", err)
	}
	item, err := m.storage.GetEntryItem(folder)
	if err != nil {
		t.Fatalf("GetEntryItem: %v", err)
	}
	file := orderedFilenames(item)[0]
	key := storage.DeadObservationKey("enumhash", file)
	result := fileResult{name: file, infoHash: "enumhash", reason: "provider_check_unsupported"}
	recordDeadObservations(h, item, []fileResult{result}, time.Now())
	if _, ok := h.DeadObservations[key]; !ok {
		t.Fatal("an undecided CHECK wiped ENUMERATE's sighting; it could never confirm")
	}

	seen := h.DeadObservations[key]
	seen.First = seen.First.Add(-24 * time.Hour)
	h.DeadObservations[key] = seen
	if err := m.storage.SaveEntryHealth(h); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
	runEnumerate(t, r, repairActions{prune: true})
	if entryExists(t, m, "enumhash") {
		t.Fatal("ENUMERATE reported the entry dead twice, a day apart, and it was not pruned")
	}

	result.healthy, result.reason = true, ""
	recordDeadObservations(h, item, []fileResult{result}, time.Now())
	if len(h.DeadObservations) != 0 {
		t.Fatal("a healthy CHECK kept ENUMERATE's sighting")
	}
}

// A probe that never asked says nothing either way.
func TestSkippedProbeKeepsThePendingDeath(t *testing.T) {
	item := &storage.EntryItem{Files: map[string]*storage.File{"a.mkv": {InfoHash: "h"}, "gone.mkv": {InfoHash: "h"}}}
	h := &storage.EntryHealth{}
	h.ObserveDead(storage.DeadObservationKey("h", "a.mkv"), observedByCheck, time.Now())
	h.ObserveDead(storage.DeadObservationKey("h", "gone.mkv"), observedByCheck, time.Now())
	for _, reason := range []string{"protocol_skipped", "case_variant:protocol_skipped", "context_cancelled"} {
		recordDeadObservations(h, item, []fileResult{{name: "a.mkv", infoHash: "h", reason: reason}}, time.Now())
		if len(h.DeadObservations) != 1 {
			t.Fatalf("%s: observations = %+v, want only a.mkv kept", reason, h.DeadObservations)
		}
	}
}

// markDead plays a stream that dies on a 430, which is how a file gets its durable
// permanently-failed mark in production.
func (f *reconfirmFixture) markDead(t *testing.T) {
	t.Helper()
	f.m.usenet.SetDeadContentHandler(f.m.onUsenetDeadContent)
	before := f.server.mode.Load()
	f.server.mode.Store(newsStatMissing)
	var body bytes.Buffer
	if err := f.m.usenet.Stream(context.Background(), f.hash, "movie.mkv", 0, 4095, &body); err == nil {
		t.Fatal("the stream of a dead file succeeded")
	}
	f.server.mode.Store(before)
}

// The whole live path: a stream dies, the entry goes Bad and stays; a sweep that
// sees the articles missing again, long enough after, deletes it.
func TestDeadStreamIsDeletedOnlyByALaterSweep(t *testing.T) {
	f := newReconfirmFixture(t, "LiveThenSweep")
	config.Get().Repair.Prune = true
	f.server.mode.Store(newsStatMissing)
	f.markDead(t)

	f.requireUntouched(t, "after a dead stream")
	entry, err := f.m.storage.Get(f.hash)
	if err != nil || !entry.Bad {
		t.Fatalf("entry = %+v, err = %v; want it marked Bad", entry, err)
	}
	f.age(t, 7*time.Hour)
	f.sweep(t)
	if entryExists(t, f.m, f.hash) || f.arrSrv.deleteCalls() != 1 {
		t.Fatalf("exists = %v, arr deletes = %d; want the confirmed death acted on", entryExists(t, f.m, f.hash), f.arrSrv.deleteCalls())
	}
}

// The durable mark is the FIRST sighting. Reading it back proves nothing, so a
// sweep must hear it from the providers again before it counts.
func TestRecordedMarkIsNotASecondSighting(t *testing.T) {
	t.Run("providers unreachable", func(t *testing.T) {
		f := newReconfirmFixture(t, "MarkedDown")
		f.markDead(t)
		f.age(t, 48*time.Hour)
		f.server.mode.Store(newsDown)
		f.sweep(t)
		f.requireUntouched(t, "a marked file nobody could be asked about")
		if h := f.health(t); h.Status != storage.HealthBroken || len(h.DeadObservations) != 0 {
			t.Fatalf("health = %s, observations = %+v; want broken (reads are refused) with the clock reset", h.Status, h.DeadObservations)
		}
	})
	t.Run("providers have it", func(t *testing.T) {
		f := newReconfirmFixture(t, "MarkedAlive")
		f.markDead(t)
		f.age(t, 48*time.Hour)
		f.server.mode.Store(newsAlive)
		f.sweep(t)
		f.requireUntouched(t, "a marked file the providers still have")
		h := f.health(t)
		if h.Status != storage.HealthUnknown || h.FailureReason != reasonUsenetMarkContradicted {
			t.Fatalf("health = %s/%s, want unknown/%s", h.Status, h.FailureReason, reasonUsenetMarkContradicted)
		}
		if err := f.m.usenet.IsFilePermanentlyFailed(f.hash, "movie.mkv"); err == nil {
			t.Fatal("the probe cleared the mark; that is the operator's call")
		}
	})
}

// A stream can die on any segment, while the availability sample checks a few. The
// recheck of a marked file must look at all of them, or a file with one missing
// article reads as contradicted for ever.
func TestMarkedFileRecheckFindsASegmentOutsideTheSample(t *testing.T) {
	f := newReconfirmFixture(t, "OneDeadSegment")
	config.Get().Usenet.AvailabilitySamplePercent = 1
	nzb := &storage.NZB{ID: "one-dead", TotalSize: 200 * 4096}
	file := storage.NZBFile{Name: "movie.mkv", Size: 200 * 4096, IsDeleted: true}
	for i := range int64(200) {
		file.Segments = append(file.Segments, storage.NZBSegment{Number: int(i + 1), MessageID: fmt.Sprintf("part-%03d@seg", i),
			Bytes: 4096, StartOffset: i * 4096, EndOffset: (i+1)*4096 - 1})
	}
	nzb.Files = []storage.NZBFile{file}
	if err := f.m.usenet.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatalf("AddNZB: %v", err)
	}
	recheck := func() error {
		return f.m.usenet.RecheckFailedFile(context.Background(), "one-dead", "movie.mkv", 4096, 5, time.Minute)
	}

	if err := recheck(); err != nil {
		t.Fatalf("recheck of a fully present file = %v, want nil", err)
	}
	f.server.missingID = "part-037@seg"
	if err := recheck(); !errors.Is(err, customerror.UsenetSegmentMissingError) {
		t.Fatalf("recheck = %v, want the missing segment found", err)
	}
}

// A read that finds the file dead while a probe is running must not lose its
// sighting to the probe's own save.
func TestReadDuringAProbeKeepsItsSighting(t *testing.T) {
	f := newReconfirmFixture(t, "Concurrent")
	entry, err := f.m.storage.Get(f.hash)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	var once sync.Once
	f.server.onCommand = func() { once.Do(func() { f.m.recordLiveDeadObservation(entry, "movie.mkv") }) }

	f.sweep(t)
	h := f.health(t)
	if _, ok := h.DeadObservations[f.key]; !ok || !h.Dirty {
		t.Fatalf("observations = %+v, dirty = %v; the read's sighting was overwritten", h.DeadObservations, h.Dirty)
	}
}

func TestReconfirmIntervalCannotBeWeakened(t *testing.T) {
	_, r := newProbeFixture(t, nil)
	cfg := config.Get()
	for value, want := range map[string]time.Duration{
		"": 6 * time.Hour, "nonsense": 6 * time.Hour,
		"0s": time.Hour, "5m": time.Hour, "-3h": time.Hour,
		"12h": 12 * time.Hour, "2d": 48 * time.Hour,
	} {
		cfg.Repair.ReconfirmInterval = value
		if got := r.reconfirmInterval(); got != want {
			t.Errorf("reconfirm_interval %q = %v, want %v", value, got, want)
		}
	}
}
