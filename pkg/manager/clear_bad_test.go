package manager

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// badEntryFixture stores a Bad main row, a Bad queue row and a broken health
// record for one hash, the shape a wrongly-condemned production entry has.
func badEntryFixture(t *testing.T, m *Manager, hash string) *storage.Entry {
	t.Helper()
	added := time.Unix(1_700_000_000, 0).UTC()
	entry := &storage.Entry{
		InfoHash:  hash,
		Name:      "Bad " + hash,
		Bad:       true,
		AddedOn:   added,
		CreatedAt: added,
		UpdatedAt: added,
		Files: map[string]*storage.File{
			"a.mkv": {Name: "a.mkv", InfoHash: hash, Size: 10, AddedOn: added},
		},
	}
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	queued := *entry
	if err := m.storage.AddQueue(&queued); err != nil {
		t.Fatalf("AddQueue: %v", err)
	}
	if err := m.storage.SaveEntryHealth(&storage.EntryHealth{
		EntryName:     entry.GetFolder(),
		Status:        storage.HealthBroken,
		FailureReason: "entry_marked_bad",
	}); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
	return entry
}

func storedBad(t *testing.T, m *Manager, hash string) (main, queue bool) {
	t.Helper()
	e, err := m.storage.Get(hash)
	if err != nil {
		t.Fatalf("Get(%s): %v", hash, err)
	}
	q, err := m.storage.GetQueued(hash)
	if err != nil {
		t.Fatalf("GetQueued(%s): %v", hash, err)
	}
	return e.Bad, q.Bad
}

func TestClearBadDryRunWritesNothing(t *testing.T) {
	m := newActionLifecycleFixture(t, 0)
	entry := badEntryFixture(t, m, "deadbeef01")

	report, err := m.ClearBadEntries([]string{"deadbeef01"}, true)
	if err != nil {
		t.Fatalf("ClearBadEntries: %v", err)
	}
	if got := report.Results[0].Action; got != ClearBadWouldClear {
		t.Fatalf("action = %q, want %q", got, ClearBadWouldClear)
	}
	if mainBad, queueBad := storedBad(t, m, "deadbeef01"); !mainBad || !queueBad {
		t.Fatalf("a DRY RUN cleared Bad (main=%t queue=%t); it must read only", mainBad, queueBad)
	}
	if h, _ := m.storage.GetEntryHealth(entry.GetFolder()); h == nil {
		t.Fatal("a DRY RUN deleted the repair health record; it must read only")
	}
}

func TestClearBadClearsBothRowsAndResetsHealth(t *testing.T) {
	m := newActionLifecycleFixture(t, 0)
	entry := badEntryFixture(t, m, "deadbeef02")

	report, err := m.ClearBadEntries([]string{"deadbeef02"}, false)
	if err != nil {
		t.Fatalf("ClearBadEntries: %v", err)
	}
	r := report.Results[0]
	if r.Action != ClearBadCleared || !r.HealthReset {
		t.Fatalf("result = %+v, want cleared with health_reset", r)
	}
	if mainBad, queueBad := storedBad(t, m, "deadbeef02"); mainBad || queueBad {
		t.Fatalf("Bad survived a real clear (main=%t queue=%t)", mainBad, queueBad)
	}
	// 🛑 The health record must go too. It still says broken/entry_marked_bad,
	// and a surviving record keeps the entry PRUNE-eligible on a verdict whose
	// premise was just withdrawn.
	if h, _ := m.storage.GetEntryHealth(entry.GetFolder()); h != nil {
		t.Fatalf("health record survived (%s/%s); the entry stays destructive-eligible", h.Status, h.FailureReason)
	}
}

func TestClearBadLeavesOthersAlone(t *testing.T) {
	m := newActionLifecycleFixture(t, 0)
	badEntryFixture(t, m, "deadbeef03")
	other := badEntryFixture(t, m, "deadbeef04")

	report, err := m.ClearBadEntries([]string{"deadbeef03", "deadbeef03", "nosuchhash"}, false)
	if err != nil {
		t.Fatalf("ClearBadEntries: %v", err)
	}
	if report.Requested != 2 || report.Counts[ClearBadCleared] != 1 || report.Counts[ClearBadNotFound] != 1 {
		t.Fatalf("report = %+v counts=%v, want 1 cleared + 1 not_found after dedup", report.Results, report.Counts)
	}
	if mainBad, queueBad := storedBad(t, m, "deadbeef04"); !mainBad || !queueBad {
		t.Fatal("an entry that was NOT listed lost its Bad flag")
	}
	if h, _ := m.storage.GetEntryHealth(other.GetFolder()); h == nil {
		t.Fatal("an entry that was NOT listed lost its health record")
	}

	again, err := m.ClearBadEntries([]string{"deadbeef03"}, false)
	if err != nil {
		t.Fatalf("second ClearBadEntries: %v", err)
	}
	if got := again.Results[0].Action; got != ClearBadNotBad {
		t.Fatalf("second run action = %q, want %q (idempotent)", got, ClearBadNotBad)
	}
}

func TestClearBadRefusesAnEmptyOrOversizedList(t *testing.T) {
	m := newActionLifecycleFixture(t, 0)
	for _, list := range [][]string{nil, {}, {""}} {
		if _, err := m.ClearBadEntries(list, false); !errors.Is(err, ErrClearBadEmpty) {
			t.Fatalf("list %q: err = %v, want ErrClearBadEmpty; there is no clear-all", list, err)
		}
	}
	if _, err := m.ClearBadEntries(make([]string, MaxClearBadBatch+1), false); !errors.Is(err, ErrClearBadTooMany) {
		t.Fatalf("oversized list: err = %v, want ErrClearBadTooMany", err)
	}
}

// condemnedNZBFixture reads an imported file while its articles answer 430, then
// brings the articles back: the entry, its queue row, the NZB metadata and the
// in-memory failure all hold a verdict that is no longer true.
func condemnedNZBFixture(t *testing.T, name string) (*Manager, *usenet.Usenet, string) {
	t.Helper()
	m, _, u, server, _ := newLiveNZBFixture(t, name)
	hash := "nzb-" + name
	entry, err := m.storage.Get(hash)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	entry.State = storage.EntryStatePausedUP
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	queued := *entry
	if err := m.storage.AddQueue(&queued); err != nil {
		t.Fatalf("AddQueue: %v", err)
	}

	server.mode.Store(newsStatMissing)
	readErr := u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard)
	if !nntp.IsArticleNotFoundError(readErr) {
		t.Fatalf("read error = %v, want a missing article", readErr)
	}
	if err := m.markUsenetStreamFailure(hash, "movie.mkv", readErr, true); err != nil {
		t.Fatalf("markUsenetStreamFailure: %v", err)
	}
	server.mode.Store(newsAlive)
	if nzb, err := u.NZBStorage().GetNZB(hash); err != nil || !nzb.Files[0].IsDeleted {
		t.Fatalf("fixture: the file is not marked dead (%v)", err)
	}
	if err := u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard); err == nil {
		t.Fatal("fixture: the mark does not refuse a read")
	}
	return m, u, hash
}

func clearOne(t *testing.T, m *Manager, hash string, dryRun bool) ClearBadResult {
	t.Helper()
	report, err := m.ClearBadEntries([]string{hash}, dryRun)
	if err != nil {
		t.Fatalf("ClearBadEntries: %v", err)
	}
	return report.Results[0]
}

func requireMarkedFile(t *testing.T, r ClearBadResult) {
	t.Helper()
	if r.Usenet == nil || !r.Usenet.Failed || r.Usenet.FailMessage == "" ||
		len(r.Usenet.Files) != 1 || r.Usenet.Files[0].Name != "movie.mkv" {
		t.Fatalf("usenet state = %+v, want the failed NZB and its one marked file", r.Usenet)
	}
}

func TestClearBadDryRunReportsUsenetMarksAndWritesNothing(t *testing.T) {
	m, u, hash := condemnedNZBFixture(t, "clear-dry")

	r := clearOne(t, m, hash, true)
	if r.Action != ClearBadWouldClear {
		t.Fatalf("action = %q (%s), want %q", r.Action, r.Error, ClearBadWouldClear)
	}
	requireMarkedFile(t, r)

	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatalf("GetNZB: %v", err)
	}
	if !nzb.IsBad || nzb.Status != usenet.NZBStatusFailed || nzb.FailMessage == "" || !nzb.Files[0].IsDeleted {
		t.Fatalf("a DRY RUN changed the NZB metadata: %+v", nzb)
	}
	if mainBad, queueBad := storedBad(t, m, hash); !mainBad || !queueBad {
		t.Fatalf("a DRY RUN cleared Bad (main=%t queue=%t)", mainBad, queueBad)
	}
	if err := u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard); err == nil {
		t.Fatal("a DRY RUN made the file readable")
	}
}

func TestClearBadMakesAUsenetEntryReadableAgain(t *testing.T) {
	m, u, hash := condemnedNZBFixture(t, "clear-real")

	r := clearOne(t, m, hash, false)
	if r.Action != ClearBadCleared || r.Error != "" {
		t.Fatalf("result = %+v, want cleared", r)
	}
	requireMarkedFile(t, r)

	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatalf("GetNZB: %v", err)
	}
	if nzb.IsBad || nzb.Status != usenet.NZBStatusCompleted || nzb.FailMessage != "" || nzb.Files[0].IsDeleted {
		t.Fatalf("failure state survived in the NZB metadata: %+v", nzb)
	}
	if err := u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard); err != nil {
		t.Fatalf("the cleared file still cannot be read: %v", err)
	}
	if mainBad, queueBad := storedBad(t, m, hash); mainBad || queueBad {
		t.Fatalf("Bad survived (main=%t queue=%t)", mainBad, queueBad)
	}

	main, _ := m.storage.Get(hash)
	queued, _ := m.storage.GetQueued(hash)
	for row, entry := range map[string]*storage.Entry{"main": main, "queue": queued} {
		if entry.State != storage.EntryStatePausedUP || entry.LastError != "" {
			t.Errorf("%s row still says state=%s error=%q", row, entry.State, entry.LastError)
		}
		if m.isRevivableErrorEntry(entry, false) {
			t.Errorf("%s row would be retried as a failed download", row)
		}
	}

	if again := clearOne(t, m, hash, false); again.Action != ClearBadNotBad || again.Usenet != nil {
		t.Fatalf("second run = %+v, want %q (idempotent)", again, ClearBadNotBad)
	}
}

// The file mark refuses every read on its own, so an entry whose Bad flag was
// already cleared is still in need of clearing.
func TestClearBadSeesUsenetMarksWithoutTheEntryFlag(t *testing.T) {
	m, u, hash := condemnedNZBFixture(t, "clear-marks")
	unflag := func(entry *storage.Entry) (bool, error) { entry.Bad = false; return true, nil }
	if _, _, err := m.storage.MutateEntryIfPresent(hash, unflag); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.storage.MutateQueuedIfPresent(hash, unflag); err != nil {
		t.Fatal(err)
	}

	r := clearOne(t, m, hash, false)
	if r.Action != ClearBadCleared {
		t.Fatalf("action = %q, want %q", r.Action, ClearBadCleared)
	}
	requireMarkedFile(t, r)
	if err := u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard); err != nil {
		t.Fatalf("the cleared file still cannot be read: %v", err)
	}
}

// When the NZB cannot be cleared the entry keeps its flag: clearing half would
// report success on an entry that still refuses every read.
func TestClearBadKeepsTheFlagWhenTheNZBCannotBeCleared(t *testing.T) {
	m, u, hash := condemnedNZBFixture(t, "clear-refused")
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	nzb.Files[0].Segments = nil
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}

	r := clearOne(t, m, hash, false)
	if r.Action != ClearBadError || r.Error == "" {
		t.Fatalf("result = %+v, want an error", r)
	}
	if mainBad, queueBad := storedBad(t, m, hash); !mainBad || !queueBad {
		t.Fatalf("Bad was cleared (main=%t queue=%t) although the NZB was not", mainBad, queueBad)
	}
}

func TestClearBadSaysWhenTheNZBIsMissing(t *testing.T) {
	m, u, hash := condemnedNZBFixture(t, "clear-missing")
	if err := u.NZBStorage().DeleteNZB(hash); err != nil {
		t.Fatal(err)
	}
	if r := clearOne(t, m, hash, false); r.Action != ClearBadCleared || r.Error == "" || r.Usenet != nil {
		t.Fatalf("result = %+v, want cleared with a note that the NZB is missing", r)
	}
}
