package manager

import (
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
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
