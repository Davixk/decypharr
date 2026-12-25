package manager

import (
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// breakQueueReads points the queue at a closed store and leaves the manager's
// main store readable, so only the queue read can fail.
func breakQueueReads(t *testing.T, m *Manager) {
	t.Helper()
	closed, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	if err := closed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m.queue.storage = closed
}

func TestListFilterReportsAnUnreadableQueue(t *testing.T) {
	m, _ := newStallPruneFixture(t)
	breakQueueReads(t, m)
	entries, err := m.queue.ListFilter("", config.ProtocolAll, "", nil, "added_on", false)
	if err == nil {
		t.Fatalf("ListFilter = %d entries and no error; an unreadable queue is not an empty one", len(entries))
	}
}

// Without the queue's claims every healthy in-flight download looks unclaimed on
// the provider, so neither report may be built from a queue it could not read.
func TestUnreadableQueueNeverManufacturesOrphans(t *testing.T) {
	m, _ := newStallPruneFixture(t)
	hash := strings.Repeat("c", 40)
	entry := seedStalledQueueEntry(t, m, hash)
	remote := []*debridTypes.Torrent{orphanRow(entry.Providers["prov"].ID, hash, "downloading", longAgo())}
	breakQueueReads(t, m)

	if orphans, err := m.findProviderOrphans("prov", remote, time.Now()); err == nil || len(orphans) != 0 {
		t.Errorf("findProviderOrphans = (%d orphans, %v), want an error and none", len(orphans), err)
	}
	if _, err := m.ProviderDumpReport(); err == nil {
		t.Error("ProviderDumpReport built its claim index without the queue")
	}
}

// Rows still downloading have no completion time; sorting on it used to panic.
func TestListFilterSortsRowsThatHaveNotCompleted(t *testing.T) {
	m, _ := newStallPruneFixture(t)
	early, late := time.Unix(1_700_000_000, 0), time.Unix(1_700_000_500, 0)
	for hash, completed := range map[string]*time.Time{"a": nil, "b": &early, "c": nil, "d": &late} {
		entry := seedStalledQueueEntry(t, m, strings.Repeat(hash, 40))
		if _, err := m.queue.Mutate(entry.InfoHash, func(current *storage.Entry) bool {
			current.CompletedAt = completed
			return true
		}); err != nil {
			t.Fatalf("Mutate: %v", err)
		}
	}
	entries, err := m.queue.ListFilter("", config.ProtocolAll, "", nil, "completed", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 || entries[0].InfoHash[:1] != "d" || entries[1].InfoHash[:1] != "b" {
		t.Fatalf("order = %v, want the newest completion first and unfinished rows last", entries)
	}
}
