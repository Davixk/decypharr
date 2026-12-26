package manager

import (
	"context"
	"io"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// newTwoDiscFixture is newLiveNZBFixture with a second movie.mkv, from another
// folder of the archive. The first one's only article is missing.
func newTwoDiscFixture(t *testing.T, name string) (*Manager, *Repair, *usenet.Usenet, *fakeNewsServer, string) {
	t.Helper()
	m, r, u, server, _ := newLiveNZBFixture(t, name)
	hash := "nzb-" + name
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	second := nzb.Files[0]
	second.Segments = []storage.NZBSegment{{Number: 1, MessageID: hash + "@disc2", Bytes: 4096, EndOffset: 4095}}
	nzb.Files[0].InternalPath, second.InternalPath = "disc1/movie.mkv", "disc2/movie.mkv"
	nzb.Files = append(nzb.Files, second)
	nzb.TotalSize = 2 * 4096
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	server.missingID = hash + "@seg"
	u.SetDeadContentHandler(m.onUsenetDeadContent)
	return m, r, u, server, hash
}

func deadFlags(t *testing.T, u *usenet.Usenet, hash string) [2]bool {
	t.Helper()
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	return [2]bool{nzb.Files[0].IsDeleted, nzb.Files[1].IsDeleted}
}

// importTwoDiscs completes the fixture's NZB as a new import: the entry has no
// rows yet.
func importTwoDiscs(t *testing.T, m *Manager, u *usenet.Usenet, hash string) *storage.Entry {
	t.Helper()
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := m.storage.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	entry.Files, entry.NZBGeneration, entry.State = nil, nzb.Generation, storage.EntryStatePausedUP
	rebuildNZBCompletionFiles(entry, nzb)
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	return entry
}

func fileKeys(entry *storage.Entry) []string {
	return slices.Sorted(maps.Keys(entry.Files))
}

var twoDiscKeys = []string{"disc1 - movie.mkv", "disc2 - movie.mkv"}

func TestANewImportListsEveryNamesake(t *testing.T) {
	m, r, u, _, hash := newTwoDiscFixture(t, "two-discs")
	entry := importTwoDiscs(t, m, u, hash)
	if got := fileKeys(entry); !slices.Equal(got, twoDiscKeys) {
		t.Fatalf("entry rows = %q, want %q", got, twoDiscKeys)
	}
	for key, file := range entry.Files {
		if file.Name != key {
			t.Errorf("row %q shows the name %q", key, file.Name)
		}
	}

	for range 2 {
		if err := readEpisode(t, m, hash, twoDiscKeys[0]); !customerror.IsContentPermanentlyGone(err) {
			t.Fatalf("read of the dead file = %v, want permanently gone", err)
		}
		if err := readEpisode(t, m, hash, twoDiscKeys[1]); err != nil {
			t.Fatalf("read of the live file = %v", err)
		}
	}
	if got := deadFlags(t, u, hash); got != [2]bool{true, false} {
		t.Fatalf("marked dead = %v, want only the first file", got)
	}

	// The read and the sweep must note their sightings under one key, or the
	// second look never confirms the first.
	deadKey := storage.DeadObservationKey(hash, twoDiscKeys[0])
	requireOnlySighting := func(when string, h *storage.EntryHealth) {
		t.Helper()
		if _, ok := h.DeadObservations[deadKey]; !ok || len(h.DeadObservations) != 1 {
			t.Errorf("sightings after the %s = %v, want only %q", when, h.DeadObservations, deadKey)
		}
	}
	h, err := m.storage.GetEntryHealth("two-discs")
	if err != nil {
		t.Fatal(err)
	}
	requireOnlySighting("read", h)
	h = probeByName(t, m, r, "two-discs")
	requireOnlySighting("sweep", h)
	if h.BrokenCount != 1 || h.FileCount != 2 {
		t.Errorf("sweep found %d of %d broken, want 1 of 2", h.BrokenCount, h.FileCount)
	}
}

// An entry from before FileIDs keeps its one row for the shared name: a library
// symlink may point at it. The row goes on meaning the first file, and once that
// is dead the path errors instead of serving the other file's bytes.
func TestAnExistingSharedRowStaysPutAndNeverSwitchesFiles(t *testing.T) {
	m, r, u, _, hash := newTwoDiscFixture(t, "old-two-discs")
	for range 3 {
		if err := readEpisode(t, m, hash, "movie.mkv"); !customerror.IsContentPermanentlyGone(err) {
			t.Fatalf("read = %v, want permanently gone and never the other file", err)
		}
	}
	if got := deadFlags(t, u, hash); got != [2]bool{true, false} {
		t.Fatalf("marked dead = %v, want only the first file", got)
	}
	if h := probeByName(t, m, r, "old-two-discs"); h.Status != storage.HealthBroken {
		t.Errorf("health = %s/%s, want broken: the file behind the path is dead", h.Status, h.FailureReason)
	}

	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := m.storage.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	nzb.Files[0].Size, nzb.Files[1].Size = 10, 20
	rebuildNZBCompletionFiles(entry, nzb)
	if got := fileKeys(entry); !slices.Equal(got, []string{"movie.mkv"}) || entry.Files["movie.mkv"].Size != 10 {
		t.Errorf("rows after completing again = %q, want the shared name with the first file's size", got)
	}
}

func TestCompletingANewImportAgainKeepsItsRows(t *testing.T) {
	m, _, u, _, hash := newTwoDiscFixture(t, "again")
	entry := importTwoDiscs(t, m, u, hash)
	entry.Files[twoDiscKeys[1]].Path = "durable/path"
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	rebuildNZBCompletionFiles(entry, nzb)
	if got := fileKeys(entry); !slices.Equal(got, twoDiscKeys) || entry.Files[twoDiscKeys[1]].Path != "durable/path" {
		t.Errorf("rows = %q, second %+v; want both rows with their state", got, entry.Files[twoDiscKeys[1]])
	}
}

// Another reader marks the file dead while a download of it is under way. The
// download's own failure is about that same file, not the live namesake.
func TestADownloadFailureMarksTheFileItDownloaded(t *testing.T) {
	_, _, u, server, hash := newTwoDiscFixture(t, "two-downloads")
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	server.onCommand = func() {
		once.Do(func() {
			marked := *nzb
			marked.Files = append([]storage.NZBFile(nil), nzb.Files...)
			marked.Files[0].IsDeleted = true
			if err := u.NZBStorage().AddNZB(&marked); err != nil {
				t.Errorf("AddNZB: %v", err)
			}
		})
	}
	if err := u.DownloadForGeneration(context.Background(), hash, nzb.Generation, "movie.mkv", io.Discard, nil); err == nil {
		t.Fatal("the download of the dead file succeeded")
	}
	if got := deadFlags(t, u, hash); got != [2]bool{true, false} {
		t.Fatalf("marked dead = %v, want only the file that was downloaded", got)
	}
}

// The recheck that may confirm a deletion must ask about the marked file, and
// must not take a live namesake's answer for it.
func TestRecheckAsksAboutTheMarkedFile(t *testing.T) {
	m, _, u, _, hash := newTwoDiscFixture(t, "two-marks")
	importTwoDiscs(t, m, u, hash)
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	nzb.IsBad, nzb.Status = true, usenet.NZBStatusFailed
	nzb.Files[0].IsDeleted, nzb.Files[1].IsDeleted = true, true
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	recheck := func(key string) error {
		_, err := u.RecheckFailedFile(context.Background(), hash, key, repairProbeReadBytes, repairProbeSamplePoints, repairProbeReadTimeout)
		return err
	}
	if err := recheck(twoDiscKeys[0]); err == nil || !isDeadContentVerdict(err) {
		t.Errorf("recheck of the dead file = %v, want a dead verdict", err)
	}
	if err := recheck(twoDiscKeys[1]); err != nil {
		t.Errorf("recheck of the wrongly marked file = %v, want the mark contradicted", err)
	}
}

func TestEachRowDescribesItsOwnFile(t *testing.T) {
	metadata := &storage.NZB{ID: "rows", Generation: "g1", Files: []storage.NZBFile{
		{Name: "movie.mkv", InternalPath: "disc1/movie.mkv", Size: 10},
		{Name: "movie.mkv", InternalPath: "disc2/movie.mkv", Size: 20},
		{Name: "extra.mkv", InternalPath: "disc2/extra.mkv", Size: 30},
	}}
	for name, rows := range map[string]map[string]*storage.File{
		"new import":     nil,
		"existing entry": {"movie.mkv": {Name: "movie.mkv"}, "extra.mkv": {Name: "extra.mkv"}},
	} {
		want := map[string]int64{twoDiscKeys[0]: 10, twoDiscKeys[1]: 20, "extra.mkv": 30}
		if rows != nil {
			want = map[string]int64{"movie.mkv": 10, "extra.mkv": 30}
		}
		entry := &storage.Entry{InfoHash: "rows", NZBGeneration: "g1", Files: rows}
		rebuildNZBCompletionFiles(entry, metadata)
		got := map[string]int64{}
		for key, file := range entry.Files {
			got[key] = file.Size
		}
		if !maps.Equal(got, want) {
			t.Errorf("%s: completed sizes = %v, want %v", name, got, want)
		}
		if sizes, err := normalizedNZBEntrySizes(entry, metadata); err != nil || !maps.Equal(sizes, want) {
			t.Errorf("%s: normalized sizes = %v, %v; want %v", name, sizes, err, want)
		}
	}
}
