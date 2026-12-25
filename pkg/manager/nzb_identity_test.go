package manager

import (
	"context"
	"io"
	"sync"
	"testing"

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

func TestADeadFileLeavesItsNamesakeServableAndHealthy(t *testing.T) {
	m, r, u, _, hash := newTwoDiscFixture(t, "two-discs")
	read := func() error {
		return u.Stream(context.Background(), hash, "movie.mkv", 0, 4095, io.Discard)
	}

	if err := read(); err == nil {
		t.Fatal("the read of the dead file succeeded")
	}
	if got := deadFlags(t, u, hash); got != [2]bool{true, false} {
		t.Fatalf("marked dead = %v, want only the first file", got)
	}

	for range 2 {
		if err := read(); err != nil {
			t.Fatalf("the live namesake cannot be read: %v", err)
		}
	}
	if h := probeByName(t, m, r, "two-discs"); h.Status != storage.HealthHealthy {
		t.Fatalf("health = %s/%s, want healthy: the name still has a live file", h.Status, h.FailureReason)
	}
	if got := deadFlags(t, u, hash); got != [2]bool{true, false} {
		t.Fatalf("marked dead after the probe = %v, want only the first file", got)
	}
	if err := u.CheckFile(context.Background(), hash, "movie.mkv"); err != nil {
		t.Fatalf("CheckFile: %v", err)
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

// With every namesake marked, the recheck that may confirm a deletion must ask
// about each: a mark on a file that reads fine is a wrong mark.
func TestRecheckAsksAboutEveryNamesake(t *testing.T) {
	m, r, u, server, hash := newTwoDiscFixture(t, "two-marks")
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	nzb.IsBad, nzb.Status = true, usenet.NZBStatusFailed
	nzb.Files[0].IsDeleted, nzb.Files[1].IsDeleted = true, true
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}

	if h := probeByName(t, m, r, "two-marks"); h.Status == storage.HealthBroken || h.FailureReason != reasonUsenetMarkContradicted {
		t.Fatalf("health = %s/%s, want the mark contradicted by the second file", h.Status, h.FailureReason)
	}

	server.mode.Store(newsStatMissing)
	if h := probeByName(t, m, r, "two-marks"); h.Status != storage.HealthBroken {
		t.Fatalf("health = %s/%s with both files gone, want broken", h.Status, h.FailureReason)
	}
}

// The entry holds one row per name. It must describe the file that name serves.
func TestTheEntryRowDescribesTheFileItServes(t *testing.T) {
	metadata := &storage.NZB{ID: "rows", Generation: "g1", Files: []storage.NZBFile{
		{Name: "movie.mkv", InternalPath: "disc1/movie.mkv", Size: 10},
		{Name: "movie.mkv", InternalPath: "disc2/movie.mkv", Size: 20},
	}}
	entry := &storage.Entry{InfoHash: "rows", NZBGeneration: "g1"}
	rebuildNZBCompletionFiles(entry, metadata)
	if got := entry.Files["movie.mkv"].Size; got != 10 {
		t.Errorf("completed row size = %d, want the served file's 10", got)
	}
	sizes, err := normalizedNZBEntrySizes(entry, metadata)
	if err != nil || sizes["movie.mkv"] != 10 {
		t.Errorf("normalized size = %v, %v; want 10", sizes, err)
	}

	metadata.Files[0].IsDeleted = true
	if sizes, err := normalizedNZBEntrySizes(entry, metadata); err != nil || sizes["movie.mkv"] != 20 {
		t.Errorf("normalized size after the first file died = %v, %v; want 20", sizes, err)
	}
}
