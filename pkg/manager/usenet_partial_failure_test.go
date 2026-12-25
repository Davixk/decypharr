package manager

import (
	"context"
	"io"
	"regexp"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

var packEpisodes = []string{"S01E01.mkv", "S01E02.mkv", "S01E03.mkv"}

// newPackFixture is an imported three-episode pack, in the main store and the
// queue, visible through a custom folder. Only the first episode's article is
// missing on the news server.
func newPackFixture(t *testing.T, name string) (*Manager, *usenet.Usenet, *fakeNewsServer, string) {
	t.Helper()
	m, _, u, server, _ := newLiveNZBFixture(t, name)
	m.queue = newQueue(m.storage, "")
	m.customFolders = &CustomFolders{
		folders: []string{"shows"},
		filters: map[string][]directoryFilter{"shows": {{filterType: filterByRegex, regex: regexp.MustCompile(".*")}}},
	}
	u.SetDeadContentHandler(m.onUsenetDeadContent)
	hash := "nzb-" + name

	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := m.storage.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	template := nzb.Files[0]
	nzb.Files, nzb.Status, nzb.TotalSize = nil, usenet.NZBStatusCompleted, 0
	entry.Files = map[string]*storage.File{}
	for _, episode := range packEpisodes {
		file := template
		file.Name = episode
		file.Segments = []storage.NZBSegment{{Number: 1, MessageID: hash + "@" + episode, Bytes: 4096, EndOffset: 4095}}
		nzb.Files = append(nzb.Files, file)
		nzb.TotalSize += file.Size
		entry.Files[episode] = &storage.File{Name: episode, InfoHash: hash, Size: 4096, AddedOn: entry.AddedOn}
	}
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	entry.State, entry.NZBGeneration = storage.EntryStatePausedUP, nzb.Generation
	entry.Size, entry.Bytes = nzb.TotalSize, nzb.TotalSize
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	queued := *entry
	if err := m.storage.AddQueue(&queued); err != nil {
		t.Fatal(err)
	}
	server.missingID = hash + "@" + packEpisodes[0]
	return m, u, server, hash
}

func readEpisode(t *testing.T, m *Manager, hash, episode string) error {
	t.Helper()
	entry, err := m.storage.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	return m.Stream(context.Background(), entry, episode, 0, -1, false, io.Discard, nil, "test")
}

func packRows(t *testing.T, m *Manager, hash string) map[string]*storage.Entry {
	t.Helper()
	main, err := m.storage.Get(hash)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := m.storage.GetQueued(hash)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*storage.Entry{"main": main, "queue": queued}
}

func requirePackIntact(t *testing.T, m *Manager, hash string) {
	t.Helper()
	for row, entry := range packRows(t, m, hash) {
		if entry.Bad || entry.State != storage.EntryStatePausedUP || entry.LastError != "" || entry.ErrorCount != 0 {
			t.Errorf("%s row = bad %t, state %s, error %q (%d); one dead episode condemned the pack",
				row, entry.Bad, entry.State, entry.LastError, entry.ErrorCount)
		}
		if m.isRevivableErrorEntry(entry, true) {
			t.Errorf("%s row would be retried as a failed download", row)
		}
	}
	// SABnzbd's failed history, "delete all failed" and the revival sweep all
	// read this list.
	if failed, err := m.queue.ListFilter("", config.ProtocolNZB, storage.EntryStateError, nil, "added_on", false); err != nil || len(failed) != 0 {
		t.Error("the arr would be told that the download failed")
	}
	if shown := m.getCustomFolderChildren("shows"); len(shown) != 1 {
		t.Errorf("custom folder shows %d entries, want the pack", len(shown))
	}
}

func TestOneDeadEpisodeLeavesThePackServing(t *testing.T) {
	m, u, _, hash := newPackFixture(t, "pack-one-dead")

	for range 2 { // the first read finds it dead, the second is refused by the mark
		if err := readEpisode(t, m, hash, packEpisodes[0]); !customerror.IsContentPermanentlyGone(err) {
			t.Fatalf("read of the dead episode = %v, want permanently gone", err)
		}
	}
	requirePackIntact(t, m, hash)
	for _, episode := range packEpisodes[1:] {
		if err := readEpisode(t, m, hash, episode); err != nil {
			t.Errorf("%s does not play: %v", episode, err)
		}
	}

	// A directory listing prepares every file and drops only the dead one.
	infos := make([]FileInfo, len(packEpisodes))
	for i, episode := range packEpisodes {
		infos[i] = FileInfo{name: episode, infohash: hash}
	}
	_, errs := m.PrepareFileInfos(infos)
	if errs[0] == nil || errs[1] != nil || errs[2] != nil {
		t.Errorf("listing errors = %v, want only the dead episode", errs)
	}
	requirePackIntact(t, m, hash)

	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	if nzb.IsBad || nzb.Status != usenet.NZBStatusCompleted || nzb.FailMessage == "" {
		t.Errorf("NZB = bad %t, status %s, message %q; want completed, with the evidence kept", nzb.IsBad, nzb.Status, nzb.FailMessage)
	}
	if !nzb.Files[0].IsDeleted || nzb.Files[1].IsDeleted || nzb.Files[2].IsDeleted {
		t.Error("the file marks do not say that exactly the first episode is dead")
	}
}

func TestThePackIsBadOnceEveryEpisodeIsDead(t *testing.T) {
	m, u, server, hash := newPackFixture(t, "pack-all-dead")
	server.mode.Store(newsStatMissing)

	for _, episode := range packEpisodes[:2] {
		if err := readEpisode(t, m, hash, episode); err == nil {
			t.Fatalf("read of %s succeeded", episode)
		}
		requirePackIntact(t, m, hash)
	}
	if err := readEpisode(t, m, hash, packEpisodes[2]); err == nil {
		t.Fatal("read of the last episode succeeded")
	}

	for row, entry := range packRows(t, m, hash) {
		if !entry.Bad || entry.State != storage.EntryStateError || entry.LastError == "" {
			t.Errorf("%s row = bad %t, state %s, error %q; want bad and errored", row, entry.Bad, entry.State, entry.LastError)
		}
	}
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	if !nzb.IsBad || nzb.Status != usenet.NZBStatusFailed {
		t.Errorf("NZB = bad %t, status %s; want bad and failed", nzb.IsBad, nzb.Status)
	}
}

// Older versions marked the whole NZB failed on its first dead file. Boot
// restore and the queue processor turn a failed NZB into a failed entry.
func TestAPartlyDeadNZBFromAnOlderVersionDoesNotFailItsEntry(t *testing.T) {
	m, u, _, hash := newPackFixture(t, "pack-legacy")
	nzb, err := u.NZBStorage().GetNZB(hash)
	if err != nil {
		t.Fatal(err)
	}
	nzb.IsBad, nzb.Status, nzb.FailMessage = true, usenet.NZBStatusFailed, "430"
	nzb.Files[0].IsDeleted = true
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}

	entry := packRows(t, m, hash)["queue"]
	job, rebuild, err := m.restoredActiveNZBJob(entry)
	if err != nil || rebuild || job == nil || !job.ResumeExisting {
		t.Fatalf("boot restore = %+v, rebuild %t, %v; want the finished NZB resumed", job, rebuild, err)
	}
	if err := readEpisode(t, m, hash, packEpisodes[1]); err != nil {
		t.Errorf("a live episode does not play: %v", err)
	}
	requirePackIntact(t, m, hash)
}
