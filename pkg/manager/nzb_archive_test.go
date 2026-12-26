package manager

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func archivedNZB(t *testing.T, id string) []byte {
	t.Helper()
	document, err := usenet.ReadNZBFile(filepath.Join(config.GetMainPath(), "usenet", "nzb-archive", id+".nzb.zst"))
	if err != nil {
		t.Fatal(err)
	}
	return document
}

// Only a repair that stays replaces the archived NZB.
func TestReparseNZBsArchivesWhatItWasGiven(t *testing.T) {
	m, entry, original, _ := newReparseFixture(t)
	id := entry.InfoHash
	given := append(bytes.Clone(original), "<!-- given to the repair -->"...)
	run := func(dryRun bool, document []byte, want string) {
		t.Helper()
		report, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{id}, DryRun: dryRun, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}})
		if err != nil || report.Counts[want] != 1 {
			t.Fatalf("report: %+v, %v, want %s", report, err, want)
		}
		if report.Results[0].Document != nil {
			t.Error("the report holds the NZB")
		}
	}
	kept := func(after string) {
		t.Helper()
		if !bytes.Equal(archivedNZB(t, id), original) {
			t.Fatalf("%s replaced the archived NZB", after)
		}
	}
	kept("the import")

	run(true, given, usenet.ReparseWouldRepair)
	kept("a dry run")

	run(false, []byte("not an NZB"), usenet.ReparseParseError)
	kept("a failed parse")

	// An article that the given NZB lacks makes it a different post.
	setFirstArticle := func(messageID string) (previous string) {
		t.Helper()
		nzb, err := m.usenet.GetNZB(id)
		if err != nil {
			t.Fatal(err)
		}
		previous, nzb.Files[0].Segments[0].MessageID = nzb.Files[0].Segments[0].MessageID, messageID
		if err := m.usenet.NZBStorage().AddNZB(nzb); err != nil {
			t.Fatal(err)
		}
		return previous
	}
	first := setFirstArticle("other@post")
	run(false, given, usenet.ReparseConflict)
	kept("a refused repair")
	setFirstArticle(first)

	m.reparseTestHook = func(string) error { return errors.New("disk full") }
	run(false, given, ReparseError)
	kept("a repair that was undone")
	m.reparseTestHook = nil

	run(false, given, usenet.ReparseRepaired)
	if !bytes.Equal(archivedNZB(t, id), given) {
		t.Fatal("the repair did not archive the NZB it was given")
	}
}

func TestDeleteEntryDeletesTheArchivedNZB(t *testing.T) {
	m, entry, _, _ := newReparseFixture(t)
	m.queue = newQueue(m.storage, "")
	m.config = config.Get()
	archive := filepath.Join(config.GetMainPath(), "usenet", "nzb-archive", "*")
	files := func() []string {
		t.Helper()
		found, err := filepath.Glob(archive)
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	// An arr drops its queue row after every import. The entry stays.
	if err := m.queue.Delete(entry.InfoHash, nil); err != nil {
		t.Fatal(err)
	}
	if found := files(); len(found) != 1 {
		t.Fatalf("the archive holds %q after a queue delete", found)
	}
	if err := m.DeleteEntry(entry.InfoHash, true); err != nil {
		t.Fatal(err)
	}
	if _, err := m.storage.Get(entry.InfoHash); err == nil {
		t.Fatal("the entry is still there")
	}
	if found := files(); len(found) != 0 {
		t.Errorf("left behind: %q", found)
	}
}
