package manager

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func archivedNZBPath(id string) string {
	return filepath.Join(config.GetMainPath(), "usenet", "nzb-archive", id+".nzb.zst")
}

func archivedNZB(t *testing.T, id string) []byte {
	t.Helper()
	document, err := usenet.ReadNZBFile(archivedNZBPath(id))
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
	run := func(dryRun bool, document []byte, want, wantArchived string) {
		t.Helper()
		report, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{id}, DryRun: dryRun, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}})
		if err != nil || report.Counts[want] != 1 {
			t.Fatalf("report: %+v, %v, want %s", report, err, want)
		}
		if report.Results[0].Document != nil {
			t.Error("the report holds the NZB")
		}
		if got := report.Results[0].Archived; got != wantArchived {
			t.Errorf("%s: archived = %q, want %q", want, got, wantArchived)
		}
	}
	kept := func(after string) {
		t.Helper()
		if !bytes.Equal(archivedNZB(t, id), original) {
			t.Fatalf("%s replaced the archived NZB", after)
		}
	}
	kept("the import")

	run(true, given, usenet.ReparseWouldRepair, usenet.NZBArchivedKept)
	kept("a dry run")

	run(false, []byte("not an NZB"), usenet.ReparseParseError, usenet.NZBArchivedKept)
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
	run(false, given, usenet.ReparseConflict, usenet.NZBArchivedKept)
	kept("a refused repair")
	setFirstArticle(first)

	m.reparseTestHook = func(string) error { return errors.New("disk full") }
	run(false, given, ReparseError, usenet.NZBArchivedKept)
	kept("a repair that was undone")
	m.reparseTestHook = nil

	run(false, given, usenet.ReparseRepaired, usenet.NZBArchivedNew)
	if !bytes.Equal(archivedNZB(t, id), given) {
		t.Fatal("the repair did not archive the NZB it was given")
	}

	// Nothing is left to repair, but an entry can still lack its NZB.
	run(false, original, usenet.ReparseUnchanged, usenet.NZBArchivedKept)
	if !bytes.Equal(archivedNZB(t, id), given) {
		t.Fatal("an unchanged entry replaced its archived NZB")
	}
	if err := os.Remove(archivedNZBPath(id)); err != nil {
		t.Fatal(err)
	}
	run(true, original, usenet.ReparseUnchanged, usenet.NZBArchivedNone)
	run(false, original, usenet.ReparseUnchanged, usenet.NZBArchivedNew)
	kept("filling the archive")
}

// A repair from the stored map has no NZB to archive.
func TestReparseNZBsFromTheStoredMapArchivesNothing(t *testing.T) {
	for want, keep := range map[string]bool{usenet.NZBArchivedKept: true, usenet.NZBArchivedNone: false} {
		t.Run(want, func(t *testing.T) {
			m, entry, _, _ := newReparseFixture(t)
			path := archivedNZBPath(entry.InfoHash)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !keep {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			for _, action := range []string{usenet.ReparseRepaired, usenet.ReparseUnchanged} {
				report, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{entry.InfoHash}, Source: usenet.ReparseSourceStored})
				if err != nil || report.Counts[action] != 1 {
					t.Fatalf("report: %+v, %v, want %s", report, err, action)
				}
				if got := report.Results[0].Archived; got != want {
					t.Errorf("%s: archived = %q, want %q", action, got, want)
				}
				after, err := os.ReadFile(path)
				if keep && (err != nil || !bytes.Equal(after, before)) {
					t.Fatalf("%s: the archived NZB changed (%d bytes, %d before, %v)", action, len(after), len(before), err)
				}
				if !keep && !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s: something was archived: %d bytes, %v", action, len(after), err)
				}
			}
		})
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
