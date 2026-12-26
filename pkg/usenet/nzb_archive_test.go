package usenet

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// archived returns the archived NZB of id, or nil when there is none.
func archived(t *testing.T, u *Usenet, id string) []byte {
	t.Helper()
	document, err := ReadNZBFile(filepath.Join(config.GetMainPath(), "usenet", "nzb-archive", id+".nzb.zst"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func directoryNames(t *testing.T, dir string) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestImportArchivesItsNZB(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	if !bytes.Equal(archived(t, p.u, p.id), p.document) {
		t.Fatal("the archive does not hold the NZB of the import")
	}
	if names := directoryNames(t, p.u.archive.dir); len(names) != 1 {
		t.Errorf("the archive holds %q", names)
	}
	if names := directoryNames(t, p.u.metadataDir); len(names) != 0 {
		t.Errorf("the import left its source: %q", names)
	}
	info, err := os.Stat(p.u.archive.path(p.id))
	if err != nil {
		t.Fatal(err)
	}
	if count, size, err := p.u.archive.size(); err != nil || count != 1 || size != info.Size() || size >= int64(len(p.document)) {
		t.Errorf("size = %d NZBs, %d bytes, %v, want 1 and %d", count, size, err, info.Size())
	}
}

func TestStartupLogsTheArchiveSize(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	var log bytes.Buffer
	p.u.logger = zerolog.New(&log)
	p.u.logNZBArchiveSize()
	if line := log.String(); !strings.Contains(line, `"count":1`) || !strings.Contains(line, `"bytes":`) || strings.Contains(line, `"bytes":0`) {
		t.Errorf("logged %s", line)
	}
}

func TestARefusedImportArchivesNothing(t *testing.T) {
	u, server := newNewsUsenet(t)
	nzb, err := addNZB(t, u, server.Post(1000, testutil.PostedFile{Name: "movie.mkv", Data: mediaFile("")}))
	if err == nil {
		t.Fatal("the import was accepted")
	}
	if archived(t, u, nzb.ID) != nil {
		t.Error("the NZB was archived")
	}
}

func TestReparseUsesTheArchivedNZB(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	p.document = nil
	if result := p.reparse(t, ReparseOptions{}, ReparseRepaired); result.Source != p.id+".nzb.zst" {
		t.Errorf("source = %q", result.Source)
	}
	if served := p.serve(t, "Release.mkv", 30014); !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x..., want the magic of an MKV", served[:8])
	}
}

func TestADamagedArchiveIsNoSource(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.document = nil
	data, err := os.ReadFile(p.u.archive.path(p.id))
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(p.u.archive.path(p.id), data, 0o644); err != nil {
		t.Fatal(err)
	}
	p.reparse(t, ReparseOptions{}, ReparseNoSource)
}

func TestDeletingAnEntryDeletesItsArchivedNZB(t *testing.T) {
	for name, remove := range map[string]func(p *importedPost, generation string) error{
		"current generation": func(p *importedPost, generation string) error { return p.u.DeleteForGeneration(p.id, generation) },
		"any generation":     func(p *importedPost, _ string) error { return p.u.Delete(p.id) },
		"metadata already gone": func(p *importedPost, generation string) error {
			return errors.Join(p.u.nzbStorage.DeleteNZB(p.id), p.u.DeleteForGeneration(p.id, generation))
		},
		"metadata already gone, any generation": func(p *importedPost, _ string) error {
			err := p.u.nzbStorage.DeleteNZB(p.id)
			if deleteErr := p.u.Delete(p.id); !errors.Is(deleteErr, ErrNZBNotFound) {
				return errors.Join(err, deleteErr, errors.New("want ErrNZBNotFound"))
			}
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := importPost(t, "7z-aes-tail", "secret")
			nzb, err := p.u.GetNZB(p.id)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.u.DeleteForGeneration(p.id, "another"); !errors.Is(err, ErrStaleNZBGeneration) {
				t.Fatalf("stale delete: %v", err)
			}
			if archived(t, p.u, p.id) == nil {
				t.Fatal("a refused delete took the archived NZB")
			}
			// What a crash in the middle of a write leaves.
			if err := os.WriteFile(p.u.archive.path(p.id)+".tmp", nil, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := remove(p, nzb.Generation); err != nil {
				t.Fatal(err)
			}
			if names := directoryNames(t, p.u.archive.dir); len(names) != 0 {
				t.Errorf("left behind: %q", names)
			}
		})
	}
}

// Everything that sweeps the sources of imports must leave the archive alone.
func TestImportCleanupKeepsTheArchivedNZB(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	processed := filepath.Join(p.u.metadataDir, p.id+".nzb.processed")
	if err := os.WriteFile(processed, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	removeNZBSourceArtifacts(strings.TrimSuffix(processed, ".processed"))
	p.u.removeGenerationSourceArtifacts(p.id, nzb.Generation)
	if _, err := p.u.CleanupOrphanedStagedNZBs(nil); err != nil {
		t.Fatal(err)
	}
	if pending, err := p.u.ClaimNewNZBs(); err != nil || len(pending) != 0 {
		t.Fatalf("claimed %v, %v", pending, err)
	}
	restarted, err := New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if _, err := os.Stat(processed); !os.IsNotExist(err) {
		t.Fatalf("the cleanup did not run: %v", err)
	}
	if !bytes.Equal(archived(t, p.u, p.id), p.document) {
		t.Error("the archived NZB is gone")
	}
}

func TestKeepNZBsOff(t *testing.T) {
	off := false
	p := importPostWith(t, "7z-aes-tail", "secret", func(cfg *config.Config) { cfg.Usenet.KeepNZBs = &off })
	p.storeOldEncryptedMap(t)
	result := p.reparse(t, ReparseOptions{}, ReparseRepaired)
	p.u.ArchiveReparsed(p.id, result)
	if _, err := os.Stat(p.u.archive.dir); !os.IsNotExist(err) {
		t.Errorf("something was written: %v", err)
	}
}

func TestAFailedArchiveWriteKeepsTheImport(t *testing.T) {
	// A file in place of the directory fails every write, for root too.
	p := importPostWith(t, "7z-aes-tail", "secret", func(*config.Config) {
		dir := filepath.Join(config.GetMainPath(), "usenet")
		if err := errors.Join(os.MkdirAll(dir, 0o755), os.WriteFile(filepath.Join(dir, "nzb-archive"), nil, 0o644)); err != nil {
			t.Fatal(err)
		}
	})
	// The import itself has passed. Once more, for its log and status.
	var log bytes.Buffer
	p.u.logger = zerolog.New(&log)
	nzb, groups, err := p.u.Parse(t.Context(), "Release.nzb", p.document, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatalf("the import failed: %v", err)
	}
	wantStatus(t, p.u, nzb.ID, NZBStatusCompleted)
	if !strings.Contains(log.String(), `"level":"warn"`) || !strings.Contains(log.String(), "Failed to archive the NZB of a completed import") {
		t.Errorf("no warning in %s", log.String())
	}
}

func TestArchiveReparsedNeedsARepairOfTheCurrentEntry(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	original := p.document
	p.document = append(bytes.Clone(original), "<!-- given to the repair -->"...)

	dry := p.reparse(t, ReparseOptions{DryRun: true}, ReparseWouldRepair)
	p.u.ArchiveReparsed(p.id, dry)
	if !bytes.Equal(archived(t, p.u, p.id), original) {
		t.Fatal("a dry run replaced the archived NZB")
	}

	result := p.reparse(t, ReparseOptions{}, ReparseRepaired)
	replaced := *result
	replaced.NZB = &storage.NZB{ID: p.id, Generation: "another"}
	p.u.ArchiveReparsed(p.id, &replaced)
	if !bytes.Equal(archived(t, p.u, p.id), original) {
		t.Fatal("the NZB was archived for another entry")
	}

	dir := p.u.archive.dir
	p.u.archive.dir = p.u.archive.path(p.id) // a file, so the write fails
	p.u.ArchiveReparsed(p.id, result)
	if p.u.archive.dir = dir; result.Archived != "" {
		t.Errorf("archived = %q after a failed write", result.Archived)
	}

	p.u.ArchiveReparsed(p.id, result)
	if !bytes.Equal(archived(t, p.u, p.id), p.document) {
		t.Fatal("the repair did not archive its NZB")
	}

	if err := p.u.Delete(p.id); err != nil {
		t.Fatal(err)
	}
	p.u.ArchiveReparsed(p.id, result)
	if archived(t, p.u, p.id) != nil {
		t.Error("the NZB of a deleted entry was archived")
	}
}

// Entries from before the archive get their NZB from a reparse that finds nothing wrong.
func TestReparseOfAnUnchangedEntryFillsTheArchive(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	original := p.document
	given := append(bytes.Clone(original), "<!-- given to the reparse -->"...)

	p.document = given
	if result := p.reparse(t, ReparseOptions{}, ReparseUnchanged); result.Archived != "" || !bytes.Equal(archived(t, p.u, p.id), original) {
		t.Fatalf("archived = %q, an unchanged entry replaced its archived NZB", result.Archived)
	}

	if err := p.u.archive.remove(p.id); err != nil {
		t.Fatal(err)
	}
	if result := p.reparse(t, ReparseOptions{DryRun: true}, ReparseUnchanged); result.Archived != "" || archived(t, p.u, p.id) != nil {
		t.Fatalf("archived = %q, a dry run archived the NZB", result.Archived)
	}

	// A source that older versions left on disk is no upload.
	source := filepath.Join(p.u.metadataDir, "Release.nzb")
	if err := os.WriteFile(source, original, 0o644); err != nil {
		t.Fatal(err)
	}
	p.document = nil
	if result := p.reparse(t, ReparseOptions{}, ReparseUnchanged); result.Source != "Release.nzb" || result.Archived != "" || archived(t, p.u, p.id) != nil {
		t.Fatalf("source = %q, archived = %q", result.Source, result.Archived)
	}

	p.document = given
	p.u.archive.keep = false
	if result := p.reparse(t, ReparseOptions{}, ReparseUnchanged); result.Archived != "" || archived(t, p.u, p.id) != nil {
		t.Fatalf("archived = %q with keep_nzbs off", result.Archived)
	}
	p.u.archive.keep = true

	if result := p.reparse(t, ReparseOptions{}, ReparseUnchanged); result.Archived != NZBArchivedNew || !bytes.Equal(archived(t, p.u, p.id), given) {
		t.Fatalf("archived = %q, want the upload in the archive", result.Archived)
	}
}

// The same files made of other articles do not count as unchanged today. The archive
// does not rely on that.
func TestArchiveUnchangedNeedsTheSameArticles(t *testing.T) {
	u := &Usenet{archive: nzbArchive{dir: t.TempDir(), keep: true}, logger: zerolog.Nop()}
	for name, tc := range map[string]struct {
		ids  ReparseMessageIDs
		want string
	}{
		"same":    {ReparseMessageIDs{Stored: 4, Parsed: 4, StoredInNZB: 4}, NZBArchivedNew},
		"missing": {ReparseMessageIDs{Stored: 4, Parsed: 3, Missing: 1, StoredInNZB: 4}, ""},
		"added":   {ReparseMessageIDs{Stored: 4, Parsed: 5, Added: 1, StoredInNZB: 4}, ""},
		"none":    {ReparseMessageIDs{}, ""},
	} {
		result := &ReparseResult{Source: reparseSourceUpload, MessageIDs: &tc.ids, Document: []byte("<nzb>")}
		u.archiveUnchanged(name, result)
		if result.Archived != tc.want || u.archive.has(name) != (tc.want != "") {
			t.Errorf("%s: archived = %q, want %q", name, result.Archived, tc.want)
		}
	}

	u.archive.dir = u.archive.path("same") // a file, so every write fails
	result := &ReparseResult{Source: reparseSourceUpload, MessageIDs: &ReparseMessageIDs{Stored: 4, Parsed: 4, StoredInNZB: 4}, Document: []byte("<nzb>")}
	if u.archiveUnchanged("other", result); result.Archived != "" {
		t.Errorf("archived = %q after a failed write", result.Archived)
	}
}

// The stored map is no NZB. A run from it must leave the archive as it is, whether it
// repairs the entry or finds nothing wrong.
func TestReparseFromTheStoredMapArchivesNothing(t *testing.T) {
	for name, keep := range map[string]bool{"archived before": true, "never archived": false} {
		t.Run(name, func(t *testing.T) {
			p := importPost(t, "7z-aes-tail", "secret")
			path := p.u.archive.path(p.id)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !keep {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			p.storeOldEncryptedMap(t)
			for _, want := range []string{ReparseRepaired, ReparseUnchanged} {
				result := reparseStored(t, p.u, p.id, ReparseOptions{}, want)
				p.u.ArchiveReparsed(p.id, result)
				if result.Archived != "" {
					t.Errorf("%s: archived = %q", want, result.Archived)
				}
				after, err := os.ReadFile(path)
				if keep && (err != nil || !bytes.Equal(after, before)) {
					t.Fatalf("%s: the archived NZB changed (%d bytes, %d before, %v)", want, len(after), len(before), err)
				}
				if !keep && !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s: something was archived: %d bytes, %v", want, len(after), err)
				}
			}
		})
	}
}
