package usenet

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
)

var ebmlMagic = []byte{0x1a, 0x45, 0xdf, 0xa3} // how every MKV starts

// importedPost is a release that was imported over NNTP.
type importedPost struct {
	u        *Usenet
	server   *nntpd.Server
	id       string
	document []byte
}

func importPost(t *testing.T, dir, password string) *importedPost {
	t.Helper()
	return importPostWith(t, dir, password, func(*config.Config) {})
}

// importPostWith lets a test prepare the config and the state directory first.
func importPostWith(t *testing.T, dir, password string, prepare func(*config.Config)) *importedPost {
	t.Helper()
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	p := &importedPost{server: server}
	p.document = postDirectory(t, server, filepath.Join("archive", "testdata", dir), password, 10000, false)

	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	host, port := server.Addr()
	cfg := config.Get()
	cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}
	prepare(cfg)
	if p.u, err = New(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.u.Close() })
	nzb, groups, err := p.u.Parse(t.Context(), "Release.nzb", p.document, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatal(err)
	}
	p.id = nzb.ID
	p.change(t, func(nzb *storage.NZB) { nzb.Status = NZBStatusCompleted })
	return p
}

// change rewrites the stored metadata and returns its bytes.
func (p *importedPost) change(t *testing.T, change func(*storage.NZB)) []byte {
	t.Helper()
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	change(nzb)
	p.u.nzbStorage.mu.Lock()
	defer p.u.nzbStorage.mu.Unlock()
	if err := p.u.nzbStorage.writeNZBLocked(nzb); err != nil {
		t.Fatal(err)
	}
	p.u.clearNZBHotCaches(p.id)
	return p.metaLocked(t)
}

func (p *importedPost) metaLocked(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(p.u.nzbStorage.metaFilePath(p.id))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func (p *importedPost) serve(t *testing.T, name string, size int64) []byte {
	t.Helper()
	var out bytes.Buffer
	if err := p.u.Stream(t.Context(), p.id, name, 0, size-1, &out); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func (p *importedPost) reparse(t *testing.T, opts ReparseOptions, wantAction string) *ReparseResult {
	t.Helper()
	result, err := p.u.Reparse(t.Context(), p.id, p.document, opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Action != wantAction {
		t.Fatalf("action = %s (reasons %q, error %q, files %+v), want %s", result.Action, result.Reasons, result.Error, result.Files, wantAction)
	}
	return result
}

// storeOldEncryptedMap writes what the previous parser stored for 7z-aes-tail:
// nothing says that the data is encrypted, and it ends with the file instead of
// with the AES block.
func (p *importedPost) storeOldEncryptedMap(t *testing.T) []byte {
	t.Helper()
	return p.change(t, func(nzb *storage.NZB) {
		file := &nzb.Files[0]
		if !file.IsEncrypted || len(file.Segments) != 4 {
			t.Fatalf("the fixture imports as %d segments, encrypted = %v", len(file.Segments), file.IsEncrypted)
		}
		file.IsEncrypted, file.EncryptionKey, file.EncryptionIV = false, nil, nil
		last := &file.Segments[len(file.Segments)-1]
		last.Bytes, last.EndOffset = 46, file.Size-1
		for i := range file.Segments {
			file.Segments[i].Group = "movie"
		}
	})
}

func journalFiles(t *testing.T) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(reparseJournalDir(), "reparse-nzb-*"))
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestReparseRepairsAnEncryptedEntryInPlace(t *testing.T) {
	archive, err := os.ReadFile(filepath.Join("archive", "testdata", "7z-tail", "movie.7z"))
	if err != nil {
		t.Fatal(err)
	}
	const size = 30014
	plain := archive[32 : 32+size]

	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	// A failure that was concluded from the wrong map.
	old := p.change(t, func(nzb *storage.NZB) {
		nzb.Files[0].IsDeleted, nzb.IsBad, nzb.FailMessage = true, true, "unreadable"
	})
	before, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	name := before.Files[0].Name
	key := fsKey(p.id, name)

	// A dry run writes nothing at all.
	p.u.failedFiles.Store(key, errors.New("scrambled"))
	journal := NewReparseJournal()
	commit := func(c ReparseCommit) error {
		_, err := journal.Append(p.id, c, map[string]int{"size": 1})
		return err
	}
	result := p.reparse(t, ReparseOptions{DryRun: true, Commit: commit}, ReparseWouldRepair)
	if len(result.Files) != 1 || !slices.Equal(result.Files[0].Changes, []string{"encrypted", "segments"}) || !slices.Equal(result.FailedMarks, []string{name}) {
		t.Errorf("differences = %+v, failed marks %q", result.Files, result.FailedMarks)
	}
	// It names no article, so it goes with the old map, as it always has.
	if want := []ReparseMark{{Name: name, Mark: ReparseMarkDroppedUnverified}}; !reflect.DeepEqual(result.Marks, want) {
		t.Errorf("marks = %+v, want %+v", result.Marks, want)
	}
	if !bytes.Equal(p.metaLocked(t), old) || len(journalFiles(t)) != 0 {
		t.Fatal("a dry run wrote metadata or a journal")
	}
	if _, failed := p.u.failedFiles.Load(key); !failed {
		t.Error("a dry run cleared the failure in memory")
	}

	p.reparse(t, ReparseOptions{Commit: commit}, ReparseRepaired)
	after, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	if after.ID != before.ID || after.Name != before.Name || after.Files[0].Name != name || after.TotalSize != size {
		t.Errorf("the identity changed: %+v", after)
	}
	if after.Files[0].IsDeleted || after.IsBad || after.FailMessage != "" {
		t.Error("the failure is still recorded")
	}
	if _, failed := p.u.failedFiles.Load(key); failed {
		t.Error("the failure is still in memory")
	}
	served := p.serve(t, name, size)
	if !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x..., want the magic of an MKV", served[:8])
	}
	if !bytes.Equal(served, plain) {
		t.Error("the served bytes are not the plain file")
	}
	p.reparse(t, ReparseOptions{Commit: commit}, ReparseUnchanged)

	// Undo.
	written := p.metaLocked(t)
	journalName, records, err := journal.Close()
	if err != nil || records != 1 {
		t.Fatalf("journal has %d records, %v", records, err)
	}
	info, err := os.Stat(filepath.Join(reparseJournalDir(), journalName))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("journal mode = %v, %v; it holds passwords", info.Mode(), err)
	}
	var record ReparseJournalRecord
	if err := ReadReparseJournal(journalName, func(r ReparseJournalRecord) error { record = r; return nil }); err != nil {
		t.Fatal(err)
	}
	if record.NZOID != p.id || !bytes.Equal(record.Meta, old) || string(record.Entry) != `{"size":1}` {
		t.Fatalf("the record is not the old metadata: %+v", record)
	}
	if restored, err := p.u.RestoreReparsed(record, false, true); err != nil || !restored || !bytes.Equal(p.metaLocked(t), written) {
		t.Fatalf("dry restore = %v, %v, or it wrote", restored, err)
	}
	// Written again since the repair: only force may overwrite that.
	p.change(t, func(nzb *storage.NZB) { nzb.Files[0].IsDeleted = true })
	if _, err := p.u.RestoreReparsed(record, false, false); !errors.Is(err, ErrReparseFenced) {
		t.Fatalf("restore over newer metadata = %v, want ErrReparseFenced", err)
	}
	if restored, err := p.u.RestoreReparsed(record, true, false); err != nil || !restored {
		t.Fatalf("forced restore = %v, %v", restored, err)
	}
	if !bytes.Equal(p.metaLocked(t), old) {
		t.Error("the restore is not byte for byte")
	}
	if restored, err := p.u.RestoreReparsed(record, false, false); err != nil || restored {
		t.Errorf("second restore = %v, %v, want nothing to do", restored, err)
	}
	if err := p.u.nzbStorage.DeleteNZB(p.id); err != nil {
		t.Fatal(err)
	}
	if _, err := p.u.RestoreReparsed(record, true, false); !errors.Is(err, ErrNZBNotFound) {
		t.Errorf("restore of a deleted NZB = %v, want ErrNZBNotFound", err)
	}
}

// markDead records that no provider had one article of a file, as a read does.
func (p *importedPost) markDead(t *testing.T, name string, segment int) {
	t.Helper()
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	messageID := nzb.Files[nzb.ResolveFile(name)].Segments[segment].MessageID
	if _, err := p.u.nzbStorage.markFilePermanentlyFailedWithLifecycleHeld(p.id, "", name, "430 no such article", messageID); err != nil {
		t.Fatal(err)
	}
	p.u.clearNZBHotCaches(p.id)
}

// A new map does not bring a missing article back.
func TestReparseKeepsAMarkWhoseArticleIsStillInTheMap(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	const name = "Release.mkv"
	p.markDead(t, name, 2)
	old := p.metaLocked(t)
	want := []ReparseMark{{Name: name, Mark: ReparseMarkKept}}
	for _, tc := range []struct {
		opts   ReparseOptions
		action string
	}{{ReparseOptions{DryRun: true}, ReparseWouldRepair}, {ReparseOptions{}, ReparseRepaired}, {ReparseOptions{}, ReparseUnchanged}} {
		result := p.reparse(t, tc.opts, tc.action)
		if !reflect.DeepEqual(result.Marks, want) || len(result.FailedMarks) != 0 {
			t.Errorf("%s: marks = %+v, cleared %q, want %+v", tc.action, result.Marks, result.FailedMarks, want)
		}
		if tc.opts.DryRun && !bytes.Equal(p.metaLocked(t), old) {
			t.Fatal("a dry run wrote metadata")
		}
	}
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	file := nzb.Files[0]
	evidence := []storage.NZBFailedArticle{{MessageID: file.Segments[2].MessageID, Segment: 2}}
	if !file.IsEncrypted || !file.IsDeleted || !reflect.DeepEqual(file.FailedArticles, evidence) {
		t.Errorf("encrypted = %v, marked = %v, evidence = %+v, want the new map with the mark and %+v", file.IsEncrypted, file.IsDeleted, file.FailedArticles, evidence)
	}
	if !nzb.IsBad || nzb.Status != NZBStatusFailed || nzb.FailMessage != "430 no such article" {
		t.Errorf("the only file is dead, but the NZB has bad = %v, status %q, message %q", nzb.IsBad, nzb.Status, nzb.FailMessage)
	}
	if err := p.u.Stream(t.Context(), p.id, name, 0, 99, &bytes.Buffer{}); err == nil {
		t.Error("the marked file is served")
	}
}

// The stored map lists the missing article too, so a repair from it keeps the mark by
// the same rule, and does not need the article.
func TestReparseFromTheStoredMapKeepsTheMark(t *testing.T) {
	const name = "Release.mkv"
	for want, recorded := range map[string]bool{ReparseMarkKept: true, ReparseMarkDroppedUnverified: false} {
		t.Run(want, func(t *testing.T) {
			p := importPost(t, "7z-aes-tail", "secret")
			p.storeOldEncryptedMap(t)
			p.markDead(t, name, 2)
			var dead string
			p.change(t, func(nzb *storage.NZB) {
				dead = nzb.Files[0].Segments[2].MessageID
				if !recorded {
					nzb.Files[0].FailedArticles = nil
				}
			})
			p.server.AddArticle("<"+bareMessageID(dead)+">", nil) // gone
			_ = p.u.Close()
			var err error
			if p.u, err = New(); err != nil { // without the articles it has cached
				t.Fatal(err)
			}
			gone := &storage.NZBFile{Name: name, FailedArticles: []storage.NZBFailedArticle{{MessageID: dead}}}
			if err := p.u.refetchFailedArticles(t.Context(), gone, time.Minute); !nntp.IsContentMissingError(err) {
				t.Fatalf("the article is not gone: %v", err)
			}

			marks := []ReparseMark{{Name: name, Mark: want}}
			for _, tc := range []struct {
				opts   ReparseOptions
				action string
			}{{ReparseOptions{DryRun: true}, ReparseWouldRepair}, {ReparseOptions{}, ReparseRepaired}} {
				result := reparseStored(t, p.u, p.id, tc.opts, tc.action)
				if !reflect.DeepEqual(result.Marks, marks) || (len(result.FailedMarks) == 0) != recorded {
					t.Errorf("%s: marks = %+v, cleared %q, want %+v", tc.action, result.Marks, result.FailedMarks, marks)
				}
			}
			nzb, err := p.u.GetNZB(p.id)
			if err != nil {
				t.Fatal(err)
			}
			file := nzb.Files[0]
			if !file.IsEncrypted || file.IsDeleted != recorded || nzb.IsBad != recorded || (len(file.FailedArticles) == 1) != recorded {
				t.Errorf("encrypted = %v, marked = %v, bad = %v, evidence = %+v", file.IsEncrypted, file.IsDeleted, nzb.IsBad, file.FailedArticles)
			}
			if recorded {
				if result := reparseStored(t, p.u, p.id, ReparseOptions{}, ReparseUnchanged); !reflect.DeepEqual(result.Marks, marks) {
					t.Errorf("unchanged: marks = %+v, want %+v", result.Marks, marks)
				}
			}
		})
	}
}

// The repair replaced the piece that was missing.
func TestReparseDropsAMarkWhoseArticleLeftTheMap(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	const name = "Release.mkv"
	p.change(t, func(nzb *storage.NZB) { nzb.Files[0].Segments[2].MessageID = "other@post" })
	p.markDead(t, name, 2)
	result := p.reparse(t, ReparseOptions{AllowDifferentPost: true}, ReparseRepaired)
	if want := []ReparseMark{{Name: name, Mark: ReparseMarkDropped}}; !reflect.DeepEqual(result.Marks, want) || !slices.Equal(result.FailedMarks, []string{name}) {
		t.Errorf("marks = %+v, cleared %q, want %+v", result.Marks, result.FailedMarks, want)
	}
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	if nzb.Files[0].IsDeleted || len(nzb.Files[0].FailedArticles) != 0 || nzb.IsBad || nzb.Status != NZBStatusCompleted || nzb.FailMessage != "" {
		t.Errorf("the failure is still recorded: %+v", nzb)
	}
	if served := p.serve(t, name, 30014); !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x..., want the magic of an MKV", served[:8])
	}
}

// One dead file does not condemn the others, before a repair or after it.
func TestReparseKeepsAMarkOnOneFileOfSeveral(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	const dead, changed = "Extra.mkv", "Release.mkv"
	p.change(t, func(nzb *storage.NZB) {
		nzb.Files = append(nzb.Files, storage.NZBFile{Name: dead, InternalPath: dead, Size: 1, Segments: []storage.NZBSegment{{Number: 1, MessageID: "extra@post", Bytes: 1}}})
	})
	parsed, err := decodeNZB(p.metaLocked(t))
	if err != nil {
		t.Fatal(err)
	}
	p.storeOldEncryptedMap(t)
	p.markDead(t, dead, 0)

	var result ReparseResult
	if err := p.u.replaceFilesWithLifecycleHeld(p.id, parsed, nil, &manifest.Manifest{}, ReparseOptions{}, &result); err != nil || result.Action != ReparseRepaired {
		t.Fatalf("action %q, reasons %q, %v", result.Action, result.Reasons, err)
	}
	if want := []ReparseMark{{Name: dead, Mark: ReparseMarkKept}}; !reflect.DeepEqual(result.Marks, want) || len(result.Files) != 1 || result.Files[0].Name != changed {
		t.Errorf("marks = %+v, files %+v, want %+v and a change to %q", result.Marks, result.Files, want, changed)
	}
	// The entry follows this one. Reading the metadata withdraws a partial failure.
	if result.NZB.IsBad || result.NZB.Status != NZBStatusCompleted {
		t.Errorf("one dead file condemned the NZB: bad = %v, status %q", result.NZB.IsBad, result.NZB.Status)
	}
	nzb, err := p.u.GetNZB(p.id)
	if err != nil {
		t.Fatal(err)
	}
	if count, _ := countDeadFiles(nzb); count != 1 || !nzb.Files[nzb.ResolveFile(dead)].IsDeleted || nzb.IsBad || nzb.Status != NZBStatusCompleted || nzb.FailMessage == "" {
		t.Errorf("%d dead files, bad = %v, status %q, message %q", count, nzb.IsBad, nzb.Status, nzb.FailMessage)
	}
	if served := p.serve(t, changed, 30014); !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x..., want the magic of an MKV", served[:8])
	}
}

func TestCarryFailedMarksFollowsTheArticle(t *testing.T) {
	file := func(name string, ids ...string) storage.NZBFile {
		f := storage.NZBFile{Name: name}
		for _, id := range ids {
			f.Segments = append(f.Segments, storage.NZBSegment{MessageID: id})
		}
		return f
	}
	marked := func(f storage.NZBFile, failed ...string) storage.NZBFile {
		f.IsDeleted = true
		for _, id := range failed {
			recordFailedArticle(&f, id)
		}
		return f
	}
	type files = []storage.NZBFile
	for _, tc := range []struct {
		name           string
		stored, parsed files
		want           files // parsed afterwards
		marks          []ReparseMark
	}{
		{"at another position",
			files{marked(file("a", "1", "2"), "2")}, files{file("a", "0", "1", "<2>")},
			files{marked(file("a", "0", "1", "<2>"), "<2>")},
			[]ReparseMark{{Name: "a", Mark: "kept"}}},
		{"one of two articles left",
			files{marked(file("a", "1", "2"), "1", "2")}, files{file("a", "3", "2")},
			files{marked(file("a", "3", "2"), "2")},
			[]ReparseMark{{Name: "a", Mark: "kept"}}},
		{"none left",
			files{marked(file("a", "1", "2"), "1")}, files{file("a", "3", "2")},
			files{file("a", "3", "2")},
			[]ReparseMark{{Name: "a", Mark: "dropped"}}},
		{"no article recorded",
			files{marked(file("a", "1", "2"))}, files{file("a", "2", "1")},
			files{file("a", "2", "1")},
			[]ReparseMark{{Name: "a", Mark: "dropped_unverified"}}},
		{"now in another file",
			files{marked(file("a", "1", "2"), "2"), file("b", "3")}, files{file("a", "1"), file("b", "2", "3")},
			files{file("a", "1"), marked(file("b", "2", "3"), "2")},
			[]ReparseMark{{Name: "a", Mark: "kept", CarriedBy: []string{"b"}}}},
		// b was not found dead, and still is not.
		{"shared with another file",
			files{marked(file("a", "1", "2"), "2"), file("b", "2", "3")}, files{file("a", "2", "1"), file("b", "2", "3")},
			files{marked(file("a", "2", "1"), "2"), file("b", "2", "3")},
			[]ReparseMark{{Name: "a", Mark: "kept"}}},
		{"file renamed",
			files{marked(file("old", "1"), "1")}, files{file("new", "1")},
			files{marked(file("new", "1"), "1")},
			[]ReparseMark{{Name: "old", Mark: "kept", CarriedBy: []string{"new"}}}},
		{"file removed",
			files{file("a", "1"), marked(file("b", "2"), "2")}, files{file("a", "1")},
			files{file("a", "1")},
			[]ReparseMark{{Name: "b", Mark: "dropped"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored, parsed := &storage.NZB{Files: tc.stored}, &storage.NZB{Files: tc.parsed}
			var result ReparseResult
			compareReparsed(stored, parsed, &result)
			if marks := carryFailedMarks(stored, parsed, result.newIndex); !reflect.DeepEqual(marks, tc.marks) {
				t.Errorf("marks = %+v, want %+v", marks, tc.marks)
			}
			if !reflect.DeepEqual(parsed.Files, tc.want) {
				t.Errorf("new map = %+v, want %+v", parsed.Files, tc.want)
			}
		})
	}
}

// A reader that is already open must not go on with the old map.
func TestReparseReplacesOpenReaders(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	const size = 30014
	if served := p.serve(t, "Release.mkv", size); bytes.HasPrefix(served, ebmlMagic) {
		t.Fatal("the old map serves plain bytes; it proves nothing")
	}
	p.reparse(t, ReparseOptions{}, ReparseRepaired)
	if served := p.serve(t, "Release.mkv", size); !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x... after the repair, want the magic of an MKV", served[:8])
	}
}

// The volumes of this map are in the wrong order. The articles are the same.
func TestReparseRepairsVolumeOrder(t *testing.T) {
	p := importPost(t, "rar5-multi", "")
	var name string
	var size int64
	p.change(t, func(nzb *storage.NZB) {
		i := slices.IndexFunc(nzb.Files, func(f storage.NZBFile) bool { return f.InternalPath == "movie.mkv" })
		file := &nzb.Files[i]
		name, size = file.Name, file.Size
		// Two volumes of the same length trade places.
		for j := range file.Segments {
			for k := len(file.Segments) - 1; k > j; k-- {
				a, b := &file.Segments[j], &file.Segments[k]
				if a.Bytes == b.Bytes && a.SegmentDataStart == b.SegmentDataStart {
					a.MessageID, b.MessageID = b.MessageID, a.MessageID
					return
				}
			}
		}
		t.Fatal("no two segments to swap")
	})
	hash := func() string {
		sum := sha256.Sum256(p.serve(t, name, size))
		return hex.EncodeToString(sum[:])
	}
	want := goldenHash(t, "rar5-multi", "movie.mkv")
	if hash() == want {
		t.Fatal("the wrong order serves the right bytes; it proves nothing")
	}
	result := p.reparse(t, ReparseOptions{DryRun: true}, ReparseWouldRepair)
	if ids := result.MessageIDs; ids.Added != 0 || ids.Missing != 0 || ids.Stored != ids.Parsed || len(result.Files) != 1 || !slices.Equal(result.Files[0].Changes, []string{"segments"}) {
		t.Errorf("message IDs %+v, files %+v", ids, result.Files)
	}
	p.reparse(t, ReparseOptions{}, ReparseRepaired)
	if got := hash(); got != want {
		t.Errorf("served hash %s, want %s", got, want)
	}
}

func TestReparseRefusesADifferentPost(t *testing.T) {
	for _, tc := range []struct {
		name           string
		change         func(*storage.NZBFile)
		added, missing int
	}{
		{"one ID swapped", func(f *storage.NZBFile) { f.Segments[2].MessageID = "other@post" }, 1, 1},
		{"no ID in common", func(f *storage.NZBFile) {
			for i := range f.Segments {
				f.Segments[i].MessageID = fmt.Sprintf("other%d@post", i)
			}
		}, 4, 4},
		{"cut short, with one other ID", func(f *storage.NZBFile) {
			f.Segments = f.Segments[:2]
			f.Segments[1].MessageID = "other@post"
		}, 3, 1},
		{"one ID less in the new parse", func(f *storage.NZBFile) {
			f.Segments = append(f.Segments, storage.NZBSegment{Number: 5, MessageID: "extra@post", Bytes: 1, StartOffset: f.Size, EndOffset: f.Size})
		}, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := importPost(t, "7z-aes-tail", "secret")
			old := p.change(t, func(nzb *storage.NZB) { tc.change(&nzb.Files[0]) })
			commit := func(ReparseCommit) error { t.Error("something was committed"); return nil }
			for _, opts := range []ReparseOptions{{DryRun: true}, {Commit: commit}, {Force: true, Commit: commit}} {
				result := p.reparse(t, opts, ReparseConflict)
				if len(result.Reasons) != 1 || result.Reasons[0] != "different post (message-ids differ)" {
					t.Errorf("reasons = %q", result.Reasons)
				}
				if ids := result.MessageIDs; ids.Added != tc.added || ids.Missing != tc.missing {
					t.Errorf("message IDs = %+v, want %d added and %d missing", ids, tc.added, tc.missing)
				}
			}
			if !bytes.Equal(p.metaLocked(t), old) {
				t.Fatal("a conflict was written")
			}
			p.reparse(t, ReparseOptions{AllowDifferentPost: true}, ReparseRepaired)
		})
	}
}

// Older parsers dropped the volumes that they could not place. What they stored is
// a part of the post, and the rest of it is no reason to refuse.
func TestReparseRecoversDroppedVolumes(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	whole := p.metaLocked(t)
	cut := func(nzb *storage.NZB) {
		file := &nzb.Files[0]
		file.Segments = file.Segments[:2]
		file.Size = file.Segments[1].EndOffset + 1
	}
	old := p.change(t, func(nzb *storage.NZB) { cut(nzb); nzb.Files[0].Name = "Old.Name.mkv" })
	want := []string{"recovers_dropped_volumes", `would rename "Old.Name.mkv" to "Release.mkv"`}
	if result := p.reparse(t, ReparseOptions{}, ReparseConflict); !slices.Equal(result.Reasons, want) {
		t.Errorf("reasons with another name = %q, want %q", result.Reasons, want)
	}
	if !bytes.Equal(p.metaLocked(t), old) {
		t.Fatal("a conflict was written")
	}

	p.change(t, func(nzb *storage.NZB) { nzb.Files[0].Name = "Release.mkv" })
	for _, tc := range []struct {
		opts   ReparseOptions
		action string
	}{{ReparseOptions{DryRun: true}, ReparseWouldRepair}, {ReparseOptions{}, ReparseRepaired}} {
		result := p.reparse(t, tc.opts, tc.action)
		if !slices.Equal(result.Reasons, want[:1]) {
			t.Errorf("%s: reasons = %q, want %q", tc.action, result.Reasons, want[:1])
		}
		if ids := *result.MessageIDs; ids != (ReparseMessageIDs{Stored: 2, Parsed: 4, Added: 2, StoredInNZB: 2}) {
			t.Errorf("%s: message IDs = %+v", tc.action, ids)
		}
	}
	var got, imported *storage.NZB
	var err error
	if got, err = decodeNZB(p.metaLocked(t)); err != nil {
		t.Fatal(err)
	}
	if imported, err = decodeNZB(whole); err != nil {
		t.Fatal(err)
	}
	if got.Files[0].Size != imported.Files[0].Size || segmentHash(&got.Files[0]) != segmentHash(&imported.Files[0]) {
		t.Errorf("repaired to %d bytes in %d segments", got.Files[0].Size, len(got.Files[0].Segments))
	}
	if result := p.reparse(t, ReparseOptions{}, ReparseUnchanged); len(result.Reasons) != 0 {
		t.Errorf("reasons of a second run = %q", result.Reasons)
	}
}

func TestSamePost(t *testing.T) {
	for _, tc := range []struct {
		ids  ReparseMessageIDs
		want bool
	}{
		{ReparseMessageIDs{Stored: 1964, Parsed: 2111, Added: 147, StoredInNZB: 1964}, true},
		{ReparseMessageIDs{Stored: 5, Parsed: 5, StoredInNZB: 5}, true},
		{ReparseMessageIDs{Stored: 938, Parsed: 940, Added: 940, Missing: 938}, false},
		{ReparseMessageIDs{Stored: 5, Parsed: 4, Missing: 1, StoredInNZB: 5}, false},
		{ReparseMessageIDs{Stored: 5, Parsed: 9, Added: 4, StoredInNZB: 4}, false},
		// Nothing is a part of every post.
		{ReparseMessageIDs{Parsed: 5, Added: 5}, false},
	} {
		if got := tc.ids.samePost(); got != tc.want {
			t.Errorf("%+v: same post = %v", tc.ids, got)
		}
	}
}

func TestReparseRefusesToChangeNames(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*storage.NZB)
	}{
		{"rename", `would rename "Old.Name.mkv" to "Release.mkv"`, func(nzb *storage.NZB) { nzb.Files[0].Name = "Old.Name.mkv" }},
		// Both files use the same articles, so only the names can object.
		{"remove", `would remove "Extra.mkv"`, func(nzb *storage.NZB) {
			extra := nzb.Files[0]
			extra.Name, extra.InternalPath = "Extra.mkv", "extra.mkv"
			nzb.Files = append(nzb.Files, extra)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := importPost(t, "7z-aes-tail", "secret")
			old := p.change(t, tc.change)
			for _, opts := range []ReparseOptions{{DryRun: true}, {}, {AllowDifferentPost: true}} {
				if result := p.reparse(t, opts, ReparseConflict); !slices.Equal(result.Reasons, []string{tc.reason}) {
					t.Errorf("reasons = %q, want %q", result.Reasons, tc.reason)
				}
			}
			if !bytes.Equal(p.metaLocked(t), old) {
				t.Fatal("a conflict was written")
			}
			if result := p.reparse(t, ReparseOptions{Force: true}, ReparseRepaired); !result.Renamed {
				t.Error("the change of names is not reported to the caller")
			}
			nzb, err := p.u.GetNZB(p.id)
			if err != nil || len(nzb.Files) != 1 || nzb.Files[0].Name != "Release.mkv" {
				t.Errorf("after force: %+v, %v", nzb.Files, err)
			}
		})
	}
}

// A file the stored map lacks is new, and so are its articles.
func TestReparseReportsAnAddedFile(t *testing.T) {
	file := func(name string, ids ...string) storage.NZBFile {
		f := storage.NZBFile{Name: name, InternalPath: name}
		for _, id := range ids {
			f.Segments = append(f.Segments, storage.NZBSegment{MessageID: id})
		}
		return f
	}
	stored := &storage.NZB{Files: []storage.NZBFile{file("a.mkv", "1")}}
	parsed := &storage.NZB{Files: []storage.NZBFile{file("b.mkv", "2"), file("a.mkv", "1")}}
	var result ReparseResult
	if conflicts := compareReparsed(stored, parsed, &result); !slices.Equal(conflicts, []string{`would add "b.mkv"`}) {
		t.Errorf("conflicts = %q", conflicts)
	}
	if len(result.Files) != 1 || result.Changed[0] || !result.Changed[1] || parsed.Files[0].Name != "a.mkv" {
		t.Errorf("files %+v, changed %v, order %q", result.Files, result.Changed, parsed.FileIDs())
	}
}

// Files of a pack that share a name are told apart by their position, so a parser
// that lists them in another order must not exchange them.
func TestReparseKeepsFilesWithTheSameName(t *testing.T) {
	file := func(path, id string, size int64) storage.NZBFile {
		return storage.NZBFile{Name: "movie.mkv", InternalPath: path, Size: size, Segments: []storage.NZBSegment{{MessageID: id, Bytes: size}}}
	}
	for _, paths := range [][2]string{{"", ""}, {"one/movie.mkv", "two/movie.mkv"}} {
		stored := &storage.NZB{Files: []storage.NZBFile{file(paths[0], "a", 1), file(paths[1], "b", 2)}}
		parsed := &storage.NZB{Files: []storage.NZBFile{file(paths[1], "<b>", 2), file(paths[0], "<a>", 1)}}
		var result ReparseResult
		if conflicts := compareReparsed(stored, parsed, &result); len(conflicts) != 0 || len(result.Files) != 0 {
			t.Errorf("conflicts %q, files %+v, want no difference", conflicts, result.Files)
		}
		if parsed.Files[0].Size != 1 || parsed.Files[1].Size != 2 {
			t.Error("the files traded places")
		}
	}
}

func TestReparseSources(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	old := p.storeOldEncryptedMap(t)
	document := p.document
	p.document = nil
	// Entries from before the archive have none there.
	if err := p.u.archive.remove(p.id); err != nil {
		t.Fatal(err)
	}
	p.reparse(t, ReparseOptions{}, ReparseNoSource)

	// Such names were also used for empty marker files.
	source := filepath.Join(p.u.metadataDir, "Release.nzb")
	if err := os.WriteFile(source, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p.reparse(t, ReparseOptions{}, ReparseNoSource)

	p.document = []byte("not an NZB")
	p.reparse(t, ReparseOptions{}, ReparseParseError)
	if !bytes.Equal(p.metaLocked(t), old) {
		t.Fatal("metadata was written without a parse")
	}

	p.document = nil
	if err := os.WriteFile(source, document, 0o644); err != nil {
		t.Fatal(err)
	}
	if result := p.reparse(t, ReparseOptions{}, ReparseRepaired); result.Source != "Release.nzb" {
		t.Errorf("source = %q", result.Source)
	}
}

// The password can have come with the original import instead of in the NZB.
func TestReparseUsesTheStoredPassword(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	p.document = bytes.Replace(p.document, []byte(`<meta type="password">secret</meta>`), nil, 1)
	p.reparse(t, ReparseOptions{}, ReparseRepaired)
	if served := p.serve(t, "Release.mkv", 30014); !bytes.HasPrefix(served, ebmlMagic) {
		t.Errorf("served %x..., want the magic of an MKV", served[:8])
	}
}

func TestReparseLeavesUnfinishedImportsAlone(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.storeOldEncryptedMap(t)
	for _, status := range []string{NZBStatusPending, NZBStatusParsing, NZBStatusDownloading} {
		old := p.change(t, func(nzb *storage.NZB) { nzb.Status = status })
		result := p.reparse(t, ReparseOptions{Force: true, AllowDifferentPost: true}, ReparseConflict)
		if len(result.Reasons) != 1 || !strings.Contains(result.Reasons[0], "not finished") || !bytes.Equal(p.metaLocked(t), old) {
			t.Errorf("status %s: reasons %q, or the metadata changed", status, result.Reasons)
		}
	}
}

// Providers that do not answer say nothing about the entry.
func TestReparseReportsAnOutageAsRetryable(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	old := p.storeOldEncryptedMap(t)
	p.server.Close()
	// Its articles were not read before, so none of them is cached.
	p.document = bytes.ReplaceAll(p.document, []byte("@serve"), []byte("@later"))
	if result := p.reparse(t, ReparseOptions{}, ReparseParseError); !result.Retryable || result.Error == "" {
		t.Errorf("retryable = %v, error %q", result.Retryable, result.Error)
	}
	if !bytes.Equal(p.metaLocked(t), old) {
		t.Error("metadata was written without a parse")
	}
}

// Without a journal record there is no way back, so nothing may be written.
func TestReparseNeedsItsJournalRecord(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	old := p.storeOldEncryptedMap(t)
	full := errors.New("disk full")
	_, err := p.u.Reparse(t.Context(), p.id, p.document, ReparseOptions{Commit: func(ReparseCommit) error {
		if !bytes.Equal(p.metaLocked(t), old) {
			t.Error("the metadata was replaced before it was journaled")
		}
		return full
	}})
	if !errors.Is(err, full) || !bytes.Equal(p.metaLocked(t), old) {
		t.Errorf("err = %v, or the metadata was written", err)
	}
}

func TestReparseJournalNames(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	if err := os.MkdirAll(reparseJournalDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(reparseJournalDir(), "reparse-nzb-link.jsonl")); err != nil {
		t.Fatal(err)
	}
	read := func(ReparseJournalRecord) error { t.Error("a record was read"); return nil }
	for _, name := range []string{"", "other.jsonl", "../reparse-nzb-1.jsonl", "reparse-nzb-/../../x.jsonl", target, "reparse-nzb-link.jsonl"} {
		if err := ReadReparseJournal(name, read); !errors.Is(err, ErrInvalidReparseJournal) {
			t.Errorf("%q: %v, want ErrInvalidReparseJournal", name, err)
		}
	}
	if err := ReadReparseJournal("reparse-nzb-gone.jsonl", read); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing journal: %v", err)
	}
}

// A repair that cannot restore a file completely is still made, and says so.
func TestReparseReportsTheDeclaredSize(t *testing.T) {
	u, server := newNewsUsenet(t)
	const articleSize = 200_000
	movie := matroska(testMediaSize, filler(testMediaSize))
	pieces := func(pattern string) []testutil.PostedFile {
		var out []testutil.PostedFile
		for part := range slices.Chunk(movie, 1_000_000) {
			out = append(out, testutil.PostedFile{Name: fmt.Sprintf(pattern, len(out)+1), Data: part})
		}
		return out
	}
	farIndex := slices.Concat(testFtyp, box("free", filler(1_000_000)), testMoov, box("mdat", filler(testMediaSize)))
	for name, tc := range map[string]struct {
		files    []testutil.PostedFile
		unread   string // an article that cannot be read
		declared int
		size     int
		check    string
	}{
		"restored": {pieces("whole.mkv.%03d"), "", len(movie), len(movie), SizeCheckMatch},
		"in part":  {slices.Delete(pieces("part.part%d.mkv"), 2, 3), "", len(movie), len(movie) - 1_000_000, SizeCheckShort},
		"live":     {[]testutil.PostedFile{{Name: "live.mkv", Data: matroska(unknownMatroskaSize, movie)}}, "", 0, len(matroska(unknownMatroskaSize, movie)), SizeCheckUnknown},
		"unread":   {[]testutil.PostedFile{{Name: "far.mp4", Data: farIndex}}, testutil.ArticleID("far.mp4", 6), 0, len(farIndex), SizeCheckUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			document := server.Post(articleSize, tc.files...)
			parsed, groups, err := u.analyzer.Parse(t.Context(), "Release.nzb", document)
			if err != nil {
				t.Fatal(err)
			}
			if parsed, err = u.analyzer.Process(t.Context(), parsed, groups); err != nil {
				t.Fatal(err)
			}
			if tc.unread != "" {
				server.Fail(tc.unread, 0, testutil.Reply("430 no such article"))
			}
			// What an old parser stored: only the start of the file.
			parsed.Status = NZBStatusCompleted
			file := &parsed.Files[0]
			file.Segments = file.Segments[:3]
			file.Size = 3 * articleSize
			mustAddNZB(t, u.nzbStorage, parsed)

			for _, dryRun := range []bool{true, false} {
				result, err := u.Reparse(t.Context(), parsed.ID, document, ReparseOptions{DryRun: dryRun})
				if err != nil {
					t.Fatal(err)
				}
				if want := map[bool]string{true: ReparseWouldRepair, false: ReparseRepaired}[dryRun]; result.Action != want || len(result.Files) != 1 {
					t.Fatalf("action = %s (%q, %s) with %d files, want %s", result.Action, result.Reasons, result.Error, len(result.Files), want)
				}
				if f := result.Files[0]; f.DeclaredSize != int64(tc.declared) || f.NewSize != int64(tc.size) || f.SizeCheck != tc.check {
					t.Fatalf("dry run %v: %d declared, %d new, %s; want %d, %d, %s", dryRun, f.DeclaredSize, f.NewSize, f.SizeCheck, tc.declared, tc.size, tc.check)
				}
				report, _ := json.Marshal(result.Files[0])
				want := fmt.Sprintf(`"declared_size":%d,"new_size":%d,"size_check":%q}`, tc.declared, tc.size, tc.check)
				if tc.declared == 0 {
					want = fmt.Sprintf(`"new_size":%d,"size_check":%q}`, tc.size, tc.check)
				}
				if !strings.HasSuffix(string(report), want) || tc.declared == 0 && strings.Contains(string(report), "declared_size") {
					t.Fatalf("reported as %s, want %s", report, want)
				}
			}
			stored, err := u.GetNZB(parsed.ID)
			if err != nil || stored.Files[0].Size != int64(tc.size) {
				t.Fatalf("stored = %+v, %v; want the new map", stored, err)
			}
		})
	}
}

// storeSizes writes what a parser stores that takes size for the decoded size of
// every article: the articles are all there, but only the first bytes of each are
// served.
func storeSizes(nzb *storage.NZB, size int64) {
	nzb.TotalSize = 0
	for i := range nzb.Files {
		file := &nzb.Files[i]
		file.Size = 0
		for j := range file.Segments {
			s := &file.Segments[j]
			s.Bytes = min(s.Bytes, size)
			s.StartOffset, s.EndOffset = file.Size, file.Size+s.Bytes-1
			file.Size += s.Bytes
		}
		nzb.TotalSize += file.Size
	}
}

func noise(n int) []byte {
	out := make([]byte, n)
	source := rand.New(rand.NewPCG(1, 2))
	for i := range out {
		out[i] = byte(source.Uint32())
	}
	return out
}

func reparseStored(t *testing.T, u *Usenet, id string, opts ReparseOptions, wantAction string) *ReparseResult {
	t.Helper()
	opts.Stored = true
	result, err := u.Reparse(t.Context(), id, nil, opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Action != wantAction || result.Source != ReparseSourceStored {
		t.Fatalf("action = %s from %q (reasons %q, error %q, files %+v), want %s", result.Action, result.Source, result.Reasons, result.Error, result.Files, wantAction)
	}
	return result
}

// A parser stored 258,048 bytes for every article of 716,800. The map itself is
// enough to repair that.
func TestReparseStoredMapWithWrongSizes(t *testing.T) {
	u, server := newNewsUsenet(t)
	const articleSize, storedSize = 716_800, 258_048
	content := noise(4_000_000)
	movie := matroska(uint64(len(content)), content)
	document := server.Post(articleSize, testutil.PostedFile{Name: "movie.mkv", Data: movie})
	parsed, groups, err := u.analyzer.Parse(t.Context(), "Release.nzb", document)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, err = u.analyzer.Process(t.Context(), parsed, groups); err != nil {
		t.Fatal(err)
	}
	parsed.Status = NZBStatusCompleted
	storeSizes(parsed, storedSize)
	wrong := parsed.Files[0].Size
	if len(parsed.Files[0].Segments) != 6 || wrong != 6*storedSize {
		t.Fatalf("the wrong map has %d bytes in %d segments", wrong, len(parsed.Files[0].Segments))
	}
	mustAddNZB(t, u.nzbStorage, parsed)
	p := &importedPost{u: u, id: parsed.ID}
	old := p.metaLocked(t)

	// Without an NZB there is nothing to do, unless the stored map is asked for.
	p.reparse(t, ReparseOptions{}, ReparseNoSource)

	result := reparseStored(t, u, parsed.ID, ReparseOptions{DryRun: true}, ReparseWouldRepair)
	if len(result.Files) != 1 || len(result.Reasons) != 0 {
		t.Fatalf("files %+v, reasons %q", result.Files, result.Reasons)
	}
	if f := result.Files[0]; f.SizeCheck != SizeCheckMatch || f.DeclaredSize != int64(len(movie)) || f.NewSize != int64(len(movie)) || f.Stored.Size != wrong {
		t.Errorf("reported %+v, want %d bytes and a match", f, len(movie))
	}
	if ids := *result.MessageIDs; ids != (ReparseMessageIDs{Stored: 6, Parsed: 6, StoredInNZB: 6}) {
		t.Errorf("message IDs = %+v", ids)
	}
	if !bytes.Equal(p.metaLocked(t), old) {
		t.Fatal("a dry run wrote metadata")
	}

	journal := NewReparseJournal()
	commit := func(c ReparseCommit) error { _, err := journal.Append(p.id, c, nil); return err }
	reparseStored(t, u, parsed.ID, ReparseOptions{Commit: commit}, ReparseRepaired)
	if !bytes.Equal(p.serve(t, "Release.mkv", int64(len(movie))), movie) {
		t.Error("the repaired map does not serve the posted file")
	}
	if _, records, err := journal.Close(); err != nil || records != 1 {
		t.Errorf("journal has %d records, %v", records, err)
	}
	if again := reparseStored(t, u, parsed.ID, ReparseOptions{}, ReparseUnchanged); len(again.Files) != 0 {
		t.Errorf("a whole file is reported after the repair: %+v", again.Files)
	}
}

// The volumes behind an archived file are found again from the article numbers.
func TestReparseStoredArchives(t *testing.T) {
	for _, tc := range []struct{ dir, password string }{
		{"rar5-multi", ""}, {"rar4-multi", ""}, {"rar5-files", ""}, {"7z-firstsmall", ""}, {"7z-single", ""}, {"7z-solid", ""},
		{"zip-split", ""}, {"zip-stored", ""}, {"rar5-aes", "secret"}, {"rar4-hp", "secret"}, {"7z-aes", "secret"},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			p := importPost(t, tc.dir, tc.password)
			imported, err := p.u.GetNZB(p.id)
			if err != nil {
				t.Fatal(err)
			}
			ids := imported.FileIDs()
			want := make([][]byte, len(ids))
			for i, id := range ids {
				want[i] = p.serve(t, id, imported.Files[i].Size)
			}
			p.change(t, func(nzb *storage.NZB) { storeSizes(nzb, 3600) })
			if bytes.Equal(p.serve(t, ids[0], min(imported.Files[0].Size, 3700)), want[0][:min(len(want[0]), 3700)]) {
				t.Fatal("the wrong map serves the right bytes; it proves nothing")
			}
			reparseStored(t, p.u, p.id, ReparseOptions{}, ReparseRepaired)
			repaired, err := p.u.GetNZB(p.id)
			if err != nil {
				t.Fatal(err)
			}
			if got := repaired.FileIDs(); !slices.Equal(got, ids) {
				t.Fatalf("files %q, want %q", got, ids)
			}
			for i, id := range ids {
				if !bytes.Equal(p.serve(t, id, int64(len(want[i]))), want[i]) || repaired.Files[i].Size != int64(len(want[i])) {
					t.Errorf("%s is not served as it was imported", id)
				}
			}
		})
	}
}

// rarVolumes stores one file in a RAR5 set. Every volume ends with padding that
// belongs to no file, like a recovery record.
func rarVolumes(name string, data []byte, perVolume, padding int) []testutil.PostedFile {
	header := func(content []byte) []byte {
		content = append(binary.AppendUvarint(nil, uint64(len(content))), content...)
		return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(content)), content...)
	}
	var out []testutil.PostedFile
	for part := range slices.Chunk(data, perVolume) {
		n := len(out)
		main := []byte{testRAR5HeaderTypeMain, 0, 0x01}
		flags, more := byte(testRAR5HeaderFlagDataArea), byte(0)
		if n > 0 {
			main = []byte{testRAR5HeaderTypeMain, 0, 0x01 | 0x02, byte(n)}
			flags |= 0x08
		}
		if (n+1)*perVolume < len(data) {
			flags |= 0x10
			more = 1
		}
		file := binary.AppendUvarint([]byte{testRAR5HeaderTypeFile, flags}, uint64(len(part)))
		file = binary.AppendUvarint(append(file, 0), uint64(len(data)))
		file = append(append(file, 0, 0, 1, byte(len(name))), name...) // attributes, stored, Unix
		out = append(out, testutil.PostedFile{Name: fmt.Sprintf("post.part%02d.rar", n+1), Data: slices.Concat([]byte(testRAR5Signature),
			header(main), header(file), part, header([]byte{testRAR5HeaderTypeEndOfArc, 0, more}), make([]byte, padding))})
	}
	return out
}

// What the stored map lacks cannot come back. Then nothing is written, and the
// report says that the file is short.
func TestReparseStoredMapThatLacksArticles(t *testing.T) {
	const articleSize, storedSize = 50_000, 18_000
	content := noise(2_000_000)
	movie := matroska(uint64(len(content)), content)
	var pieces []testutil.PostedFile
	for part := range slices.Chunk(movie, 500_000) {
		pieces = append(pieces, testutil.PostedFile{Name: fmt.Sprintf("piece.part%d.mkv", len(pieces)+1), Data: part})
	}
	without := func(posts ...string) func(*storage.NZBFile) {
		return func(file *storage.NZBFile) {
			file.Segments = slices.DeleteFunc(file.Segments, func(s storage.NZBSegment) bool {
				return slices.ContainsFunc(posts, func(post string) bool { return strings.HasPrefix(bareMessageID(s.MessageID), post) })
			})
		}
	}
	for name, tc := range map[string]struct {
		files  []testutil.PostedFile
		change func(*storage.NZBFile)
		size   int64 // that the map stores for each article
		action string
		reason string // in the error
		check  string // of the file, or empty if it is not reported
	}{
		"whole set":                   {rarVolumes("movie.mkv", movie, 300_000, 0), without(), storedSize, ReparseWouldRepair, "", SizeCheckMatch},
		"set with unlisted ends":      {rarVolumes("movie.mkv", movie, 300_000, 170_000), without(), storedSize, ReparseParseError, "yEnc header declares", SizeCheckShort},
		"the same, right sizes":       {rarVolumes("movie.mkv", movie, 300_000, 170_000), without(), articleSize, ReparseParseError, "yEnc header declares", ""},
		"set without a volume":        {rarVolumes("movie.mkv", movie, 300_000, 0), without("post.part03.rar-"), storedSize, ReparseParseError, "volume", SizeCheckShort},
		"set without its last":        {rarVolumes("movie.mkv", movie, 300_000, 0), without("post.part07.rar-"), storedSize, ReparseParseError, "volume", SizeCheckShort},
		"set without an article":      {rarVolumes("movie.mkv", movie, 300_000, 0), without("post.part03.rar-4"), storedSize, ReparseParseError, "lacks an article", SizeCheckShort},
		"set, a volume lacks its end": {rarVolumes("movie.mkv", movie, 300_000, 0), without("post.part03.rar-7"), storedSize, ReparseParseError, "has 6 of 7 articles", SizeCheckShort},
		"set, right sizes, no third":  {rarVolumes("movie.mkv", movie, 300_000, 0), without("post.part03.rar-"), articleSize, ReparseParseError, "volume", SizeCheckShort},
		"loose file":                  {[]testutil.PostedFile{{Name: "movie.mkv", Data: movie}}, without(), articleSize, ReparseUnchanged, "", ""},
		"loose file without its end":  {[]testutil.PostedFile{{Name: "movie.mkv", Data: movie}}, without("movie.mkv-40", "movie.mkv-41"), articleSize, ReparseParseError, "has 39 of 41 articles", SizeCheckShort},
		"the same, wrong sizes":       {[]testutil.PostedFile{{Name: "movie.mkv", Data: movie}}, without("movie.mkv-40", "movie.mkv-41"), storedSize, ReparseParseError, "has 39 of 41 articles", SizeCheckShort},
		"loose file without its last": {[]testutil.PostedFile{{Name: "movie.mkv", Data: movie}}, without("movie.mkv-41"), storedSize, ReparseParseError, "has 40 of 41 articles", SizeCheckShort},
		"pieces":                      {pieces, without(), storedSize, ReparseWouldRepair, "", SizeCheckMatch},
		"pieces, one missing":         {pieces, without("piece.part3.mkv-"), articleSize, ReparseUnchanged, "", SizeCheckShort},
	} {
		t.Run(name, func(t *testing.T) {
			u, server := newNewsUsenet(t) // its own, as articles are cached by ID
			document := server.Post(articleSize, tc.files...)
			parsed, groups, err := u.analyzer.Parse(t.Context(), "Release.nzb", document)
			if err != nil {
				t.Fatal(err)
			}
			if parsed, err = u.analyzer.Process(t.Context(), parsed, groups); err != nil {
				t.Fatal(err)
			}
			parsed.Status = NZBStatusCompleted
			tc.change(&parsed.Files[0])
			storeSizes(parsed, tc.size)
			mustAddNZB(t, u.nzbStorage, parsed)
			p := &importedPost{u: u, id: parsed.ID}
			old := p.metaLocked(t)

			result := reparseStored(t, u, parsed.ID, ReparseOptions{DryRun: true}, tc.action)
			if !strings.Contains(result.Error, tc.reason) || result.Retryable || (result.Error != "") != (tc.action == ReparseParseError) {
				t.Errorf("error %q, retryable %v", result.Error, result.Retryable)
			}
			if tc.check == "" {
				if len(result.Files) != 0 {
					t.Errorf("a whole file is reported: %+v", result.Files)
				}
			} else if len(result.Files) != 1 || result.Files[0].SizeCheck != tc.check || result.Files[0].DeclaredSize != int64(len(movie)) {
				t.Fatalf("files = %+v, want one that is %s", result.Files, tc.check)
			}
			commit := func(ReparseCommit) error {
				if tc.action != ReparseWouldRepair {
					t.Error("something was committed")
				}
				return nil
			}
			if tc.action != ReparseWouldRepair {
				reparseStored(t, u, parsed.ID, ReparseOptions{Force: true, AllowDifferentPost: true, Commit: commit}, tc.action)
				if !bytes.Equal(p.metaLocked(t), old) {
					t.Error("metadata was written")
				}
				return
			}
			reparseStored(t, u, parsed.ID, ReparseOptions{Commit: commit}, ReparseRepaired)
			size := result.Files[0].NewSize
			if got := p.serve(t, parsed.Files[0].Name, size); !bytes.Equal(got, movie[:size]) {
				t.Error("the repaired map does not serve the posted bytes")
			}
		})
	}
}

// The parts of every posted file must add up to the size that its yEnc header
// declares, also when the source is an NZB. The last article would be stored longer
// than it is.
func TestReparseRefusesAnNZBWhosePartsMissTheDeclaredSize(t *testing.T) {
	const articleSize = 50_000
	content := noise(2_000_000)
	movie := matroska(uint64(len(content)), content)
	loose := []testutil.PostedFile{{Name: "movie.mkv", Data: movie}}
	set := rarVolumes("movie.mkv", movie, 300_000, 0) // of 7 articles
	// With its 8th article unlisted, this volume looks like the others.
	longer := slices.Clone(set)
	longer[2].Data = append(slices.Clone(longer[2].Data), make([]byte, 50_000)...)
	for name, tc := range map[string]struct {
		files   []testutil.PostedFile
		without string
		reason  string
	}{
		"loose file":      {loose, "movie.mkv-41", `has 40 of 41 articles: its yEnc header declares`},
		"volume":          {set, "post.part03.rar-7", `"post.part03.rar" has 6 of 7 articles`},
		"a longer volume": {longer, "post.part03.rar-8", `"post.part03.rar" has 7 of 8 articles`},
	} {
		t.Run(name, func(t *testing.T) {
			u, server := newNewsUsenet(t) // its own, as articles are cached by ID
			document := server.Post(articleSize, tc.files...)
			parsed, groups, err := u.analyzer.Parse(t.Context(), "Release.nzb", document)
			if err != nil {
				t.Fatal(err)
			}
			if parsed, err = u.analyzer.Process(t.Context(), parsed, groups); err != nil {
				t.Fatal(err)
			}
			parsed.Status = NZBStatusCompleted
			storeSizes(parsed, 18_000)
			mustAddNZB(t, u.nzbStorage, parsed)
			segment := regexp.MustCompile(`<segment [^>]*>` + regexp.QuoteMeta(tc.without+"@post") + `</segment>`)
			if n := len(segment.FindAll(document, -1)); n != 1 {
				t.Fatalf("the NZB lists %s %d times", tc.without, n)
			}
			p := &importedPost{u: u, id: parsed.ID, document: segment.ReplaceAll(document, nil)}
			old := p.metaLocked(t)
			result := p.reparse(t, ReparseOptions{Force: true, AllowDifferentPost: true}, ReparseParseError)
			if !strings.Contains(result.Error, tc.reason) || result.Retryable {
				t.Errorf("error %q, retryable %v, want %q", result.Error, result.Retryable, tc.reason)
			}
			if !bytes.Equal(p.metaLocked(t), old) {
				t.Error("metadata was written")
			}

			p.document = document
			p.reparse(t, ReparseOptions{}, ReparseRepaired)
			if !bytes.Equal(p.serve(t, parsed.Files[0].Name, int64(len(movie))), movie) {
				t.Error("the whole NZB does not lead to the posted file")
			}
		})
	}
}

// A provider that does not answer says nothing about the stored map.
func TestReparseStoredMapDuringAnOutage(t *testing.T) {
	p := importPost(t, "7z-aes-tail", "secret")
	p.server.Close()
	p.change(t, func(nzb *storage.NZB) {
		for i := range nzb.Files[0].Segments {
			nzb.Files[0].Segments[i].MessageID = fmt.Sprintf("later%d@serve", i) // not cached
		}
	})
	if result := reparseStored(t, p.u, p.id, ReparseOptions{}, ReparseParseError); !result.Retryable || len(result.Files) != 0 {
		t.Errorf("retryable %v, files %+v", result.Retryable, result.Files)
	}
}

func TestStoredManifest(t *testing.T) {
	// file maps articles like "a1": the first letter is the posted file.
	file := func(name string, kind storage.NZBFileType, articles ...string) storage.NZBFile {
		f := storage.NZBFile{Name: name, FileType: kind, Groups: []string{"alt.test"}}
		for _, id := range articles {
			number, _ := strconv.Atoi(id[1:])
			s := storage.NZBSegment{Number: number, MessageID: id, Bytes: 1, Group: "post"}
			if id[0] == '-' {
				s.MessageID = ""
			}
			f.Segments = append(f.Segments, s)
		}
		return f
	}
	const rar, sevenZip, zip, media = storage.NZBFileTypeRar, storage.NZBFileTypeSevenZip, storage.NZBFileTypeZip, storage.NZBFileTypeMedia
	for name, tc := range map[string]struct {
		files []storage.NZBFile
		want  []string // name: articles
		err   string
	}{
		"loose file":         {files: []storage.NZBFile{file("a.mkv", media, "a1", "a2", "a3")}, want: []string{"a.mkv: a1 a2 a3"}},
		"numbered from zero": {files: []storage.NZBFile{file("a.mkv", media, "a0", "a1")}, want: []string{"a.mkv: a0 a1"}},
		"pieces":             {files: []storage.NZBFile{file("a.mkv", media, "a1", "a2", "b1")}, want: []string{"a.mkv.001: a1 a2", "a.mkv.002: b1"}},
		"files that meet in a volume": {files: []storage.NZBFile{file("1.mkv", rar, "a1", "a2", "b1", "b2"), file("2.mkv", rar, "b2", "b3", "c1"), file("3.mkv", rar, "c1", "c2")},
			want: []string{"stored set 1.part001.rar: a1 a2", "stored set 1.part002.rar: b1 b2 b3", "stored set 1.part003.rar: c1 c2"}},
		"two sets": {files: []storage.NZBFile{file("1.mkv", sevenZip, "a1", "b1"), file("2.mkv", zip, "c1", "d1"), file("3.mkv", zip, "e1")},
			want: []string{"stored set 1.7z.001: a1", "stored set 1.7z.002: b1", "stored set 2.z01: c1", "stored set 2.zip: d1", "stored set 3.zip: e1"}},
		"nested volumes that meet in an article": {files: []storage.NZBFile{file("1.mkv", rar, "a1", "a2", "a2", "a3")}, want: []string{"stored set 1.part001.rar: a1 a2 a3"}},

		"an article in two places":   {files: []storage.NZBFile{file("1.mkv", rar, "a1", "b1", "a2", "b1")}, err: "two places"},
		"a gap":                      {files: []storage.NZBFile{file("a.mkv", media, "a1", "a3")}, err: "lacks an article"},
		"an empty message ID":        {files: []storage.NZBFile{file("a.mkv", media, "a1", "-2", "a3")}, err: "lacks an article"},
		"a volume without its start": {files: []storage.NZBFile{file("1.mkv", rar, "a1", "a2", "b2", "b3")}, err: "lacks an article"},
		"a file without its start":   {files: []storage.NZBFile{file("a.mkv", media, "a2", "a3")}, err: "lacks an article"},
		"files out of order":         {files: []storage.NZBFile{file("2.mkv", rar, "b2", "b3", "c1"), file("1.mkv", rar, "a1", "b1", "b2")}, err: "does not tell which volume"},
		"an article of another file": {files: []storage.NZBFile{file("b.mkv", media, "b1", "b2"), file("a.mkv", media, "a1", "b2")}, err: "does not tell which volume"},
		"files in reverse":           {files: []storage.NZBFile{file("2.mkv", rar, "b1", "b2"), file("1.mkv", rar, "a1", "b1")}, err: "does not tell the order"},
		"volumes out of order":       {files: []storage.NZBFile{file("1.mkv", rar, "a1", "b1", "c1"), file("2.mkv", rar, "b1", "d1")}, err: "does not tell the order"},
		"no articles":                {files: []storage.NZBFile{file("a.mkv", media)}, err: "no articles"},
	} {
		t.Run(name, func(t *testing.T) {
			document, err := storedManifest(&storage.NZB{Files: tc.files, Password: "secret"})
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("error %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, f := range document.Files {
				var ids []string
				for _, s := range f.Segments {
					ids = append(ids, s.MessageID)
				}
				got = append(got, f.Filename+": "+strings.Join(ids, " "))
				if !slices.Equal(f.Groups, []string{"alt.test"}) {
					t.Errorf("%s: groups %q", f.Filename, f.Groups)
				}
			}
			if !slices.Equal(got, tc.want) || document.Metadata["password"] != "secret" {
				t.Errorf("posted files %q, want %q", got, tc.want)
			}
		})
	}
}
