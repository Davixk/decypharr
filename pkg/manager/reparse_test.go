package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// contentCachingMount is a mount with a cache of file contents.
type contentCachingMount struct {
	forgetRecorder
	dropped []string
}

func (c *contentCachingMount) DropEntryCache(folder string) int {
	c.dropped = append(c.dropped, folder)
	return 0
}

const reparsedSize = 30014

// newReparseFixture returns a manager with one encrypted entry whose stored map
// says that it is not encrypted, and the NZB of that entry. A sweep has already
// condemned the entry.
func newReparseFixture(t *testing.T) (*Manager, *storage.Entry, []byte, *contentCachingMount) {
	t.Helper()
	config.Reset()
	t.Cleanup(config.Reset)
	m, _ := newUsenetStateTestManager(t)
	mount := &contentCachingMount{}
	m.mountManager = mount

	archive, err := os.ReadFile(filepath.Join("..", "usenet", "archive", "testdata", "7z-aes-tail", "movie.7z"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	const articleSize = 10000
	parts := (len(archive) + articleSize - 1) / articleSize
	var document strings.Builder
	fmt.Fprintf(&document, `<?xml version="1.0" encoding="UTF-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"><head><meta type="password">secret</meta></head>`+
		`<file poster="p" date="1700000000" subject="&quot;movie.7z&quot; yEnc (1/%d)"><groups><group>alt.test</group></groups><segments>`, parts)
	for part := range parts {
		offset := part * articleSize
		encoded := nntpd.Encode(archive[offset:min(offset+articleSize, len(archive))], "movie.7z", part+1, int64(len(archive)), int64(offset))
		server.AddArticle(fmt.Sprintf("<p%d@reparse>", part+1), encoded)
		fmt.Fprintf(&document, `<segment bytes="%d" number="%d">p%d@reparse</segment>`, len(encoded), part+1, part+1)
	}
	document.WriteString(`</segments></file></nzb>`)

	host, port := server.Addr()
	cfg := config.Get()
	cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}
	u, err := usenet.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })
	m.usenet = u
	nzb, groups, err := u.Parse(t.Context(), "Release.nzb", []byte(document.String()), "")
	if err != nil {
		t.Fatal(err)
	}
	if nzb, err = u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatal(err)
	}
	if err := u.NZBStorage().DeleteNZB(nzb.ID); err != nil {
		t.Fatal(err)
	}
	nzb.Status = usenet.NZBStatusCompleted
	nzb.Files[0].IsEncrypted, nzb.Files[0].EncryptionKey, nzb.Files[0].EncryptionIV = false, nil, nil
	nzb.Files[0].IsDeleted = true
	if err := u.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}

	added := time.Unix(1_700_000_000, 0).UTC()
	entry := &storage.Entry{
		Protocol: config.ProtocolNZB, InfoHash: nzb.ID, Name: "Release", OriginalFilename: "Release", Category: "tv",
		ActiveProvider: "usenet", AddedOn: added, Size: 5, Bytes: 5,
		IsComplete: true, Bad: true, State: storage.EntryStateError, LastError: "unreadable",
		Providers: map[string]*storage.ProviderEntry{"usenet": {Provider: "usenet", ID: nzb.ID, AddedAt: added, Progress: 1, Status: debridTypes.TorrentStatusDownloaded}},
		Files:     map[string]*storage.File{"Release.mkv": {Name: "Release.mkv", Size: 5, InfoHash: nzb.ID, AddedOn: added}},
	}
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	if err := m.storage.AddQueue(entry); err != nil {
		t.Fatal(err)
	}
	if err := m.storage.SaveEntryHealth(&storage.EntryHealth{EntryName: entry.GetFolder(), Status: storage.HealthBroken}); err != nil {
		t.Fatal(err)
	}
	stored, err := m.storage.Get(nzb.ID)
	if err != nil {
		t.Fatal(err)
	}
	return m, stored, []byte(document.String()), mount
}

func uploadOf(document []byte) func() ([]byte, error) {
	return func() ([]byte, error) { return document, nil }
}

func metaBytes(t *testing.T, id string) []byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(config.GetMainPath(), "usenet", "*", id+".meta"))
	if err == nil && len(paths) == 0 {
		paths, err = filepath.Glob(filepath.Join(config.GetMainPath(), "usenet", id+".*"))
	}
	if err != nil || len(paths) != 1 {
		t.Fatalf("metadata files %q, %v", paths, err)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestReparseNZBsRepairsInPlace(t *testing.T) {
	m, entry, document, mount := newReparseFixture(t)
	id, folder := entry.InfoHash, entry.GetFolder()
	oldMeta := metaBytes(t, id)
	req := ReparseRequest{IDs: []string{id, id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}, DryRun: true}

	report, err := m.ReparseNZBs(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if report.Requested != 1 || report.Counts[usenet.ReparseWouldRepair] != 1 || report.Journal != "" || report.Results[0].Folder != folder {
		t.Fatalf("dry run: %+v", report)
	}
	unchanged, err := m.storage.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if health, _ := m.storage.GetEntryHealth(folder); health == nil || !reflect.DeepEqual(unchanged, entry) || !bytes.Equal(metaBytes(t, id), oldMeta) ||
		len(mount.dropped) != 0 || len(mount.paths()) != 0 {
		t.Fatal("the dry run changed something")
	}

	req.DryRun = false
	if report, err = m.ReparseNZBs(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if report.Counts[usenet.ReparseRepaired] != 1 || report.Results[0].Error != "" || report.Journal == "" {
		t.Fatalf("repair: %+v", report)
	}
	for source, get := range map[string]func(string) (*storage.Entry, error){"main": m.storage.Get, "queue": m.storage.GetQueued} {
		got, err := get(id)
		if err != nil {
			t.Fatal(err)
		}
		file := got.Files["Release.mkv"]
		if len(got.Files) != 1 || file == nil || file.Size != reparsedSize || got.Size != reparsedSize || got.Bytes != reparsedSize {
			t.Errorf("%s row: files %+v, size %d", source, got.Files, got.Size)
		} else if !file.AddedOn.Equal(entry.AddedOn.Add(time.Second)) {
			t.Errorf("%s row: the file time is %v; clients cannot see that its bytes changed", source, file.AddedOn)
		}
		if got.Bad || got.State != storage.EntryStatePausedUP || got.LastError != "" {
			t.Errorf("%s row: still failed: %+v", source, got)
		}
		if got.GetFolder() != folder || got.Category != "tv" || got.ActiveProvider != "usenet" || !got.AddedOn.Equal(entry.AddedOn) || !reflect.DeepEqual(got.Providers, entry.Providers) {
			t.Errorf("%s row: the entry or its placements changed: %+v", source, got)
		}
	}
	if health, _ := m.storage.GetEntryHealth(folder); health != nil {
		t.Error("the health record still condemns the entry")
	}
	if !slices.Equal(mount.dropped, []string{folder}) || !slices.Contains(mount.paths(), "__all__/"+folder) {
		t.Errorf("mount: dropped %q, forgot %q", mount.dropped, mount.paths())
	}
	var served bytes.Buffer
	if err := m.usenet.Stream(t.Context(), id, "Release.mkv", 0, 99, &served); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(served.Bytes(), []byte{0x1a, 0x45, 0xdf, 0xa3}) {
		t.Errorf("served %x..., want the magic of an MKV", served.Bytes()[:8])
	}

	// Undo it.
	newMeta := metaBytes(t, id)
	restore := RestoreReparsedRequest{Journal: report.Journal, DryRun: true}
	undone, err := m.RestoreReparsedNZBs(restore)
	if err != nil || undone.Counts[RestoreWouldRestore] != 1 || !bytes.Equal(metaBytes(t, id), newMeta) {
		t.Fatalf("dry restore: %+v, %v", undone, err)
	}
	restore.DryRun, restore.IDs = false, []string{"unknown"}
	undone, err = m.RestoreReparsedNZBs(restore)
	if err != nil || len(undone.Results) != 1 || undone.Counts[ReparseNotFound] != 1 || !bytes.Equal(metaBytes(t, id), newMeta) {
		t.Fatalf("restore of another ID: %+v, %v", undone, err)
	}
	restore.IDs = []string{id}
	undone, err = m.RestoreReparsedNZBs(restore)
	if err != nil || undone.Counts[RestoreRestored] != 1 || undone.Results[0].Error != "" {
		t.Fatalf("restore: %+v, %v", undone, err)
	}
	if !bytes.Equal(metaBytes(t, id), oldMeta) {
		t.Error("the metadata is not restored byte for byte")
	}
	got, err := m.storage.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Size != 5 || got.Bytes != 5 || got.Files["Release.mkv"].Size != 5 || len(mount.dropped) != 2 {
		t.Errorf("restored entry: size %d, files %+v, dropped %q", got.Size, got.Files, mount.dropped)
	}
}

// Force changes the names, so the entry has to follow.
func TestReparseNZBsAppliesForcedNames(t *testing.T) {
	m, entry, document, _ := newReparseFixture(t)
	id := entry.InfoHash
	nzb, err := m.usenet.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.usenet.NZBStorage().DeleteNZB(id); err != nil {
		t.Fatal(err)
	}
	nzb.Files[0].Name = "Old.mkv"
	if err := m.usenet.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	if err := m.mutateReparsedEntry(id, func(e *storage.Entry) {
		e.Files = map[string]*storage.File{"Old.mkv": {Name: "Old.mkv", Size: 5, InfoHash: id, AddedOn: e.AddedOn}}
	}); err != nil {
		t.Fatal(err)
	}
	req := ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)},
		Overrides: map[string]ReparseOverride{"another": {Force: true}, id: {AllowDifferentPost: true}}}
	files := func() []string {
		got, err := m.storage.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for key := range got.Files {
			names = append(names, key)
		}
		return names
	}
	report, err := m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseConflict] != 1 || report.Journal != "" || !slices.Equal(files(), []string{"Old.mkv"}) {
		t.Fatalf("without force: %+v, %v", report, err)
	}
	req.Overrides[id] = ReparseOverride{Force: true}
	report, err = m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 || !slices.Equal(files(), []string{"Release.mkv"}) {
		t.Fatalf("with force: %+v, %v, files %q", report, err, files())
	}
	undone, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: report.Journal})
	if err != nil || undone.Counts[RestoreRestored] != 1 || !slices.Equal(files(), []string{"Old.mkv"}) {
		t.Fatalf("restore: %+v, %v, files %q", undone, err, files())
	}
}

func TestReparseNZBsReportsEveryEntry(t *testing.T) {
	m, entry, document, _ := newReparseFixture(t)
	torrent := &storage.Entry{Protocol: config.ProtocolTorrent, InfoHash: "torrent", Name: "Torrent", AddedOn: entry.AddedOn, Files: map[string]*storage.File{}}
	if err := m.storage.AddOrUpdate(torrent); err != nil {
		t.Fatal(err)
	}
	broken := func() ([]byte, error) { return nil, errors.New("broken upload") }
	report, err := m.ReparseNZBs(t.Context(), ReparseRequest{
		IDs:     []string{entry.InfoHash, "torrent", "gone", "manager-state-nzb"},
		Uploads: map[string]func() ([]byte, error){entry.InfoHash: broken, "torrent": uploadOf(document)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, result := range report.Results {
		actions = append(actions, result.Action)
	}
	// The last one is an entry without metadata.
	if want := []string{ReparseError, ReparseError, ReparseNotFound, ReparseNotFound}; !slices.Equal(actions, want) {
		t.Errorf("actions = %q, want %q", actions, want)
	}
	if !strings.Contains(report.Results[0].Error, "broken upload") || !strings.Contains(report.Results[1].Error, "not a usenet entry") {
		t.Errorf("errors: %+v", report.Results)
	}

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	report, err = m.ReparseNZBs(ended, ReparseRequest{IDs: []string{entry.InfoHash}})
	if err != nil || report.Counts[ReparseError] != 1 {
		t.Errorf("ended request: %+v, %v", report, err)
	}

	if _, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{""}}); !errors.Is(err, ErrReparseEmpty) {
		t.Errorf("empty list: %v", err)
	}
	many := make([]string, MaxReparseBatch+1)
	for i := range many {
		many[i] = fmt.Sprint(i)
	}
	if _, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: many}); !errors.Is(err, ErrReparseTooMany) {
		t.Errorf("long list: %v", err)
	}
	m.reparseMu.Lock()
	defer m.reparseMu.Unlock()
	if _, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{"gone"}}); !errors.Is(err, ErrReparseRunning) {
		t.Errorf("second run: %v", err)
	}
	if _, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: "reparse-nzb-1.jsonl"}); !errors.Is(err, ErrReparseRunning) {
		t.Errorf("restore during a run: %v", err)
	}
}

// The journal of a run holds many entries. A restore of some must stop there.
func TestRestoreReparsedNZBsKeepsToItsList(t *testing.T) {
	m, entry, _, _ := newReparseFixture(t)
	journal := usenet.NewReparseJournal()
	for _, id := range []string{"first", entry.InfoHash, "last"} {
		if err := journal.Append(id, usenet.ReparseCommit{OldMeta: metaBytes(t, entry.InfoHash)}, reparseEntryState{}); err != nil {
			t.Fatal(err)
		}
	}
	name, _, err := journal.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		ids  []string
		want []string
	}{
		{[]string{entry.InfoHash}, []string{RestoreUnchanged}},
		{nil, []string{ReparseNotFound, RestoreUnchanged, ReparseNotFound}},
	} {
		report, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: name, IDs: tc.ids})
		if err != nil {
			t.Fatal(err)
		}
		var actions []string
		for _, result := range report.Results {
			actions = append(actions, result.Action)
		}
		if !slices.Equal(actions, tc.want) {
			t.Errorf("restore of %q: %q, want %q", tc.ids, actions, tc.want)
		}
	}
}
