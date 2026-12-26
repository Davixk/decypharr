package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// contentCachingMount is a mount with a cache of file contents.
type contentCachingMount struct {
	forgetRecorder
	refreshedFolders [][]string
	onRefresh        func()
	refreshErr       error
}

func (c *contentCachingMount) RefreshContents(folders []string) (int, error) {
	c.refreshedFolders = append(c.refreshedFolders, slices.Clone(folders))
	if c.onRefresh != nil {
		c.onRefresh()
	}
	return 0, c.refreshErr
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
	m.activeStreams = xsync.NewMap[string, *ActiveStream]()
	m.customFolders = &CustomFolders{
		folders: []string{"releases", "others", "unfiltered"},
		filters: map[string][]directoryFilter{
			"releases": {{filterType: filterByRegex, regex: regexp.MustCompile("^Release")}},
			"others":   {{filterType: filterByRegex, regex: regexp.MustCompile("^Other")}},
		},
	}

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

// projected checks that a dry run reported what the real one then did.
func projected(t *testing.T, dry, real *ReparseReport) {
	t.Helper()
	if !dry.DryRun || real.DryRun || len(dry.Results) != 1 || len(real.Results) != 1 || len(real.Results[0].WebDAVPaths) == 0 {
		t.Fatalf("not a dry and a real run of one entry: %+v, %+v", dry, real)
	}
	want, _ := json.MarshalIndent([]any{real.ReparseCacheReport, real.Results[0].ReparseExposure}, "", " ")
	if got, _ := json.MarshalIndent([]any{dry.ReparseCacheReport, dry.Results[0].ReparseExposure}, "", " "); !bytes.Equal(got, want) {
		t.Errorf("the dry run reported\n%s\nthe real one\n%s", got, want)
	}
	if !reflect.DeepEqual(dry.Results[0].Files, real.Results[0].Files) {
		t.Errorf("the dry run reported files %+v, the real one %+v", dry.Results[0].Files, real.Results[0].Files)
	}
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
	dry := report
	unchanged, err := m.storage.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if health, _ := m.storage.GetEntryHealth(folder); health == nil || !reflect.DeepEqual(unchanged, entry) || !bytes.Equal(metaBytes(t, id), oldMeta) ||
		len(mount.refreshedFolders) != 0 || report.Results[0].NZB != nil {
		t.Fatal("the dry run changed something")
	}

	// The first listing caches the old time. The refresh must not see it.
	shownTime := func() time.Time {
		_, children := m.GetTorrentChildren(folder)
		if len(children) != 1 {
			t.Fatalf("listing = %+v", children)
		}
		return children[0].ModTime()
	}
	if got := shownTime(); !got.Equal(entry.AddedOn) {
		t.Fatalf("time before the repair = %v", got)
	}
	mount.onRefresh = func() {
		if !shownTime().After(entry.AddedOn) || bytes.Equal(metaBytes(t, id), oldMeta) {
			t.Error("the mount was refreshed before the new contents and times were in place")
		}
	}
	m.reparseTestHook = func(string) error {
		if bytes.Equal(metaBytes(t, id), oldMeta) {
			t.Error("the new time is stored before the new metadata")
		}
		if !shownTime().Equal(entry.AddedOn) || len(mount.refreshedFolders) != 0 {
			t.Error("the new time was visible before the metadata was in place")
		}
		return nil
	}
	started := time.Now().Truncate(time.Second)

	req.DryRun = false
	if report, err = m.ReparseNZBs(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	m.reparseTestHook, mount.onRefresh = nil, nil
	if report.Counts[usenet.ReparseRepaired] != 1 || report.Results[0].Error != "" || report.Journal == "" || report.Results[0].NZB != nil {
		t.Fatalf("repair: %+v", report)
	}
	projected(t, dry, report)
	for source, get := range map[string]func(string) (*storage.Entry, error){"main": m.storage.Get, "queue": m.storage.GetQueued} {
		got, err := get(id)
		if err != nil {
			t.Fatal(err)
		}
		file := got.Files["Release.mkv"]
		if len(got.Files) != 1 || file == nil || file.Size != reparsedSize || got.Size != reparsedSize || got.Bytes != reparsedSize {
			t.Errorf("%s row: files %+v, size %d", source, got.Files, got.Size)
		} else if file.ModTime().Before(started) || !file.AddedOn.Equal(entry.AddedOn) {
			t.Errorf("%s row: the file is dated %v (added %v); clients cannot see that its bytes changed", source, file.ModTime(), file.AddedOn)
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
	// It leaves __bad__ and joins the custom folder. What was cached under either
	// name is old.
	exposed := []string{"__all__/Release", "__bad__/Release", "nzbs/Release", "releases/Release"}
	if len(mount.refreshedFolders) != 1 || !slices.Equal(mount.refreshedFolders[0], exposed) {
		t.Errorf("refreshed %q, want %q once", mount.refreshedFolders, exposed)
	}
	var paths []string
	for _, dir := range exposed {
		paths = append(paths, dir+"/Release.mkv")
	}
	if got := report.Results[0]; !slices.Equal(got.WebDAVPaths, paths) || got.MountError != "" {
		t.Errorf("reported paths %q, mount error %q, want %q", got.WebDAVPaths, got.MountError, paths)
	}
	repairedTime := shownTime()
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
	if got.Size != 5 || got.Bytes != 5 || got.Files["Release.mkv"].Size != 5 || len(mount.refreshedFolders) != 2 || len(undone.Results[0].WebDAVPaths) != 3 {
		t.Errorf("restored entry: size %d, files %+v, refreshed %q, reported %q", got.Size, got.Files, mount.refreshedFolders, undone.Results[0].WebDAVPaths)
	}
	if !shownTime().After(repairedTime) {
		t.Errorf("the restore dates the file %v, not after the repair (%v)", shownTime(), repairedTime)
	}
}

// The article that condemned the entry is still in the new map. The map is repaired,
// but the entry must not look healthy.
func TestReparseNZBsLeavesAnEntryBadWhileItsArticleIsMissing(t *testing.T) {
	m, entry, document, _ := newReparseFixture(t)
	id := entry.InfoHash
	store := m.usenet.NZBStorage()
	nzb, err := store.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	nzb.Files[0].FailedArticles = []storage.NZBFailedArticle{{MessageID: nzb.Files[0].Segments[1].MessageID, Segment: 1}}
	nzb.IsBad, nzb.Status, nzb.FailMessage = true, usenet.NZBStatusFailed, "430 no such article"
	if err := store.DeleteNZB(id); err != nil {
		t.Fatal(err)
	}
	if err := store.AddNZB(nzb); err != nil {
		t.Fatal(err)
	}

	req := ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}, DryRun: true}
	dry, err := m.ReparseNZBs(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.DryRun = false
	report, err := m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 {
		t.Fatalf("repair: %+v, %v", report, err)
	}
	projected(t, dry, report)
	for _, result := range []ReparseResult{dry.Results[0], report.Results[0]} {
		if data, _ := json.Marshal(result); !bytes.Contains(data, []byte(`"marks":[{"name":"Release.mkv","mark":"kept"}]`)) || bytes.Contains(data, []byte("failed_marks")) {
			t.Errorf("report = %s, want the mark as kept", data)
		}
	}
	for source, get := range map[string]func(string) (*storage.Entry, error){"main": m.storage.Get, "queue": m.storage.GetQueued} {
		got, err := get(id)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Bad || got.LastError == "" || got.Size != reparsedSize {
			t.Errorf("%s row: bad = %v, error %q, size %d, want the new size on an entry that is still bad", source, got.Bad, got.LastError, got.Size)
		}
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
	if _, _, err := m.storage.MutateEntryIfPresent(id, func(e *storage.Entry) (bool, error) {
		e.Files = map[string]*storage.File{"Old.mkv": {Name: "Old.mkv", Size: 5, InfoHash: id, AddedOn: e.AddedOn}}
		return true, nil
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
	// Folders that the entry leaves and joins with the new name.
	for folder, filter := range map[string]directoryFilter{
		"left":    {filterType: filterByFilesRegex, regex: regexp.MustCompile("^old")},
		"joined":  {filterType: filterByFilesRegex, regex: regexp.MustCompile("^release")},
		"without": {filterType: filterByNotFilesRegex, regex: regexp.MustCompile("^old")},
	} {
		m.customFolders.folders = append(m.customFolders.folders, folder)
		m.customFolders.filters[folder] = []directoryFilter{filter}
	}
	if _, _, err := m.storage.MutateEntryIfPresent(id, func(e *storage.Entry) (bool, error) { e.Bad = false; return true, nil }); err != nil {
		t.Fatal(err)
	}
	req.DryRun = true
	dry, err := m.ReparseNZBs(t.Context(), req)
	if err != nil || dry.Counts[usenet.ReparseWouldRepair] != 1 || !slices.Equal(files(), []string{"Old.mkv"}) {
		t.Fatalf("dry run with force: %+v, %v", dry, err)
	}
	req.DryRun = false
	report, err = m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 || !slices.Equal(files(), []string{"Release.mkv"}) {
		t.Fatalf("with force: %+v, %v, files %q", report, err, files())
	}
	projected(t, dry, report)
	for _, path := range []string{"__all__/Release/Old.mkv", "__all__/Release/Release.mkv", "left/Release/Old.mkv", "joined/Release/Release.mkv", "without/Release/Release.mkv"} {
		if !slices.Contains(report.Results[0].WebDAVPaths, path) {
			t.Errorf("reported paths %q lack %s", report.Results[0].WebDAVPaths, path)
		}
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
		if _, err := journal.Append(id, usenet.ReparseCommit{OldMeta: metaBytes(t, entry.InfoHash)}, reparseEntryState{}); err != nil {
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

// An rclone cache that compares sizes only drops a file of another size by itself.
// One of the same size has to be purged.
func TestReparseNZBsReportsWhatAFileCacheKeeps(t *testing.T) {
	exposed := []string{"__all__/Release/Release.mkv", "__bad__/Release/Release.mkv", "nzbs/Release/Release.mkv", "releases/Release/Release.mkv"}
	restored := []string{"__all__/Release/Release.mkv", "nzbs/Release/Release.mkv", "releases/Release/Release.mkv"}
	type cacheReport struct {
		CacheActions map[string]int `json:"cache_actions"`
		PurgePaths   []string       `json:"purge_paths"`
		VerifyClosed []struct {
			ID    string   `json:"nzo_id"`
			Paths []string `json:"webdav_paths"`
		} `json:"verify_closed"`
		Results []struct {
			CacheAction  string `json:"cache_action"`
			CacheWarning string `json:"cache_warning"`
			OldSize      int64  `json:"old_size"`
			NewSize      int64  `json:"new_size"`
		} `json:"results"`
	}
	for _, tc := range []struct {
		listed       int64 // before the repair
		repair, undo string
	}{
		{listed: reparsedSize - 1, repair: CacheSizeGrew, undo: CacheSizeShrank},
		{listed: reparsedSize + 1, repair: CacheSizeShrank, undo: CacheSizeGrew},
		{listed: reparsedSize, repair: CacheSizeUnchanged, undo: CacheSizeUnchanged},
	} {
		t.Run(tc.repair, func(t *testing.T) {
			m, entry, document, _ := newReparseFixture(t)
			id := entry.InfoHash
			if _, _, err := m.storage.MutateEntryIfPresent(id, func(e *storage.Entry) (bool, error) {
				e.Files["Release.mkv"].Size, e.Size, e.Bytes = tc.listed, tc.listed, tc.listed
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			check := func(report any, class string, oldSize, newSize int64, paths []string) {
				t.Helper()
				data, err := json.Marshal(report)
				if err != nil {
					t.Fatal(err)
				}
				var got cacheReport
				if err := json.Unmarshal(data, &got); err != nil || len(got.Results) != 1 {
					t.Fatalf("%s: %v", data, err)
				}
				want := map[string]int{CacheSizeGrew: 0, CacheSizeShrank: 0, CacheSizeUnchanged: 0}
				want[class]++
				if result := got.Results[0]; result.CacheAction != class || result.OldSize != oldSize || result.NewSize != newSize ||
					(result.CacheWarning != "") != (class == CacheSizeShrank) || !maps.Equal(got.CacheActions, want) {
					t.Errorf("%+v, counts %v, want %s from %d to %d", result, got.CacheActions, class, oldSize, newSize)
				}
				purge := []string{}
				if class == CacheSizeUnchanged {
					purge = paths
				}
				if got.PurgePaths == nil || !slices.Equal(got.PurgePaths, purge) {
					t.Errorf("purge_paths = %q, want %q", got.PurgePaths, purge)
				}
				if class != CacheSizeShrank {
					if got.VerifyClosed == nil || len(got.VerifyClosed) != 0 {
						t.Errorf("verify_closed = %+v", got.VerifyClosed)
					}
				} else if len(got.VerifyClosed) != 1 || got.VerifyClosed[0].ID != id || !slices.Equal(got.VerifyClosed[0].Paths, paths) {
					t.Errorf("verify_closed = %+v, want %q", got.VerifyClosed, paths)
				}
			}
			req := ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}, DryRun: true}
			report, err := m.ReparseNZBs(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			check(report, tc.repair, tc.listed, reparsedSize, exposed)
			// A listing in the middle stores the size that it shows, the new one.
			m.reparseTestHook = func(string) error {
				_, children := m.GetTorrentChildren(entry.GetFolder())
				prepared, errs := m.PrepareFileInfos(children)
				if len(prepared) != 1 || errs[0] != nil || entryRow(t, m, id).Size != prepared[0].Size() {
					t.Errorf("listing: %+v, %v", prepared, errs)
				}
				return nil
			}
			req.DryRun = false
			if report, err = m.ReparseNZBs(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			m.reparseTestHook = nil
			check(report, tc.repair, tc.listed, reparsedSize, exposed)
			for _, dryRun := range []bool{true, false} {
				undone, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: report.Journal, DryRun: dryRun})
				if err != nil {
					t.Fatal(err)
				}
				check(undone, tc.undo, reparsedSize, tc.listed, restored)
			}
		})
	}
}

// Every file has its own cache, so each one is listed by its own class.
func TestCompareCachedLooksAtEveryFile(t *testing.T) {
	added := time.Unix(1_700_000_000, 0)
	file := func(size int64, modified bool) storage.File {
		f := storage.File{Size: size, AddedOn: added}
		if modified {
			f.ModifiedAt = added.Add(time.Hour)
		}
		return f
	}
	deleted := file(9, true)
	deleted.Deleted = true
	pointers := func(files map[string]storage.File) map[string]*storage.File {
		all := map[string]*storage.File{"nil": nil}
		for name, f := range files {
			all[name] = &f
		}
		return all
	}
	type files = map[string]storage.File
	for name, tc := range map[string]struct {
		before, after       files
		class               string
		purge, verifyClosed []string
	}{
		"all classes": {
			files{"grew": file(1, false), "same": file(5, false), "shrank": file(9, false), "untouched": file(3, false)},
			files{"grew": file(2, true), "same": file(5, true), "shrank": file(8, true), "untouched": file(3, false)},
			CacheSizeUnchanged, []string{"a/same", "b/same"}, []string{"a/shrank", "b/shrank"},
		},
		"grew and shrank": {
			files{"grew": file(1, false), "shrank": file(9, false)},
			files{"grew": file(20, true), "shrank": file(8, true)},
			CacheSizeShrank, nil, []string{"a/shrank", "b/shrank"},
		},
		// Nothing is cached under a new name, and nothing is served under an old one.
		"no path in common": {files{"old": file(5, false), "deleted": deleted}, files{"new": file(5, true), "deleted": deleted}, "", nil, nil},
		"not shown":         {files{"deleted": file(9, false)}, files{"deleted": deleted}, "", nil, nil},
	} {
		got := compareCached(pointers(tc.before), pointers(tc.after), []string{"a", "b"})
		if got.CacheAction != tc.class || !slices.Equal(got.purge, tc.purge) || !slices.Equal(got.verifyClosed, tc.verifyClosed) ||
			(got.CacheWarning != "") != (len(tc.verifyClosed) > 0) {
			t.Errorf("%s: %+v", name, got)
		}
	}

	// Two entries of one folder have the same path.
	report := newReparseCacheReport()
	for _, id := range []string{"1", "2"} {
		report.add(id, &ReparseCacheChange{CacheAction: CacheSizeUnchanged, purge: []string{"b/x", "a/x"}})
	}
	if !slices.Equal(report.PurgePaths, []string{"a/x", "b/x"}) || report.CacheActions[CacheSizeUnchanged] != 2 {
		t.Errorf("report: %+v", report)
	}
}

// Of files that share a name, a forced repair can give that name to another one.
// Its map is the same as before, but not what the path serves.
func TestAForcedRenameDatesEveryFile(t *testing.T) {
	added := time.Unix(1_700_000_000, 0)
	entry := &storage.Entry{AddedOn: added, Files: map[string]*storage.File{
		"a.mkv": {Name: "a.mkv", Size: 5, AddedOn: added}, "a (2).mkv": {Name: "a (2).mkv", Size: 5, AddedOn: added},
	}}
	applyReparsedNZB(entry, &usenet.ReparseResult{Renamed: true, NZB: &storage.NZB{Files: []storage.NZBFile{{Name: "b.mkv", Size: 5}, {Name: "a.mkv", Size: 5}}}}, added)
	if file := entry.Files["a.mkv"]; len(entry.Files) != 2 || file == nil || !file.ModTime().After(added) {
		t.Errorf("files: %+v", entry.Files)
	}
}

func TestReparseNZBsWaitsForStreams(t *testing.T) {
	m, entry, document, mount := newReparseFixture(t)
	id := entry.InfoHash
	setSize := func(size int64) *storage.Entry {
		updated, _, err := m.storage.MutateEntryIfPresent(id, func(e *storage.Entry) (bool, error) {
			e.Files["Release.mkv"].Size, e.Size, e.Bytes = size, size, size
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.storage.MutateQueuedIfPresent(id, func(e *storage.Entry) (bool, error) {
			e.Files["Release.mkv"].Size, e.Size, e.Bytes = size, size, size
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return updated
	}
	run := func(dryRun, force bool, want string) *ReparseReport {
		t.Helper()
		report, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{id}, DryRun: dryRun,
			Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}, Overrides: map[string]ReparseOverride{id: {Force: force}}})
		if err != nil || report.Counts[want] != 1 {
			t.Fatalf("dry run %v, force %v: %+v, %v, want %s", dryRun, force, report, err, want)
		}
		return report
	}
	deferred := func(force bool) {
		t.Helper()
		before, row := metaBytes(t, id), entryRow(t, m, id)
		report := run(false, force, ReparseDeferred)
		if got := report.Results[0]; !slices.Equal(got.ActiveStreams, []string{"Release.mkv"}) || len(got.Reasons) != 1 || report.Journal != "" {
			t.Errorf("deferred: %+v, journal %q", got, report.Journal)
		}
		if !bytes.Equal(metaBytes(t, id), before) || !reflect.DeepEqual(entryRow(t, m, id), row) || len(mount.refreshedFolders) != 0 {
			t.Fatal("a deferred entry was changed")
		}
	}

	// The stored size is wrong, so the repair changes it.
	first := m.TrackStream(entry, "Release.mkv", "one")
	second := m.TrackStream(entry, "Release.mkv", "two")
	deferred(false)
	deferred(true)
	if report := run(true, false, usenet.ReparseWouldRepair); !slices.Equal(report.Results[0].ActiveStreams, []string{"Release.mkv"}) {
		t.Errorf("the dry run does not name the stream: %+v", report.Results[0])
	}

	// One of two readers is done. The other still counts.
	m.UntrackStream(first)
	entry = setSize(reparsedSize)
	deferred(false)

	// The same size: force is enough. So is the end of the stream.
	run(false, true, usenet.ReparseRepaired)
	m.UntrackStream(second)
	if len(m.GetActiveStreams()) != 0 {
		t.Error("a stream is left after its last reader")
	}
}

// entryRow reads the entry row for a comparison.
func entryRow(t *testing.T, m *Manager, id string) *storage.Entry {
	t.Helper()
	entry, err := m.storage.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func TestRestoreReparsedNZBsWaitsForStreams(t *testing.T) {
	m, entry, document, _ := newReparseFixture(t)
	id := entry.InfoHash
	other := *entry
	other.InfoHash = "other"
	otherStream := m.TrackStream(&other, "Release.mkv", "player") // of an entry with the same names
	report, err := m.ReparseNZBs(t.Context(), ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}})
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 {
		t.Fatalf("another entry's stream deferred the repair: %+v, %v", report, err)
	}
	m.UntrackStream(otherStream)

	repaired := metaBytes(t, id)
	stream := m.TrackStream(entry, "Release.mkv", "player")
	for _, force := range []bool{false, true} { // the restore brings another size
		undone, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: report.Journal, Force: force})
		if err != nil || undone.Counts[ReparseDeferred] != 1 || !bytes.Equal(metaBytes(t, id), repaired) {
			t.Fatalf("restore during a stream, force %v: %+v, %v", force, undone, err)
		}
	}
	m.UntrackStream(stream)
	undone, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: report.Journal})
	if err != nil || undone.Counts[RestoreRestored] != 1 {
		t.Fatalf("restore: %+v, %v", undone, err)
	}
}

// New metadata without a new time would leave the mounts with the old bytes, and a
// second run with nothing to repair.
func TestReparseNZBsUndoesHalfARepair(t *testing.T) {
	m, entry, document, mount := newReparseFixture(t)
	id := entry.InfoHash
	old := metaBytes(t, id)
	req := ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}}
	m.reparseTestHook = func(string) error { return errors.New("disk full") }
	report, err := m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[ReparseError] != 1 || !strings.Contains(report.Results[0].Error, "disk full") {
		t.Fatalf("report: %+v, %v", report, err)
	}
	if !bytes.Equal(metaBytes(t, id), old) || len(mount.refreshedFolders) != 0 {
		t.Fatal("the new metadata is still in place")
	}
	m.reparseTestHook = nil
	mount.refreshErr = errors.New("rclone is gone")
	report, err = m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 {
		t.Fatalf("second run: %+v, %v", report, err)
	}
	if report.Results[0].MountError != "rclone is gone" {
		t.Errorf("the failed refresh is not reported: %+v", report.Results[0])
	}
}

// What is reported and refreshed must be what the listings show.
func TestEntryFoldersAgreeWithTheListings(t *testing.T) {
	m, entry, _, _ := newReparseFixture(t)
	m.clients = xsync.NewMap[string, debrid.Client]()
	m.clients.Store("realdebrid", nil)
	added := entry.AddedOn
	for _, e := range []*storage.Entry{
		{Protocol: config.ProtocolTorrent, InfoHash: "t1", Name: "Other.Torrent", ActiveProvider: "realdebrid"},
		{Protocol: config.ProtocolTorrent, InfoHash: "t2", Name: "Other.Bad", ActiveProvider: "gone", Bad: true},
		{Protocol: config.ProtocolNZB, InfoHash: "n1", Name: "Other.NZB", ActiveProvider: "usenet"},
	} {
		e.OriginalFilename, e.AddedOn = e.Name, added
		e.Files = map[string]*storage.File{"a.mkv": {Name: "a.mkv", Size: 1, InfoHash: e.InfoHash, AddedOn: added}}
		if err := m.storage.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	groups := []string{EntryAllFolder, EntryBadFolder, EntryTorrentFolder, EntryNZBFolder, "realdebrid", "releases", "others", "unfiltered"}
	for _, id := range []string{entry.InfoHash, "t1", "t2", "n1"} {
		e, err := m.storage.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		var want []string
		for _, group := range groups {
			if _, children := m.getEntryChildren(group); slices.ContainsFunc(children, func(f FileInfo) bool { return f.Name() == e.GetFolder() }) {
				want = append(want, group+"/"+e.GetFolder())
			}
		}
		got := m.entryFolders(e)
		slices.Sort(got)
		slices.Sort(want)
		if len(want) < 2 || !slices.Equal(got, want) {
			t.Errorf("%s: %q, the listings show %q", e.Name, got, want)
		}
	}
}

// Library links of an entry that was last written under another FolderNaming use
// the name it is still listed under.
func TestReparseNZBsKeepsTheListedName(t *testing.T) {
	m, entry, document, mount := newReparseFixture(t)
	id := entry.InfoHash
	cfg, dir := config.Get(), t.TempDir()
	cfg.FolderNaming = config.WebDavUseFileName
	store, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddOrUpdate(&storage.Entry{
		Protocol: entry.Protocol, InfoHash: id, Name: "Release.mkv", OriginalFilename: "Release.mkv", ActiveProvider: "usenet",
		AddedOn: entry.AddedOn, IsComplete: true, Files: entry.Files,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// The start after the setting changed.
	cfg.FolderNaming = config.WebDavUseFileNameNoExt
	if store, err = storage.NewStorage(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m.storage = store
	listed := func() []string {
		_, children := m.getEntryChildren(EntryAllFolder)
		var names []string
		for _, child := range children {
			if strings.HasPrefix(child.Name(), "Release") {
				names = append(names, child.Name())
			}
		}
		slices.Sort(names)
		return names
	}
	both := []string{"Release", "Release.mkv"}
	if got := listed(); !slices.Equal(got, both) {
		t.Fatalf("listed as %q, want %q", got, both)
	}
	req := ReparseRequest{IDs: []string{id}, Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}, DryRun: true}
	dry, err := m.ReparseNZBs(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.DryRun = false
	report, err := m.ReparseNZBs(t.Context(), req)
	if err != nil || report.Counts[usenet.ReparseRepaired] != 1 {
		t.Fatalf("repair: %+v, %v", report, err)
	}
	projected(t, dry, report)
	if got := listed(); !slices.Equal(got, both) {
		t.Errorf("listed as %q after the repair, want %q", got, both)
	}
	for _, want := range []string{"__all__/Release", "__all__/Release.mkv"} {
		if !slices.Contains(mount.refreshedFolders[0], want) || !slices.Contains(report.Results[0].WebDAVPaths, want+"/Release.mkv") {
			t.Errorf("%s is neither refreshed nor reported: %q, %q", want, mount.refreshedFolders, report.Results[0].WebDAVPaths)
		}
	}
}

// A listing that is computed while the entry changes must not outlive Refresh.
func TestEntryCacheRefreshIsFinal(t *testing.T) {
	m, entry, _, _ := newReparseFixture(t)
	folder, at := entry.GetFolder(), entry.AddedOn.Add(time.Hour)
	read, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		m.entry.refreshEntry(torrentEntryCachePrefix+folder, func(name string) EntryCacheItem {
			current, children := m.getTorrentChildren(folder)
			close(read)
			<-release
			return m.entry.store(name, EntryCacheItem{current: current, children: children})
		})
	}()
	<-read
	if _, _, err := m.storage.MutateEntryIfPresent(entry.InfoHash, func(e *storage.Entry) (bool, error) {
		e.Files["Release.mkv"].ModifiedAt = at
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	m.refreshEntryCache()

	shown := make(chan time.Time, 1)
	go func() {
		_, children := m.GetTorrentChildren(folder)
		shown <- children[0].ModTime()
	}()
	select {
	case got := <-shown:
		if !got.Equal(at) {
			t.Errorf("during the old listing: %v, want %v", got, at)
		}
	case <-time.After(5 * time.Second):
		t.Error("a listing after the refresh waits for one from before it")
	}
	close(release)
	<-done
	if _, children := m.GetTorrentChildren(folder); !children[0].ModTime().Equal(at) {
		t.Errorf("after the old listing: %v, want %v", children[0].ModTime(), at)
	}
}

// A job that still holds an older snapshot of the entry must not take the new
// time back, or clients would see the old one again.
func TestQueueUpdatesKeepTheModificationTime(t *testing.T) {
	added := time.Unix(1_700_000_000, 0)
	row := func(modified time.Time) *storage.Entry {
		return &storage.Entry{Protocol: config.ProtocolNZB, InfoHash: "id", Files: map[string]*storage.File{
			"a.mkv": {Name: "a.mkv", Size: 1, AddedOn: added, ModifiedAt: modified},
		}}
	}
	for name, merge := range map[string]func(current, incoming *storage.Entry){
		"workflow": mergeWorkflowSnapshot, "completion": mergeNZBCompletionSnapshot,
	} {
		current := row(added.Add(time.Hour))
		merge(current, row(time.Time{}))
		if got := current.Files["a.mkv"].ModTime(); !got.Equal(added.Add(time.Hour)) {
			t.Errorf("%s: dated %v after the update", name, got)
		}
	}
}

// A repair from the stored map is only made on request, and is written, journaled and
// undone like any other.
func TestReparseNZBsFromTheStoredMap(t *testing.T) {
	for name, choose := range map[string]func(*ReparseRequest, string){
		"batch": func(req *ReparseRequest, _ string) { req.Source = usenet.ReparseSourceStored },
		"entry": func(req *ReparseRequest, id string) {
			req.Overrides = map[string]ReparseOverride{id: {Source: usenet.ReparseSourceStored}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, entry, document, _ := newReparseFixture(t)
			id := entry.InfoHash
			oldMeta := metaBytes(t, id)
			run := func(req ReparseRequest, want string) *ReparseReport {
				t.Helper()
				req.IDs = []string{id}
				report, err := m.ReparseNZBs(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				if report.Counts[want] != 1 {
					t.Fatalf("report %+v, want %s", report, want)
				}
				return report
			}
			// The archived NZB would be a source.
			if err := os.Remove(archivedNZBPath(id)); err != nil {
				t.Fatal(err)
			}
			run(ReparseRequest{}, usenet.ReparseNoSource)

			req := ReparseRequest{DryRun: true}
			choose(&req, id)
			dry := run(req, usenet.ReparseWouldRepair)
			if dry.Journal != "" || !bytes.Equal(metaBytes(t, id), oldMeta) {
				t.Fatal("the dry run wrote something")
			}
			req.DryRun = false
			report := run(req, usenet.ReparseRepaired)
			projected(t, dry, report)
			if report.Journal == "" || report.Results[0].Source != usenet.ReparseSourceStored {
				t.Errorf("journal %q, source %q", report.Journal, report.Results[0].Source)
			}
			stored := metaBytes(t, id)
			if got := entryRow(t, m, id); got.Size != reparsedSize || got.Bad || !got.Files["Release.mkv"].ModTime().After(entry.AddedOn) {
				t.Errorf("the entry does not follow the repair: %+v", got)
			}

			undone, err := m.RestoreReparsedNZBs(RestoreReparsedRequest{Journal: report.Journal})
			if err != nil || undone.Counts[RestoreRestored] != 1 || !bytes.Equal(metaBytes(t, id), oldMeta) {
				t.Fatalf("restore: %+v, %v", undone, err)
			}
			// The NZB leads to the same map.
			run(ReparseRequest{Uploads: map[string]func() ([]byte, error){id: uploadOf(document)}}, usenet.ReparseRepaired)
			if !bytes.Equal(metaBytes(t, id), stored) {
				t.Error("the repair from the NZB stored something else")
			}

			req.Uploads = map[string]func() ([]byte, error){id: uploadOf(document)}
			req.IDs = []string{id}
			if _, err := m.ReparseNZBs(t.Context(), req); !errors.Is(err, ErrReparseSource) {
				t.Errorf("two sources: %v", err)
			}
		})
	}
	m, _, _, _ := newReparseFixture(t)
	for _, req := range []ReparseRequest{{Source: "nzb"}, {Overrides: map[string]ReparseOverride{"x": {Source: "Stored"}}}} {
		req.IDs = []string{"x"}
		if _, err := m.ReparseNZBs(t.Context(), req); !errors.Is(err, ErrReparseSource) {
			t.Errorf("unknown source: %v", err)
		}
	}
}
