package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/sirrobot01/appendstore"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

const document = `<nzb><file subject="a"><segments><segment number="1">a@b</segment></segments></file></nzb>`

// seedState writes a state as the daemon does: entries one and two with metadata,
// repair state, an archived NZB for one, and a torrent.
func seedState(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	config.Reset()
	config.SetConfigPath(dir)
	t.Cleanup(config.Reset)
	store, err := storage.NewStorage(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	metas, err := usenet.NewNZBStorage()
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"one", "two"} {
		must(metas.AddNZB(goodNZB(id)))
		must(store.AddOrUpdate(nzbEntry(id)))
	}
	must(store.AddQueue(nzbEntry("one")))
	torrent := nzbEntry("torrent")
	torrent.Protocol = config.ProtocolTorrent
	must(store.AddOrUpdate(torrent))
	must(store.SaveMigrationStatus(&storage.SystemMigrationStatus{}))
	must(store.SaveEntryHealth(&storage.EntryHealth{EntryName: "Release one"}))
	must(store.SaveRepairRun(&storage.RepairRun{ID: "run"}))
	must(store.Close())

	encoder, err := zstd.NewWriter(nil)
	must(err)
	archive := filepath.Join(dir, "usenet", "nzb-archive")
	must(os.MkdirAll(archive, 0o755))
	must(os.WriteFile(filepath.Join(archive, "one.nzb.zst"), encoder.EncodeAll([]byte(document), nil), 0o644))
	config.Reset()
	return dir
}

func nzbEntry(id string) *storage.Entry {
	return &storage.Entry{
		Protocol: config.ProtocolNZB, InfoHash: id, Name: "Release " + id, OriginalFilename: "Release " + id, AddedOn: time.Unix(1_700_000_000, 0),
		Files: map[string]*storage.File{id + ".mkv": {Name: id + ".mkv", Size: 30, InfoHash: id}},
	}
}

func goodNZB(id string) *storage.NZB {
	return &storage.NZB{ID: id, Name: "Release " + id, Status: usenet.NZBStatusCompleted, TotalSize: 30, Files: []storage.NZBFile{{
		Name: id + ".mkv", Size: 30, Segments: []storage.NZBSegment{
			{Number: 1, MessageID: id + "-1", Bytes: 20, StartOffset: 0, EndOffset: 19},
			{Number: 2, MessageID: id + "-2", Bytes: 10, StartOffset: 20, EndOffset: 29},
		},
	}}}
}

// snapshot describes everything below dir: names, modes, times and contents.
func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		var sum [sha256.Size]byte
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum = sha256.Sum256(data)
		}
		files[path] = fmt.Sprintf("%s %s %x", info.Mode(), info.ModTime(), sum)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return files
}

// check runs the tool and proves that it left the state and the temporary directory
// as they were.
func check(t *testing.T, dir string, wantExit int, edit ...func(*options)) *report {
	t.Helper()
	opts := options{stateDir: dir, tmpDir: t.TempDir(), json: true}
	for _, edit := range edit {
		edit(&opts)
	}
	before := snapshot(t, dir)
	var stdout, stderr bytes.Buffer
	exit := run(opts, &stdout, &stderr)
	if after := snapshot(t, dir); !maps.Equal(before, after) {
		t.Fatalf("the input changed:\nbefore %v\nafter  %v", before, after)
	}
	// Below the input, the snapshot has already shown that nothing was left.
	if !strings.HasPrefix(opts.tmpDir, dir) {
		if left, err := os.ReadDir(opts.tmpDir); err != nil || len(left) != 0 {
			t.Errorf("left in the temporary directory: %v, %v", left, err)
		}
	}
	if exit != wantExit {
		t.Fatalf("exit code %d, want %d\n%s%s", exit, wantExit, stdout.String(), stderr.String())
	}
	if exit == exitNoCheck {
		if stdout.Len() != 0 || stderr.Len() == 0 {
			t.Errorf("stdout %q, stderr %q", stdout.String(), stderr.String())
		}
		return nil
	}
	var r report
	if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
		t.Fatalf("%v in %s", err, stdout.String())
	}
	if r.OK != (exit == exitOK) || r.OK != (len(r.Problems) == 0) {
		t.Errorf("ok = %v with exit code %d and problems %q", r.OK, exit, r.Problems)
	}
	return &r
}

func (r *report) store(t *testing.T, name string) storeReport {
	t.Helper()
	i := slices.IndexFunc(r.Stores, func(store storeReport) bool { return store.Name == name })
	if i < 0 {
		t.Fatalf("no store %s", name)
	}
	return r.Stores[i]
}

func wantProblem(t *testing.T, r *report, text string) {
	t.Helper()
	if len(r.Problems) != 1 || !strings.Contains(r.Problems[0], text) {
		t.Errorf("problems = %q, want one with %q", r.Problems, text)
	}
}

func edit(t *testing.T, path string, change func([]byte) []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, change(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func put(t *testing.T, dir, store, key string, value []byte) {
	t.Helper()
	s, err := appendstore.Open(filepath.Join(dir, "db", store+".db"), appendstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, value, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func entriesDB(dir string) string { return filepath.Join(dir, "db", "entries.db") }

func metaPath(dir, id string) string { return filepath.Join(dir, "usenet", "meta", id+".meta") }

func TestGoodState(t *testing.T) {
	dir := seedState(t)
	r := check(t, dir, exitOK)
	for name, want := range map[string]int{"entries": 4, "queue": 1, "items": 3, "repair_state": 3, "repair_runs": 1} {
		if store := r.store(t, name); store.Records != want || len(store.Undecodable) != 0 || store.TornTailBytes != 0 || store.Error != "" {
			t.Errorf("%+v, want %d records", store, want)
		}
	}
	if len(r.Metas.Metas) != 2 {
		t.Fatalf("metadata: %+v", r.Metas)
	}
	for _, meta := range r.Metas.Metas {
		if meta.Error != "" || meta.Files != 1 || len(meta.MapFaults) != 0 {
			t.Errorf("%+v", meta)
		}
	}
	c := r.Cross
	if c.Skipped != "" || c.UsenetEntries != 2 || len(c.MissingMeta)+len(c.QueuedMissingMeta)+len(c.OrphanMetas)+len(c.MissingFiles)+len(c.OrphanArchives) != 0 {
		t.Errorf("cross-references: %+v", c)
	}
	if want := filepath.Join("nzb-archive", "one.nzb.zst"); len(c.NZBs) != 1 || !slices.Equal(c.NZBs["one"], []string{want}) || c.WithoutNZB != 1 {
		t.Errorf("NZBs: %v, %d without", c.NZBs, c.WithoutNZB)
	}
	if r.Archive.NZBs != 1 || r.Archive.Bytes == 0 {
		t.Errorf("archive: %+v", r.Archive)
	}

	var text bytes.Buffer
	if exit := run(options{stateDir: dir, tmpDir: t.TempDir()}, &text, &text); exit != exitOK || !strings.HasSuffix(text.String(), "\nOK\n") {
		t.Errorf("exit code %d, text report:\n%s", exit, text.String())
	}
}

// firstRecord returns where the first record of a log ends.
func firstRecord(data []byte) int { return 16 + 4 + int(binary.LittleEndian.Uint32(data[16:])) }

func TestTornTrailingRecord(t *testing.T) {
	dir := seedState(t)
	torn := 0
	edit(t, entriesDB(dir), func(data []byte) []byte {
		part := data[16 : firstRecord(data)-10]
		torn = len(part)
		return append(data, part...)
	})
	store := check(t, dir, exitOK).store(t, "entries")
	if store.TornTailBytes != int64(torn) || store.Records != 4 || store.LostRecords != 0 {
		t.Errorf("%+v, want 4 records and %d torn bytes", store, torn)
	}
}

// Opening an old log upgrades it. Version 3 has other records, so its size changes.
func TestTornRecordInAnOldFormat(t *testing.T) {
	for _, version := range []uint32{3, 4} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			dir := seedState(t)
			old := filepath.Join(t.TempDir(), "old.db")
			if err := appendstore.Downgrade(entriesDB(dir), old, appendstore.DowngradeOptions{Version: version}); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(old)
			if err != nil {
				t.Fatal(err)
			}
			edit(t, entriesDB(dir), func([]byte) []byte { return append(data, 1, 2, 3) })
			if store := check(t, dir, exitOK).store(t, "entries"); store.OldFormat != version || store.TornTailBytes != 3 || store.Records != 4 {
				t.Errorf("%+v", store)
			}
		})
	}
}

func TestCorruptChecksumInTheMiddle(t *testing.T) {
	dir := seedState(t)
	edit(t, entriesDB(dir), func(data []byte) []byte { data[firstRecord(data)-10] ^= 0xff; return data })
	r := check(t, dir, exitFaulty)
	if store := r.store(t, "entries"); !strings.Contains(store.Error, "checksum mismatch") || !strings.Contains(store.Error, "offset 16") {
		t.Errorf("%+v", store)
	}
	wantProblem(t, r, "store entries cannot be opened")
	if r.Cross.Skipped == "" || len(r.Cross.OrphanMetas) != 0 {
		t.Errorf("cross-references without entries: %+v", r.Cross)
	}
}

// A damaged length passes for a torn record, and the store opens without the rest.
func TestCorruptLengthInTheMiddle(t *testing.T) {
	dir := seedState(t)
	records := 0
	edit(t, entriesDB(dir), func(data []byte) []byte {
		for at := 16; at < len(data); at += 4 + int(binary.LittleEndian.Uint32(data[at:])) {
			records++
		}
		data[18] = 0xff
		return data
	})
	r := check(t, dir, exitFaulty)
	if store := r.store(t, "entries"); store.Records != 0 || store.LostRecords != records-1 {
		t.Errorf("%+v, want %d lost records", store, records-1)
	}
	if !strings.Contains(strings.Join(r.Problems, "\n"), "damaged in the middle") {
		t.Errorf("problems = %q", r.Problems)
	}
}

func TestUndecodableRecords(t *testing.T) {
	for store, key := range map[string]string{"entries": "two", "queue": "one", "items": "x", "repair_state": "x", "repair_runs": "x"} {
		t.Run(store, func(t *testing.T) {
			dir := seedState(t)
			put(t, dir, store, key, []byte("\xffgarbage"))
			r := check(t, dir, exitFaulty)
			if got := r.store(t, store).Undecodable; len(got) != 1 || got[0].ID != key {
				t.Errorf("undecodable = %+v", got)
			}
			wantProblem(t, r, "store "+store+" has 1 undecodable")
			// Its entry exists all the same.
			if len(r.Cross.OrphanMetas) != 0 {
				t.Errorf("orphans: %q", r.Cross.OrphanMetas)
			}
		})
	}
	dir := seedState(t)
	put(t, dir, "entries", "two", nil)
	wantProblem(t, check(t, dir, exitFaulty), "store entries has 1 undecodable")
}

func TestMissingStores(t *testing.T) {
	dir := seedState(t)
	if err := os.Remove(entriesDB(dir)); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, check(t, dir, exitFaulty), "store entries cannot be opened: missing")
	if err := os.WriteFile(entriesDB(dir), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, check(t, dir, exitFaulty), "store entries cannot be opened: empty file")
}

func TestInterruptedCompaction(t *testing.T) {
	dir := seedState(t)
	if err := os.Rename(entriesDB(dir), entriesDB(dir)+".compact.ready"); err != nil {
		t.Fatal(err)
	}
	if store := check(t, dir, exitOK).store(t, "entries"); store.RecoveredFrom != "entries.db.compact.ready" || store.Records != 4 {
		t.Errorf("%+v", store)
	}
}

func TestMissingMeta(t *testing.T) {
	dir := seedState(t)
	if err := os.Remove(metaPath(dir, "two")); err != nil {
		t.Fatal(err)
	}
	r := check(t, dir, exitFaulty)
	if got := r.Cross.MissingMeta; len(got) != 1 || got[0].NZOID != "two" || got[0].Name != "Release two" {
		t.Errorf("missing metadata: %+v", got)
	}
	wantProblem(t, r, "1 usenet entries have no metadata")
}

func TestQueueRowWithoutMetaIsNoFault(t *testing.T) {
	dir := seedState(t)
	store, err := storage.NewStorage(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	failed, waiting := nzbEntry("failed"), nzbEntry("waiting")
	waiting.Magnet = "/app/usenet/nzbs/waiting.queued"
	for _, entry := range []*storage.Entry{failed, waiting} {
		if err := store.AddQueue(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	config.Reset()
	if got := check(t, dir, exitOK).Cross.QueuedMissingMeta; len(got) != 1 || got[0].NZOID != "failed" {
		t.Errorf("queue rows without metadata: %+v", got)
	}
}

func writeMeta(t *testing.T, dir string, nzb *storage.NZB) {
	t.Helper()
	config.SetConfigPath(dir)
	metas, err := usenet.NewNZBStorage()
	if err != nil {
		t.Fatal(err)
	}
	if err := metas.AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
}

func TestOrphans(t *testing.T) {
	dir := seedState(t)
	writeMeta(t, dir, goodNZB("orphan"))
	archive := filepath.Join(dir, "usenet", "nzb-archive")
	data, err := os.ReadFile(filepath.Join(archive, "one.nzb.zst"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archive, "lone.nzb.zst"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	c := check(t, dir, exitOK).Cross
	if !slices.Equal(c.OrphanMetas, []string{"orphan"}) || !slices.Equal(c.OrphanArchives, []string{"lone"}) {
		t.Errorf("orphans: %q and %q", c.OrphanMetas, c.OrphanArchives)
	}
}

func TestMetaThatDoesNotFit(t *testing.T) {
	dir := seedState(t)
	nzb := goodNZB("two")
	nzb.Files[0].Name = "renamed.mkv"
	nzb.Files[0].Segments[1].StartOffset++ // a gap
	writeMeta(t, dir, nzb)
	r := check(t, dir, exitOK)
	if got := r.Cross.MissingFiles; len(got) != 1 || got[0].NZOID != "two" || !slices.Equal(got[0].Files, []string{"two.mkv"}) {
		t.Errorf("missing files: %+v", got)
	}
	for _, meta := range r.Metas.Metas {
		if want := meta.NZOID == "two"; (len(meta.MapFaults) == 1) != want {
			t.Errorf("%+v", meta)
		}
	}
}

func TestUndecodableMeta(t *testing.T) {
	for name, change := range map[string]func(data, other []byte) []byte{
		"truncated":     func(data, _ []byte) []byte { return data[:len(data)-5] },
		"empty":         func(_, _ []byte) []byte { return nil },
		"wild length":   func(_, _ []byte) []byte { return append([]byte{0xB1}, binary.AppendUvarint(nil, 1<<63)...) },
		"of another ID": func(_, other []byte) []byte { return other },
	} {
		t.Run(name, func(t *testing.T) {
			dir := seedState(t)
			other, err := os.ReadFile(metaPath(dir, "one"))
			if err != nil {
				t.Fatal(err)
			}
			edit(t, metaPath(dir, "two"), func(data []byte) []byte { return change(data, other) })
			r := check(t, dir, exitFaulty)
			wantProblem(t, r, "1 usenet metadata files cannot be decoded")
			if len(r.Cross.MissingMeta) != 0 {
				t.Errorf("missing metadata: %+v", r.Cross.MissingMeta)
			}
		})
	}
}

func TestUnreadableArchive(t *testing.T) {
	dir := seedState(t)
	edit(t, filepath.Join(dir, "usenet", "nzb-archive", "one.nzb.zst"), func(data []byte) []byte { return data[:len(data)-3] })
	r := check(t, dir, exitFaulty)
	wantProblem(t, r, "1 archived NZBs cannot be read")
	if len(r.Cross.NZBs) != 0 {
		t.Errorf("NZBs: %v", r.Cross.NZBs)
	}
}

func TestConfigFile(t *testing.T) {
	dir := seedState(t)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"secret`), 0o644); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, check(t, dir, exitFaulty), "config.json: not valid JSON")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	wantProblem(t, check(t, dir, exitFaulty), "config.json: missing")
}

func TestRefusesALiveState(t *testing.T) {
	dir := seedState(t)
	force := func(opts *options) { opts.force = true }

	link := filepath.Join(t.TempDir(), "live")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	live := func(opts *options) { opts.liveDirs = []string{link} }
	check(t, dir, exitNoCheck, live)
	check(t, dir, exitOK, live, force)

	check(t, dir, exitNoCheck, func(opts *options) { opts.tmpDir = filepath.Join(dir, "usenet") })
	check(t, t.TempDir(), exitNoCheck)

	held, err := appendstore.Open(filepath.Join(dir, "db", "items.db"), appendstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	check(t, dir, exitNoCheck)
	check(t, dir, exitOK, force)
}
