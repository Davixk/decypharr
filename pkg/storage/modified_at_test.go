package storage

import (
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

func TestModifiedAtSurvivesARestart(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	dir := t.TempDir()
	added := time.Unix(1_700_000_000, 0)
	changed := added.Add(time.Hour)
	entry := func(hash string, at time.Time) *Entry {
		return &Entry{Protocol: config.ProtocolNZB, InfoHash: hash, Name: "Release", OriginalFilename: "Release", AddedOn: at,
			Files: map[string]*File{"movie.mkv": {Name: "movie.mkv", Size: 1, InfoHash: hash, AddedOn: at}}}
	}
	store, err := NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Two entries have the file. The newer one provides it, and a change of the
	// other does not alter that.
	for _, e := range []*Entry{entry("old", added), entry("new", added.Add(time.Second))} {
		if err := store.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.AddQueue(entry("old", added)); err != nil {
		t.Fatal(err)
	}
	change := func(e *Entry) (bool, error) { e.Files["movie.mkv"].ModifiedAt = changed; return true, nil }
	if _, _, err := store.MutateEntryInPlace("old", change); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.MutateQueuedIfPresent("old", change); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		for source, get := range map[string]func(string) (*Entry, error){"main": store.Get, "queue": store.GetQueued} {
			e, err := get("old")
			if err != nil {
				t.Fatal(err)
			}
			if file := e.Files["movie.mkv"]; !file.ModTime().Equal(changed) || !file.AddedOn.Equal(added) {
				t.Errorf("%s row: dated %v, added %v", source, file.ModTime(), file.AddedOn)
			}
		}
		item, err := store.GetEntryItem("Release")
		if err != nil {
			t.Fatal(err)
		}
		if file := item.Files["movie.mkv"]; file.InfoHash != "new" || !file.ModTime().Equal(added.Add(time.Second)) {
			t.Errorf("the folder shows the file of %q, dated %v", file.InfoHash, file.ModTime())
		}
	}
	check()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if store, err = NewStorage(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	check()
}

func TestModTimeNeverGoesBack(t *testing.T) {
	added := time.Unix(1_700_000_000, 0)
	for _, tc := range []struct{ modified, want time.Time }{
		{time.Time{}, added},
		{added.Add(time.Second), added.Add(time.Second)},
		{added.Add(-time.Second), added}, // copied after the change
	} {
		if got := (&File{AddedOn: added, ModifiedAt: tc.modified}).ModTime(); !got.Equal(tc.want) {
			t.Errorf("modified %v: %v, want %v", tc.modified, got, tc.want)
		}
	}
}
