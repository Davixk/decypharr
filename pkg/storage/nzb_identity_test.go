package storage

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestFileIDsTellNamesakesApart(t *testing.T) {
	long := strings.Repeat("é", 125) + ".mkv" // 254 bytes
	cases := []struct {
		name  string
		files []NZBFile
		want  []string
	}{
		{"unique names never change", []NZBFile{
			{Name: "movie.mkv", InternalPath: "a/movie.mkv"}, {Name: "x: y.srt", InternalPath: "a/b.srt"},
		}, []string{"movie.mkv", "x: y.srt"}},
		{"the path in the archive", []NZBFile{
			{Name: "x.ifo", InternalPath: "disc1/x.ifo"}, {Name: "x.ifo", InternalPath: `BACKUP\disc2\x.ifo`}, {Name: "movie.mkv"},
		}, []string{"disc1 - x.ifo", "BACKUP - disc2 - x.ifo", "movie.mkv"}},
		{"no path", []NZBFile{{Name: "y.bup"}, {Name: "y.bup"}}, []string{"y (1).bup", "y (2).bup"}},
		{"one path in two archives", []NZBFile{
			{Name: "z.nfo", InternalPath: "a/z.nfo"}, {Name: "z.nfo", InternalPath: "a/z.nfo"}, {Name: "z.nfo", InternalPath: "b/z.nfo"},
		}, []string{"z (1).nfo", "z (2).nfo", "b - z.nfo"}},
		{"a path that is another file's name", []NZBFile{
			{Name: "a - w.srt"}, {Name: "w.srt", InternalPath: "a/w.srt"}, {Name: "w.srt", InternalPath: "b/w.srt"},
		}, []string{"a - w.srt", "w (2).srt", "b - w.srt"}},
		{"a number that is another file's name", []NZBFile{
			{Name: "y.bup"}, {Name: "y.bup"}, {Name: "y (1).bup"},
		}, []string{"y (4).bup", "y (2).bup", "y (1).bup"}},
		{"a number that is another file's path", []NZBFile{
			{Name: "y.bup"}, {Name: "y.bup", InternalPath: "y (1).bup"},
		}, []string{"y (3).bup", "y (1).bup"}},
		{"a path cannot leave its folder", []NZBFile{
			{Name: "x.ifo", InternalPath: "../../disc1/./x.ifo"}, {Name: "x.ifo", InternalPath: "/disc2//x?.ifo"},
		}, []string{"disc1 - x.ifo", "disc2 - x.ifo"}},
		{"a path without the extension", []NZBFile{
			{Name: "m.mkv", InternalPath: "a/8f3c"}, {Name: "m.mkv", InternalPath: "b/m.mkv"},
		}, []string{"m (1).mkv", "b - m.mkv"}},
		{"a path too long for a file name", []NZBFile{
			{Name: long, InternalPath: "disc1/" + long}, {Name: long, InternalPath: "disc2/" + long},
		}, []string{strings.Repeat("é", 123) + " (1).mkv", strings.Repeat("é", 123) + " (2).mkv"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nzb := &NZB{Files: tc.files}
			ids := nzb.FileIDs()
			if !reflect.DeepEqual(ids, tc.want) {
				t.Fatalf("FileIDs = %q, want %q", ids, tc.want)
			}
			for i, id := range ids {
				if len(id) > maxFileIDBytes || !utf8.ValidString(id) || strings.ContainsAny(id, `/\`) {
					t.Errorf("%q cannot be a file name", id)
				}
				// An ID keeps naming its own file, whatever has died.
				for _, dead := range []bool{false, true} {
					nzb.Files[i].IsDeleted = dead
					if got := nzb.ResolveFile(id); got != i {
						t.Errorf("ResolveFile(%q) = %d, want %d (dead %t)", id, got, i, dead)
					}
				}
			}
		})
	}
}

// Every ID is unique, whatever the names and paths collide with.
func TestFileIDsAreAlwaysUnique(t *testing.T) {
	names := []string{"a.x", "b - a.x", "a (1).x", "a (2).x"}
	paths := []string{"", "a.x", "b/a.x", "a (1).x", "b/a (1).x"}
	choices := len(names) * len(paths)
	for combo := range choices * choices * choices {
		nzb := &NZB{}
		for n, rest := 0, combo; n < 3; n, rest = n+1, rest/choices {
			pick := rest % choices
			nzb.Files = append(nzb.Files, NZBFile{Name: names[pick%len(names)], InternalPath: paths[pick/len(names)]})
		}
		for i, id := range nzb.FileIDs() {
			if got := nzb.ResolveFile(id); got != i {
				t.Fatalf("%s: ID %q of file %d resolves to %d", fmt.Sprint(nzb.Files), id, i, got)
			}
		}
	}
}

func TestABareSharedNameAlwaysMeansTheFirstFile(t *testing.T) {
	nzb := &NZB{Files: []NZBFile{
		{Name: "x.ifo", InternalPath: "disc1/x.ifo"}, {Name: "x.ifo", InternalPath: "disc2/x.ifo"},
	}}
	for _, dead := range []bool{false, true} {
		nzb.Files[0].IsDeleted = dead
		if got := nzb.ResolveFile("x.ifo"); got != 0 {
			t.Errorf("first file dead %t: the shared name resolves to %d", dead, got)
		}
	}
	for _, ref := range []string{"", "nope", "disc1/x.ifo", "x (1).ifo"} {
		if got := nzb.ResolveFile(ref); got != -1 {
			t.Errorf("ResolveFile(%q) = %d, want -1", ref, got)
		}
	}
}

func TestUsenetProviderListsEveryNamesake(t *testing.T) {
	entry := &Entry{}
	provider := entry.AddUsenetProvider(&NZB{ID: "two", Files: []NZBFile{
		{Name: "x.ifo", InternalPath: "disc1/x.ifo"}, {Name: "x.ifo", InternalPath: "disc2/x.ifo"},
	}})
	if len(provider.Files) != 2 || provider.Files["disc1 - x.ifo"] == nil || provider.Files["disc2 - x.ifo"] == nil {
		t.Errorf("provider files = %v, want one per file", provider.Files)
	}
}
