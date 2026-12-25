package storage

import "testing"

func TestFileIDTellsNamesakesApart(t *testing.T) {
	nzb := &NZB{Files: []NZBFile{
		{Name: "movie.mkv", InternalPath: "a/movie.mkv"},
		{Name: "x.ifo", InternalPath: "disc1/x.ifo"},
		{Name: "x.ifo", InternalPath: "disc2/x.ifo"},
		{Name: "y.bup"}, // two loose files, no path to tell them apart
		{Name: "y.bup"},
		{Name: "z.nfo", InternalPath: "z.nfo"}, // the same path in two archives
		{Name: "z.nfo", InternalPath: "z.nfo"},
		{Name: "w.srt", InternalPath: "movie.mkv"}, // a path that is another file's name
		{Name: "w.srt", InternalPath: "b/w.srt"},
	}}
	want := []string{
		"movie.mkv", "disc1/x.ifo", "disc2/x.ifo", "y.bup\x003", "y.bup\x004",
		"z.nfo\x005", "z.nfo\x006", "w.srt\x007", "b/w.srt",
	}
	seen := map[string]bool{}
	for i := range nzb.Files {
		id := nzb.FileID(i)
		if id != want[i] {
			t.Errorf("FileID(%d) = %q, want %q", i, id, want[i])
		}
		if seen[id] {
			t.Errorf("FileID(%d) = %q is not unique", i, id)
		}
		seen[id] = true
		if got := nzb.ResolveFile(id); got != i {
			t.Errorf("ResolveFile(%q) = %d, want %d", id, got, i)
		}
	}

	// An ID keeps naming its own file once that file is dead; only the bare name
	// moves on to the live one.
	nzb.Files[1].IsDeleted = true
	if got := nzb.ResolveFile("disc1/x.ifo"); got != 1 {
		t.Errorf("the dead file's ID resolves to %d, want 1", got)
	}
	if got := nzb.ResolveFile("x.ifo"); got != 2 {
		t.Errorf("the bare name resolves to %d, want the live file 2", got)
	}
	nzb.Files[2].IsDeleted = true
	if got := nzb.ResolveFile("x.ifo"); got != 1 {
		t.Errorf("with every namesake dead the name resolves to %d, want 1", got)
	}

	for _, ref := range []string{"", "nope", "y.bup\x001", "y.bup\x0099", "y.bup\x00-1", "y.bup\x00q"} {
		if got := nzb.ResolveFile(ref); got != -1 {
			t.Errorf("ResolveFile(%q) = %d, want -1", ref, got)
		}
	}
}
