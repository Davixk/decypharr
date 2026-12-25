package parser

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func importPost(t *testing.T, p *post) (*storage.NZB, string, error) {
	t.Helper()
	parser := p.parser(t)
	var log bytes.Buffer
	parser.logger = zerolog.New(&log).Level(zerolog.WarnLevel)
	nzb, groups, err := parser.Parse(t.Context(), "Release.nzb", p.nzb)
	if err != nil {
		t.Fatal(err)
	}
	nzb, err = parser.Process(t.Context(), nzb, groups)
	return nzb, log.String(), err
}

// Archives that cannot be streamed must not cost the release its video.
func TestUnstreamableGroupIsDropped(t *testing.T) {
	broken := []posted{{"extras.rar", append([]byte("Rar!\x1A\x07\x01\x00"), bytes.Repeat([]byte{0xFF}, 200)...)}}
	for name, tc := range map[string]struct {
		files  []posted
		reason string
	}{
		"compressed RAR":        {[]posted{{"extras.rar", rar5Volume(0, false, rarFile{"movie.en.srt", payload(300), true})}}, "1 compressed"},
		"compressed fixture":    {fixtureFiles(t, "rar5-compressed", "extras"), "1 compressed"},
		"compressed 7z":         {fixtureFiles(t, "7z-compressed", "extras"), "1 compressed"},
		"compressed ZIP":        {fixtureFiles(t, "zip-deflate", "extras"), "1 compressed"},
		"encrypted ZIP":         {fixtureFiles(t, "zip-crypt", "extras"), "encrypted without a usable key"},
		"encrypted RAR":         {fixtureFiles(t, "rar5-aes", "extras"), "encrypted without a usable key"},
		"encrypted RAR headers": {fixtureFiles(t, "rar5-hp", "extras"), "password required"},
		"not an archive":        {broken, "unknown format"},
		"two of them":           {append(fixtureFiles(t, "zip-deflate", "other"), broken...), "unknown format"},
	} {
		t.Run(name, func(t *testing.T) {
			want := payload(5000)
			p := newPost("", 8192, append([]posted{{"movie.mkv", want}}, tc.files...)...)
			nzb, log, err := importPost(t, p)
			if err != nil {
				t.Fatal(err)
			}
			checkFile(t, p, nzb, want)
			if !strings.Contains(log, `"level":"warn"`) || !strings.Contains(log, `"group":"extras"`) || !strings.Contains(log, tc.reason) {
				t.Errorf("no warning names the group and %q: %s", tc.reason, log)
			}
		})
	}
}

// The same inside an archive: the video and its extras travel in one RAR.
func TestUnstreamableNestedArchiveIsDropped(t *testing.T) {
	want := payload(5000)
	extras := fixtureFiles(t, "rar5-compressed", "extras")[0]
	p := newPost("", 8192, posted{"movie.rar", rar5Volume(0, false, rarFile{"movie.mkv", want, false}, rarFile{extras.name, extras.data, false})})
	nzb, log, err := importPost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	checkFile(t, p, nzb, want)
	if !strings.Contains(log, "nested archive") || !strings.Contains(log, "1 compressed") {
		t.Errorf("no warning for the nested archive: %s", log)
	}
}

// What is left must be the video, not whatever happens to be streamable. A
// lone file is named after the release, so a sample would pass for it.
func TestUnstreamableVideoIsRefused(t *testing.T) {
	movie := posted{"movie.rar", rar5Volume(0, false, rarFile{"movie.mkv", payload(5000), true})}
	for name, files := range map[string][]posted{
		"alone":             {movie},
		"next to a sample":  {movie, {"movie-sample.mkv", payload(500)}},
		"next to subtitles": {movie, {"subs.rar", rar5Volume(0, false, rarFile{"movie.srt", payload(500), false})}},
		"in one archive with a sample": {{"movie.rar", rar5Volume(0, false,
			rarFile{"movie.mkv", payload(5000), true}, rarFile{"movie-sample.mkv", payload(500), false})}},
	} {
		t.Run(name, func(t *testing.T) {
			nzb, _, err := importPost(t, newPost("", 8192, files...))
			if err == nil {
				t.Fatalf("imported %d files, first is %q", len(nzb.Files), nzb.Files[0].Name)
			}
			wantVerdict(t, err, nil)
			if !strings.Contains(err.Error(), "compressed") {
				t.Errorf("error does not say why: %v", err)
			}
		})
	}
}

// Leaving a group out needs proof that it cannot be streamed. Missing articles
// and outages keep their verdict, whatever else is wrong with the post.
func TestVerdictBeatsDropping(t *testing.T) {
	for name, tc := range map[string]struct{ fault, want error }{
		"missing":     {errGone, ErrArticlesUnavailable},
		"unreachable": {errUnreachable, ErrProbeInfrastructure},
	} {
		t.Run(name, func(t *testing.T) {
			extras := fixtureFiles(t, "rar5-compressed", "extras")
			p := newPost("", 8192, append(extras, posted{"movie.mkv", payload(5000)}, posted{"subs.rar", rar5Volume(0, false, rarFile{"movie.srt", payload(500), true})})...)
			parser := p.parser(t)
			nzb, groups, err := parser.Parse(t.Context(), "Release.nzb", p.nzb)
			if err != nil {
				t.Fatal(err)
			}
			p.fail(tc.fault, partID("subs.rar", 1))
			_, err = parser.Process(t.Context(), nzb, groups)
			wantVerdict(t, err, tc.want)
		})
	}
}

// A set without all its volumes is an incomplete release, not one that cannot
// be streamed. Dropping it would import a season without that episode.
func TestIncompleteSetIsNotDropped(t *testing.T) {
	for name, files := range map[string][]posted{
		"7z":  fixtureFiles(t, "7z-multi", "e02"),
		"ZIP": fixtureFiles(t, "zip-split", "e02"),
		"RAR": fixtureFiles(t, "rar5-multi", "e02"),
	} {
		for part, set := range map[string][]posted{
			"first":                     files[1:],
			"middle":                    slices.Delete(slices.Clone(files), 3, 4),
			"last":                      files[:len(files)-1],
			"most":                      files[:1],
			"most, under a random name": {{"a91ff03bd2", files[0].data}},
			"all but its last volume":   files[len(files)-1:],
		} {
			t.Run(name+" without "+part, func(t *testing.T) {
				_, log, err := importPost(t, newPost("", 8192, append([]posted{{"e01.mkv", payload(5000)}}, set...)...))
				if err == nil {
					t.Fatalf("imported, log: %s", log)
				}
				wantVerdict(t, err, nil)
			})
		}
	}
}
