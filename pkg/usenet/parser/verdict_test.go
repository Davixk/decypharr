package parser

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

var (
	errGone        = &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"}
	errUnreachable = nntp.NewConnectionError(errors.New("connection refused"))
	errCorrupt     = nntp.NewYencDecodeError(errors.New("crc mismatch"))
)

func media(size int) []byte {
	return append([]byte{0x1A, 0x45, 0xDF, 0xA3}, bytes.Repeat([]byte("m"), size-4)...)
}

// wantVerdict checks that err carries exactly the sentinel want, or neither
// sentinel when want is nil.
func wantVerdict(t *testing.T, err, want error) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	for _, sentinel := range []error{ErrArticlesUnavailable, ErrProbeInfrastructure} {
		if got := errors.Is(err, sentinel); got != (sentinel == want) {
			t.Errorf("errors.Is(%q) = %v for error: %v", sentinel, got, err)
		}
	}
}

// Every group is classified before the errors are joined. In a joined error
// only the first match is found, so a 430 in one group would turn an outage in
// another into "articles missing".
func TestProcessClassifiesEachGroupBeforeJoining(t *testing.T) {
	garbage := append([]byte("Rar!\x1A\x07\x01\x00"), bytes.Repeat([]byte{0xFF}, 200)...)
	for _, tc := range []struct {
		name   string
		faults map[string]error
		want   error
	}{
		{"missing then unreachable", map[string]error{"a.mkv": errGone, "b.mkv": errUnreachable}, ErrProbeInfrastructure},
		{"unreachable then missing", map[string]error{"a.mkv": errUnreachable, "b.mkv": errGone}, ErrProbeInfrastructure},
		{"broken archive and unreachable", map[string]error{"b.mkv": errUnreachable, "c.rar": nil}, ErrProbeInfrastructure},
		{"all missing", map[string]error{"a.mkv": errGone, "b.mkv": errGone}, ErrArticlesUnavailable},
		// No partial import: one group without its articles fails the NZB.
		{"one missing", map[string]error{"b.mkv": errGone}, ErrArticlesUnavailable},
		{"broken archive and one missing", map[string]error{"b.mkv": errGone, "c.rar": nil}, ErrArticlesUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := []posted{{"a.mkv", media(100)}, {"b.mkv", media(100)}}
			if _, ok := tc.faults["c.rar"]; ok {
				files = append(files, posted{"c.rar", garbage})
			}
			post := newPost("", 1000, files...)
			p := post.parser(t)
			nzb, groups, err := p.Parse(t.Context(), "movie.nzb", post.nzb)
			if err != nil {
				t.Fatal(err)
			}
			for name, fault := range tc.faults {
				post.fail(fault, partID(name, 1))
			}
			_, err = p.Process(t.Context(), nzb, groups)
			wantVerdict(t, err, tc.want)
		})
	}
}

// A volume that could not be identified must not be left out of its set.
func TestParseUnreachableVolumeIsNoVerdict(t *testing.T) {
	fixture, document := newFixture(t, goldenCase{dir: "rar5-multi", obfuscate: true})
	post := &post{memBackend: fixture, faults: map[string]error{}}
	id := firstArticleOfFile(t, document, 5)
	for _, tc := range []struct {
		name  string
		fault error
	}{
		{"refused", errUnreachable},
		{"no provider", nntp.NewNoAvailableConnectionError("content verdict not established", errUnreachable)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			post.fail(tc.fault, id)
			_, _, err := post.parser(t).Parse(t.Context(), "movie.nzb", document)
			wantVerdict(t, err, ErrProbeInfrastructure)
		})
	}
}

// Claiming split ZIP volumes drops a failed read and leaves the set
// incomplete. The outage has to survive that.
func TestParseOutageWhileClaimingVolumesIsNoVerdict(t *testing.T) {
	fixture, document := newFixture(t, goldenCase{dir: "zip-split", obfuscate: true})
	post := &post{memBackend: fixture, faults: map[string]error{}}
	ids := articleIDs(document)
	post.fail(errUnreachable, ids[len(ids)-1]) // holds the end record, not a header
	_, _, err := post.parser(t).Parse(t.Context(), "movie.nzb", document)
	wantVerdict(t, err, ErrProbeInfrastructure)
}

// The ZIP reader drops a failed read of the ZIP64 end record and then calls the
// archive broken.
func TestProcessOutageHiddenByReaderIsNoVerdict(t *testing.T) {
	const size, articles = 10000, 12
	data := make([]byte, size*articles)
	copy(data, "PK\x03\x04")
	tail := data[len(data)-42:]
	copy(tail, "PK\x06\x07")
	binary.LittleEndian.PutUint64(tail[8:], 4*size) // the record is in article 5
	copy(tail[20:], "PK\x05\x06")
	post := newPost("", size, posted{"movie.zip", data})
	p := post.parser(t)
	nzb, groups, err := p.Parse(t.Context(), "movie.nzb", post.nzb)
	if err != nil {
		t.Fatal(err)
	}
	post.fail(errUnreachable, partID("movie.zip", 5))
	_, err = p.Process(t.Context(), nzb, groups)
	wantVerdict(t, err, ErrProbeInfrastructure)

	// The same archive with every article there is simply broken.
	post.fail(nil, partID("movie.zip", 5))
	_, err = p.Process(t.Context(), nzb, groups)
	wantVerdict(t, err, nil)
}

func TestParseClassifiesContentProbes(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b error
		want error
	}{
		{"all missing", errGone, errGone, ErrArticlesUnavailable},
		{"missing and unreachable", errGone, errUnreachable, ErrProbeInfrastructure},
		{"missing and corrupt", errGone, errCorrupt, ErrProbeInfrastructure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			post := newPost("", 1000, posted{"x7f3a", media(100)}, posted{"k2b9q", media(100)})
			post.fail(tc.a, partID("x7f3a", 1))
			post.fail(tc.b, partID("k2b9q", 1))
			_, _, err := post.parser(t).Parse(t.Context(), "movie.nzb", post.nzb)
			wantVerdict(t, err, tc.want)
			// cmd/revive-entries finds these rows by their text.
			if text := "no valid file groups found in NZB after"; !strings.Contains(err.Error(), text) {
				t.Errorf("error %q lost the text %q", err, text)
			}
		})
	}
}

// One article that arrives corrupt proves the file exists.
func TestHeaderProbeCorruptArticleIsNotMissing(t *testing.T) {
	post := newPost("", 100, posted{"x7f3a", media(300)})
	post.fail(errCorrupt, partID("x7f3a", 1))
	post.fail(errGone, partID("x7f3a", 2), partID("x7f3a", 3))
	_, _, err := post.parser(t).Parse(t.Context(), "movie.nzb", post.nzb)
	wantVerdict(t, err, ErrProbeInfrastructure)
}

// A cancelled Parse must not return the groups it had found so far: one of
// them already proves the post available, so nothing after it would fail.
func TestParseCancelledIsNoResult(t *testing.T) {
	post := newPost("", 1000, posted{"x7f3a", media(100)}, posted{"k2b9q", media(100)}, posted{"w8d1z", media(100)})
	p := post.parser(t)
	p.maxConcurrent = 1
	ctx, cancel := context.WithCancel(t.Context())
	fetched := 0
	post.onFetch = func(string) {
		if fetched++; fetched == 2 {
			cancel()
		}
	}
	nzb, groups, err := p.Parse(ctx, "movie.nzb", post.nzb)
	if err != context.Canceled || nzb != nil || groups != nil {
		t.Fatalf("cancelled Parse = %v, %d groups, error %v; want only context.Canceled", nzb, len(groups), err)
	}
}

// Cancellation wins over whatever the groups had failed with by then.
func TestProcessCancelledIsNoVerdict(t *testing.T) {
	for name, fault := range map[string]error{"missing": errGone, "unreachable": errUnreachable, "corrupt": errCorrupt} {
		t.Run(name, func(t *testing.T) {
			post := newPost("", 1000, posted{"a.mkv", media(100)})
			p := post.parser(t)
			nzb, groups, err := p.Parse(t.Context(), "movie.nzb", post.nzb)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			source := &cancellingSource{ArticleSource: p.source, cancel: cancel, err: fault}
			p.source = source
			if _, err = p.Process(ctx, nzb, groups); err != context.Canceled {
				t.Fatalf("cancelled Process = %v, want only context.Canceled", err)
			}
		})
	}
}

// cancellingSource cancels the job, then still answers with err.
type cancellingSource struct {
	ArticleSource
	cancel context.CancelFunc
	err    error
}

func (s *cancellingSource) Header(context.Context, string, int) (*nntp.YencMetadata, error) {
	s.cancel()
	return nil, s.err
}

func articleIDs(document []byte) []string {
	var ids []string
	for _, field := range strings.Split(string(document), "<segment ")[1:] {
		_, rest, _ := strings.Cut(field, ">")
		id, _, _ := strings.Cut(rest, "<")
		ids = append(ids, id)
	}
	return ids
}

// firstArticleOfFile returns the first article ID of the n-th file, from 0.
func firstArticleOfFile(t *testing.T, document []byte, n int) string {
	t.Helper()
	files := strings.Split(string(document), "<file ")
	return articleIDs([]byte(files[n+1]))[0]
}
