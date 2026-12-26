package parser

import (
	"bytes"
	"cmp"
	"fmt"
	"hash/crc32"
	"html"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestSegmentLayoutSlicesAcrossBoundaries(t *testing.T) {
	base := []storage.NZBSegment{
		{Number: 1, MessageID: "one", Bytes: 5, Group: "alt.test", SegmentDataStart: 2},
		{Number: 2, MessageID: "two", Bytes: 7, Group: "alt.test", SegmentDataStart: 3},
		{Number: 3, MessageID: "three", Bytes: 4, Group: "alt.test"},
	}
	layout, err := newSegmentLayout(base)
	if err != nil {
		t.Fatal(err)
	}

	segments, err := layout.slice(4, 9, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 3 {
		t.Fatalf("segments = %d, want 3", len(segments))
	}
	want := []storage.NZBSegment{
		{Number: 1, MessageID: "one", Bytes: 1, StartOffset: 0, EndOffset: 0, Group: "alt.test", SegmentDataStart: 6},
		{Number: 2, MessageID: "two", Bytes: 7, StartOffset: 1, EndOffset: 7, Group: "alt.test", SegmentDataStart: 3},
		{Number: 3, MessageID: "three", Bytes: 1, StartOffset: 8, EndOffset: 8, Group: "alt.test"},
	}
	for index := range want {
		if segments[index] != want[index] {
			t.Fatalf("segment %d = %#v, want %#v", index, segments[index], want[index])
		}
	}
}

func TestSegmentLayoutRejectsInvalidRangesAndVolumes(t *testing.T) {
	layout, err := newSegmentLayout([]storage.NZBSegment{
		{MessageID: "one", Bytes: 5},
		{MessageID: "two", Bytes: 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		offset int64
		length int64
	}{
		{offset: -1, length: 1},
		{offset: 9, length: 2},
		{offset: math.MaxInt64 - 1, length: 4},
	} {
		if _, err := layout.slice(test.offset, test.length, 0); err == nil {
			t.Fatalf("slice(%d, %d) unexpectedly succeeded", test.offset, test.length)
		}
	}
}

func TestSegmentLayoutMatchesLegacyRangeMapping(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	segments := make([]storage.NZBSegment, 2_000)
	var total int64
	for index := range segments {
		size := int64(random.IntN(2_048) + 1)
		segments[index] = storage.NZBSegment{
			Number:           index + 1,
			MessageID:        "article",
			Bytes:            size,
			Group:            "alt.test",
			SegmentDataStart: int64(random.IntN(32)),
		}
		total += size
	}
	layout, err := newSegmentLayout(segments)
	if err != nil {
		t.Fatal(err)
	}
	for range 2_000 {
		offset := random.Int64N(total)
		length := random.Int64N(total-offset) + 1
		got, err := layout.slice(offset, length, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := legacyRangeMapping(segments, offset, length)
		if !slices.Equal(got, want) {
			t.Fatalf("range [%d, %d) differs\ngot:  %#v\nwant: %#v", offset, offset+length, got, want)
		}
	}
}

func legacyRangeMapping(segments []storage.NZBSegment, offset, length int64) []storage.NZBSegment {
	targetEnd := offset + length - 1
	var result []storage.NZBSegment
	var sourcePosition int64
	var outputPosition int64
	for _, segment := range segments {
		sourceBytes := segment.Bytes
		segmentStart := sourcePosition
		segmentEnd := sourcePosition + sourceBytes - 1
		if segmentEnd < offset {
			sourcePosition += sourceBytes
			continue
		}
		if segmentStart > targetEnd {
			break
		}
		overlapStart := max(segmentStart, offset)
		overlapEnd := min(segmentEnd, targetEnd)
		bytesToRead := overlapEnd - overlapStart + 1
		segment.SegmentDataStart += overlapStart - segmentStart
		segment.Bytes = bytesToRead
		segment.StartOffset = outputPosition
		segment.EndOffset = outputPosition + bytesToRead - 1
		result = append(result, segment)
		outputPosition += bytesToRead
		if overlapEnd == targetEnd {
			break
		}
		sourcePosition += sourceBytes
	}
	return result
}

func BenchmarkSegmentLayoutSlice(b *testing.B) {
	segments := benchmarkSegments()
	layout, err := newSegmentLayout(segments)
	if err != nil {
		b.Fatal(err)
	}
	offset := int64(9_000) * 750_000
	b.ReportAllocs()
	for b.Loop() {
		if _, err := layout.slice(offset, 1_500_000, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLegacySegmentRangeSlice(b *testing.B) {
	segments := benchmarkSegments()
	offset := int64(9_000) * 750_000
	b.ReportAllocs()
	for b.Loop() {
		_ = legacyRangeMapping(segments, offset, 1_500_000)
	}
}

func benchmarkSegments() []storage.NZBSegment {
	segments := make([]storage.NZBSegment, 20_000)
	for index := range segments {
		segments[index] = storage.NZBSegment{MessageID: "article", Bytes: 750_000}
	}
	return segments
}

// listed is one article of an NZB. sent is the time in its message ID, if any.
type listed struct {
	number, bytes int
	copy          string
	sent          int
}

func (l listed) id() string {
	// The order of the IDs says nothing about the copy, as with real ones.
	sum := crc32.ChecksumIEEE(fmt.Appendf(nil, "%s %d %d", l.copy, l.number, l.sent))
	if l.sent == 0 {
		return fmt.Sprintf("%08x@client", sum)
	}
	return fmt.Sprintf("%08x-%d@client", sum, 1700000000000+l.sent)
}

// repostedSet posts a RAR set of five volumes. Its second one is listed as the
// elements say: those with the same subject are merged. An article of copy "a" holds
// what belongs there. Copy "b" holds other bytes, so that a mix cannot pass for
// either.
func repostedSet(t *testing.T, sameSubject bool, elements ...[]listed) (p *post, wants map[string][]byte) {
	t.Helper()
	const perVolume = 4000
	a := payload(5 * perVolume)
	other := bytes.Clone(a)
	for i := range other {
		other[i] ^= 0xFF
	}
	set, otherSet := rarSet("movie.part%02d.rar", wireRAR5, "movie.mkv", a, perVolume), rarSet("movie.part%02d.rar", wireRAR5, "movie.mkv", other, perVolume)
	p = newPost("", repostedArticle, set...)
	name := set[1].name
	from := bytes.Index(p.nzb, []byte(html.EscapeString(fmt.Sprintf(`[2/5] - "%s"`, name))))
	from = bytes.LastIndex(p.nzb[:from], []byte("<file "))
	to := from + bytes.Index(p.nzb[from:], []byte("</file>")) + len("</file>")

	var volume strings.Builder
	parts := (len(set[1].data) + repostedArticle - 1) / repostedArticle
	if parts != repostedParts {
		t.Fatalf("the volume has %d articles, want %d", parts, repostedParts)
	}
	for i, element := range elements {
		number := 2
		if !sameSubject {
			number += i * 10
		}
		fmt.Fprintf(&volume, `<file subject="%s"><segments>`, html.EscapeString(fmt.Sprintf(`[%d/5] - "%s" yEnc (1/%d)`, number, name, parts)))
		for _, l := range element {
			data := set[1].data
			if l.copy == "b" {
				data = otherSet[1].data
			}
			offset := (l.number - 1) * repostedArticle
			body := data[offset:min(offset+repostedArticle, len(data))]
			p.articles[l.id()] = article{body: body, meta: nntp.YencMetadata{
				Name: name, Size: int64(len(data)), Part: int64(l.number), Total: int64(parts),
				Offset: int64(offset), PartSize: int64(len(body)), Begin: int64(offset + 1), End: int64(offset + len(body)),
			}}
			fmt.Fprintf(&volume, `<segment bytes="%d" number="%d">%s</segment>`, l.bytes, l.number, l.id())
		}
		volume.WriteString(`</segments></file>`)
	}
	p.nzb = slices.Concat(p.nzb[:from], []byte(volume.String()), p.nzb[to:])
	mixed := slices.Concat(a[:perVolume], other[perVolume:2*perVolume], a[2*perVolume:])
	return p, map[string][]byte{"a": a, "b": mixed}
}

const (
	repostedArticle = 200
	repostedParts   = 21
)

// Some volumes are listed with two articles per number. Refusing them all lost
// releases that are whole.
func TestVolumeListedTwice(t *testing.T) {
	// whole lists a copy without the numbers in missing. Its articles were sent one
	// per millisecond from the time sent, or do not tell when.
	whole := func(name string, sent int, missing ...int) (out []listed) {
		for n := 1; n <= repostedParts; n++ {
			if slices.Contains(missing, n) {
				continue
			}
			l := listed{number: n, bytes: 240 + n*37%50, copy: name}
			if name == "b" {
				l.bytes = 240 + n*53%47
			}
			if sent > 0 {
				l.sent = sent + n
			}
			out = append(out, l)
		}
		return out
	}
	// merged is what an indexer makes of several copies: one list by number and ID.
	merged := func(copies ...[]listed) [][]listed {
		all := slices.Concat(copies...)
		slices.SortFunc(all, func(a, b listed) int { return cmp.Or(cmp.Compare(a.number, b.number), cmp.Compare(a.id(), b.id())) })
		return [][]listed{all}
	}
	again := func(l listed, bytes int) []listed {
		l.bytes, l.copy = bytes, "a again"
		return []listed{l}
	}
	nominal := func(list []listed) []listed {
		for i := range list {
			list[i].bytes = 250
		}
		list[len(list)-1].bytes = 100
		return list
	}
	// sideBySide sends the first half of each copy with the second half of the other.
	// Each burst has every number once, and takes longer than the pause between them.
	sideBySide := func() (out []listed) {
		first, second := whole("a", 1), whole("b", 1)
		for i := range first {
			if i < repostedParts/2 {
				second[i].sent += repostedParts + 9
			} else {
				first[i].sent += repostedParts + 9
			}
		}
		return append(first, second...)
	}
	a := whole("a", 0)
	const later = 9_000_000

	for name, tc := range map[string]struct {
		otherSubject bool
		elements     [][]listed
		want         string // empty if the post must be refused
	}{
		"one article sent again":               {elements: merged(a, again(a[7], a[7].bytes)), want: "a"},
		"one article sent again, with times":   {elements: merged(whole("a", 1), again(listed{number: 8, sent: 9}, 240+8*37%50)), want: "a"},
		"another article with the same number": {elements: merged(a, again(a[7], a[7].bytes+1))},
		"sent again, sizes only nominal":       {elements: merged(nominal(whole("a", 0)), again(a[7], 250))},
		"every article sent again":             {elements: merged(a, whole("a", 1))},

		"merged copies":                       {elements: merged(whole("b", later), whole("a", 1)), want: "a"},
		"merged copies, other first":          {elements: merged(whole("b", 1), whole("a", later)), want: "b"},
		"merged copies, first incomplete":     {elements: merged(whole("a", 1, 5), whole("b", later)), want: "b"},
		"merged copies, first lacks its last": {elements: merged(whole("a", 1, repostedParts), whole("b", later)), want: "b"},
		"merged copies, second incomplete":    {elements: merged(whole("a", 1), whole("b", later, 1, 2, 3)), want: "a"},
		"three merged copies":                 {elements: merged(whole("a", 1, 4), whole("a", later, 9), whole("b", 2*later)), want: "b"},
		"merged copies, none complete":        {elements: merged(whole("a", 1, 5), whole("b", later, 6))},
		"merged copies, no times":             {elements: merged(a, whole("b", 0))},
		"merged copies, sent at one time":     {elements: merged(whole("a", 1), whole("b", 2))},
		"merged copies, sent side by side":    {elements: merged(sideBySide())},

		"two elements":                   {elements: [][]listed{a, whole("b", 0)}, want: "a"},
		"two elements, first incomplete": {elements: [][]listed{whole("a", 0, 5), whole("b", 0)}, want: "b"},
		"two elements, none complete":    {elements: [][]listed{whole("a", 0, 5), whole("b", 0, 6)}},
		"one copy in two elements":       {elements: [][]listed{a[:9], a[9:]}, want: "a"},

		"two subjects":                        {otherSubject: true, elements: [][]listed{a, whole("b", 0)}, want: "a"},
		"two subjects, first incomplete":      {otherSubject: true, elements: [][]listed{whole("a", 0, 5), whole("b", 0)}, want: "b"},
		"two subjects, first lacks its last":  {otherSubject: true, elements: [][]listed{whole("a", 0, repostedParts), whole("b", 0)}, want: "b"},
		"two subjects, none complete":         {otherSubject: true, elements: [][]listed{whole("a", 0, 5), whole("b", 0, 6)}},
		"two subjects, neither has its first": {otherSubject: true, elements: [][]listed{whole("a", 0, 1), whole("b", 0, 1)}},
	} {
		t.Run(name, func(t *testing.T) {
			p, wants := repostedSet(t, !tc.otherSubject, tc.elements...)
			nzb, err := parsePost(t, p)
			if tc.want == "" {
				if err == nil {
					t.Fatal("a volume that nothing can be decided about was accepted")
				}
				wantMissingVolumes(t, err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			checkFile(t, p, nzb, wants[tc.want])
		})
	}
}

// The parts of a cut file and volumes that all have one name are no copies.
func TestVolumesWithOneNameAreNoCopies(t *testing.T) {
	want := payload(9000)
	set := rarSet("movie.part%02d.rar", wireRAR5, "movie.mkv", want, 2000)
	p := newPost("", 500, set...)
	for i := range set {
		p.nzb = bytes.Replace(p.nzb, []byte(html.EscapeString(fmt.Sprintf(`"%s"`, set[i].name))), []byte(html.EscapeString(`"movie.part01.rar"`)), 1)
	}
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	checkFile(t, p, nzb, want)
}
