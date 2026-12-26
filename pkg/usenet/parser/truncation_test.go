package parser

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"html"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
)

const (
	replyTooManyConnections = "502 too many connections"
	replyMissing            = "430 no such article"
	replyConnectionLost     = ""
	replyUnreadable         = "599 utterly unexpected condition"
	replyWithoutPayload     = "222 0 <stub>\r\nremoved\r\n."
	replyCorrupt            = "222 0 <x>\r\n=ybegin part=1 line=128 size=700 name=x\r\n=ypart begin=1 end=4\r\nabcd\r\n=yend size=4 part=1 pcrc32=00000000\r\n."
)

// wirePost is a Usenet post on a real NNTP server whose articles can be made to
// fail.
type wirePost struct {
	server *fakeStatServer
	bodies map[string][]byte // decoded articles
	nzb    []byte
}

func newWirePost(t *testing.T, articleSize int, files ...posted) *wirePost {
	t.Helper()
	p := &wirePost{server: newFakeStatServer(t, "223 0 %s"), bodies: map[string][]byte{}}
	p.server.articles = map[string]string{}
	var nzb strings.Builder
	nzb.WriteString(`<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`)
	for i, file := range files {
		parts := (len(file.data) + articleSize - 1) / articleSize
		fmt.Fprintf(&nzb, `<file poster="p" date="1700000000" subject="%s"><groups><group>alt.test</group></groups><segments>`,
			html.EscapeString(fmt.Sprintf(`[%d/%d] - "%s" yEnc (1/%d)`, i+1, len(files), file.name, parts)))
		for part := range parts {
			offset := part * articleSize
			body := file.data[offset:min(offset+articleSize, len(file.data))]
			id := partID(file.name, part+1)
			p.bodies[id] = body
			p.server.articles[id] = "222 0 <" + id + ">\r\n" + yencode(body, file.name, part+1, len(file.data), offset) + ".\r\n"
			// Some posters write the decoded size here. The parser may only
			// rely on it as an estimate.
			fmt.Fprintf(&nzb, `<segment bytes="%d" number="%d">%s</segment>`, len(body), part+1, id)
		}
		nzb.WriteString(`</segments></file>`)
	}
	nzb.WriteString(`</nzb>`)
	p.nzb = []byte(nzb.String())
	return p
}

func yencode(data []byte, name string, part, size, offset int) string {
	var out strings.Builder
	fmt.Fprintf(&out, "=ybegin part=%d line=128 size=%d name=%s\r\n=ypart begin=%d end=%d\r\n", part, size, name, offset+1, offset+len(data))
	col := 0
	for _, b := range data {
		b += 42
		if b == 0 || b == '\n' || b == '\r' || b == '=' || b == '.' {
			out.WriteByte('=')
			b += 64
			col++
		}
		out.WriteByte(b)
		if col++; col >= 128 {
			out.WriteString("\r\n")
			col = 0
		}
	}
	if col > 0 {
		out.WriteString("\r\n")
	}
	fmt.Fprintf(&out, "=yend size=%d part=%d pcrc32=%08x\r\n", len(data), part, crc32.ChecksumIEEE(data))
	return out.String()
}

// fail makes articles answer with reply instead of their content.
func (p *wirePost) fail(reply string, ids ...string) {
	for _, id := range ids {
		p.failAfter(0, reply, id)
	}
}

// failAfter makes an article fail once it was served n times.
func (p *wirePost) failAfter(n int32, reply, id string) {
	p.server.faults.Store(id, &articleFault{after: n, reply: reply})
}

func (p *wirePost) parser(t *testing.T) *NZBParser {
	t.Helper()
	host, port := p.server.hostPort(t)
	return newGatingParser(t, host, port)
}

// content reads a file the way it is streamed: through its segment map.
func (p *wirePost) content(t *testing.T, file storage.NZBFile) []byte {
	t.Helper()
	var out []byte
	for _, s := range file.Segments {
		body := p.bodies[strings.Trim(s.MessageID, "<>")]
		if s.StartOffset != int64(len(out)) || s.EndOffset != s.StartOffset+s.Bytes-1 || s.SegmentDataStart+s.Bytes > int64(len(body)) {
			t.Fatalf("segment %+v does not follow %d bytes or leaves its article of %d bytes", s, len(out), len(body))
		}
		out = append(out, body[s.SegmentDataStart:s.SegmentDataStart+s.Bytes]...)
	}
	return out
}

// rarPart is the part of a stored file that lies in one volume. size is that of
// the whole file. before and after say that the file goes on in the volumes
// around this one.
type rarPart struct {
	name          string
	size          int
	data          []byte
	before, after bool
}

// rarWriter writes volume number n, from 0. more says that another one follows.
type rarWriter func(n int, more bool, parts ...rarPart) []byte

func wireRAR5(n int, more bool, parts ...rarPart) []byte {
	main := []byte{0x01}
	if n > 0 {
		main = binary.AppendUvarint([]byte{0x01 | 0x02}, uint64(n))
	}
	out := slices.Concat([]byte("Rar!\x1A\x07\x01\x00"), rar5Header(1, 0, nil, 0, main))
	for _, part := range parts {
		var flags uint64
		if part.before {
			flags |= 0x08
		}
		if part.after {
			flags |= 0x10
		}
		body := binary.AppendUvarint([]byte{0}, uint64(part.size))
		body = append(body, 0, 0, 1, byte(len(part.name))) // attributes, stored, Unix
		out = slices.Concat(out, rar5Header(2, flags, nil, len(part.data), append(body, part.name...)), part.data)
	}
	end := byte(0)
	if more {
		end = 1
	}
	return append(out, rar5Header(5, 0, nil, 0, []byte{end})...)
}

func rar4Block(kind byte, flags uint16, body []byte) []byte {
	out := binary.LittleEndian.AppendUint16([]byte{kind}, flags)
	out = append(binary.LittleEndian.AppendUint16(out, uint16(7+len(body))), body...)
	return append(binary.LittleEndian.AppendUint16(nil, uint16(crc32.ChecksumIEEE(out))), out...)
}

func wireRAR4(n int, more bool, parts ...rarPart) []byte {
	flags := uint16(0x0001) // volume
	if n == 0 {
		flags |= 0x0100
	}
	out := slices.Concat([]byte("Rar!\x1A\x07\x00"), rar4Block(0x73, flags, make([]byte, 6)))
	for _, part := range parts {
		flags := uint16(0x8000)
		if part.before {
			flags |= 0x01
		}
		if part.after {
			flags |= 0x02
		}
		body := binary.LittleEndian.AppendUint32(nil, uint32(len(part.data)))
		body = binary.LittleEndian.AppendUint32(body, uint32(part.size))
		body = append(body, 3, 0, 0, 0, 0, 0, 0, 0, 0, 29, 0x30) // stored
		body = binary.LittleEndian.AppendUint16(body, uint16(len(part.name)))
		body = append(append(body, 0xA4, 0x81, 0, 0), part.name...)
		out = slices.Concat(out, rar4Block(0x74, flags, body), part.data)
	}
	flags = 0x0008 // has the volume number
	if more {
		flags |= 0x0001
	}
	return append(out, rar4Block(0x7b, flags, binary.LittleEndian.AppendUint16(nil, uint16(n)))...)
}

// rarSet splits one file over volumes that hold perVolume bytes each.
func rarSet(pattern string, volume rarWriter, name string, data []byte, perVolume int) []posted {
	var out []posted
	count := (len(data) + perVolume - 1) / perVolume
	for part := range slices.Chunk(data, perVolume) {
		n := len(out)
		more := n < count-1
		out = append(out, posted{fmt.Sprintf(pattern, n+1), volume(n, more, rarPart{name, len(data), part, n > 0, more})})
	}
	return out
}

// wireSevenZip stores files uncompressed in a 7z archive, all in one folder as
// 7-Zip does.
func wireSevenZip(files ...posted) []byte {
	number := func(n int) []byte { return binary.LittleEndian.AppendUint64([]byte{0xFF}, uint64(n)) }
	var data, sizes, names []byte
	for i, file := range files {
		data = append(data, file.data...)
		if i < len(files)-1 { // the last size follows from the others
			sizes = append(sizes, number(len(file.data))...)
		}
		for _, unit := range append(utf16.Encode([]rune(file.name)), 0) {
			names = binary.LittleEndian.AppendUint16(names, unit)
		}
	}
	header := slices.Concat(
		[]byte{0x01, 0x04},
		[]byte{0x06}, number(0), number(1), []byte{0x09}, number(len(data)), []byte{0x00},
		[]byte{0x07, 0x0B}, number(1), []byte{0, 1, 1, 0, 0x0C}, number(len(data)), []byte{0x00}, // one coder: copy
		[]byte{0x08, 0x0D}, number(len(files)), []byte{0x09}, sizes, []byte{0x00},
		[]byte{0x00},
		[]byte{0x05}, number(len(files)), []byte{0x11}, number(len(names)+1), []byte{0}, names, []byte{0x00},
		[]byte{0x00},
	)
	start := binary.LittleEndian.AppendUint64(nil, uint64(len(data)))
	start = binary.LittleEndian.AppendUint64(start, uint64(len(header)))
	start = binary.LittleEndian.AppendUint32(start, crc32.ChecksumIEEE(header))
	out := []byte{'7', 'z', 0xBC, 0xAF, 0x27, 0x1C, 0, 4}
	out = binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(start))
	return slices.Concat(out, start, data, header)
}

func wireZip(t *testing.T, name string, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := zip.NewWriter(&out)
	entry, err := w.CreateRaw(&zip.FileHeader{Name: name, CompressedSize64: uint64(len(data)), UncompressedSize64: uint64(len(data))})
	if err == nil {
		_, err = entry.Write(data)
	}
	if err = errors.Join(err, w.Close()); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// numbered cuts an archive into numbered volumes.
func numbered(pattern string, data []byte, size int) []posted {
	var out []posted
	for part := range slices.Chunk(data, size) {
		out = append(out, posted{fmt.Sprintf(pattern, len(out)+1), part})
	}
	return out
}

func importWire(t *testing.T, p *wirePost) (*storage.NZB, error) {
	t.Helper()
	parser := p.parser(t)
	nzb, groups, err := parser.Parse(t.Context(), "Release.nzb", p.nzb)
	if err != nil {
		return nil, err
	}
	return parser.Process(t.Context(), nzb, groups)
}

// wantRefused checks that the import failed with exactly the given verdict.
func wantRefused(t *testing.T, nzb *storage.NZB, err, verdict error) {
	t.Helper()
	if err == nil {
		t.Fatalf("imported %q with %d bytes, want %v", nzb.Files[0].Name, nzb.Files[0].Size, verdict)
	}
	if verdict == archive.ErrVolumes {
		wantMissingVolumes(t, err)
		return
	}
	wantVerdict(t, err, verdict)
}

func wantFile(t *testing.T, p *wirePost, nzb *storage.NZB, want []byte) {
	t.Helper()
	if len(nzb.Files) != 1 {
		t.Fatalf("%d files, want 1", len(nzb.Files))
	}
	wantContent(t, p, nzb.Files[0], want)
}

func wantContent(t *testing.T, p *wirePost, file storage.NZBFile, want []byte) {
	t.Helper()
	if got := p.content(t, file); file.Size != int64(len(want)) || !bytes.Equal(got[:min(len(got), len(want))], want) {
		t.Fatalf("%d bytes mapped onto %d are not the %d bytes posted", file.Size, len(got), len(want))
	}
}

var extraVideo = posted{"movie-extra.mkv", payload(500)}

// A volume whose articles cannot be read used to vanish from the set, and the
// film came out shorter without an error. The third volume of six is not read:
// its layout follows from the volumes around it, so the film keeps its bytes.
func TestUnreadableRARVolumeFailsTheParse(t *testing.T) {
	const articleSize, perVolume = 300, 1000 // a volume takes four articles
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		set := rarSet("movie.part%02d.rar", volume, "movie.mkv", payload(5500), perVolume)
		for name, tc := range map[string]struct {
			id    string
			whole bool
		}{
			"first volume":            {partID("movie.part01.rar", 1), false},
			"middle volume":           {partID("movie.part04.rar", 1), false},
			"last volume":             {partID("movie.part06.rar", 1), false},
			"end of the last volume":  {partID("movie.part06.rar", 2), false},
			"volume that is not read": {partID("movie.part03.rar", 1), true},
			"end of that volume":      {partID("movie.part03.rar", 4), true},
		} {
			for reply, verdict := range map[string]error{replyTooManyConnections: ErrProbeInfrastructure, replyMissing: ErrArticlesUnavailable, replyWithoutPayload: ErrArticlesUnavailable} {
				t.Run(format+" "+name+" "+reply[:3], func(t *testing.T) {
					p := newWirePost(t, articleSize, set...)
					p.fail(reply, tc.id)
					nzb, err := importWire(t, p)
					if tc.whole {
						if err != nil {
							t.Fatal(err)
						}
						wantFile(t, p, nzb, payload(5500))
						return
					}
					wantRefused(t, nzb, err, verdict)

					// What else is in the post must not pass for the release.
					p = newWirePost(t, articleSize, append(slices.Clone(set), extraVideo)...)
					p.fail(reply, tc.id)
					nzb, err = importWire(t, p)
					wantRefused(t, nzb, err, verdict)
				})
			}
		}
	}
}

// A failed read between two files of a volume looks like the end of its headers.
// The first file is complete, so only the read itself tells of the second.
func TestFileBehindUnreadableHeaderIsNotDropped(t *testing.T) {
	first, second := rarPart{name: "e01.mkv", size: 5000, data: payload(5000)}, rarPart{name: "e02.mkv", size: 5001, data: payload(5001)}
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		both := volume(0, false, first, second)
		header := bytes.Index(both, first.data) + len(first.data) // of the second file
		inSevenZip := wireSevenZip(posted{"season.rar", both})
		for name, tc := range map[string]struct {
			file        posted
			articleSize int
			part        int
		}{
			"":       {posted{"season.rar", both}, header, 2},
			" in 7z": {posted{"season.7z", inSevenZip}, 1000, (bytes.Index(inSevenZip, both)+header)/1000 + 1},
		} {
			for reply, verdict := range map[string]error{replyTooManyConnections: ErrProbeInfrastructure, replyMissing: ErrArticlesUnavailable} {
				t.Run(format+name+" "+reply[:3], func(t *testing.T) {
					p := newWirePost(t, tc.articleSize, tc.file)
					nzb, err := importWire(t, p)
					if err != nil || len(nzb.Files) != 2 {
						t.Fatalf("complete post: %v, %v", nzb, err)
					}
					p.fail(reply, partID(tc.file.name, tc.part))
					nzb, err = importWire(t, p)
					wantRefused(t, nzb, err, verdict)
				})
			}
		}
	}
}

// One volume without an answer leaves the verdict open, whatever the others say.
func TestUnansweredVolumeOutweighsMissingOne(t *testing.T) {
	p := newWirePost(t, 300, rarSet("movie.part%02d.rar", wireRAR5, "movie.mkv", payload(5500), 1000)...)
	p.fail(replyMissing, partID("movie.part02.rar", 1), partID("movie.part05.rar", 1))
	p.fail(replyTooManyConnections, partID("movie.part04.rar", 1))
	nzb, err := importWire(t, p)
	wantRefused(t, nzb, err, ErrProbeInfrastructure)
}

// Obfuscated volumes are recognized by their content, so a failed read loses
// them before the archive is even looked at.
func TestUnidentifiedFileFailsTheParse(t *testing.T) {
	set := rarSet("%08x", wireRAR5, "movie.mkv", payload(5500), 1000)
	for _, reply := range []string{replyTooManyConnections, replyUnreadable} {
		p := newWirePost(t, 300, set...)
		p.fail(reply, partID(set[2].name, 1))
		nzb, err := importWire(t, p)
		wantRefused(t, nzb, err, ErrProbeInfrastructure)
	}

	// A file that is not yEnc encoded can be posted along.
	p := newWirePost(t, 300, append(slices.Clone(set), posted{"0a1b2c", payload(20)})...)
	p.fail(replyWithoutPayload, partID("0a1b2c", 1))
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, payload(5500))
}

// A season pack must not lose an episode, neither because its provider did not
// answer at that moment nor because its articles are gone. One missing article
// leaves the file in place: the others tell its layout.
func TestUnansweredLooseFileFailsTheParse(t *testing.T) {
	season := []posted{{"show.s01e01.mkv", payload(700)}, {"show.s01e02.mkv", payload(800)}, {"show.s01e03.mkv", payload(900)}}
	for name, tc := range map[string]struct {
		reply string
		all   bool // every article of the file, not just the first
		want  error
	}{
		"connection lost":      {replyConnectionLost, false, ErrProbeInfrastructure},
		"too many connections": {replyTooManyConnections, false, ErrProbeInfrastructure},
		"unreadable answer":    {replyUnreadable, false, ErrProbeInfrastructure},
		"corrupt":              {replyCorrupt, true, ErrProbeInfrastructure},
		"missing":              {replyMissing, true, ErrArticlesUnavailable},
		"without payload":      {replyWithoutPayload, true, ErrArticlesUnavailable},
		"one missing":          {replyMissing, false, nil},
		"one without payload":  {replyWithoutPayload, false, nil},
	} {
		for i, episode := range season {
			t.Run(fmt.Sprintf("%s, file %d", name, i+1), func(t *testing.T) {
				p := newWirePost(t, 300, season...)
				p.fail(tc.reply, partID(episode.name, 1))
				if tc.all {
					p.fail(tc.reply, partID(episode.name, 2), partID(episode.name, 3))
				}
				nzb, err := importWire(t, p)
				if tc.want != nil {
					wantRefused(t, nzb, err, tc.want)
					return
				}
				if err != nil || len(nzb.Files) != len(season) {
					t.Fatalf("import = %+v, %v; want all files", nzb, err)
				}
				for i, file := range nzb.Files {
					wantContent(t, p, file, season[i].data)
				}
			})
		}
	}
}

// An article without payload costs as little as a missing one, so the search for
// a usable article goes on past any number of them.
func TestStubsDoNotEndTheHeaderSearch(t *testing.T) {
	want := payload(3000)
	p := newWirePost(t, 300, posted{"movie.mkv", want})
	for part := range 10 {
		if part != 6 {
			p.fail(replyWithoutPayload, partID("movie.mkv", part+1))
		}
	}
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, want)
}

// An obfuscated file whose articles are corrupt can be an episode.
func TestCorruptUnidentifiedFileFailsTheParse(t *testing.T) {
	p := newWirePost(t, 300, posted{"movie.mkv", payload(700)}, posted{"0a1b2c", payload(200)})
	p.fail(replyCorrupt, partID("0a1b2c", 1))
	nzb, err := importWire(t, p)
	wantRefused(t, nzb, err, ErrProbeInfrastructure)
}

// PAR2 files are not part of the release. An obfuscated one is recognized by the
// name in its article, and never asked for again.
func TestUnansweredPAR2FileDoesNotRefuse(t *testing.T) {
	want := payload(700)
	p := newWirePost(t, 300, posted{"movie.mkv", want}, posted{"recovery.par2", payload(200)})
	subject := []byte("&#34;recovery.par2&#34;")
	if !bytes.Contains(p.nzb, subject) {
		t.Fatal("subject not found")
	}
	p.nzb = bytes.Replace(p.nzb, subject, []byte("&#34;0a1b2c&#34;"), 1)
	p.failAfter(1, replyTooManyConnections, partID("recovery.par2", 1))
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, want)
	fault, _ := p.server.faults.Load(partID("recovery.par2", 1))
	if n := fault.(*articleFault).fetches.Load(); n != 1 {
		t.Fatalf("the PAR2 file was fetched %d times, want 1", n)
	}
}

// A file that declares more bytes than its volumes carry used to be cut to size.
func TestIncompleteRARSetIsRefused(t *testing.T) {
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		set := rarSet("movie.part%02d.rar", volume, "movie.mkv", payload(5500), 1000)
		cut := slices.Clone(set)
		cut[2].data = cut[2].data[:600] // two of its four articles
		garbage := slices.Clone(set)
		garbage[3].data = payload(len(garbage[3].data))
		for name, files := range map[string][]posted{
			"first":          set[1:],
			"middle":         slices.Delete(slices.Clone(set), 2, 3),
			"last":           set[:len(set)-1],
			"middle cut":     cut,
			"middle garbage": garbage,
		} {
			t.Run(format+" "+name, func(t *testing.T) {
				nzb, err := importWire(t, newWirePost(t, 300, files...))
				wantRefused(t, nzb, err, archive.ErrVolumes)
				nzb, err = importWire(t, newWirePost(t, 300, append(slices.Clone(files), extraVideo)...))
				wantRefused(t, nzb, err, archive.ErrVolumes)
			})
		}
	}
}

// A file without any of its data used to be left out of the import.
func TestStoredFileWithoutDataIsRefused(t *testing.T) {
	film := rarPart{name: "e01.mkv", size: 700, data: payload(700)}
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		t.Run(format, func(t *testing.T) {
			nzb, err := importWire(t, newWirePost(t, 300, posted{"season.rar", volume(0, false, film, rarPart{name: "e02.mkv", size: 900})}))
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}
}

// The NZB itself can lack articles of a volume. The other volumes may still hold
// complete files.
func TestVolumeWithSegmentGapIsRefused(t *testing.T) {
	p := newWirePost(t, 300,
		posted{"season.part1.rar", wireRAR5(0, true, rarPart{name: "e01.mkv", size: 1000, data: payload(1000)})},
		posted{"season.part2.rar", wireRAR5(1, true, rarPart{name: "e02.mkv", size: 1000, data: payload(1000)})},
		posted{"season.part3.rar", wireRAR5(2, false, rarPart{name: "e03.mkv", size: 1000, data: payload(1000)})})
	gap := fmt.Sprintf(`<segment bytes="300" number="2">%s</segment>`, partID("season.part2.rar", 2))
	if !bytes.Contains(p.nzb, []byte(gap)) {
		t.Fatal("segment not found")
	}
	p.nzb = bytes.Replace(p.nzb, []byte(gap), nil, 1)
	nzb, err := importWire(t, p)
	wantRefused(t, nzb, err, archive.ErrVolumes)
}

func TestHealthyRARSetMapsExactly(t *testing.T) {
	want := payload(25)
	p := newWirePost(t, 40, rarSet("movie.part%d.rar", wireRAR5, "m.mkv", want, 10)...)
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, want)
	var got []string
	for _, s := range nzb.Files[0].Segments {
		got = append(got, fmt.Sprintf("%s %d+%d at %d-%d", s.MessageID, s.SegmentDataStart, s.Bytes, s.StartOffset, s.EndOffset))
	}
	// 8 bytes of signature, 8 of main header and 19 of file header come first.
	// The main header of every later volume also holds its number.
	wantMap := []string{
		"movie.part1.rar-1@post 35+5 at 0-4",
		"movie.part1.rar-2@post 0+5 at 5-9",
		"movie.part2.rar-1@post 36+4 at 10-13",
		"movie.part2.rar-2@post 0+6 at 14-19",
		"movie.part3.rar-1@post 36+4 at 20-23",
		"movie.part3.rar-2@post 0+1 at 24-24",
	}
	if !slices.Equal(got, wantMap) {
		t.Fatalf("segment map:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantMap, "\n"))
	}
}

// The last volume is not always posted last, and a post can hold several sets.
// Its size must be measured then: an estimate cuts the end off the file.
func TestShortVolumesAreMeasured(t *testing.T) {
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		t.Run(format, func(t *testing.T) {
			want := payload(65500)
			set := rarSet("movie.r%02d", volume, "movie.mkv", want, 10000)
			set[0].name = "movie.rar"
			for i := range set[1:] {
				set[i+1].name = fmt.Sprintf("movie.r%02d", i)
			}
			p := newWirePost(t, 1000, append(slices.Clone(set[1:]), set[0])...)
			nzb, err := importWire(t, p)
			if err != nil {
				t.Fatal(err)
			}
			wantFile(t, p, nzb, want)
		})
	}
}

// Archives that cannot be streamed, and entries without data, do not cost the
// release its film.
func TestUnstreamableArchiveDoesNotRefuse(t *testing.T) {
	want := payload(2500)
	set := rarSet("movie.part%d.rar", wireRAR5, "movie.mkv", want, 1000)
	compressed := rar5Volume(0, false, rarFile{"movie.srt", payload(300), true})
	locked := append([]byte("Rar!\x1A\x07\x00"), rar4Block(0x73, 0x0081, make([]byte, 6))...)
	locked = append(locked, payload(200)...)
	for name, extras := range map[string][]posted{
		"compressed RAR":         {{"extras.rar", compressed}},
		"RAR4 encrypted headers": {{"extras.part1.rar", locked}, {"extras.part2.rar", locked}},
		"not an archive":         {{"extras.rar", payload(200)}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newWirePost(t, 300, append(slices.Clone(set), extras...)...)
			nzb, err := importWire(t, p)
			if err != nil {
				t.Fatal(err)
			}
			wantFile(t, p, nzb, want)
		})
	}

	t.Run("reference to another file", func(t *testing.T) {
		data := payload(200)
		volume := wireRAR5(0, false, rarPart{name: "movie.mkv", size: len(data), data: data})
		end := rar5Header(5, 0, nil, 0, []byte{0})
		link := append([]byte{0, 0xC8, 0x01, 0, 0, 1, 8}, "copy.mkv"...)
		target := append([]byte{12, 5, 5, 0, 8}, "movie.mk"...) // a redirection record
		volume = slices.Concat(volume[:len(volume)-len(end)], rar5Header(2, 0, target, 0, link), end)
		p := newWirePost(t, 300, posted{"movie.rar", volume})
		nzb, err := importWire(t, p)
		if err != nil {
			t.Fatal(err)
		}
		wantFile(t, p, nzb, data)
	})
}

func TestSevenZip(t *testing.T) {
	movie := payload(5500)
	stored := numbered("movie.7z.%03d", wireSevenZip(posted{"movie.mkv", movie}), 1000)
	rars := rarSet("movie.r%02d", wireRAR5, "movie.mkv", movie, 1000)
	rars[0].name = "movie.rar"
	for i := range rars[1:] {
		rars[i+1].name = fmt.Sprintf("movie.r%02d", i)
	}
	nested := func(files ...posted) []posted { return []posted{{"movie.7z", wireSevenZip(files...)}} }
	// In name order the first volume comes last.
	inOrder := append(slices.Clone(rars[1:]), rars[0])

	for name, files := range map[string][]posted{"stored": stored, "RAR": nested(inOrder...)} {
		t.Run(name, func(t *testing.T) {
			p := newWirePost(t, 300, files...)
			nzb, err := importWire(t, p)
			if err != nil {
				t.Fatal(err)
			}
			wantFile(t, p, nzb, movie)
		})
	}

	for name, files := range map[string][]posted{
		"without its last volume":    stored[:len(stored)-1],
		"without a middle volume":    slices.Delete(slices.Clone(stored), 2, 3),
		"RAR without a volume":       nested(slices.Delete(slices.Clone(inOrder), 2, 3)...),
		"RAR without a volume, more": nested(append(slices.Delete(slices.Clone(inOrder), 2, 3), extraVideo)...),
	} {
		t.Run(name, func(t *testing.T) {
			nzb, err := importWire(t, newWirePost(t, 300, files...))
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}

	for reply, verdict := range map[string]error{replyTooManyConnections: ErrProbeInfrastructure, replyMissing: ErrArticlesUnavailable} {
		t.Run("unreadable "+reply[:3], func(t *testing.T) {
			p := newWirePost(t, 300, append(slices.Clone(stored), extraVideo)...)
			p.fail(reply, partID(stored[len(stored)-1].name, 2))
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, verdict)

			p = newWirePost(t, 300, nested(append(slices.Clone(inOrder), extraVideo)...)...)
			p.fail(reply, partID("movie.7z", 8)) // the start of the third volume
			nzb, err = importWire(t, p)
			wantRefused(t, nzb, err, verdict)
		})
	}

	// The dropped connection must not pass for the end of the archive.
	t.Run("connection lost", func(t *testing.T) {
		p := newWirePost(t, 300, stored...)
		p.fail(replyConnectionLost, partID(stored[len(stored)-1].name, 2))
		nzb, err := importWire(t, p)
		wantRefused(t, nzb, err, ErrProbeInfrastructure)
	})
}

func TestZIP(t *testing.T) {
	movie := payload(5500)
	zipped := wireZip(t, "movie.mkv", movie)
	directory := bytes.Index(zipped, []byte("PK\x01\x02"))
	end := bytes.Index(zipped, []byte("PK\x05\x06"))

	p := newWirePost(t, 300, posted{"movie.zip", zipped})
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, movie)

	tooLarge := bytes.Clone(zipped)
	binary.LittleEndian.PutUint32(tooLarge[directory+20:], 9000)
	binary.LittleEndian.PutUint32(tooLarge[directory+24:], 9000)
	moreEntries := bytes.Clone(zipped)
	binary.LittleEndian.PutUint16(moreEntries[end+10:], 2)
	dataCut := slices.Concat(zipped[:1000], zipped[2000:])
	for name, data := range map[string][]byte{"declared size": tooLarge, "directory entry": moreEntries, "end": zipped[:directory], "middle": dataCut} {
		t.Run("missing "+name, func(t *testing.T) {
			nzb, err := importWire(t, newWirePost(t, 300, posted{"movie.zip", data}))
			wantRefused(t, nzb, err, archive.ErrVolumes)
			nzb, err = importWire(t, newWirePost(t, 300, posted{"movie.zip", data}, extraVideo))
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}

	// The local header says where the data starts. A guess would shift the file.
	for reply, verdict := range map[string]error{replyTooManyConnections: ErrProbeInfrastructure, replyMissing: ErrArticlesUnavailable} {
		t.Run("unreadable "+reply[:3], func(t *testing.T) {
			p := newWirePost(t, 300, posted{"movie.zip", zipped})
			p.fail(reply, partID("movie.zip", 1))
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, verdict)
		})
	}
}

// Archives can also be cut into plain pieces, which have no headers of their own.
func TestIncompletePlainPiecesOfAnArchiveAreRefused(t *testing.T) {
	movie := payload(60000)
	for name, whole := range map[string][]byte{
		"movie.7z.%03d":  wireSevenZip(posted{"movie.mkv", movie}),
		"movie.zip.%03d": wireZip(t, "movie.mkv", movie),
		"movie.rar.%03d": wireRAR5(0, false, rarPart{name: "movie.mkv", size: len(movie), data: movie}),
	} {
		t.Run(name, func(t *testing.T) {
			set := numbered(name, whole, 12000)
			nzb, err := importWire(t, newWirePost(t, 1000, slices.Delete(set, 2, 3)...))
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}
}

// These posts lack a part and nothing in them says so: the map adds up, and is
// short. The parser cannot refuse them, so the content check of the import has to
// (see TestImportRefusesShortPosts in package usenet). If one of them is refused
// here some day, all the better.
func TestShortMapsThatAddUp(t *testing.T) {
	movie := payload(60000)
	copy(movie, "\x1A\x45\xDF\xA3")
	lacking := func(set []posted) []posted { return slices.Delete(set, 2, 3) }

	// Method 0x81 comes without a usable size, and old volumes without a number.
	bare := rarSet("movie.part%d.rar", wireRAR4, "movie.mkv", movie, 10000)
	for i := range bare {
		const header, endRecord = 20, 9 // the file header starts after the main one
		data := bare[i].data[:len(bare[i].data)-endRecord]
		data[header+25] = 0x81
		end := header + int(binary.LittleEndian.Uint16(data[header+5:]))
		binary.LittleEndian.PutUint16(data[header:], uint16(crc32.ChecksumIEEE(data[header+2:end])))
		bare[i].data = data
	}

	for name, tc := range map[string]struct {
		files []posted
		size  int64
	}{
		"RAR4 without numbers and sizes": {lacking(bare), 50000},
		"loose parts":                    {lacking(numbered("movie.part%d.mkv", movie, 12000)), 48000},
	} {
		t.Run(name, func(t *testing.T) {
			nzb, err := importWire(t, newWirePost(t, 1000, tc.files...))
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if len(nzb.Files) != 1 || nzb.Files[0].Size != tc.size {
				t.Fatalf("%d files, the first with %d bytes, want one with %d", len(nzb.Files), nzb.Files[0].Size, tc.size)
			}
		})
	}
}

func TestSplitMediaIsJoined(t *testing.T) {
	movie := payload(60000)
	// Every piece of a transport stream can look like one itself.
	stream := payload(188 * 300)
	for at := 0; at < len(stream); at += 188 {
		stream[at] = 0x47
	}
	opaque := append([]byte("nothing that is known"), movie...)
	fromZero := numbered("movie.mkv.%03d", movie, 9500)
	for i := range fromZero {
		fromZero[i].name = fmt.Sprintf("movie.mkv.%03d", i)
	}
	shuffled := numbered("movie.mkv.%03d", movie, 9500)
	slices.Reverse(shuffled)
	shuffled[1], shuffled[4] = shuffled[4], shuffled[1]
	for name, tc := range map[string]struct {
		files []posted
		want  []byte
	}{
		"in order":                       {numbered("movie.mkv.%03d", movie, 12000), movie},
		"last piece shorter":             {numbered("movie.mkv.%03d", movie, 9500), movie},
		"last piece of as many articles": {numbered("movie.mkv.%03d", movie[:59500], 12000), movie[:59500]},
		"out of order":                   {shuffled, movie},
		"from zero":                      {fromZero, movie},
		"more than nine":                 {numbered("movie.mkv.%03d", movie, 3500), movie},
		"without the type":               {numbered("movie.%03d", movie, 12000), movie},
		"transport stream":               {numbered("movie.ts.%03d", stream, 188*70), stream},
		"unknown content":                {numbered("movie.wmv.%03d", opaque, 12000), opaque},
	} {
		t.Run(name, func(t *testing.T) {
			p := newWirePost(t, 1000, append(tc.files, posted{"movie.nfo", payload(100)})...)
			nzb, err := importWire(t, p)
			if err != nil {
				t.Fatal(err)
			}
			wantFile(t, p, nzb, tc.want)
			if name := nzb.Files[0].Name; strings.Contains(name, ".00") || !strings.HasPrefix(name, "Release.") {
				t.Fatalf("name = %q", name)
			}
		})
	}
}

// Either name of a piece can give its number. The other one may say nothing.
func TestSplitMediaIsJoinedByEitherName(t *testing.T) {
	movie := payload(60000)
	random := []string{"q7Zk", "a91ff03bd2", "Xo", "m2", "0c4e"}
	for _, numberedSubject := range []bool{true, false} {
		t.Run(fmt.Sprintf("numbered subject %v", numberedSubject), func(t *testing.T) {
			files := numbered("movie.mkv.%03d", movie, 12000)
			slices.Reverse(files)
			yencNames := slices.Clone(random)
			for i := range files {
				if !numberedSubject {
					yencNames[i], files[i].name = files[i].name, random[i]
				}
			}
			p := newPost("", 1000, files...)
			for i, file := range files {
				for part := 1; part <= len(file.data)/1000; part++ {
					a := p.articles[partID(file.name, part)]
					a.meta.Name = yencNames[i]
					p.articles[partID(file.name, part)] = a
				}
			}
			nzb, err := parsePost(t, p)
			if err != nil {
				t.Fatal(err)
			}
			checkFile(t, p, nzb, movie)
		})
	}
}

func TestSplitFilesOfASeasonStayApart(t *testing.T) {
	movie := payload(60000)
	first, second := movie[:40000], append(slices.Clone(movie[:20000]), movie...)
	p := newWirePost(t, 1000, append(numbered("e01.mkv.%03d", first, 12000), numbered("e02.mkv.%03d", second, 12000)...)...)
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(nzb.Files) != 2 || nzb.Files[0].Name != "e01.mkv" || nzb.Files[1].Name != "e02.mkv" {
		t.Fatalf("files = %+v", nzb.Files)
	}
	wantContent(t, p, nzb.Files[0], first)
	wantContent(t, p, nzb.Files[1], second)
}

// A number at the end of a name does not make a piece.
func TestNumberedFilesAreNotJoined(t *testing.T) {
	p := newWirePost(t, 1000, posted{"Show.001", payload(60000)}, posted{"Show.002", payload(60000)[:30000]})
	nzb, err := importWire(t, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(nzb.Files) != 2 {
		t.Fatalf("%d files, want 2", len(nzb.Files))
	}
	wantContent(t, p, nzb.Files[0], payload(60000))
	wantContent(t, p, nzb.Files[1], payload(60000)[:30000])
}

func TestIncompleteSplitMediaIsRefused(t *testing.T) {
	movie := payload(60000)
	set := func() []posted { return numbered("movie.mkv.%03d", movie, 12000) }
	other := posted{"other.mkv", movie[:5000]}
	bare := numbered("movie.%03d", movie, 12000)
	for name, tc := range map[string]struct {
		files []posted
		text  string
	}{
		"first piece missing":           {set()[1:], `piece 001 of "movie.mkv" is missing`},
		"middle piece missing":          {slices.Delete(set(), 2, 3), `piece 003 of "movie.mkv" is missing`},
		"missing next to a video":       {append(slices.Delete(set(), 2, 3), other), `piece 003 of "movie.mkv" is missing`},
		"missing, name without a type":  {slices.Delete(bare, 2, 3), `piece 003 of "movie.mkv" is missing`},
		"piece without name and number": {append(slices.Delete(set(), 2, 3), posted{"a91ff03bd2", set()[2].data}), `piece 003 of "movie.mkv" is missing`},
	} {
		t.Run(name, func(t *testing.T) {
			nzb, err := importWire(t, newWirePost(t, 1000, tc.files...))
			wantRefused(t, nzb, err, archive.ErrVolumes)
			if !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("error %q does not say %q", err, tc.text)
			}
		})
	}

	t.Run("piece posted twice", func(t *testing.T) {
		files := append(set(), posted{`other" "movie.mkv.003`, movie[:12000]})
		p := newPost("", 1000, files...)
		for part := 1; part <= 12; part++ {
			a := p.articles[partID(files[5].name, part)]
			a.meta.Name = "movie.mkv.003"
			p.articles[partID(files[5].name, part)] = a
		}
		nzb, err := parsePost(t, p)
		wantRefused(t, nzb, err, archive.ErrVolumes)
		if !strings.Contains(err.Error(), "twice") {
			t.Fatal(err)
		}
	})

	// The map of a piece without its last article still adds up.
	for name, lost := range map[string]int{"one article": 1, "three articles": 3} {
		t.Run("piece lacks "+name, func(t *testing.T) {
			p := newWirePost(t, 1000, set()...)
			document := string(p.nzb)
			from := strings.Index(document, fmt.Sprintf(`<segment bytes="1000" number="%d">movie.mkv.003`, 13-lost))
			end := from + strings.Index(document[from:], "</segments>")
			p.nzb = []byte(document[:from] + document[end:])
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}
}

// unlist removes articles from the NZB. The server still has them.
func (p *wirePost) unlist(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		segment := regexp.MustCompile(`<segment [^>]*>` + regexp.QuoteMeta(id) + `</segment>`)
		if n := len(segment.FindAll(p.nzb, -1)); n != 1 {
			t.Fatalf("the NZB lists %s %d times", id, n)
		}
		p.nzb = segment.ReplaceAll(p.nzb, nil)
	}
}

// The header of a volume says how many articles it takes. With one less, the last one
// used to be mapped longer than it is, and the film was served with wrong bytes.
func TestFileThatLacksArticlesIsRefused(t *testing.T) {
	set := func(volume rarWriter) []posted { // of 4 articles each, the last one of 2
		return rarSet("movie.part%d.rar", volume, "movie.mkv", payload(8500), 1000)
	}
	id := func(volume int, parts ...int) (ids []string) {
		for _, part := range parts {
			ids = append(ids, partID(fmt.Sprintf("movie.part%d.rar", volume), part))
		}
		return ids
	}
	var everyLast []string
	for volume := 1; volume <= 8; volume++ {
		everyLast = append(everyLast, id(volume, 4)...)
	}
	everyLast = append(everyLast, id(9, 2)...)
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		for name, tc := range map[string]struct {
			unlisted []string
			text     string
		}{
			"the last one":   {id(3, 4), `"movie.part3.rar" has 3 of 4 articles`},
			"the last two":   {id(3, 3, 4), `"movie.part3.rar" has 2 of 4 articles`},
			"the first one":  {id(3, 1), `"movie.part3.rar" has 3 of 4 articles`},
			"of the first":   {id(1, 4), `"movie.part1.rar" has 3 of 4 articles`},
			"of the last":    {id(9, 2), `"movie.part9.rar" has 1 of 2 articles`},
			"of all volumes": {everyLast, `"movie.part1.rar" has 3 of 4 articles`},
		} {
			t.Run(format+" "+name, func(t *testing.T) {
				p := newWirePost(t, 300, set(volume)...)
				p.unlist(t, tc.unlisted...)
				nzb, err := importWire(t, p)
				wantRefused(t, nzb, err, archive.ErrVolumes)
				if !strings.Contains(err.Error(), tc.text) {
					t.Fatalf("error %q does not say %q", err, tc.text)
				}
			})
		}
	}
	for name, part := range map[string]int{"loose file, the last one": 10, "loose file, the first one": 1} {
		t.Run(name, func(t *testing.T) {
			p := newWirePost(t, 300, posted{"movie.mkv", payload(2900)}, extraVideo)
			p.unlist(t, partID("movie.mkv", part))
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, nil)
			if text := `"movie.mkv" has 9 of 10 articles`; !strings.Contains(err.Error(), text) {
				t.Fatalf("error %q does not say %q", err, text)
			}
		})
	}
}

// A file with as many articles as the largest one is not measured: that would cost an
// article per volume. So one that is longer, and lacks what it is longer by, looks like
// the others. An archive still tells, as its file is too short then. Loose parts do not,
// and are left to the content check of the import.
func TestLongerFileThatLacksArticlesLooksWhole(t *testing.T) {
	data := payload(9300)
	chunks := [][]byte{data[:1000], data[1000:2000], data[2000:3300]} // the third has an article more
	for part := range slices.Chunk(data[3300:], 1000) {
		chunks = append(chunks, part)
	}
	for format, volume := range map[string]rarWriter{"RAR5": wireRAR5, "RAR4": wireRAR4} {
		t.Run(format, func(t *testing.T) {
			var set []posted
			for n, part := range chunks {
				more := n < len(chunks)-1
				set = append(set, posted{fmt.Sprintf("movie.part%d.rar", n+1), volume(n, more, rarPart{"movie.mkv", len(data), part, n > 0, more})})
			}
			p := newWirePost(t, 300, set...)
			p.unlist(t, partID("movie.part3.rar", 5))
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, archive.ErrVolumes)
		})
	}
	t.Run("loose parts", func(t *testing.T) {
		var set []posted
		for n, part := range chunks {
			set = append(set, posted{fmt.Sprintf("movie.part%d.mkv", n+1), part})
		}
		p := newWirePost(t, 300, set...)
		p.unlist(t, partID("movie.part3.mkv", 5))
		for part := 1; part <= 4; part++ {
			p.failAfter(1000, replyMissing, partID("movie.part3.mkv", part)) // counts
		}
		nzb, err := importWire(t, p)
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		if len(nzb.Files) != 1 || nzb.Files[0].Size != int64(len(data)-300) {
			t.Fatalf("%d files, the first with %d bytes, want one with %d", len(nzb.Files), nzb.Files[0].Size, len(data)-300)
		}
		for part := 1; part <= 4; part++ {
			fault, _ := p.server.faults.Load(partID("movie.part3.mkv", part))
			if n := fault.(*articleFault).fetches.Load(); n != 0 {
				t.Errorf("article %d of the volume was read %d times", part, n)
			}
		}
	})
}

// The articles of a piece decide whether it is gone or only out of reach.
func TestUnreadableSplitPieceKeepsItsVerdict(t *testing.T) {
	for name, tc := range map[string]struct {
		reply   string
		verdict error
	}{
		"missing":     {replyMissing, ErrArticlesUnavailable},
		"unreachable": {replyConnectionLost, ErrProbeInfrastructure},
	} {
		t.Run(name, func(t *testing.T) {
			p := newWirePost(t, 4000, numbered("movie.mkv.%03d", payload(60000), 12000)...)
			for part := 1; part <= 3; part++ {
				p.fail(tc.reply, partID("movie.mkv.003", part))
			}
			nzb, err := importWire(t, p)
			wantRefused(t, nzb, err, tc.verdict)
		})
	}
}

// Without a number, nothing confirms the order of the pieces.
func TestObfuscatedSplitMediaIsRefused(t *testing.T) {
	files := numbered("%d", payload(60000), 12000)
	for i, name := range []string{"q7Zk", "a91ff03bd2", "Xo", "m2", "0c4e"} {
		files[i].name = name
	}
	nzb, err := importWire(t, newWirePost(t, 1000, files...))
	wantRefused(t, nzb, err, archive.ErrVolumes)
	if !strings.Contains(err.Error(), "nothing tells their order") {
		t.Fatal(err)
	}
	// Other posts that nobody can identify cost nothing.
	p := newWirePost(t, 1000, files[0], posted{"Xo", bytes.Repeat([]byte("?"), 700)})
	if nzb, err = importWire(t, p); err != nil {
		t.Fatal(err)
	}
	wantFile(t, p, nzb, files[0].data)
}
