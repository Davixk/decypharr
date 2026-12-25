package parser

import (
	"archive/zip"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
)

// These tests build their archives here, so every byte position is known and
// the segment map can be checked against it. The golden tests cover archives
// written by the real rar, 7zz and zip.

func payload(size int) []byte {
	r := rand.New(rand.NewPCG(uint64(size), 7))
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(r.Uint32())
	}
	copy(data, []byte{0x1A, 0x45, 0xDF, 0xA3})
	return data
}

func rar5Header(typ, flags uint64, extra []byte, dataSize int, body []byte) []byte {
	fields := binary.AppendUvarint(nil, typ)
	if extra != nil {
		flags |= 0x01
	}
	if dataSize > 0 {
		flags |= 0x02
	}
	fields = binary.AppendUvarint(fields, flags)
	if extra != nil {
		fields = binary.AppendUvarint(fields, uint64(len(extra)))
	}
	if dataSize > 0 {
		fields = binary.AppendUvarint(fields, uint64(dataSize))
	}
	fields = slices.Concat(fields, body, extra)
	sized := append(binary.AppendUvarint(nil, uint64(len(fields))), fields...)
	return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(sized)), sized...)
}

// rar5Set stores data, packed as given, in one volume per chunk size. The last
// chunk size repeats.
func rar5Set(name string, size int, packed, extra []byte, chunks ...int) [][]byte {
	var volumes [][]byte
	for n := 0; len(packed) > 0; n++ {
		chunk := min(chunks[min(n, len(chunks)-1)], len(packed))
		last := chunk == len(packed)

		archiveFlags, number := uint64(0x01), []byte(nil)
		if n > 0 {
			archiveFlags |= 0x02
			number = binary.AppendUvarint(nil, uint64(n))
		}
		var flags uint64
		if n > 0 {
			flags |= 0x08
		}
		if !last {
			flags |= 0x10
		}
		body := binary.AppendUvarint(nil, 0) // file flags
		body = binary.AppendUvarint(body, uint64(size))
		body = append(body, 0, 0, 1) // attributes, stored, host OS
		body = binary.AppendUvarint(body, uint64(len(name)))
		body = append(body, name...)
		more := byte(1)
		if last {
			more = 0
		}
		volumes = append(volumes, slices.Concat(
			[]byte("Rar!\x1A\x07\x01\x00"),
			rar5Header(1, 0, nil, 0, append(binary.AppendUvarint(nil, archiveFlags), number...)),
			rar5Header(2, flags, extra, chunk, body),
			packed[:chunk],
			rar5Header(5, 0, nil, 0, []byte{more}),
		))
		packed = packed[chunk:]
	}
	return volumes
}

func encrypt(t *testing.T, key, iv, data []byte) []byte {
	t.Helper()
	padded := append(slices.Clone(data), make([]byte, -len(data)&15)...)
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(padded, padded)
	return padded
}

// sevenZip stores one file. With aesProps the packed data is encrypted.
func sevenZip(name string, size int, packed, aesProps []byte) []byte {
	number := func(b []byte, v int) []byte { // 8-byte form of a 7z number
		return binary.LittleEndian.AppendUint64(append(b, 0xFF), uint64(v))
	}
	h := []byte{0x01, 0x04, 0x06} // header, streams, pack info
	h = number(h, 0)
	h = append(h, 1, 0x09)
	h = number(h, len(packed))
	h = append(h, 0, 0x07, 0x0B, 1, 0, 1) // end, unpack info, one folder with one coder
	if aesProps == nil {
		h = append(h, 0x01, 0x00)
	} else {
		h = append(h, 0x24, 0x06, 0xF1, 0x07, 0x01, byte(len(aesProps)))
		h = append(h, aesProps...)
	}
	h = append(h, 0x0C)
	h = number(h, size)
	h = append(h, 0, 0, 0x05, 1) // end of folders, end of streams, one file
	var utf []byte
	for _, c := range utf16.Encode([]rune(name + "\x00")) {
		utf = binary.LittleEndian.AppendUint16(utf, c)
	}
	h = append(h, 0x11, byte(len(utf)+1), 0)
	h = append(h, utf...)
	h = append(h, 0, 0)

	start := binary.LittleEndian.AppendUint64(nil, uint64(len(packed)))
	start = binary.LittleEndian.AppendUint64(start, uint64(len(h)))
	start = binary.LittleEndian.AppendUint32(start, crc32.ChecksumIEEE(h))
	head := []byte{'7', 'z', 0xBC, 0xAF, 0x27, 0x1C, 0, 4}
	head = binary.LittleEndian.AppendUint32(head, crc32.ChecksumIEEE(start))
	return slices.Concat(head, start, packed, h)
}

func split(data []byte, chunks ...int) [][]byte {
	var out [][]byte
	for n := 0; len(data) > 0; n++ {
		chunk := min(chunks[min(n, len(chunks)-1)], len(data))
		out, data = append(out, data[:chunk]), data[chunk:]
	}
	return out
}

func volumes(format string, data [][]byte) []posted {
	files := make([]posted, len(data))
	for i, d := range data {
		files[i] = posted{fmt.Sprintf(format, i+1), d}
	}
	return files
}

func parsePost(t *testing.T, p *post) (*storage.NZB, error) {
	t.Helper()
	parser := p.parser(t)
	nzb, groups, err := parser.Parse(t.Context(), "Release.nzb", p.nzb)
	if err != nil {
		return nil, err
	}
	return parser.Process(t.Context(), nzb, groups)
}

// checkFile reads the one file of nzb the way the serving reader does: each
// segment gives the bytes [SegmentDataStart, SegmentDataStart+Bytes) of its
// article for the output range [StartOffset, EndOffset].
func checkFile(t *testing.T, p *post, nzb *storage.NZB, want []byte) {
	t.Helper()
	if len(nzb.Files) != 1 {
		t.Fatalf("%d files, want 1", len(nzb.Files))
	}
	file := nzb.Files[0]
	if file.Size != int64(len(want)) || nzb.TotalSize != file.Size {
		t.Fatalf("file size %d, NZB size %d, want %d", file.Size, nzb.TotalSize, len(want))
	}
	var got []byte
	for i, s := range file.Segments {
		body := p.articles[s.MessageID].body
		if s.StartOffset != int64(len(got)) || s.EndOffset != s.StartOffset+s.Bytes-1 || s.Bytes <= 0 {
			t.Fatalf("segment %d covers [%d, %d] with %d bytes, after %d bytes", i, s.StartOffset, s.EndOffset, s.Bytes, len(got))
		}
		if s.SegmentDataStart < 0 || s.SegmentDataStart+s.Bytes > int64(len(body)) {
			t.Fatalf("segment %d reads [%d, +%d) of an article of %d bytes", i, s.SegmentDataStart, s.Bytes, len(body))
		}
		got = append(got, body[s.SegmentDataStart:s.SegmentDataStart+s.Bytes]...)
	}
	if file.IsEncrypted {
		if err := crypto.DecryptBlock(got, file.EncryptionKey, file.EncryptionIV); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) < len(want) || !bytes.Equal(got[:len(want)], want) {
		t.Fatalf("the segments do not add up to the file (%d bytes, want %d)", len(got), len(want))
	}
}

func TestOffsetsObfuscatedRARVolumes(t *testing.T) {
	want := payload(26000)
	set := rar5Set("movie.mkv", len(want), want, nil, 3000)
	names := []string{"q7Zk", "a91ff03bd2", "Xo", "m2", "0c4e", "TTbd81ks0plq", "zz9", "r5", "hh41x"}
	var files []posted
	for i, volume := range set {
		files = append(files, posted{names[i], volume})
	}
	// RAR5 volumes carry their number, so upload order does not matter.
	files[2], files[6] = files[6], files[2]
	p := newPost("", 700, files...)
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	checkFile(t, p, nzb, want)
}

// The first volume holds 2 articles and the others 4. Sized like the others,
// the first volume would move every later byte.
func TestOffsetsShortFirstVolume(t *testing.T) {
	want := payload(9000)
	set := rar5Set("movie.mkv", len(want), want, nil, 1200, 3000)
	data := bytes.Index(set[0], want[:32])
	later := bytes.Index(set[1], want[1200:1232])
	if len(set) != 4 || len(set[0]) > 2000 || len(set[1]) <= 3000 || len(set[1]) > 4000 {
		t.Fatalf("fixture has %d volumes of %d and %d bytes", len(set), len(set[0]), len(set[1]))
	}
	p := newPost("", 1000, volumes("movie.part%02d.rar", set)...)
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	checkFile(t, p, nzb, want)

	type segment struct {
		id                    string
		from, bytes, at, last int
	}
	var got []segment
	for _, s := range nzb.Files[0].Segments[:6] {
		got = append(got, segment{s.MessageID, int(s.SegmentDataStart), int(s.Bytes), int(s.StartOffset), int(s.EndOffset)})
	}
	first, second := 1000-data, 1000-later
	if expect := []segment{
		{"movie.part01.rar-1@post", data, first, 0, first - 1},
		{"movie.part01.rar-2@post", 0, 1200 - first, first, 1199},
		{"movie.part02.rar-1@post", later, second, 1200, 1200 + second - 1},
		{"movie.part02.rar-2@post", 0, 1000, 1200 + second, 2200 + second - 1},
		{"movie.part02.rar-3@post", 0, 1000, 2200 + second, 3200 + second - 1},
		{"movie.part02.rar-4@post", 0, 1000 - second, 3200 + second, 4199},
	}; !slices.Equal(got, expect) {
		t.Fatalf("segments:\n got %v\nwant %v", got, expect)
	}
}

func TestOffsetsSevenZip(t *testing.T) {
	want := payload(9001)
	archive := sevenZip("movie.mkv", len(want), want, nil)
	for name, files := range map[string][]posted{
		"single":             {{"movie.7z", archive}},
		"split":              volumes("movie.7z.%03d", split(archive, 3000)),
		"short first volume": volumes("movie.7z.%03d", split(archive, 700, 3000)),
	} {
		t.Run(name, func(t *testing.T) {
			p := newPost("", 1000, files...)
			nzb, err := parsePost(t, p)
			if err != nil {
				t.Fatal(err)
			}
			checkFile(t, p, nzb, want)
		})
	}
}

func TestOffsetsZip(t *testing.T) {
	want := payload(9001)
	var archive bytes.Buffer
	w := zip.NewWriter(&archive)
	// The local header has an extra field and the entry is not the first.
	for _, e := range []struct {
		name string
		data []byte
	}{{"notes.txt", []byte("release notes")}, {"dir/movie.mkv", want}} {
		f, err := w.CreateRaw(&zip.FileHeader{
			Name: e.name, Method: zip.Store, Extra: []byte{0xFE, 0xCA, 2, 0, 1, 2}, CRC32: crc32.ChecksumIEEE(e.data),
			CompressedSize64: uint64(len(e.data)), UncompressedSize64: uint64(len(e.data)),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(e.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p := newPost("", 1000, posted{"movie.zip", archive.Bytes()})
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	checkFile(t, p, nzb, want)
}

func TestOffsetsPasswordProtected(t *testing.T) {
	const password = "correct horse"
	want := payload(9001) // not a multiple of the AES block size
	salt, iv := []byte("0123456789abcdef"), []byte("fedcba9876543210")

	keys := crypto.DeriveKeys([]byte(password), salt, 4)
	check := slices.Clone(keys.PwCheck)
	record := slices.Concat([]byte{0x01, 0, 0x01, 4}, salt, iv, check, make([]byte, 12-len(check)))
	extra := append([]byte{byte(len(record))}, record...)
	rar := rar5Set("movie.mkv", len(want), encrypt(t, keys.Key, iv, want), extra, 3000)

	const cycles = 6
	props := slices.Concat([]byte{0xC0 | cycles, 0xFF}, salt, iv)
	key := crypto.SevenZipKey(password, salt, 1<<cycles)
	seven := sevenZip("movie.mkv", len(want), encrypt(t, key, iv, want), props)

	for name, files := range map[string][]posted{
		"rar5": volumes("movie.part%02d.rar", rar),
		"7z":   volumes("movie.7z.%03d", split(seven, 3000)),
	} {
		t.Run(name, func(t *testing.T) {
			p := newPost(password, 1000, files...)
			nzb, err := parsePost(t, p)
			if err != nil {
				t.Fatal(err)
			}
			if !nzb.Files[0].IsEncrypted {
				t.Fatal("file is not marked encrypted")
			}
			checkFile(t, p, nzb, want)

			for _, wrong := range []string{"", "wrong"} {
				if name == "7z" && wrong != "" {
					continue // plain headers give a 7z reader nothing to check the password with
				}
				nzb, err := parsePost(t, newPost(wrong, 1000, files...))
				if err == nil {
					t.Fatalf("password %q: imported %d files", wrong, len(nzb.Files))
				}
				wantVerdict(t, err, nil)
			}
		})
	}
}

// Without its middle volume the set still parses, but every byte after the hole
// would be served from the wrong place.
func TestMissingMiddleVolumeIsRefused(t *testing.T) {
	want := payload(26000)
	set := volumes("movie.part%02d.rar", rar5Set("movie.mkv", len(want), want, nil, 3000))
	_, err := parsePost(t, newPost("", 700, slices.Delete(slices.Clone(set), 4, 5)...))
	if err == nil {
		t.Fatal("a set without its fifth volume was imported")
	}
	wantMissingVolumes(t, err)

	// The sizes cannot show the hole when the last volume is gone as well.
	if _, err = parsePost(t, newPost("", 700, slices.Delete(slices.Clone(set), 4, 5)[:len(set)-2]...)); err == nil {
		t.Fatal("a set without its fifth and last volume was imported")
	}
	wantMissingVolumes(t, err)
}

// The last article of a file is short. When it is the first one found, its size
// must not stand for the others.
func TestOffsetsFromLastArticle(t *testing.T) {
	want := payload(4300)
	p := newPost("", 1000, posted{"a.mkv", payload(4300)}, posted{"b.mkv", want})
	p.fail(errGone, partID("b.mkv", 1), partID("b.mkv", 3)) // the two probed before the last
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(nzb.Files) != 2 {
		t.Fatalf("%d files, want 2", len(nzb.Files))
	}
	file := nzb.Files[1]
	checkFile(t, p, &storage.NZB{Files: []storage.NZBFile{file}, TotalSize: file.Size}, want)
}

// RAR4 numbers its volumes in a record after the data, which old writers left
// out. Obfuscated volumes then only have their upload order.
func TestRAR4VolumesWithoutNumbers(t *testing.T) {
	names, err := filepath.Glob(filepath.Join("..", "archive", "testdata", "rar4-multi", "*"))
	if err != nil || len(names) != 17 {
		t.Fatalf("%d volumes, %v", len(names), err)
	}
	var files []posted
	for i, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		const endRecord = 20
		if typ := data[len(data)-endRecord+2]; typ != 0x7b {
			t.Fatalf("%s: record type %#x, not an end record", name, typ)
		}
		files = append(files, posted{fmt.Sprintf("%x", 0xa7b3c9d1+i*7919), data[:len(data)-endRecord]})
	}

	// In name order movie.rar, the first volume, comes last.
	_, err = parsePost(t, newPost("", 8192, files...))
	if err == nil {
		t.Fatal("volumes out of order were imported")
	}
	wantMissingVolumes(t, err)

	files = append(files[len(files)-1:], files[:len(files)-1]...)
	p := newPost("", 8192, files...)
	nzb, err := parsePost(t, p)
	if err != nil {
		t.Fatal(err)
	}
	// Only the sizes can show a hole here.
	if _, err = parsePost(t, newPost("", 8192, slices.Delete(slices.Clone(files), 4, 5)...)); err == nil {
		t.Fatal("a set without its fifth volume was imported")
	}
	wantMissingVolumes(t, err)

	want := []byte{}
	for _, file := range files {
		want = append(want, storedInRAR4(t, file.data)...)
	}
	checkFile(t, p, nzb, want)
}

// storedInRAR4 returns the data of the one file block of a RAR4 volume.
func storedInRAR4(t *testing.T, volume []byte) []byte {
	t.Helper()
	at := 7 + int(binary.LittleEndian.Uint16(volume[7+5:])) // signature, main header
	if volume[at+2] != 0x74 {
		t.Fatalf("record type %#x, not a file", volume[at+2])
	}
	size := int(binary.LittleEndian.Uint32(volume[at+7:]))
	at += int(binary.LittleEndian.Uint16(volume[at+5:]))
	return volume[at : at+size]
}

// rarFile is a file that fits into one volume.
type rarFile struct {
	name       string
	data       []byte
	compressed bool
}

// rar5Volume writes one volume of a set. more says that another one follows.
func rar5Volume(number int, more bool, files ...rarFile) []byte {
	main := binary.AppendUvarint(nil, 0x01)
	if number > 0 {
		main = binary.AppendUvarint(binary.AppendUvarint(nil, 0x01|0x02), uint64(number))
	}
	out := slices.Concat([]byte("Rar!\x1A\x07\x01\x00"), rar5Header(1, 0, nil, 0, main))
	for _, file := range files {
		body := binary.AppendUvarint([]byte{0}, uint64(len(file.data)))
		method := uint64(0)
		if file.compressed {
			method = 3 << 7
		}
		body = binary.AppendUvarint(append(body, 0), method)
		body = append(body, 1, byte(len(file.name)))
		body = append(body, file.name...)
		out = slices.Concat(out, rar5Header(2, 0, nil, len(file.data), body), file.data)
	}
	end := byte(0)
	if more {
		end = 1
	}
	return append(out, rar5Header(5, 0, nil, 0, []byte{end})...)
}

// fixtureFiles returns the volumes of a fixture, renamed from movie to base.
func fixtureFiles(t *testing.T, dir, base string) []posted {
	t.Helper()
	names, err := filepath.Glob(filepath.Join("..", "archive", "testdata", dir, "*"))
	if err != nil || len(names) == 0 {
		t.Fatalf("no fixture %s (%v)", dir, err)
	}
	var files []posted
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, posted{base + strings.TrimPrefix(filepath.Base(name), "movie"), data})
	}
	return files
}

// Without its last volume a set used to import as a file that ends early.
func TestMissingLastVolumeIsRefused(t *testing.T) {
	movie := payload(26000)
	set := volumes("movie.part%02d.rar", rar5Set("movie.mkv", len(movie), movie, nil, 3000))
	short := slices.Clone(set)
	short[len(short)-1].data = short[len(short)-1].data[:1000]
	rar4 := fixtureFiles(t, "rar4-multi", "movie") // r00 to r15, then rar
	// The file ends with its volume, so only the end record tells of more. Full
	// volumes have one size, and the first one has no volume number.
	atBoundary := []posted{
		{"movie.part1.rar", rar5Volume(0, true, rarFile{"e01.mkv", payload(901), false})},
		{"movie.part2.rar", rar5Volume(1, true, rarFile{"e02.mkv", payload(900), false})},
		{"movie.part3.rar", rar5Volume(2, false, rarFile{"e03.mkv", payload(900), false})},
	}
	for name, tc := range map[string]struct {
		files []posted
		ok    bool
	}{
		"complete":                   {set, true},
		"RAR5":                       {set[:len(set)-1], false},
		"RAR5 last volume cut short": {short, false},
		"RAR4 complete":              {rar4, true},
		"RAR4":                       {append(slices.Clone(rar4[:15]), rar4[16]), false},
		"file boundary complete":     {atBoundary, true},
		"last at a file boundary":    {atBoundary[:2], false},
		"middle at a file boundary":  {[]posted{atBoundary[0], atBoundary[2]}, false},
		"first at a file boundary":   {atBoundary[1:], false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parsePost(t, newPost("", 700, tc.files...))
			if tc.ok {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			wantVerdict(t, err, nil)
			if !strings.Contains(err.Error(), "volumes missing") {
				t.Errorf("error does not say why: %v", err)
			}
		})
	}
}

// wantMissingVolumes checks that a set was refused because of its volumes. The
// check of the final segment map refuses many of these sets as well, but it
// must not be the only one to notice.
func wantMissingVolumes(t *testing.T, err error) {
	t.Helper()
	wantVerdict(t, err, nil)
	if !errors.Is(err, archive.ErrVolumes) {
		t.Errorf("refused for another reason: %v", err)
	}
}

// A segment map with any fault must refuse the import: it would serve wrong
// bytes without an error.
func TestBrokenSegmentMapIsRefused(t *testing.T) {
	const size = 2990 // 14 bytes more than a multiple of the AES block size
	for name, tc := range map[string]struct {
		encrypted bool
		change    func(*storage.NZBFile)
		ok        bool
	}{
		"plain":                   {false, func(*storage.NZBFile) {}, true},
		"encrypted with padding":  {true, func(f *storage.NZBFile) { f.Segments[2].Bytes += 2; f.Segments[2].EndOffset += 2 }, true},
		"overshoot":               {false, func(f *storage.NZBFile) { f.Segments[2].Bytes += 2; f.Segments[2].EndOffset += 2 }, false},
		"undershoot":              {false, func(f *storage.NZBFile) { f.Segments[2].Bytes--; f.Segments[2].EndOffset-- }, false},
		"encrypted, padding cut":  {true, func(*storage.NZBFile) {}, false},
		"encrypted, block excess": {true, func(f *storage.NZBFile) { f.Segments[2].Bytes += 18; f.Segments[2].EndOffset += 18 }, false},
		"gap": {false, func(f *storage.NZBFile) {
			f.Segments[1].StartOffset++
			f.Segments[1].Bytes--
		}, false},
		"overlap": {false, func(f *storage.NZBFile) {
			f.Segments[1].StartOffset--
			f.Segments[1].Bytes++
		}, false},
		"wrong start":          {false, func(f *storage.NZBFile) { f.Segments = f.Segments[1:] }, false},
		"wrong order":          {false, func(f *storage.NZBFile) { slices.Reverse(f.Segments) }, false},
		"wrong segment length": {false, func(f *storage.NZBFile) { f.Segments[1].Bytes-- }, false},
		"no segments":          {false, func(f *storage.NZBFile) { f.Segments = nil }, false},
		"no size":              {false, func(f *storage.NZBFile) { f.Size, f.Segments = 0, nil }, false},
	} {
		t.Run(name, func(t *testing.T) {
			build := func(name string) storage.NZBFile {
				return storage.NZBFile{Name: name, Size: size, Segments: []storage.NZBSegment{
					{MessageID: "1", Bytes: 1000, StartOffset: 0, EndOffset: 999},
					{MessageID: "2", Bytes: 1000, StartOffset: 1000, EndOffset: 1999},
					{MessageID: "3", Bytes: 990, StartOffset: 2000, EndOffset: 2989},
				}}
			}
			good, file := build("good.mkv"), build("movie.mkv")
			file.IsEncrypted = tc.encrypted
			tc.change(&file)

			nzb := &storage.NZB{Name: "Release"}
			// The good file must not carry the broken one into the library.
			_, err := newPost("", 1000).parser(t).addFiles(nzb, []storage.NZBFile{good, file})
			if tc.ok {
				if err != nil || len(nzb.Files) != 2 {
					t.Fatalf("%d files, %v", len(nzb.Files), err)
				}
				return
			}
			if !errors.Is(err, errSegmentMap) || len(nzb.Files) != 0 || nzb.TotalSize != 0 {
				t.Fatalf("imported %d files (%d bytes), error %v", len(nzb.Files), nzb.TotalSize, err)
			}
			wantVerdict(t, err, nil)
		})
	}
}

// The same through the whole parser: the archive packs two bytes more than the
// plain file has.
func TestArchiveOvershootIsRefused(t *testing.T) {
	data := payload(9000)
	set := volumes("movie.part%02d.rar", rar5Set("movie.mkv", len(data)-2, data, nil, 3000))
	nzb, err := parsePost(t, newPost("", 1000, set...))
	if !errors.Is(err, errSegmentMap) || nzb != nil {
		t.Fatalf("Process = %v, %v; want %v", nzb, err, errSegmentMap)
	}
	wantVerdict(t, err, nil)
}
