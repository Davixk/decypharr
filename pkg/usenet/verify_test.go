package usenet

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

const verifyTestSize = 9000

// mediaFile is a file that starts with head and goes on with noise.
func mediaFile(head string) []byte {
	out := make([]byte, verifyTestSize)
	random := rand.New(rand.NewPCG(1, 2))
	for i := range out {
		out[i] = byte(random.Uint32())
	}
	out[0] = 0xAB // the noise itself must not look like MPEG audio
	copy(out, head)
	return out
}

func packets(size, start int) []byte {
	out := mediaFile("")
	for at := start; at < len(out); at += size {
		out[at] = 0x47
	}
	return out
}

// containers lists what has to be accepted, by file name.
var containers = map[string][]byte{
	"matroska.mkv":    mediaFile("\x1A\x45\xDF\xA3\xA3\x42\x86\x81"),
	"webm.webm":       mediaFile("\x1A\x45\xDF\xA3"),
	"ftyp.mp4":        mediaFile("\x00\x00\x00\x20ftypisom"),
	"quicktime.mov":   mediaFile("\x00\x00\x00\x14ftypqt  "),
	"moov.mov":        mediaFile("\x00\x01\x00\x00moov"),
	"mdat.m4v":        mediaFile("\x00\x01\x00\x00mdat"),
	"wide.mov":        mediaFile("\x00\x00\x00\x08wide"),
	"transport.ts":    packets(188, 0),
	"midpacket.ts":    packets(188, 77),
	"bluray.m2ts":     packets(192, 4),
	"corrected.ts":    packets(204, 0),
	"program.mpg":     mediaFile("\x00\x00\x01\xBA\x44"),
	"dvd.vob":         mediaFile("\x00\x00\x01\xBA\x44"),
	"elementary.m2v":  mediaFile("\x00\x00\x01\xB3"),
	"annexb.avc":      mediaFile("\x00\x00\x00\x01\x67"),
	"avi.avi":         mediaFile("RIFF\x24\x00\x00\x00AVI LIST"),
	"wave.wav":        mediaFile("RIFF\x24\x00\x00\x00WAVEfmt "),
	"ogm.ogm":         mediaFile("OggS\x00\x02"),
	"flash.flv":       mediaFile("FLV\x01\x05"),
	"asf.wmv":         mediaFile("\x30\x26\xB2\x75\x8E\x66\xCF\x11"),
	"real.rmvb":       mediaFile(".RMF\x00\x00"),
	"info.ifo":        mediaFile("DVDVIDEO-VTS"),
	"flac.flac":       mediaFile("fLaC\x00\x00\x00\x22"),
	"tagged.mp3":      mediaFile("ID3\x04\x00"),
	"bare.mp3":        mediaFile("\xFF\xFB\x90\x00"),
	"aiff.aiff":       mediaFile("FORM\x00\x00\x00\x2EAIFF"),
	"ape.ape":         mediaFile("MAC \x96\x0F"),
	"wavpack.wv":      mediaFile("wvpk\x20\x00"),
	"audio.mka":       mediaFile("\x1A\x45\xDF\xA3"),
	"mislabeled.mkv":  mediaFile("\x00\x00\x00\x20ftypisom"),
	"playlist.m3u":    mediaFile("#EXTM3U\n#EXTINF"),
	"plainlist.m3u":   mediaFile("http://example.com/a.mkv\n"),
	"disc.bin":        mediaFile("\x00"),
	"empty-start.nrg": make([]byte, verifyTestSize),
}

var notMedia = map[string]struct {
	data  []byte
	class PayloadClass
	text  string
}{
	"ciphertext":       {mediaFile(""), PayloadNoContainer, "no known media signature"},
	"zeros":            {make([]byte, verifyTestSize), PayloadZeros, "only zeros"},
	"RAR5":             {mediaFile("Rar!\x1A\x07\x01\x00"), PayloadArchive, "a RAR archive"},
	"RAR4":             {mediaFile("Rar!\x1A\x07\x00"), PayloadArchive, "a RAR archive"},
	"7z":               {mediaFile("7z\xBC\xAF\x27\x1C\x00\x04"), PayloadArchive, "a 7z archive"},
	"ZIP":              {mediaFile("PK\x03\x04\x14\x00"), PayloadArchive, "a ZIP archive"},
	"lone TS sync":     {mediaFile("\x47"), PayloadNoContainer, "no known media signature"},
	"matroska inside":  {mediaFile("\xA3\x42\x86\x81\x01\x42\xF7\x81"), PayloadNoContainer, "no known media signature"},
	"Windows program":  {mediaFile("MZ\x90\x00"), PayloadNoContainer, "no known media signature"},
	"text for a video": {mediaFile("The password is on our website"), PayloadNoContainer, "no known media signature"},
}

func newNewsUsenet(t *testing.T) (*Usenet, *testutil.NewsServer) {
	t.Helper()
	server := testutil.NewNewsServer(t)
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: server.Host, Port: server.Port, MaxConnections: 4}}
	u, err := New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })
	return u, server
}

// addNZB takes an NZB through the import up to its verdict.
func addNZB(t *testing.T, u *Usenet, content []byte) (*storage.NZB, error) {
	t.Helper()
	nzb, groups, err := u.Parse(t.Context(), "Release.nzb", content, "tv")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	return u.Process(ctx, nzb, groups)
}

func wantStatus(t *testing.T, u *Usenet, id, status string) {
	t.Helper()
	meta, err := u.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Status != status {
		t.Fatalf("status = %q (%s), want %q", meta.Status, meta.FailMessage, status)
	}
}

func wantInvalidPayload(t *testing.T, u *Usenet, nzb *storage.NZB, err error, class PayloadClass, texts ...string) *InvalidPayloadError {
	t.Helper()
	var invalid *InvalidPayloadError
	if !errors.Is(err, ErrInvalidPayload) || !errors.As(err, &invalid) {
		t.Fatalf("Process = %v, want ErrInvalidPayload", err)
	}
	if errors.Is(err, parser.ErrProbeInfrastructure) || errors.Is(err, parser.ErrArticlesUnavailable) || isDeadVerdict(err) {
		t.Fatalf("a payload verdict carries another one: %v", err)
	}
	if invalid.Class != class || len(invalid.Head) != 16 {
		t.Fatalf("class = %q with head % x, want %q and 16 bytes", invalid.Class, invalid.Head, class)
	}
	for _, text := range append(texts, string(class), invalid.HeadHex()) {
		if !strings.Contains(err.Error(), text) {
			t.Fatalf("error %q does not say %q", err, text)
		}
	}
	wantStatus(t, u, nzb.ID, NZBStatusFailed)
	return invalid
}

// wantRefusedWithoutKey asserts an encrypted archive with no usable key was
// refused as such: a structural refusal, never an outage or missing-articles
// verdict, and never imported.
func wantRefusedWithoutKey(t *testing.T, u *Usenet, nzb *storage.NZB, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "encrypted without a usable key") {
		t.Fatalf("Process = %v, want a refusal for an archive encrypted without a usable key", err)
	}
	if errors.Is(err, parser.ErrProbeInfrastructure) || errors.Is(err, parser.ErrArticlesUnavailable) || isDeadVerdict(err) {
		t.Fatalf("a missing key was reported as another verdict: %v", err)
	}
	wantStatus(t, u, nzb.ID, NZBStatusFailed)
}

func TestImportAcceptsKnownContainers(t *testing.T) {
	u, server := newNewsUsenet(t)
	for name, data := range containers {
		t.Run(name, func(t *testing.T) {
			nzb, err := addNZB(t, u, server.Post(1000, testutil.PostedFile{Name: name, Data: data}))
			if err != nil {
				t.Fatal(err)
			}
			wantStatus(t, u, nzb.ID, NZBStatusCompleted)
			if err := u.CheckFilePayload(t.Context(), nzb.ID, nzb.Files[0].Name); err != nil {
				t.Fatalf("CheckFilePayload: %v", err)
			}
		})
	}
}

func TestImportRefusesPayloadThatIsNotMedia(t *testing.T) {
	u, server := newNewsUsenet(t)
	for name, tc := range notMedia {
		t.Run(name, func(t *testing.T) {
			nzb, err := addNZB(t, u, server.Post(1000, testutil.PostedFile{Name: "movie.mkv", Data: tc.data}))
			invalid := wantInvalidPayload(t, u, nzb, err, tc.class, tc.text)
			if !bytes.Equal(invalid.Head, tc.data[:16]) {
				t.Fatalf("head = % x, want % x", invalid.Head, tc.data[:16])
			}
		})
	}

	t.Run("one file of a season", func(t *testing.T) {
		good := containers["matroska.mkv"]
		nzb, err := addNZB(t, u, server.Post(1000, testutil.PostedFile{Name: "e01.mkv", Data: good},
			testutil.PostedFile{Name: "e02.mkv", Data: mediaFile("")}, testutil.PostedFile{Name: "e03.mkv", Data: good}))
		wantInvalidPayload(t, u, nzb, err, PayloadNoContainer, `"e02.mkv"`)
	})
}

// The production case: a password-protected 7z or RAR whose content is stored, so
// that the segment map leads straight to the ciphertext.
func TestImportRefusesCiphertextOfEncryptedArchives(t *testing.T) {
	movie := containers["matroska.mkv"]
	u, server := newNewsUsenet(t)

	// Without a usable key the parser refuses the archive itself, before the
	// content check: it knows the data is encrypted. The wrong-password case
	// below decrypts to garbage, which only the content check can see.
	t.Run("7z", func(t *testing.T) {
		nzb, err := addNZB(t, u, server.Post(1000, testutil.PostedFile{Name: "movie.7z", Data: encryptedSevenZip(t, "movie.mkv", movie)}))
		wantRefusedWithoutKey(t, u, nzb, err)
	})
	rar := testutil.PostedFile{Name: "movie.rar", Data: encryptedRAR(t, "movie.mkv", movie, "secret")}
	t.Run("RAR without its password", func(t *testing.T) {
		nzb, err := addNZB(t, u, server.Post(1000, rar))
		wantRefusedWithoutKey(t, u, nzb, err)
	})
	t.Run("RAR with a wrong password", func(t *testing.T) {
		nzb, err := addNZB(t, u, withPassword(server.Post(1000, rar), "guess"))
		wantInvalidPayload(t, u, nzb, err, PayloadNoContainer)
	})
	// The check must see what a player sees, not what the articles hold.
	t.Run("RAR with its password", func(t *testing.T) {
		nzb, err := addNZB(t, u, withPassword(server.Post(1000, rar), "secret"))
		if err != nil {
			t.Fatal(err)
		}
		wantStatus(t, u, nzb.ID, NZBStatusCompleted)
	})
}

// A read that fails says nothing about the bytes.
func TestUnreadableHeadIsRetryable(t *testing.T) {
	u, server := newNewsUsenet(t)
	for name, tc := range map[string]struct {
		reply   string
		verdict error
		status  string
	}{
		"connection lost":      {"", parser.ErrProbeInfrastructure, NZBStatusParsing},
		"too many connections": {"502 too many connections", parser.ErrProbeInfrastructure, NZBStatusParsing},
		"missing":              {"430 no such article", parser.ErrArticlesUnavailable, NZBStatusFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel() // the client retries for many seconds
			good, unread := name+" e01.mkv", name+" e02.mkv"
			content := server.Post(1000, testutil.PostedFile{Name: good, Data: containers["matroska.mkv"]},
				testutil.PostedFile{Name: unread, Data: mediaFile("")})
			// The first fetch is the parser reading the size of the file.
			server.Fail(testutil.ArticleID(unread, 1), 1, testutil.Reply(tc.reply))
			nzb, err := addNZB(t, u, content)
			for _, sentinel := range []error{parser.ErrProbeInfrastructure, parser.ErrArticlesUnavailable, ErrInvalidPayload} {
				if errors.Is(err, sentinel) != (sentinel == tc.verdict) {
					t.Fatalf("Process = %v, want only %v", err, tc.verdict)
				}
			}
			wantStatus(t, u, nzb.ID, tc.status)
		})
	}
}

func TestCancelledPayloadCheckIsNoVerdict(t *testing.T) {
	u, server := newNewsUsenet(t)
	nzb, groups, err := u.Parse(t.Context(), "Release.nzb",
		server.Post(1000, testutil.PostedFile{Name: "movie.mkv", Data: mediaFile("")}), "tv")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	server.Fail(testutil.ArticleID("movie.mkv", 1), 1, func() string { cancel(); return "" })
	if _, err := u.Process(ctx, nzb, groups); !errors.Is(err, context.Canceled) || errors.Is(err, ErrInvalidPayload) {
		t.Fatalf("Process = %v, want the cancellation", err)
	}
	wantStatus(t, u, nzb.ID, NZBStatusParsing)
}

func TestCheckFilePayload(t *testing.T) {
	u, server := newNewsUsenet(t)
	add := func(id, name string, data []byte) {
		server.Post(len(data), testutil.PostedFile{Name: id, Data: data})
		mustAddNZB(t, u.nzbStorage, &storage.NZB{ID: id, Status: NZBStatusCompleted, Files: []storage.NZBFile{{
			Name: name, Size: int64(len(data)),
			Segments: []storage.NZBSegment{{Number: 1, MessageID: testutil.ArticleID(id, 1), Bytes: int64(len(data)), EndOffset: int64(len(data)) - 1}},
		}}})
	}
	add("scrambled", "movie.mkv", mediaFile(""))
	if err := u.CheckFilePayload(t.Context(), "scrambled", "movie.mkv"); !errors.Is(err, ErrInvalidPayload) {
		t.Fatalf("scrambled file: %v, want ErrInvalidPayload", err)
	}
	add("subtitle", "movie.srt", mediaFile(""))
	if err := u.CheckFilePayload(t.Context(), "subtitle", "movie.srt"); err != nil {
		t.Fatalf("a subtitle has no signature: %v", err)
	}
	if err := u.CheckFilePayload(t.Context(), "absent", "movie.mkv"); err == nil || errors.Is(err, ErrInvalidPayload) || isDeadVerdict(err) {
		t.Fatalf("lost metadata: %v, want an error without a verdict", err)
	}

	server.Fail(testutil.ArticleID("scrambled", 1), 0, testutil.Reply("430 no such article"))
	if err := u.CheckFilePayload(t.Context(), "scrambled", "movie.mkv"); !nntp.IsContentMissingError(err) || errors.Is(err, ErrInvalidPayload) {
		t.Fatalf("missing article: %v, want only that verdict", err)
	}
	server.Close()
	if err := u.CheckFilePayload(t.Context(), "scrambled", "movie.mkv"); err == nil || errors.Is(err, ErrInvalidPayload) || isDeadVerdict(err) {
		t.Fatalf("dead provider: %v, want an error without a verdict", err)
	}
}

// The parser takes these only from inside an archive, if at all.
func TestAudioStreamsAreMedia(t *testing.T) {
	for name, magic := range map[string]string{
		"opus": "OggS\x00\x02", "ac3": "\x0B\x77", "eac3": "\x0B\x77", "dts": "\x7F\xFE\x80\x01", "aac": "\xFF\xF1\x50",
	} {
		if !hasSignature("a."+name) || !isMedia(mediaFile(magic)) {
			t.Errorf("%s is not recognized", name)
		}
	}
}

// Noise must not pass for a transport stream, which has the weakest signature.
func TestNoiseIsRarelyMedia(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 4))
	head := make([]byte, payloadHeadBytes)
	accepted := 0
	const heads = 5000
	for range heads {
		for i := range head {
			head[i] = byte(random.Uint32())
		}
		if isMedia(head) {
			accepted++
		}
	}
	if accepted > heads/200 {
		t.Fatalf("%d of %d random heads pass for media", accepted, heads)
	}
}

func withPassword(nzb []byte, password string) []byte {
	return bytes.Replace(nzb, []byte("<file "), []byte(`<head><meta type="password">`+password+`</meta></head><file `), 1)
}

func encryptCBC(t *testing.T, data, key, iv []byte) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	out := append(slices.Clone(data), make([]byte, -len(data)&15)...)
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(out, out)
	return out
}

// RAR5 format constants for building fixtures, taken from the RAR5 spec. Kept
// local so a fixture builder doesn't depend on any parser's internal names.
const (
	testRAR5Signature           = "Rar!\x1A\x07\x01\x00"
	testRAR5HeaderTypeMain      = 1
	testRAR5HeaderTypeFile      = 2
	testRAR5HeaderTypeEndOfArc  = 5
	testRAR5HeaderFlagExtraArea = 0x0001
	testRAR5HeaderFlagDataArea  = 0x0002
	testRAR5ExtraTypeEncryption = 0x01
)

// encryptedRAR stores one encrypted file in a RAR5 archive with readable headers.
func encryptedRAR(t *testing.T, name string, data []byte, password string) []byte {
	t.Helper()
	const kdfCount = 4
	salt, iv := []byte("sixteen byte slt"), []byte("sixteen byte iv.")
	packed := encryptCBC(t, data, crypto.DeriveKeys([]byte(password), salt, kdfCount).Key, iv)
	header := func(content []byte) []byte {
		content = append(binary.AppendUvarint(nil, uint64(len(content))), content...)
		return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(content)), content...)
	}
	record := slices.Concat([]byte{36, testRAR5ExtraTypeEncryption, 0, 0, kdfCount}, salt, iv)
	file := []byte{testRAR5HeaderTypeFile, testRAR5HeaderFlagExtraArea | testRAR5HeaderFlagDataArea, byte(len(record))}
	file = binary.AppendUvarint(file, uint64(len(packed)))
	file = binary.AppendUvarint(append(file, 0), uint64(len(data)))
	file = append(file, 0, 0, 1, byte(len(name))) // attributes, stored, Unix
	file = append(append(file, name...), record...)
	return slices.Concat([]byte(testRAR5Signature), header([]byte{testRAR5HeaderTypeMain, 0, 0}), header(file), packed,
		header([]byte{testRAR5HeaderTypeEndOfArc, 0, 0}))
}

// encryptedSevenZip stores one file in a 7z archive whose only coder is AES, as
// "7z a -mx0 -p" does. Its headers are readable.
func encryptedSevenZip(t *testing.T, name string, data []byte) []byte {
	t.Helper()
	number := func(n int) []byte { return binary.LittleEndian.AppendUint64([]byte{0xFF}, uint64(n)) }
	packed := encryptCBC(t, data, bytes.Repeat([]byte{7}, 32), make([]byte, 16))
	var names []byte
	for _, unit := range append(utf16.Encode([]rune(name)), 0) {
		names = binary.LittleEndian.AppendUint16(names, unit)
	}
	header := slices.Concat(
		[]byte{0x01, 0x04},
		[]byte{0x06}, number(0), number(1), []byte{0x09}, number(len(packed)), []byte{0x00},
		[]byte{0x07, 0x0B}, number(1), []byte{0, 1, 0x24, 0x06, 0xF1, 0x07, 0x01, 2, 0x13, 0x00, 0x0C}, number(len(data)), []byte{0x00},
		[]byte{0x08, 0x00},
		[]byte{0x00},
		[]byte{0x05}, number(1), []byte{0x11}, number(len(names)+1), []byte{0}, names, []byte{0x00},
		[]byte{0x00},
	)
	start := binary.LittleEndian.AppendUint64(nil, uint64(len(packed)))
	start = binary.LittleEndian.AppendUint64(start, uint64(len(header)))
	start = binary.LittleEndian.AppendUint32(start, crc32.ChecksumIEEE(header))
	out := binary.LittleEndian.AppendUint32([]byte{'7', 'z', 0xBC, 0xAF, 0x27, 0x1C, 0, 4}, crc32.ChecksumIEEE(start))
	return slices.Concat(out, start, packed, header)
}

const (
	matroskaMagic = "\x1A\x45\xDF\xA3"
	testMediaSize = 4 << 20
	// testMissing is more than what is tolerated in a file of testMediaSize.
	testMissing = 3 << 19
)

// filler is content that holds nothing a check could take for a header.
func filler(n int) []byte { return bytes.Repeat([]byte{0xA7}, n) }

// matroska is an MKV whose Segment has the given size field, eight bytes long.
func matroska(size uint64, content []byte) []byte {
	return slices.Concat([]byte(matroskaMagic+"\x84\x42\x86\x81\x01\xEC\x82\x00\x00"), // a header and some padding
		[]byte("\x18\x53\x80\x67"), binary.BigEndian.AppendUint64(nil, 1<<56|size), content)
}

const unknownMatroskaSize = 1<<56 - 1

func box(kind string, content []byte) []byte {
	return slices.Concat(binary.BigEndian.AppendUint32(nil, uint32(8+len(content))), []byte(kind), content)
}

func largeBox(kind string, content []byte) []byte {
	return slices.Concat([]byte{0, 0, 0, 1}, []byte(kind), binary.BigEndian.AppendUint64(nil, uint64(16+len(content))), content)
}

func openBox(kind string, content []byte) []byte {
	return slices.Concat([]byte{0, 0, 0, 0}, []byte(kind), content)
}

func riff(form string, content []byte) []byte {
	out := slices.Concat([]byte("RIFF"), binary.LittleEndian.AppendUint32(nil, uint32(4+len(content))), []byte(form), content)
	return append(out, make([]byte, len(content)&1)...)
}

var (
	testFtyp = box("ftyp", []byte("isom\x00\x00\x02\x00isommp41"))
	testMoov = box("moov", filler(50000))
)

// sizedContainers are complete files, by name.
func sizedContainers() map[string][]byte {
	content := filler(testMediaSize)
	return map[string][]byte{
		"matroska.mkv":      matroska(testMediaSize, content),
		"moov first.mp4":    slices.Concat(testFtyp, testMoov, box("free", nil), box("mdat", content)),
		"moov last.mp4":     slices.Concat(testFtyp, box("free", nil), box("mdat", content), testMoov),
		"64-bit.mov":        slices.Concat(testFtyp, box("wide", nil), largeBox("mdat", content), testMoov),
		"avi.avi":           riff("AVI ", content),
		"odd avi.avi":       riff("AVI ", content[1:]),
		"opendml.avi":       slices.Concat(riff("AVI ", content[:1<<20]), riff("AVIX", content[:1<<20]), riff("AVIX", content[1<<21:])),
		"without ftyp.mov":  slices.Concat(testMoov, box("mdat", content)),
		"unknown box.mp4":   slices.Concat(testFtyp, box("abcd", nil), testMoov, box("mdat", content)),
		"mp4 named mkv.mkv": slices.Concat(testFtyp, testMoov, box("mdat", content)),
	}
}

func wantSizeMismatch(t *testing.T, u *Usenet, nzb *storage.NZB, err error, declared, served int) {
	t.Helper()
	invalid := wantInvalidPayload(t, u, nzb, err, PayloadSizeMismatch, "payload is incomplete")
	if want := (SizeMismatch{Declared: int64(declared), Served: int64(served)}); invalid.Short == nil || *invalid.Short != want {
		t.Fatalf("short = %v, want %v", invalid.Short, want)
	}
}

func TestImportComparesTheDeclaredSize(t *testing.T) {
	u, server := newNewsUsenet(t)
	const articleSize = 200_000
	for name, full := range sizedContainers() {
		t.Run(name, func(t *testing.T) {
			lacking := func(n int) []byte { // in the middle of the content
				at := len(full) - 60000 - n
				return slices.Concat(full[:at], full[at+n:])
			}
			for what, data := range map[string][]byte{
				"complete":       full,
				"trailing bytes": slices.Concat(full, filler(testMissing)),
				"trailing text":  slices.Concat(full, []byte("wide open text at the end of a file")),
				"1 MiB missing":  lacking(1 << 20),
			} {
				nzb, err := addNZB(t, u, server.Post(articleSize, testutil.PostedFile{Name: what + " " + name, Data: data}))
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				wantStatus(t, u, nzb.ID, NZBStatusCompleted)
			}

			short := lacking(testMissing)
			nzb, err := addNZB(t, u, server.Post(articleSize, testutil.PostedFile{Name: "short " + name, Data: short}))
			declared := len(full)
			if name == "moov last.mp4" || name == "64-bit.mov" {
				declared -= len(testMoov) // out of reach behind the end of mdat
			}
			wantSizeMismatch(t, u, nzb, err, declared, len(short))
		})
	}
}

// A container that does not say how long it is, or says it in a way that makes no
// sense, is left to the other checks.
func TestUndeclaredSizeIsAccepted(t *testing.T) {
	u, server := newNewsUsenet(t)
	content := filler(testMediaSize)
	for name, data := range map[string][]byte{
		"live.mkv":              matroska(unknownMatroskaSize, content),
		"to the end.mp4":        slices.Concat(testFtyp, testMoov, openBox("mdat", content)),
		"live.avi":              slices.Concat([]byte("RIFF\xFF\xFF\xFF\xFFAVI "), content),
		"wave.wav":              slices.Concat([]byte("RIFF\xF0\xFF\xFF\x7FWAVEfmt "), content),
		"header past end.mkv":   slices.Concat([]byte(matroskaMagic+"\x08\x7F\xFF\xFF\xFF"), content),
		"no size at all.mkv":    slices.Concat([]byte(matroskaMagic+"\x00\x00"), content),
		"short box.mp4":         slices.Concat(testFtyp, []byte("\x00\x00\x00\x04mdat"), content),
		"absurd box.mp4":        slices.Concat(testFtyp, []byte("\x00\x00\x00\x01mdat\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF"), content),
		"unknown long box.mp4":  slices.Concat(testFtyp, []byte("\x7F\x00\x00\x00abcd"), content),
		"another container.mpg": slices.Concat([]byte("\x00\x00\x01\xBA\x44"), content),
	} {
		t.Run(name, func(t *testing.T) {
			nzb, err := addNZB(t, u, server.Post(200_000, testutil.PostedFile{Name: name, Data: data}))
			if err != nil {
				t.Fatal(err)
			}
			wantStatus(t, u, nzb.ID, NZBStatusCompleted)
		})
	}
}

// Posts that lack a part. The map of most of them adds up, so that the parser imports
// them (see TestShortMapsThatAddUp in package parser).
func TestImportRefusesShortPosts(t *testing.T) {
	u, server := newNewsUsenet(t)
	const articleSize, partSize = 200_000, 3_000_000
	movie := matroska(3*testMediaSize, filler(3*testMediaSize))
	split := func(pattern string) []testutil.PostedFile {
		var out []testutil.PostedFile
		for part := range slices.Chunk(movie, partSize) {
			out = append(out, testutil.PostedFile{Name: fmt.Sprintf(pattern, len(out)+1), Data: part})
		}
		return out
	}

	t.Run("complete parts", func(t *testing.T) {
		nzb, err := addNZB(t, u, server.Post(articleSize, split("whole.part%d.mkv")...))
		if err != nil {
			t.Fatal(err)
		}
		wantStatus(t, u, nzb.ID, NZBStatusCompleted)
	})
	t.Run("middle part missing", func(t *testing.T) {
		nzb, err := addNZB(t, u, server.Post(articleSize, slices.Delete(split("movie.part%d.mkv"), 1, 2)...))
		wantSizeMismatch(t, u, nzb, err, len(movie), len(movie)-partSize)
	})
	t.Run("last piece missing", func(t *testing.T) {
		// Nothing but the size of the container tells, and what is missing would be
		// tolerated in any other file.
		pieces := split("movie.mkv.%03d")
		nzb, err := addNZB(t, u, server.Post(articleSize, pieces[:len(pieces)-1]...))
		wantSizeMismatch(t, u, nzb, err, len(movie), partSize*(len(pieces)-1))
	})
	t.Run("last articles not in the NZB", func(t *testing.T) {
		document := server.Post(articleSize, testutil.PostedFile{Name: "tail.mkv", Data: movie})
		articles := (len(movie) + articleSize - 1) / articleSize
		from := bytes.Index(document, fmt.Appendf(nil, `<segment bytes="%d" number="%d"`, articleSize, articles-19))
		nzb, err := addNZB(t, u, slices.Delete(document, from, bytes.Index(document, []byte("</segments>"))))
		// Here the parser does tell, as the yEnc header declares the size of the post.
		if want := fmt.Sprintf(`"tail.mkv" has %d of %d articles`, articles-20, articles); err == nil || !strings.Contains(err.Error(), want) || errors.Is(err, parser.ErrProbeInfrastructure) {
			t.Fatalf("Process = %v, want a refusal that says %s", err, want)
		}
		wantStatus(t, u, nzb.ID, NZBStatusFailed)
	})
}

// A file that was cut into pieces is imported as one and served byte for byte, in
// whatever order the pieces were posted.
func TestImportJoinsSplitFiles(t *testing.T) {
	u, server := newNewsUsenet(t)
	movie := matroska(verifyTestSize, mediaFile(""))
	var pieces []testutil.PostedFile
	for part := range slices.Chunk(movie, 2100) {
		pieces = append(pieces, testutil.PostedFile{Name: fmt.Sprintf("movie.mkv.%03d", len(pieces)+1), Data: part})
	}
	pieces[0], pieces[3] = pieces[3], pieces[0]

	nzb, err := addNZB(t, u, server.Post(500, pieces...))
	if err != nil {
		t.Fatal(err)
	}
	if len(nzb.Files) != 1 || nzb.Files[0].Name != "Release.mkv" || nzb.Files[0].Size != int64(len(movie)) {
		t.Fatalf("files = %+v, want one with %d bytes", nzb.Files, len(movie))
	}
	for _, span := range [][2]int{{0, len(movie)}, {2099, 2101}, {4000, 8500}} { // whole, and over the seams
		var served bytes.Buffer
		if err := u.Stream(t.Context(), nzb.ID, "Release.mkv", int64(span[0]), int64(span[1]-1), &served); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(served.Bytes(), movie[span[0]:span[1]]) {
			t.Fatalf("bytes %d to %d differ from what was posted", span[0], span[1])
		}
	}

	nzb, err = addNZB(t, u, server.Post(500, slices.Delete(pieces, 1, 2)...))
	if err == nil || !strings.Contains(err.Error(), `piece 002 of "movie.mkv" is missing`) || errors.Is(err, parser.ErrProbeInfrastructure) {
		t.Fatalf("without a piece: Process = %v, want a refusal", err)
	}
	wantStatus(t, u, nzb.ID, NZBStatusFailed)
}

// The second box starts articles away from the head. When its header cannot be
// read, that is what is reported, although the file is short.
func TestUnreadableSizeIsRetryable(t *testing.T) {
	u, server := newNewsUsenet(t)
	const articleSize = 200_000
	data := slices.Concat(testFtyp, box("free", filler(1_000_000)), testMoov, box("mdat", filler(testMediaSize)))
	data = data[:len(data)-testMissing]
	const header = 1_000_000/articleSize + 1 // the article with the header of moov
	for name, tc := range map[string]struct {
		reply   string
		verdict error
		status  string
	}{
		"connection lost":      {"", parser.ErrProbeInfrastructure, NZBStatusParsing},
		"too many connections": {"502 too many connections", parser.ErrProbeInfrastructure, NZBStatusParsing},
		"missing":              {"430 no such article", parser.ErrArticlesUnavailable, NZBStatusFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel() // the client retries for many seconds
			file := name + ".mp4"
			content := server.Post(articleSize, testutil.PostedFile{Name: file, Data: data})
			server.Fail(testutil.ArticleID(file, header), 0, testutil.Reply(tc.reply))
			nzb, err := addNZB(t, u, content)
			for _, sentinel := range []error{parser.ErrProbeInfrastructure, parser.ErrArticlesUnavailable, ErrInvalidPayload} {
				if errors.Is(err, sentinel) != (sentinel == tc.verdict) {
					t.Fatalf("Process = %v, want only %v", err, tc.verdict)
				}
			}
			wantStatus(t, u, nzb.ID, tc.status)
		})
	}
}

// CheckFilePayload may cost a file its life, so it must not know about sizes.
func TestStoredFileSizeIsAFindingAndNoError(t *testing.T) {
	u, server := newNewsUsenet(t)
	add := func(name string, data []byte) {
		server.Post(len(data), testutil.PostedFile{Name: name, Data: data})
		mustAddNZB(t, u.nzbStorage, &storage.NZB{ID: name, Status: NZBStatusCompleted, Files: []storage.NZBFile{{
			Name: name, Size: int64(len(data)),
			Segments: []storage.NZBSegment{{Number: 1, MessageID: testutil.ArticleID(name, 1), Bytes: int64(len(data)), EndOffset: int64(len(data)) - 1}},
		}}})
	}
	add("short.mkv", matroska(testMediaSize, filler(10000)))
	if err := u.CheckFilePayload(t.Context(), "short.mkv", "short.mkv"); err != nil {
		t.Fatalf("CheckFilePayload: %v", err)
	}
	short, err := u.CheckFileSize(t.Context(), "short.mkv", "short.mkv")
	if err != nil || short == nil || short.String() != "size_mismatch:4194329/10025" {
		t.Fatalf("CheckFileSize = %v, %v", short, err)
	}
	add("full.mkv", matroska(10000, filler(10000)))
	add("scrambled.mkv", mediaFile(""))
	add("short.srt", matroska(testMediaSize, filler(10000)))
	for _, name := range []string{"full.mkv", "scrambled.mkv", "short.srt"} {
		if short, err := u.CheckFileSize(t.Context(), name, name); short != nil || err != nil {
			t.Fatalf("%s: %v, %v", name, short, err)
		}
	}
	server.Close()
	if short, err := u.CheckFileSize(t.Context(), "short.mkv", "short.mkv"); short != nil || err == nil || isDeadVerdict(err) {
		t.Fatalf("dead provider: %v, %v; want an error without a verdict", short, err)
	}
}

// sparseFile is a file of any size with a few headers in it. The rest is filler.
type sparseFile struct {
	size    int64
	headers map[int64][]byte
	reads   int
}

func (f *sparseFile) ReadAtContext(_ context.Context, p []byte, off int64) (int, error) {
	f.reads++
	n := copy(p, filler(int(min(int64(len(p)), f.size-off))))
	for at, header := range f.headers {
		for i, b := range header {
			if i := at + int64(i) - off; i >= 0 && i < int64(n) {
				p[i] = b
			}
		}
	}
	return n, nil
}

// boxHeader is the start of a box from at to end.
func boxHeader(kind string, at, end int64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte{0, 0, 0, 1}, kind...), uint64(end-at))
}

func TestBoxWithoutSizeEndsWithTheFile(t *testing.T) {
	data := slices.Concat(testFtyp, testMoov, openBox("mdat", filler(testMediaSize)))
	source := &sparseFile{size: int64(len(data)), headers: map[int64][]byte{0: data}}
	p := &payloadReader{source: source, file: &storage.NZBFile{}, size: source.size}
	if declared, err := p.declaredSize(t.Context()); err != nil || declared != source.size {
		t.Fatalf("declared = %d, %v; want %d", declared, err, source.size)
	}
}

func TestDeclaredSizeOfLargeFiles(t *testing.T) {
	const gib = 1 << 30
	first := int64(len(testFtyp))
	movie := map[int64][]byte{0: testFtyp, first: boxHeader("mdat", first, 50*gib), 50 * gib: boxHeader("moov", 50*gib, 51*gib)}
	fragments := map[int64][]byte{0: testFtyp}
	for at := first; at < gib; at += 1 << 20 {
		fragments[at] = boxHeader("moof", at, at+1<<20)
	}
	riffs := map[int64][]byte{}
	for i := range int64(12) {
		form := "AVIX"
		if i == 0 {
			form = "AVI "
		}
		riffs[i*gib] = slices.Concat([]byte("RIFF"), binary.LittleEndian.AppendUint32(nil, gib-8), []byte(form))
	}
	for name, tc := range map[string]struct {
		size    int64
		headers map[int64][]byte
		short   *SizeMismatch
	}{
		"64-bit MP4":              {51 * gib, movie, nil},
		"64-bit MP4 without tail": {40 * gib, movie, &SizeMismatch{50 * gib, 40 * gib}},
		"0.5% missing":            {50*gib - 50*gib/200, movie, nil},
		"more than 0.5% missing":  {50*gib - 50*gib/200 - 1, movie, &SizeMismatch{50 * gib, 50*gib - 50*gib/200 - 1}},
		"12 GiB AVI":              {12 * gib, riffs, nil},
		"12 GiB AVI without tail": {11*gib + gib/2, riffs, &SizeMismatch{12 * gib, 11*gib + gib/2}},
		// Too many boxes to look at, so the check gives up and lets it pass.
		"fragmented MP4": {gib/2 + gib/4, fragments, nil},
	} {
		t.Run(name, func(t *testing.T) {
			source := &sparseFile{size: tc.size, headers: tc.headers}
			p := &payloadReader{source: source, file: &storage.NZBFile{Name: name}, size: tc.size}
			var err error
			if p.head, err = p.read(t.Context(), 0, payloadHeadBytes); err != nil {
				t.Fatal(err)
			}
			short, err := new(Usenet).sizeMismatch(t.Context(), p)
			if err != nil || (short == nil) != (tc.short == nil) || short != nil && *short != *tc.short {
				t.Fatalf("got %v, %v; want %v", short, err, tc.short)
			}
			if source.reads > 1+maxContainerReads {
				t.Fatalf("%d reads", source.reads)
			}
		})
	}
}

// A report must not call a file complete that may lack something, so what cannot be
// proven is unknown.
func TestCheckSizeForReports(t *testing.T) {
	content := filler(testMediaSize)
	garbage := filler(5000)
	fragments := slices.Concat(testFtyp, testMoov)
	for range 20 {
		fragments = slices.Concat(fragments, box("moof", garbage), box("mdat", garbage))
	}
	check := func(t *testing.T, name string, data []byte, wantDeclared int, want string) {
		t.Helper()
		source := &sparseFile{size: int64(len(data)), headers: map[int64][]byte{0: data}}
		p := &payloadReader{source: source, file: &storage.NZBFile{Name: name}, size: source.size, head: data[:min(len(data), payloadHeadBytes)]}
		declared, got, err := p.checkSize(t.Context())
		if err != nil || got != want || declared != int64(wantDeclared) {
			t.Errorf("%s: %d %s %v, want %d %s", name, declared, got, err, wantDeclared, want)
		}
	}
	for name, full := range sizedContainers() {
		check(t, name, full, len(full), SizeCheckMatch)
		// Even one byte counts here. The last box or chunk is where it is missed.
		if name != "odd avi.avi" { // its last byte is only padding
			check(t, name+" without its last byte", full[:len(full)-1], len(full), SizeCheckShort)
		}
	}
	avi := riff("AVI ", content[1:])
	check(t, "avi without padding", avi[:len(avi)-1], len(avi)-1, SizeCheckMatch)
	mkv := matroska(testMediaSize, content)
	check(t, "mkv with trailing bytes", append(mkv, garbage...), len(mkv), SizeCheckMatch)

	movie := slices.Concat(testFtyp, box("mdat", content), testMoov)
	hole := slices.Concat(movie[:100000], movie[110000:]) // less than the index has
	for name, data := range map[string][]byte{
		"hole before the index":  hole,
		"index lost":             movie[:len(movie)-len(testMoov)],
		"trailing bytes in mp4":  append(movie, garbage...),
		"box without a size":     slices.Concat(testFtyp, testMoov, openBox("mdat", content)),
		"too many fragments":     fragments,
		"avi with something new": append(riff("AVI ", content), garbage...),
		"live mkv":               matroska(unknownMatroskaSize, content),
		"live avi":               slices.Concat([]byte("RIFF\xFF\xFF\xFF\xFFAVI "), content),
		"not a container":        mediaFile(""),
	} {
		check(t, name, data, 0, SizeCheckUnknown)
	}
}
