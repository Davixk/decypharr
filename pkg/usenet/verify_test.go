package usenet

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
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
