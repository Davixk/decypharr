package usenet

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
	"github.com/sourcegraph/conc/iter"
)

// ErrInvalidPayload is a verdict about the release: the first bytes of a media
// file were read, and they are not media. Every article may well exist, so no
// availability check can see it. Only bytes that were actually read lead here. A
// failed read never does.
var ErrInvalidPayload = errors.New("payload is not a media file")

// PayloadClass says what was found instead of media. It is part of logs, refusals
// and repair reasons, so the values are fixed.
type PayloadClass string

const (
	PayloadZeros       PayloadClass = "zeros"             // the post is garbage: valid articles full of zeros
	PayloadArchive     PayloadClass = "archive_signature" // an archive under a media name
	PayloadNoContainer PayloadClass = "no_container"      // nothing known: encrypted, or assembled in the wrong order
)

// InvalidPayloadError is the evidence behind an ErrInvalidPayload.
type InvalidPayloadError struct {
	File  string
	Class PayloadClass
	Head  []byte // the first bytes of the file

	found string
}

func (e *InvalidPayloadError) Error() string {
	return fmt.Sprintf("%v: %q starts with %s (%s, first bytes %s)", ErrInvalidPayload, e.File, e.found, e.Class, e.HeadHex())
}

func (e *InvalidPayloadError) Unwrap() error { return ErrInvalidPayload }

func (e *InvalidPayloadError) HeadHex() string { return hex.EncodeToString(e.Head) }

func newInvalidPayloadError(file string, head []byte) *InvalidPayloadError {
	class, found := classifyHead(head)
	return &InvalidPayloadError{File: file, Class: class, Head: bytes.Clone(head[:min(len(head), reportedHeadBytes)]), found: found}
}

const (
	// payloadHeadBytes is how much of a file is read to recognize it. It lies
	// within the first article and spans 20 packets of a transport stream.
	payloadHeadBytes = 4096
	// minJudgedBytes is the size below which a file is not worth a verdict.
	minJudgedBytes = 512
	// reportedHeadBytes is how much of a refused file goes into the log.
	reportedHeadBytes = 16
)

// hasSignature reports whether a file of this name has to start with a known
// signature. Types outside the media rules (subtitles, for example) do not, and
// neither do media types that carry none: disc images, raw streams and playlists.
func hasSignature(name string) bool {
	switch strings.TrimPrefix(strings.ToLower(filepath.Ext(name)), ".") {
	case "bin", "dat", "nrg", "ty", "viv", "vp3", "svq3", "strm", "m3u", "asx", "wpl":
		return false
	case "mka", "ac3", "eac3", "dts", "aac", "alac", "mpa", "ra", "amr", "voc", "mid", "midi":
		return true // allowed by default, but unknown to IsMediaFile
	}
	return utils.IsMediaFile(name)
}

var mediaSignatures = []struct {
	offset int
	magic  string
}{
	{0, "\x1A\x45\xDF\xA3"}, // Matroska, WebM
	{0, "RIFF"},             // AVI, WAV
	{0, "RF64"},
	{0, "OggS"},
	{0, "FLV\x01"},
	{0, "\x30\x26\xB2\x75\x8E\x66\xCF\x11"}, // ASF: WMV, WMA, DVR-MS
	{0, "\xB7\xD8\x00\x20\x37\x49\xDA\x11"}, // WTV
	// MPEG start codes: a program stream (00 00 01 BA) or raw MPEG video.
	{0, "\x00\x00\x01"},
	{0, "\x00\x00\x00\x01"},
	{0, "DVDVIDEO"}, // IFO
	{0, ".RMF"},     // RealMedia
	{0, ".ra\xFD"},
	{0, "NSVf"},
	{0, "NSVs"},
	{0, "NuppelVideo"},
	{0, "MythTVVideo"},
	{0, "\x1F\x07\x00"}, // DV
	{4, "\x11\xAF"},     // FLI
	{4, "\x12\xAF"},     // FLC
	{0, "#EXTM3U"},
	{0, "ID3"},
	{0, "APETAGEX"},
	{0, "fLaC"},
	{0, "FORM"}, // AIFF
	{0, "MAC "}, // Monkey's Audio
	{0, "wvpk"}, // WavPack
	{0, "caff"},
	{0, "ADIF"},
	{0, "#!AMR"},
	{0, "Creative Voice File"},
	{0, "MThd"},
	{0, "\x0B\x77"}, // AC-3, in either byte order
	{0, "\x77\x0B"},
	{0, "\x7F\xFE\x80\x01"}, // DTS, in either byte order and word size
	{0, "\xFE\x7F\x01\x80"},
	{0, "\x1F\xFF\xE8\x00"},
	{0, "\xFF\x1F\x00\xE8"},
	{0, "DTSHDHDR"},
	// ISO media (MP4, MOV, M4A): the size of the first box, then its type.
	{4, "ftyp"}, {4, "styp"}, {4, "moov"}, {4, "moof"}, {4, "mdat"}, {4, "sidx"},
	{4, "free"}, {4, "skip"}, {4, "wide"}, {4, "pnot"}, {4, "uuid"}, {4, "junk"},
}

var archiveSignatures = map[string]string{
	"Rar!\x1A\x07":       "a RAR archive",
	"7z\xBC\xAF\x27\x1C": "a 7z archive",
	"PK\x03\x04":         "a ZIP archive",
	"PK\x05\x06":         "a ZIP archive",
	"PK\x07\x08":         "a ZIP archive",
}

// isMedia reports whether head is the start of a media file of any kind. The kind
// need not match the name: players go by the content too.
func isMedia(head []byte) bool {
	for _, s := range mediaSignatures {
		if len(head) >= s.offset && bytes.HasPrefix(head[s.offset:], []byte(s.magic)) {
			return true
		}
	}
	// PVA repeats a fixed byte after its counter.
	if len(head) > 4 && head[0] == 'A' && head[1] == 'V' && head[4] == 0x55 {
		return true
	}
	// MPEG audio and ADTS AAC start with eleven set bits.
	if len(head) > 1 && head[0] == 0xFF && head[1]&0xE0 == 0xE0 {
		return true
	}
	return isTransportStream(head)
}

// isTransportStream looks for the sync byte of consecutive packets. They take 188
// bytes, 192 with the time stamp of a Blu-ray stream and 204 with error
// correction. A recording can begin within a packet, which takes more evidence.
func isTransportStream(head []byte) bool {
	for _, packet := range []int{188, 192, 204} {
		for start := range packet {
			syncs := 0
			for at := start; at < len(head) && head[at] == 0x47; at += packet {
				syncs++
			}
			aligned := start == 0 || packet == 192 && start == 4
			if syncs >= 5 || aligned && syncs >= 2 {
				return true
			}
		}
	}
	return false
}

// classifyHead says what a head that is not media holds instead.
func classifyHead(head []byte) (PayloadClass, string) {
	if len(bytes.Trim(head, "\x00")) == 0 {
		return PayloadZeros, "only zeros"
	}
	for magic, archive := range archiveSignatures {
		if bytes.HasPrefix(head, []byte(magic)) {
			return PayloadArchive, archive
		}
	}
	return PayloadNoContainer, "no known media signature"
}

// verifyPayload reads the head of a file the way a player gets it, decryption and
// offsets included, and checks that it is media. It returns ErrInvalidPayload for
// bytes that are not. Every other error is a failed read and says nothing about
// the bytes, though nntp.IsContentMissingError may still tell that the articles
// are gone.
func (u *Usenet) verifyPayload(ctx context.Context, file *storage.NZBFile) error {
	if !hasSignature(file.Name) {
		return nil
	}
	readerAt, size, cleanup, err := u.openProbeReader(ctx, file)
	if err != nil {
		return err
	}
	defer cleanup()
	if size < minJudgedBytes {
		return nil
	}

	head := make([]byte, min(size, payloadHeadBytes))
	n, err := readerAt.ReadAtContext(ctx, head, 0)
	if n > 0 && isMedia(head[:n]) {
		return nil
	}
	if n < len(head) {
		if err == nil || errors.Is(err, io.EOF) {
			err = fmt.Errorf("%w for %q: the read came up short", ErrAvailabilityIndeterminate, file.Name)
		}
		return &ReadProbeError{
			Window: int64(len(head)), Read: int64(n), ReaderSize: size, SegmentBytes: segmentPayloadBytes(file), Err: err,
		}
	}
	return newInvalidPayloadError(file.Name, head)
}

// CheckFilePayload runs the import check on a file of a completed NZB.
func (u *Usenet) CheckFilePayload(ctx context.Context, nzoID, filename string) error {
	if !hasSignature(filename) {
		return nil
	}
	file, err := u.getFile(nzoID, filename)
	if err != nil {
		return err
	}
	if err := u.preStreamChecks(file, filename); err != nil {
		return err
	}
	return u.verifyPayload(ctx, file)
}

// verifyNZBPayload checks every media file of a processed NZB. One file that is
// not media refuses the release. Failed reads carry the parser's classification:
// as long as one of them got no answer, the NZB stays retryable.
func (u *Usenet) verifyNZBPayload(ctx context.Context, nzb *storage.NZB) error {
	var files []*storage.NZBFile
	for i := range nzb.Files {
		file := &nzb.Files[i]
		if file.IsDeleted || len(file.Segments) == 0 || file.FileType == storage.NZBFileTypePar2 || file.FileType == storage.NZBFileTypeIgnore {
			continue
		}
		files = append(files, file)
	}
	mapper := iter.Mapper[*storage.NZBFile, error]{MaxGoroutines: max(u.processingMaxConnections, 1)}
	failures := mapper.Map(files, func(file **storage.NZBFile) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return u.verifyPayload(ctx, *file)
	})
	if err := ctx.Err(); err != nil {
		return err
	}

	var refused, unanswered, missing error
	for i, err := range failures {
		if err == nil {
			continue
		}
		event := u.logger.Warn().
			Err(err).
			Str("nzb_id", nzb.ID).
			Str("file", files[i].Name)
		var invalid *InvalidPayloadError
		if errors.As(err, &invalid) {
			event = event.Str("payload_class", string(invalid.Class)).Str("head", invalid.HeadHex())
		}
		event.Msg("Payload check did not pass")
		switch {
		case errors.Is(err, ErrInvalidPayload):
			if refused == nil {
				refused = err
			}
		case nntp.IsContentMissingError(err):
			missing = fmt.Errorf("%w: read the start of %q: %w", parser.ErrArticlesUnavailable, files[i].Name, err)
		default:
			unanswered = fmt.Errorf("%w: read the start of %q: %w", parser.ErrProbeInfrastructure, files[i].Name, err)
		}
	}
	return cmp.Or(refused, unanswered, missing)
}
