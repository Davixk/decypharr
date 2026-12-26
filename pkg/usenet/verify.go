package usenet

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"path/filepath"
	"strings"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
	"github.com/sourcegraph/conc/iter"
)

// ErrInvalidPayload is a verdict about the release: a media file was read, and
// it does not start like media, or its container is longer than the file. Every
// article may well exist, so no availability check can see it. Only bytes that
// were actually read lead here. A failed read never does.
var ErrInvalidPayload = errors.New("payload is not a media file")

// PayloadClass says what was found instead of media. It is part of logs, refusals
// and repair reasons, so the values are fixed.
type PayloadClass string

const (
	PayloadZeros        PayloadClass = "zeros"             // the post is garbage: valid articles full of zeros
	PayloadArchive      PayloadClass = "archive_signature" // an archive under a media name
	PayloadNoContainer  PayloadClass = "no_container"      // nothing known: encrypted, or assembled in the wrong order
	PayloadSizeMismatch PayloadClass = "size_mismatch"     // media, but the post lacks a part of it
)

// InvalidPayloadError is the evidence behind an ErrInvalidPayload.
type InvalidPayloadError struct {
	File  string
	Class PayloadClass
	Head  []byte // the first bytes of the file
	// Short is set for PayloadSizeMismatch alone.
	Short *SizeMismatch

	found string
}

func (e *InvalidPayloadError) Error() string {
	if e.Short != nil {
		return fmt.Sprintf("payload is incomplete: the container of %q declares %d bytes, but the post has %d of them (%s, first bytes %s)",
			e.File, e.Short.Declared, e.Short.Served, e.Class, e.HeadHex())
	}
	return fmt.Sprintf("%v: %q starts with %s (%s, first bytes %s)", ErrInvalidPayload, e.File, e.found, e.Class, e.HeadHex())
}

func (e *InvalidPayloadError) Unwrap() error { return ErrInvalidPayload }

func (e *InvalidPayloadError) HeadHex() string { return hex.EncodeToString(e.Head) }

func newInvalidPayloadError(file string, head []byte) *InvalidPayloadError {
	class, found := classifyHead(head)
	return &InvalidPayloadError{File: file, Class: class, Head: reportedHead(head), found: found}
}

func reportedHead(head []byte) []byte { return bytes.Clone(head[:min(len(head), reportedHeadBytes)]) }

// SizeMismatch is a file that is shorter than its container says. It is a finding
// and not an error, so that code which acts on errors cannot act on it.
type SizeMismatch struct {
	Declared int64
	Served   int64
}

// String is the form of the finding in repair reasons.
func (m SizeMismatch) String() string {
	return fmt.Sprintf("%s:%d/%d", PayloadSizeMismatch, m.Declared, m.Served)
}

const (
	// payloadHeadBytes is how much of a file is read to recognize it. It lies
	// within the first article and spans 20 packets of a transport stream.
	payloadHeadBytes = 4096
	// minJudgedBytes is the size below which a file is not worth a verdict.
	minJudgedBytes = 512
	// reportedHeadBytes is how much of a refused file goes into the log.
	reportedHeadBytes = 16

	// A file counts as short only when it lacks more than both of these, so that
	// rounding and padding never do.
	toleratedMissingBytes = 1 << 20
	toleratedMissingShare = 200 // one part in 200, 0.5%
	// maxContainerReads bounds the reads behind the head that go into the size of
	// one container. Each costs an article. A plain MP4 takes two or three and an
	// AVI one per GB; only a fragmented MP4 has thousands of boxes, and it passes.
	maxContainerReads = 16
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

// payloadReader reads a media file the way a player gets it, decryption and
// offsets included. Its errors are failed reads and say nothing about the bytes,
// though nntp.IsContentMissingError may still tell that the articles are gone.
type payloadReader struct {
	source  probeReader
	file    *storage.NZBFile
	size    int64
	head    []byte // what was read of the first payloadHeadBytes
	headErr error  // why head is short
	reads   int    // spent on headers behind the head
	// unproven is set when the file has all that declaredSize found, but may still
	// lack something that it could not see.
	unproven bool
}

// openPayload reads the head of a file. It returns nil for a file that is not
// worth a verdict.
func (u *Usenet) openPayload(ctx context.Context, file *storage.NZBFile) (*payloadReader, func(), error) {
	if !hasSignature(file.Name) {
		return nil, func() {}, nil
	}
	readerAt, size, cleanup, err := u.openProbeReader(ctx, file)
	if err != nil {
		return nil, func() {}, err
	}
	if size < minJudgedBytes {
		return nil, cleanup, nil
	}
	p := &payloadReader{source: readerAt, file: file, size: size}
	p.head, p.headErr = p.read(ctx, 0, payloadHeadBytes)
	return p, cleanup, nil
}

// read returns the n bytes at off, or up to the end of the file. If it delivers
// less than that, the error is set.
func (p *payloadReader) read(ctx context.Context, off, n int64) ([]byte, error) {
	buf := make([]byte, min(n, p.size-off))
	got, err := p.source.ReadAtContext(ctx, buf, off)
	if got == len(buf) {
		return buf, nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		err = fmt.Errorf("%w for %q: the read came up short", ErrAvailabilityIndeterminate, p.file.Name)
	}
	return buf[:got], &ReadProbeError{Offset: off, Window: int64(len(buf)), Read: int64(got), ReaderSize: p.size,
		SegmentBytes: segmentPayloadBytes(p.file), Err: err}
}

// verifyHead returns ErrInvalidPayload when the file does not start like media.
func (p *payloadReader) verifyHead() error {
	if len(p.head) > 0 && isMedia(p.head) {
		return nil
	}
	if p.headErr != nil {
		return p.headErr
	}
	return newInvalidPayloadError(p.file.Name, p.head)
}

// header returns the n bytes at off. It returns fewer at the end of the file and
// none once maxContainerReads is spent.
func (p *payloadReader) header(ctx context.Context, off, n int64) ([]byte, error) {
	if off >= p.size {
		return nil, nil
	}
	if end := min(off+n, p.size); end <= int64(len(p.head)) {
		return p.head[off:end], nil
	}
	if p.reads == maxContainerReads {
		return nil, nil
	}
	p.reads++
	return p.read(ctx, off, n)
}

// sizeMismatch compares the file to the size its container declares. It returns
// nil when the file has all of it, and when the container is unknown, damaged or
// does not tell.
func (u *Usenet) sizeMismatch(ctx context.Context, p *payloadReader) (*SizeMismatch, error) {
	declared, err := p.declaredSize(ctx)
	if err != nil {
		return nil, err
	}
	missing := declared - p.size
	// Nothing in the post tells that a cut file lacks its last piece, and that piece
	// can be small. So a joined file has to have it all.
	if p.file.Joined && missing > 0 || missing > toleratedMissingBytes && missing > declared/toleratedMissingShare {
		return &SizeMismatch{Declared: declared, Served: p.size}, nil
	}
	if declared > 0 && missing != 0 {
		u.logger.Debug().
			Str("file", p.file.Name).
			Int64("declared", declared).
			Int64("served", p.size).
			Msg("The size of a file differs from what its container declares, which is tolerated")
	}
	return nil, nil
}

// Values of ReparseFile.SizeCheck.
const (
	SizeCheckMatch   = "match"   // all that the container declares is there
	SizeCheckShort   = "short"   // the container goes on after the end of the file
	SizeCheckUnknown = "unknown" // the container does not tell, or could not be read
)

// checkSize is sizeMismatch for a report. Nothing depends on the answer, so it
// tolerates no missing byte, and it says so when there is no proof either way.
func (p *payloadReader) checkSize(ctx context.Context) (declared int64, check string, err error) {
	declared, err = p.declaredSize(ctx)
	switch {
	case err != nil || declared <= 0:
		return 0, SizeCheckUnknown, err
	case declared > p.size:
		return declared, SizeCheckShort, nil
	case p.unproven:
		return 0, SizeCheckUnknown, nil
	}
	return declared, SizeCheckMatch, nil
}

// declaredSize returns where the container of the file ends by its own account,
// or 0 when it does not say. A container that is followed by something else ends
// before the file does.
func (p *payloadReader) declaredSize(ctx context.Context) (int64, error) {
	start, err := p.header(ctx, 0, 12)
	switch {
	case err != nil || len(start) < 12:
		return 0, err
	case bytes.HasPrefix(start, []byte("\x1A\x45\xDF\xA3")):
		return p.matroskaSize(ctx)
	case isoBoxes[string(start[4:8])]:
		return p.isoSize(ctx)
	case bytes.HasPrefix(start, []byte("RIFF")):
		return p.aviSize(ctx)
	}
	return 0, nil
}

// matroskaSize takes the size from the Segment, the element that holds all the
// rest. Only the EBML header and padding come before it.
func (p *payloadReader) matroskaSize(ctx context.Context) (int64, error) {
	for at := int64(0); ; {
		b, err := p.header(ctx, at, 12) // an ID has up to 4 bytes, a size up to 8
		if err != nil {
			return 0, err
		}
		_, idLen := ebmlNumber(b)
		if idLen == 0 {
			return 0, nil
		}
		size, sizeLen := ebmlNumber(b[idLen:])
		if sizeLen == 0 || size == 1<<(7*sizeLen)-1 { // all ones: unknown, as in a live recording
			return 0, nil
		}
		// A size has at most 56 bits, so this cannot overflow.
		end := at + int64(idLen+sizeLen) + int64(size)
		if bytes.HasPrefix(b, []byte("\x18\x53\x80\x67")) {
			return end, nil
		}
		if end >= p.size {
			return 0, nil
		}
		at = end
	}
}

// ebmlNumber decodes a number whose leading zero bits give its length. The length
// is 0 when b does not hold one.
func ebmlNumber(b []byte) (value uint64, length int) {
	if len(b) == 0 || b[0] == 0 {
		return 0, 0
	}
	length = bits.LeadingZeros8(b[0]) + 1
	if len(b) < length {
		return 0, 0
	}
	value = uint64(b[0]) & (0xFF >> length)
	for _, c := range b[1:length] {
		value = value<<8 | uint64(c)
	}
	return value, length
}

// isoBoxes are the types a box at the top level of an MP4 or MOV can have.
var isoBoxes = map[string]bool{
	"ftyp": true, "styp": true, "moov": true, "moof": true, "mdat": true, "sidx": true, "ssix": true, "prft": true,
	"mfra": true, "emsg": true, "meta": true, "pdin": true, "imda": true, "free": true, "skip": true, "wide": true,
	"pnot": true, "PICT": true, "uuid": true, "udta": true, "junk": true,
}

// isoSize adds up the boxes of the top level. Only a box of a known type may end
// after the file: bytes that trail the last box can look like any other. They can
// also be the rest of a box after a hole, so only a walk over the index that ends
// with the file proves it complete.
func (p *payloadReader) isoSize(ctx context.Context) (int64, error) {
	p.unproven = true
	at, hasIndex := int64(0), false
	for at < p.size {
		b, err := p.header(ctx, at, 16)
		if err != nil {
			return 0, err
		}
		if len(b) < 8 {
			return at, nil
		}
		length, least := uint64(binary.BigEndian.Uint32(b)), uint64(8)
		if length == 0 { // to the end of the file
			return p.size, nil
		}
		if length == 1 && len(b) == 16 {
			length, least = binary.BigEndian.Uint64(b[8:]), 16
		}
		if length < least || length > uint64(math.MaxInt64-at) {
			return at, nil
		}
		end := at + int64(length)
		if end > p.size && !isoBoxes[string(b[4:8])] {
			return at, nil
		}
		hasIndex = hasIndex || string(b[4:8]) == "moov"
		at = end
	}
	p.unproven = !hasIndex
	return at, nil
}

// aviSize adds up the RIFF chunks of an AVI. OpenDML starts a new one for every
// GB. Other RIFF files do not declare a size that can be trusted.
func (p *payloadReader) aviSize(ctx context.Context) (int64, error) {
	at := int64(0)
	for form := "AVI "; at < p.size; form = "AVIX" {
		b, err := p.header(ctx, at, 12)
		if err != nil {
			return 0, err
		}
		if len(b) < 12 || string(b[:4]) != "RIFF" || string(b[8:12]) != form {
			break
		}
		length := binary.LittleEndian.Uint32(b[4:])
		if length == math.MaxUint32 { // never filled in, as in a live recording
			return 0, nil
		}
		if at += 8 + int64(length); at != p.size { // some leave out the last padding
			at += int64(length & 1)
		}
	}
	p.unproven = at < p.size // trailing bytes, or the next chunk after a hole
	return at, nil
}

// verifyPayload is the import check: a media file has to start like one and has to
// be all there. It returns ErrInvalidPayload for bytes that say otherwise. Every
// other error is a failed read, see payloadReader.
func (u *Usenet) verifyPayload(ctx context.Context, file *storage.NZBFile) error {
	p, cleanup, err := u.openPayload(ctx, file)
	defer cleanup()
	if err != nil || p == nil {
		return err
	}
	if err := p.verifyHead(); err != nil {
		return err
	}
	short, err := u.sizeMismatch(ctx, p)
	if err != nil {
		return err
	}
	if short != nil {
		return &InvalidPayloadError{File: file.Name, Class: PayloadSizeMismatch, Head: reportedHead(p.head), Short: short}
	}
	return nil
}

// CheckFilePayload checks that a file of a completed NZB starts like media. A
// caller may delete the file for it, so it leaves out the size: a short file still
// plays in part. CheckFileSize has that.
func (u *Usenet) CheckFilePayload(ctx context.Context, nzoID, filename string) error {
	p, cleanup, err := u.openStoredPayload(ctx, nzoID, filename)
	defer cleanup()
	if err != nil || p == nil {
		return err
	}
	return p.verifyHead()
}

// CheckFileSize compares a file of a completed NZB to the size its container
// declares. nil means that it is not short, as far as the container tells.
func (u *Usenet) CheckFileSize(ctx context.Context, nzoID, filename string) (*SizeMismatch, error) {
	p, cleanup, err := u.openStoredPayload(ctx, nzoID, filename)
	defer cleanup()
	if err != nil || p == nil {
		return nil, err
	}
	return u.sizeMismatch(ctx, p)
}

func (u *Usenet) openStoredPayload(ctx context.Context, nzoID, filename string) (*payloadReader, func(), error) {
	if !hasSignature(filename) {
		return nil, func() {}, nil
	}
	file, err := u.getFile(nzoID, filename)
	if err != nil {
		return nil, func() {}, err
	}
	if err := u.preStreamChecks(file, filename); err != nil {
		return nil, func() {}, err
	}
	return u.openPayload(ctx, file)
}

// verifyNZBPayload checks every media file of a processed NZB. One file that is
// not media, or not all there, refuses the release. Failed reads carry the parser's
// classification: as long as one of them got no answer, the NZB stays retryable.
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
			missing = fmt.Errorf("%w: read %q: %w", parser.ErrArticlesUnavailable, files[i].Name, err)
		default:
			unanswered = fmt.Errorf("%w: read %q: %w", parser.ErrProbeInfrastructure, files[i].Name, err)
		}
	}
	return cmp.Or(refused, unanswered, missing)
}
