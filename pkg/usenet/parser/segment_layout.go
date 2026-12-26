package parser

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"

	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
)

// errSegmentMap means that the segments of a file do not add up to the file.
var errSegmentMap = errors.New("inconsistent segment map")

// CheckSegmentMap checks that the segments of a file cover it from its first
// byte to its last, in order, without a gap or an overlap.
//
// The segments of an encrypted file hold its ciphertext, which ends with a full
// AES block. They end up to 15 bytes after the file, and those bytes are needed:
// without them the last block decrypts to garbage.
func CheckSegmentMap(file *storage.NZBFile) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%w of %q: %s", errSegmentMap, file.Name, fmt.Sprintf(format, args...))
	}
	if file.Size <= 0 {
		return fail("file size is %d", file.Size)
	}
	size := file.Size
	if file.IsEncrypted {
		size = (size + crypto.BlockSize - 1) / crypto.BlockSize * crypto.BlockSize
	}
	next := int64(0)
	for i, s := range file.Segments {
		if s.StartOffset != next {
			return fail("segment %d of %d starts at %d, want %d", i+1, len(file.Segments), s.StartOffset, next)
		}
		if s.Bytes <= 0 || s.EndOffset-s.StartOffset+1 != s.Bytes {
			return fail("segment %d of %d has %d bytes for %d to %d", i+1, len(file.Segments), s.Bytes, s.StartOffset, s.EndOffset)
		}
		next = s.EndOffset + 1
	}
	if next != size {
		return fail("segments end after %d bytes, want %d (file size %d, encrypted %v)", next, size, file.Size, file.IsEncrypted)
	}
	return nil
}

// segmentLayout is an immutable prefix index over decoded article segments.
// Archive listing reads through it and maps every entry range with a binary
// search instead of rescanning the entire NZB segment list.
type segmentLayout struct {
	segments []storage.NZBSegment
	ends     []int64 // exclusive absolute end for each segment
	size     int64
}

func newSegmentLayout(segments []storage.NZBSegment) (*segmentLayout, error) {
	layout := &segmentLayout{
		segments: segments,
		ends:     make([]int64, len(segments)),
	}
	for index, segment := range segments {
		if segment.MessageID == "" {
			return nil, fmt.Errorf("segment %d has no message ID", index)
		}
		if segment.Bytes <= 0 {
			return nil, fmt.Errorf("segment %s has non-positive size %d", segment.MessageID, segment.Bytes)
		}
		end := layout.size + segment.Bytes
		if end < layout.size {
			return nil, fmt.Errorf("segment layout size overflows int64 at segment %s", segment.MessageID)
		}
		layout.ends[index] = end
		layout.size = end
	}
	return layout, nil
}

// slice returns descriptors covering [offset, offset+length), with output
// offsets that start at out.
func (l *segmentLayout) slice(offset, length, out int64) ([]storage.NZBSegment, error) {
	if length <= 0 {
		return nil, nil
	}
	if offset < 0 {
		return nil, fmt.Errorf("negative offset: %d", offset)
	}
	end := offset + length
	if end < offset {
		return nil, fmt.Errorf("range overflows int64: offset=%d length=%d", offset, length)
	}
	if offset >= l.size || end > l.size {
		covered := max(int64(0), l.size-offset)
		covered = min(covered, length)
		return nil, fmt.Errorf("range [%d, %d] is only partially covered (%d of %d bytes)", offset, end-1, covered, length)
	}

	first := sort.Search(len(l.ends), func(index int) bool {
		return l.ends[index] > offset
	})
	last := sort.Search(len(l.ends), func(index int) bool {
		return l.ends[index] >= end
	})
	if first == len(l.ends) || last == len(l.ends) {
		return nil, fmt.Errorf("range [%d, %d] has no source segments", offset, end-1)
	}

	result := make([]storage.NZBSegment, 0, last-first+1)
	var outputPosition int64
	for index := first; index <= last; index++ {
		segment := l.segments[index]
		segmentStart := int64(0)
		if index > 0 {
			segmentStart = l.ends[index-1]
		}
		segmentEnd := l.ends[index]
		overlapStart := max(segmentStart, offset)
		overlapEnd := min(segmentEnd, end)
		bytesToRead := overlapEnd - overlapStart
		segment.SegmentDataStart += overlapStart - segmentStart
		segment.Bytes = bytesToRead
		segment.StartOffset = out + outputPosition
		segment.EndOffset = out + outputPosition + bytesToRead - 1
		result = append(result, segment)
		outputPosition += bytesToRead
	}
	if outputPosition != length {
		return nil, fmt.Errorf("range [%d, %d] has a source gap (%d of %d bytes covered)", offset, end-1, outputPosition, length)
	}
	return result, nil
}

// chooseCopies returns the files with one article per number, where that can be
// decided. Files that were posted once stay as they are.
//
// An NZB can list a number twice for two reasons. The file was posted again, so
// there are two whole copies of it. Their articles must never be mixed: they can
// differ in the size of the parts, or hold a new build of the archive. Or the
// client got no answer to one article and sent it once more.
//
// The order of the list tells nothing: indexers merge both copies under one
// subject and sort them by number and message ID.
//
// A file for which nothing decides keeps all its articles, and getNZBSegments
// refuses it.
func chooseCopies(files []manifest.File) []manifest.File {
	files = slices.Clone(files)
	for i := range files {
		files[i].Segments = chooseCopy(files[i].Segments, files[i].TotalSegments)
	}
	return files
}

func chooseCopy(segments []manifest.Segment, total int) []manifest.Segment {
	segments = slices.Clone(segments)
	slices.SortStableFunc(segments, func(a, b manifest.Segment) int { return cmp.Compare(a.Number, b.Number) })
	if !repeatsNumber(segments) {
		return segments
	}
	for _, copies := range [][][]manifest.Segment{copiesByElement(segments), copiesByTime(segments)} {
		for _, c := range copies {
			if isWholeCopy(c, total) {
				return c
			}
		}
	}
	return withoutRetries(segments)
}

func repeatsNumber(segments []manifest.Segment) bool {
	seen := make(map[int]bool, len(segments))
	for _, s := range segments {
		if seen[s.Number] {
			return true
		}
		seen[s.Number] = true
	}
	return false
}

// isWholeCopy reports whether segments, in order, are every article of a file.
// total is how many the subject announces, or the highest number.
func isWholeCopy(segments []manifest.Segment, total int) bool {
	if len(segments) == 0 || len(segments) < total || segments[0].Number > 1 {
		return false
	}
	for i, s := range segments {
		if s.Number != segments[0].Number+i {
			return false
		}
	}
	return true
}

func copiesByElement(segments []manifest.Segment) [][]manifest.Segment {
	var copies [][]manifest.Segment
	for _, s := range segments {
		for len(copies) <= s.Element {
			copies = append(copies, nil)
		}
		copies[s.Element] = append(copies[s.Element], s)
	}
	return copies
}

// messageTimePattern finds the time in milliseconds that some clients put into a
// message ID.
var messageTimePattern = regexp.MustCompile(`(?:^|\D)(1\d{12})(?:\D|$)`)

// copiesByTime tells copies apart by when their articles were posted, earliest
// first: they lie between the longest pauses. It returns nil when the message IDs
// do not tell the time, or when some copy took as long as one of those pauses. Then
// a pause can lie within a copy.
func copiesByTime(segments []manifest.Segment) [][]manifest.Segment {
	at := make(map[string]int64, len(segments))
	perNumber := make(map[int]int)
	count := 0
	for _, s := range segments {
		m := messageTimePattern.FindStringSubmatch(s.MessageID)
		if m == nil {
			return nil
		}
		at[s.MessageID], _ = strconv.ParseInt(m[1], 10, 64)
		perNumber[s.Number]++
		count = max(count, perNumber[s.Number])
	}
	posted := slices.Clone(segments)
	slices.SortStableFunc(posted, func(a, b manifest.Segment) int { return cmp.Compare(at[a.MessageID], at[b.MessageID]) })
	pause := func(i int) int64 { return at[posted[i].MessageID] - at[posted[i-1].MessageID] }

	cuts := make([]int, 0, len(posted))
	for i := 1; i < len(posted); i++ {
		cuts = append(cuts, i)
	}
	slices.SortStableFunc(cuts, func(a, b int) int { return cmp.Compare(pause(b), pause(a)) })
	cuts = cuts[:count-1]
	shortest := pause(cuts[len(cuts)-1])
	slices.Sort(cuts)

	var copies [][]manifest.Segment
	start := 0
	for _, end := range append(cuts, len(posted)) {
		c := posted[start:end:end]
		if at[c[len(c)-1].MessageID]-at[c[0].MessageID] >= shortest {
			return nil
		}
		slices.SortStableFunc(c, func(a, b manifest.Segment) int { return cmp.Compare(a.Number, b.Number) })
		copies = append(copies, c)
		start = end
	}
	return copies
}

// withoutRetries drops the second of two articles with the same number, if it is
// the same article once more. The encoded size says so: it depends on every byte, so
// it differs from article to article. A client repeats single articles. Where many
// are listed twice, or the sizes are only nominal, segments is returned as it is.
func withoutRetries(segments []manifest.Segment) []manifest.Segment {
	var kept []manifest.Segment
	sizes := make(map[int64]bool)
	for _, s := range segments {
		if n := len(kept); n > 0 && kept[n-1].Number == s.Number {
			if kept[n-1].Bytes != s.Bytes {
				return segments
			}
			continue
		}
		kept = append(kept, s)
		sizes[s.Bytes] = true
	}
	// The last article is shorter, so two sizes prove nothing.
	if retries := len(segments) - len(kept); len(sizes) < 3 || retries > max(1, len(kept)/10) {
		return segments
	}
	return kept
}

// getNZBSegments maps one posted file's articles to decoded byte ranges and
// returns them with the file's decoded size.
func getNZBSegments(index int, file manifest.File, group *FileGroup) (int64, []storage.NZBSegment) {
	if len(file.Segments) == 0 {
		return 0, nil
	}

	slices.SortFunc(file.Segments, func(a, b manifest.Segment) int {
		return cmp.Compare(a.Number, b.Number)
	})

	// Segment numbers must form one contiguous range (usually 1..N, some
	// posters number from 0). A file with holes or duplicates cannot produce
	// a consistent offset map: the old code zero-filled missing slots, which
	// leaked segments with empty message-ids and offset 0 into the .meta
	// files, the streaming reader (non-monotonic offset table breaks its
	// binary search), and Download. Reject such files outright.
	minSegNum, maxSegNum := file.Segments[0].Number, file.Segments[0].Number
	for _, seg := range file.Segments {
		if seg.Number < minSegNum {
			minSegNum = seg.Number
		}
		if seg.Number > maxSegNum {
			maxSegNum = seg.Number
		}
	}
	if maxSegNum-minSegNum+1 != len(file.Segments) {
		return 0, nil
	}

	nzbSegments := make([]storage.NZBSegment, len(file.Segments))

	currentOffset := int64(0)
	metadata := *group.getMetadata()
	partMeta := group.fileMeta[fileMetaKey(file)]
	if partMeta.fileSize > 0 {
		metadata.fileSize = partMeta.fileSize
	}
	if partMeta.segmentSize > 0 {
		metadata.segmentSize = partMeta.segmentSize
	}

	fileSize := metadata.fileSize
	isLegacyPositionalLast := metadata.lastFileKey == "" && index == len(group.Files)-1
	isRecordedLast := metadata.lastFileKey != "" && metadata.lastFileKey == fileMetaKey(file)
	if partMeta.fileSize <= 0 && (isLegacyPositionalLast || isRecordedLast) {
		fileSize = metadata.lastFileSize
	}
	segmentGroup := ""
	if len(file.Groups) > 0 {
		segmentGroup = file.Groups[0]
	}

	for idx, segment := range file.Segments {
		// A segment without a message id can never be fetched; it would also
		// defeat the empty-slot duplicate check below.
		if segment.MessageID == "" {
			return 0, nil
		}
		segSize := metadata.segmentSize
		if segSize <= 0 {
			segSize = int64(float64(segment.Bytes) * 0.97)
		}
		if idx == len(file.Segments)-1 {
			// Last segment may be smaller
			// Last segment calculation
			// Check if the file size metadata assumes a different file (e.g. mixed groups)
			// Expected total size if all segments were full
			fullSegsSize := metadata.segmentSize * int64(len(file.Segments)-1) // size of all previous segments

			// If fileSize is inconsistent with the number of segments (too small or too large),
			// fallback to estimation for this last segment.
			// Threshold: if difference > 1.5 segments
			isSizeMismatch := false
			if file.Partial {
				// What the header counts beyond this article lies in ones that are
				// not listed.
				fileSize = min(fileSize, fullSegsSize+metadata.segmentSize)
			}
			expectedTotal := fullSegsSize + metadata.segmentSize // rough estimate
			diff := fileSize - expectedTotal
			if diff < 0 {
				diff = -diff
			}
			if diff > (metadata.segmentSize*3)/2 {
				isSizeMismatch = true
			}

			if isSizeMismatch {
				// Fallback: estimate from encoded bytes
				segSize = int64(float64(segment.Bytes) * 0.97)
			} else {
				segSize = fileSize - fullSegsSize
			}
		}
		if segSize <= 0 {
			segSize = int64(float64(segment.Bytes) * 0.97)
		}
		if segSize <= 0 {
			return 0, nil
		}

		seg := storage.NZBSegment{
			Number:      segment.Number,
			MessageID:   segment.MessageID,
			Bytes:       segSize,
			StartOffset: currentOffset,
			EndOffset:   currentOffset + segSize - 1,
			Group:       segmentGroup,
		}

		// Normalize to the range base so 0- and 1-indexed numbering both map
		// onto a dense array. A duplicate number means the range check above
		// passed on count alone while another slot stays empty — reject.
		segIdx := segment.Number - minSegNum
		if nzbSegments[segIdx].MessageID != "" {
			return 0, nil
		}
		nzbSegments[segIdx] = seg
		currentOffset += segSize
	}
	return currentOffset, nzbSegments
}
