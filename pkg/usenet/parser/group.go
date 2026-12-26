package parser

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
	"github.com/sourcegraph/conc/iter"
)

var (
	// defaultMaxSnippetSize is used for content-type detection via magic bytes.
	// TS sync-byte check at offset 188 is the deepest we go, so 512 bytes is ample.
	defaultMaxSnippetSize = 512
	// metadataOnly requests the yEnc header (name/size/offsets) without any
	// decoded payload — the connection is drained and returned to the pool.
	metadataOnly = 0
)

var (
	rarMainPattern       = regexp.MustCompile(`\.rar$`)
	rarPartPattern       = regexp.MustCompile(`(?:\.r\d{2,3}|\.[s-y]\d{2})$`) // .r00..r999, then .s00 etc.; .zNN is ZIP
	rarVolumePattern     = regexp.MustCompile(`\.part(\d+)\.rar$`)
	ignoreExtensions     = []string{".sfv", ".nfo", ".jpg", ".png", ".txt", ".srt", ".idx", ".sub", ".par2"}
	sevenZMainPattern    = regexp.MustCompile(`\.7z$`)
	sevenZPartPattern    = regexp.MustCompile(`\.7z\.(\d{3})$`)
	zipPartPattern       = regexp.MustCompile(`\.z\d{2,3}$`)
	extWithNumberPattern = regexp.MustCompile(`\.[^ "\.]*\.\d+$`)
	partPattern          = regexp.MustCompile(`(?i)\.part\d+\.[^ "\.]*$`)
	regularExtPattern    = regexp.MustCompile(`\.[^ "\.]*$`)
	splitPiecePattern    = regexp.MustCompile(`^(.+)\.(\d{3}|[1-9]\d{3})$`)
)

type fileAnalysisResult struct {
	fileSize     int64 // Total decoded size of the NZB file entry.
	lastFileSize int64 // Total decoded size of the last NZB file entry in the group.
	segmentSize  int64 // Decoded size of a single yEnc part/segment.
	lastFileKey  string
}

type contentResult struct {
	file            manifest.File
	fileType        storage.NZBFileType
	actualFilename  string
	yencName        string // the name in the yEnc header, as posted
	articleObserved bool
	fileSize        int64 // decoded size of the part (from yEnc), if available
	segmentSize     int64 // decoded size of a segment (from yEnc), if available
	partNumber      int64 // yEnc part number, if available
	partBegin       int64 // yEnc begin offset, if available
	err             error // detection error, if any (used to classify probe failures)
}

type filePartMeta struct {
	fileSize    int64
	segmentSize int64
	partNumber  int64
	partBegin   int64
}

type FileGroup struct {
	BaseName        string
	ActualFilename  string
	Type            storage.NZBFileType
	Files           []manifest.File
	metadata        *fileAnalysisResult
	fileMeta        map[string]filePartMeta
	Groups          map[string]struct{}
	articleObserved bool
	// split says that Files are the pieces of one plainly cut file, in order.
	split bool
	// unusable is why the group cannot give a whole file, known from its posts alone.
	unusable error
	// dropped holds, after processing, why files that could have been the
	// release's content were left out.
	dropped []error
}

func (f *FileGroup) getMetadata() *fileAnalysisResult {
	if f.metadata != nil {
		return f.metadata
	}
	// Heuristic: assume segment is ~97% of reported bytes (yEnc overhead)
	if len(f.Files) == 0 || len(f.Files[0].Segments) == 0 {
		return &fileAnalysisResult{}
	}

	metadata := &fileAnalysisResult{}
	reportedBytes := f.Files[0].Segments[0].Bytes
	if reportedBytes <= 0 {
		reportedBytes = 750000 // Default 750KB segment
	}
	metadata.segmentSize = int64(float64(reportedBytes) * 0.97)
	if metadata.segmentSize <= 0 {
		metadata.segmentSize = reportedBytes
	}
	metadata.fileSize = metadata.segmentSize * int64(len(f.Files[0].Segments))
	metadata.lastFileSize = metadata.segmentSize * int64(len(f.Files[len(f.Files)-1].Segments))
	f.metadata = metadata
	return f.metadata
}

// groupFiles groups NZB files by base name and type. The second return value
// counts the files whose content type could not be probed on the network.
func (p *NZBParser) groupFiles(ctx context.Context, files []manifest.File) (map[string]*FileGroup, probeFailureCounts) {
	// Assign XML document order as Number for files with uniform Number values.
	// This preserves upload order for obfuscated archives where the subject
	// line doesn't contain file number patterns like [X/Y].
	if len(files) > 1 {
		allSameNumber := true
		firstNum := files[0].Number
		for _, f := range files[1:] {
			if f.Number != firstNum {
				allSameNumber = false
				break
			}
		}
		if allSameNumber {
			for i := range files {
				files[i].Number = i + 1
			}
		}
	}

	var unknownFiles []manifest.File
	var allFiles []contentResult

	for _, file := range files {
		if len(file.Segments) == 0 {
			continue
		}

		fileType := p.detectFileType(file.Filename)
		if fileType == storage.NZBFileTypeIgnore {
			continue
		}

		if fileType == storage.NZBFileTypeUnknown {
			unknownFiles = append(unknownFiles, file)
		} else {
			allFiles = append(allFiles, contentResult{
				file:           file,
				fileType:       fileType,
				actualFilename: file.Filename,
			})
		}
	}

	unknownResults := p.batchDetectContentTypes(ctx, unknownFiles)

	var probeFailures probeFailureCounts
	for _, result := range unknownResults {
		if result.err != nil {
			countGroupFailure(&probeFailures, classifyProbeError(result.err))
			if probeFailures.unread == nil && nntp.IsYencDecodeError(result.err) && !nntp.IsContentMissingError(result.err) {
				probeFailures.unread = result.err
			}
		}
	}
	splitFiles, unknownResults := takeSplitFiles(unknownResults)

	// Only detected, supported content proceeds to logical grouping.
	for _, result := range unknownResults {
		if result.fileType != storage.NZBFileTypeUnknown && result.fileType != storage.NZBFileTypeIgnore {
			allFiles = append(allFiles, result)
		}
	}

	groups := p.groupProcessedFiles(allFiles)
	p.claimArchiveVolumes(ctx, groups, unknownResults)

	// Merge obfuscated RAR groups - when subjects are random strings,
	// each RAR volume gets its own group. This merges them back together.
	groups = p.mergeObfuscatedRarGroups(groups)

	refuseUnorderedPieces(groups, unknownResults)
	for _, group := range splitFiles {
		// Other groups go by a base name, so a prefix keeps the two apart.
		groups["split:"+group.ActualFilename] = group
	}

	return groups, probeFailures
}

func (p *NZBParser) batchDetectContentTypes(ctx context.Context, unknownFiles []manifest.File) []contentResult {
	if len(unknownFiles) == 0 {
		return nil
	}
	mapper := iter.Mapper[manifest.File, contentResult]{
		MaxGoroutines: min(len(unknownFiles), p.maxConcurrent),
	}
	return mapper.Map(unknownFiles, func(f *manifest.File) contentResult {
		result, err := p.inspectFileByContent(ctx, *f)
		if err != nil {
			p.logger.Trace().
				Err(err).
				Str("file", f.Filename).
				Msg("Failed to detect file type by content")
			result.err = err
		}
		return result
	})
}

func (p *NZBParser) groupProcessedFiles(allFiles []contentResult) map[string]*FileGroup {
	groups := make(map[string]*FileGroup)

	for _, item := range allFiles {
		if item.fileType == storage.NZBFileTypeIgnore {
			continue
		}

		// If we only got the name from yEnc, try to infer type from it.
		if item.fileType == storage.NZBFileTypeUnknown && item.actualFilename != "" {
			if detected := p.detectFileType(item.actualFilename); detected != storage.NZBFileTypeUnknown {
				item.fileType = detected
			}
		}

		var groupKey string
		if item.actualFilename != "" && item.actualFilename != item.file.Filename {
			groupKey = p.getBaseFilename(item.actualFilename)
		} else {
			groupKey = item.file.BaseFilename
		}

		group, exists := groups[groupKey]
		if !exists {
			group = &FileGroup{
				ActualFilename: item.actualFilename,
				BaseName:       groupKey,
				Type:           item.fileType,
				Files:          []manifest.File{},
				fileMeta:       make(map[string]filePartMeta),
				Groups:         make(map[string]struct{}),
			}
			groups[groupKey] = group
		} else if group.Type == storage.NZBFileTypeUnknown && item.fileType != storage.NZBFileTypeUnknown {
			group.Type = item.fileType
		}
		if group.ActualFilename == "" && item.actualFilename != "" {
			group.ActualFilename = item.actualFilename
		}
		group.add(item)
	}
	for _, group := range groups {
		group.chooseVolumes()
	}

	return groups
}

// chooseVolumes keeps one copy of every archive volume that was posted more than
// once under its name: the first that is complete. Without one the group is
// unusable. A set in which all volumes have the same name is left alone: then the
// name does not say which volume it is.
func (g *FileGroup) chooseVolumes() {
	if !isArchive(g.Type) {
		return
	}
	copies := make(map[string][]manifest.File)
	for _, file := range g.Files {
		name := strings.ToLower(file.Filename)
		copies[name] = append(copies[name], file)
	}
	if len(copies) < 2 || len(copies) == len(g.Files) {
		return
	}
	var kept []manifest.File
	for _, file := range g.Files {
		name := strings.ToLower(file.Filename)
		posted := copies[name]
		if len(posted) == 0 {
			continue // chosen at the first copy
		}
		if len(posted) == 1 || volumeOrder(name) == math.MaxInt {
			kept = append(kept, file)
			continue
		}
		i := slices.IndexFunc(posted, func(f manifest.File) bool { return isWholeCopy(f.Segments, f.TotalSegments) })
		if i < 0 {
			g.unusable = fmt.Errorf("archive volume %q was posted %d times, and no copy is complete: %w", file.Filename, len(posted), archive.ErrVolumes)
			return
		}
		kept, copies[name] = append(kept, posted[i]), nil
	}
	g.Files = kept
}

// splitPiece tells of which file a post is a piece, and which one, by a name like
// movie.mkv.001. The yEnc header and the subject can both have that name. One that
// shows the type of the whole file is preferred.
func splitPiece(r contentResult) (whole string, number int, ok bool) {
	for _, name := range []string{r.yencName, r.file.Filename} {
		m := splitPiecePattern.FindStringSubmatch(strings.Trim(name, `" -`))
		if m == nil {
			continue
		}
		n, _ := strconv.Atoi(m[2])
		if utils.IsMediaFile(m[1]) {
			return m[1], n, true
		}
		if !ok {
			whole, number, ok = m[1], n, true
		}
	}
	return whole, number, ok
}

// takeSplitFiles returns one group for every media file that was cut into numbered
// pieces, and the results that belong to none. Only the first piece has a
// signature, so the others cannot be told by their content. A set with a piece
// missing still makes a group, which then refuses the post: the pieces that are
// there must not pass for the file.
func takeSplitFiles(results []contentResult) (groups []*FileGroup, rest []contentResult) {
	type piece struct {
		number int
		at     int // in results
		result contentResult
	}
	sets := make(map[string][]piece)
	for i, r := range results {
		if whole, number, ok := splitPiece(r); ok {
			sets[whole] = append(sets[whole], piece{number, i, r})
		}
	}
	taken := make([]bool, len(results))
	for _, whole := range slices.Sorted(maps.Keys(sets)) {
		set := sets[whole]
		slices.SortStableFunc(set, func(a, b piece) int { return cmp.Compare(a.number, b.number) })
		// An archive that was cut the same way has its own checks.
		isSplit := !slices.ContainsFunc(set, func(p piece) bool {
			return isArchive(p.result.fileType) || p.result.fileType == storage.NZBFileTypeIgnore
		})
		name := whole
		if !utils.IsMediaFile(whole) {
			// Any name can end with a number. These are pieces if the first one starts
			// like media and no other does: then they would be files of their own.
			first := set[0]
			isSplit = isSplit && len(set) > 1 && first.number <= 1 && first.result.fileType == storage.NZBFileTypeMedia &&
				!slices.ContainsFunc(set[1:], func(p piece) bool { return p.result.fileType == storage.NZBFileTypeMedia })
			name += filepath.Ext(first.result.actualFilename)
		}
		if !isSplit {
			continue
		}

		group := &FileGroup{
			BaseName:       strings.TrimSuffix(name, filepath.Ext(name)),
			ActualFilename: name,
			Type:           storage.NZBFileTypeMedia,
			fileMeta:       make(map[string]filePartMeta),
			Groups:         make(map[string]struct{}),
			split:          true,
		}
		next := min(set[0].number, 1) // some tools count from 0
		for _, p := range set {
			switch {
			case group.unusable != nil:
			case p.number < next:
				group.unusable = fmt.Errorf("piece %03d of %q was posted twice: %w", p.number, name, archive.ErrVolumes)
			case p.number > next:
				group.unusable = fmt.Errorf("piece %03d of %q is missing: %w", next, name, archive.ErrVolumes)
			}
			next = p.number + 1
			taken[p.at] = true
			p.result.file.Number, p.result.actualFilename = p.number, name
			group.add(p.result)
		}
		groups = append(groups, group)
	}
	for i, r := range results {
		if !taken[i] {
			rest = append(rest, r)
		}
	}
	return groups, rest
}

// refuseUnorderedPieces marks media files that are probably the first piece of a
// cut file whose other pieces have neither a signature nor a number. All pieces but
// the last have the same size. The order of upload could give theirs, but unlike a
// RAR volume or the header of a 7z, nothing in them confirms it, and a wrong order
// would import as a file that breaks after the first piece.
func refuseUnorderedPieces(groups map[string]*FileGroup, results []contentResult) {
	unknown := make(map[int64]int)
	for _, r := range results {
		if r.fileType == storage.NZBFileTypeUnknown && r.err == nil && r.fileSize > 0 {
			unknown[r.fileSize]++
		}
	}
	for _, group := range groups {
		if group.Type != storage.NZBFileTypeMedia {
			continue
		}
		for _, file := range group.Files {
			if n := unknown[group.fileMeta[fileMetaKey(file)].fileSize]; n > 0 {
				group.unusable = fmt.Errorf("%q has the size of %d unnamed posts, like a piece of a cut file, and nothing tells their order: %w",
					file.Filename, n, archive.ErrVolumes)
			}
		}
	}
}

// checkArticles makes sure that every file whose header was read has as many articles
// as the size declared there takes. Then all parts but the last are full, the last one
// is the rest, and they add up to that size. With an article less, the last one would
// be mapped longer than it is.
//
// A file without a header of its own is sized like the reference, as it has the same
// number of articles. A longer one that lacks just as many as it is longer passes for
// that. The pieces of a cut file and files that have to be exact are never taken on trust.
func (g *FileGroup) checkArticles() error {
	for _, file := range g.Files {
		meta := g.fileMeta[fileMetaKey(file)]
		measured := meta.fileSize > 0 && meta.segmentSize > 0
		if !measured && !g.split && !file.Exact {
			continue
		}
		name := fmt.Sprintf("%q", file.Filename)
		if g.split {
			name = fmt.Sprintf("piece %03d of %q", file.Number, file.Filename)
		}
		var err error
		if !measured {
			err = fmt.Errorf("the size of %s is unknown", name)
		} else if want := (meta.fileSize + meta.segmentSize - 1) / meta.segmentSize; int64(len(file.Segments)) != want {
			err = fmt.Errorf("%s has %d of %d articles: its yEnc header declares %d bytes, in parts of %d", name, len(file.Segments), want, meta.fileSize, meta.segmentSize)
		}
		if err != nil && (g.split || g.Type != storage.NZBFileTypeMedia) {
			err = fmt.Errorf("%w: %w", err, archive.ErrVolumes)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// add puts a posted file and what content detection learned about it into
// the group.
func (g *FileGroup) add(item contentResult) {
	g.articleObserved = g.articleObserved || item.articleObserved

	// Update the filename only when content detection produced one; a
	// content-detected file whose yEnc header carried no name must keep
	// its subject-derived filename (it may be the only extension source).
	if item.actualFilename != "" {
		item.file.Filename = item.actualFilename
	}

	g.Files = append(g.Files, item.file)
	for _, name := range item.file.Groups {
		g.Groups[name] = struct{}{}
	}

	if item.fileSize > 0 || item.segmentSize > 0 || item.partNumber > 0 || item.partBegin > 0 {
		if metaKey := fileMetaKey(item.file); metaKey != "" {
			meta := g.fileMeta[metaKey]
			if meta.fileSize == 0 && item.fileSize > 0 {
				meta.fileSize = item.fileSize
			}
			if meta.segmentSize == 0 && item.segmentSize > 0 {
				meta.segmentSize = item.segmentSize
			}
			if meta.partNumber == 0 && item.partNumber > 0 {
				meta.partNumber = item.partNumber
			}
			if meta.partBegin == 0 && item.partBegin > 0 {
				meta.partBegin = item.partBegin
			}
			g.fileMeta[metaKey] = meta
		}
	}
}

// fileMetaKey returns a stable key for associating per-file metadata.
func fileMetaKey(file manifest.File) string {
	if len(file.Segments) > 0 {
		return "m:" + file.Segments[0].MessageID
	}
	if file.Subject != "" {
		return "s:" + file.Subject
	}
	if file.Number > 0 {
		return fmt.Sprintf("n:%d", file.Number)
	}
	return ""
}

func sortFileGroups(groups []*FileGroup) {
	sort.Slice(groups, func(i, j int) bool {
		left, right := fileGroupOrder(groups[i]), fileGroupOrder(groups[j])
		if left != right {
			return left < right
		}
		return groups[i].BaseName < groups[j].BaseName
	})
}

func fileGroupOrder(group *FileGroup) int {
	if group == nil || len(group.Files) == 0 {
		return math.MaxInt
	}
	order := group.Files[0].Order
	for _, file := range group.Files[1:] {
		order = min(order, file.Order)
	}
	return order
}

func (p *NZBParser) getBaseFilename(filename string) string {
	if filename == "" {
		return ""
	}
	cleaned := strings.Trim(filename, `" -`)
	if partPattern.MatchString(cleaned) {
		return partPattern.ReplaceAllString(cleaned, "")
	}
	// Extensions with numbers like .7z.001
	if extWithNumberPattern.MatchString(cleaned) {
		return extWithNumberPattern.ReplaceAllString(cleaned, "")
	}
	if regularExtPattern.MatchString(cleaned) {
		return regularExtPattern.ReplaceAllString(cleaned, "")
	}
	return cleaned
}

func (p *NZBParser) detectFileType(filename string) storage.NZBFileType {
	lower := strings.ToLower(filename)
	switch {
	case utils.IsMediaFile(lower):
		return storage.NZBFileTypeMedia
	case rarMainPattern.MatchString(lower) || rarPartPattern.MatchString(lower):
		return storage.NZBFileTypeRar
	case sevenZMainPattern.MatchString(lower) || sevenZPartPattern.MatchString(lower):
		return storage.NZBFileTypeSevenZip
	case strings.HasSuffix(lower, ".zip") || zipPartPattern.MatchString(lower):
		return storage.NZBFileTypeZip
	case strings.HasSuffix(lower, ".tar") || strings.HasSuffix(lower, ".gz") || strings.HasSuffix(lower, ".bz2"):
		return storage.NZBFileTypeUnknown
	}
	for _, ext := range ignoreExtensions {
		if strings.HasSuffix(lower, ext) {
			return storage.NZBFileTypeIgnore
		}
	}
	return storage.NZBFileTypeUnknown
}

// volumeOrder returns a sort key that puts the volumes of a RAR, 7z or ZIP
// set in order: .rar or .part01.rar, then .r00 … .r99, .s00 …; .7z.001 …;
// .z01 … then .zip. Unknown names sort last, so obfuscated volumes fall back
// to the tie-breaker.
func volumeOrder(name string) int {
	lower := strings.ToLower(name)
	if m := rarVolumePattern.FindStringSubmatch(lower); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	if m := sevenZPartPattern.FindStringSubmatch(lower); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	ext := filepath.Ext(lower)
	switch ext {
	case ".rar", ".7z":
		return 0
	case ".zip":
		return math.MaxInt - 1
	}
	if len(ext) < 4 {
		return math.MaxInt
	}
	n, err := strconv.Atoi(ext[2:])
	if err != nil {
		return math.MaxInt
	}
	switch c := ext[1]; {
	case c == 'r':
		return n + 1
	case c >= 's' && c <= 'y':
		return 101 + int(c-'s')*100 + n
	case c == 'z':
		return n
	}
	return math.MaxInt
}

func (p *NZBParser) inspectFileByContent(ctx context.Context, file manifest.File) (contentResult, error) {
	result := contentResult{file: file, fileType: storage.NZBFileTypeUnknown}
	if len(file.Segments) == 0 {
		return result, fmt.Errorf("no segments in file %s", file.Filename)
	}

	// Prefer the first/header-shaped articles, but keep searching when an
	// early part is definitively missing. Only one healthy article body is
	// needed for yEnc filename and magic-byte detection.
	data, err := fetchFileHeaderPrefix(ctx, p.source, file, defaultMaxSnippetSize)
	if err != nil {
		return result, fmt.Errorf("failed to fetch segment header for file %s: %w", file.Filename, err)
	}
	if data == nil {
		return result, fmt.Errorf("segment header for file %s contained no yEnc metadata", file.Filename)
	}
	result.actualFilename = data.Name
	result.yencName = data.Name
	result.articleObserved = true
	result.fileSize = data.Size
	result.segmentSize = decodedPartSize(data)
	result.partNumber = data.Part
	result.partBegin = data.Begin

	if data.Name != "" {
		fileType := p.detectFileType(data.Name)
		if fileType != storage.NZBFileTypeUnknown {
			result.fileType = fileType
			return result, nil
		}
	}

	fileType, inferredExtension := p.detectFileTypeAndExtensionFromContent(data.Snippet)
	result.fileType = fileType
	if result.fileType == storage.NZBFileTypeMedia && inferredExtension != "" &&
		p.detectFileType(result.actualFilename) == storage.NZBFileTypeUnknown {
		if result.actualFilename == "" {
			result.actualFilename = file.Filename
		}
		result.actualFilename += inferredExtension
	}
	return result, nil
}

// decodedPartSize returns the decoded size of a full part of the file.
func decodedPartSize(data *nntp.YencMetadata) int64 {
	if data == nil {
		return 0
	}
	// The last part is short, but its position still gives the size of the parts
	// before it.
	if before := data.Part - 1; before > 0 && data.Begin > 1 && (data.Begin-1)%before == 0 {
		return (data.Begin - 1) / before
	}
	if data.PartSize > 0 {
		return data.PartSize
	}
	// Begin/End are one-based yEnc positions. An all-zero pair means the
	// metadata did not provide a range; treating it as one byte poisons every
	// subsequent segment offset.
	if data.Begin > 0 && data.End >= data.Begin {
		return data.End - data.Begin + 1
	}
	return 0
}

// detectFileTypeAndExtensionFromContent classifies an extensionless post from
// its leading bytes and returns a canonical extension when the signature is
// specific enough to build a streamable filename.
func (p *NZBParser) detectFileTypeAndExtensionFromContent(data []byte) (storage.NZBFileType, string) {
	switch {
	case len(data) == 0:
		return storage.NZBFileTypeUnknown, ""
	// Parity data is not playable content, including when the filename is
	// obfuscated, so never surface it as a streamable file.
	case bytes.HasPrefix(data, []byte("PAR2\x00PKT")):
		return storage.NZBFileTypeIgnore, ""
	case bytes.HasPrefix(data, []byte("Rar!\x1A\x07\x00")), bytes.HasPrefix(data, []byte("Rar!\x1A\x07\x01\x00")):
		return storage.NZBFileTypeRar, ""
	// A split ZIP starts with the spanning marker before its first header.
	case bytes.HasPrefix(data, []byte("PK\x03\x04")), bytes.HasPrefix(data, []byte("PK\x07\x08")):
		return storage.NZBFileTypeZip, ""
	case bytes.HasPrefix(data, []byte{0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C}):
		return storage.NZBFileTypeSevenZip, ""
	case bytes.HasPrefix(data, []byte{0x1A, 0x45, 0xDF, 0xA3}):
		return storage.NZBFileTypeMedia, ".mkv"
	case len(data) >= 8 && bytes.Equal(data[4:8], []byte("ftyp")):
		return storage.NZBFileTypeMedia, ".mp4"
	case len(data) >= 12 && bytes.HasPrefix(data, []byte("RIFF")) && bytes.Equal(data[8:12], []byte("AVI ")):
		return storage.NZBFileTypeMedia, ".avi"
	// MPEG-1/2 program and video streams.
	case bytes.HasPrefix(data, []byte{0x00, 0x00, 0x01, 0xBA}), bytes.HasPrefix(data, []byte{0x00, 0x00, 0x01, 0xB3}):
		return storage.NZBFileTypeMedia, ".mpg"
	// TS packets are 188 bytes, so the next sync byte sits at index 188.
	case len(data) > 188 && data[0] == 0x47 && data[188] == 0x47:
		return storage.NZBFileTypeMedia, ".ts"
	}
	return storage.NZBFileTypeUnknown, ""
}
