package parser

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/Tensai75/nzbparser"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sourcegraph/conc/iter"
)

var ErrMoreRarDataNeeded = fmt.Errorf("rar: need more data")

// ErrArticlesUnavailable classifies parse-time network probe failures: the NZB
// itself was structurally valid, but its articles could not be confirmed on
// any configured provider (missing articles, connection or auth failures).
// Callers use this to accept the NZB and record a failed history entry instead
// of rejecting the add outright, which lets Sonarr/Radarr blocklist the
// release natively instead of reporting a download-client failure.
var ErrArticlesUnavailable = errors.New("articles missing on provider")

// ErrProbeInfrastructure classifies parse-time probe failures where the NNTP
// substrate itself failed (connection refused/reset, timeouts, auth failures,
// no acquirable provider connection) so no verdict about the articles exists.
// Callers must NOT treat this as "content is missing": marking such an entry
// failed blocklists a release that may be perfectly available once the
// substrate recovers. Unknown/ambiguous errors deliberately classify here —
// a wrong "infrastructure" verdict merely retries later, while a wrong
// "missing" verdict permanently blocklists a good release.
var ErrProbeInfrastructure = errors.New("availability probe failed: provider connectivity problem")

// classifyProbeError wraps a segment-probe failure in the sentinel matching
// its verdict: a genuine provider article-not-found answer (430/423) becomes
// ErrArticlesUnavailable, everything else (infrastructure and unknown errors)
// becomes ErrProbeInfrastructure.
func classifyProbeError(err error) error {
	if nntp.IsArticleNotFoundError(err) {
		return ErrArticlesUnavailable
	}
	return ErrProbeInfrastructure
}

// errArchiveIncomplete marks an archive that is not posted completely. Unlike an
// archive that cannot be streamed, it never leaves the rest of the NZB usable:
// going on would import a release with a file missing or cut short.
var errArchiveIncomplete = errors.New("archive volumes missing")

// isUnanswered reports whether a request ended without any provider saying
// something about the article.
func isUnanswered(err error) bool {
	return nntp.IsInfrastructureError(err) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// classifyFetchFailure adds the verdict of a failed article fetch to an error
// met while reading a file. Other errors are about the file itself. Content is
// only missing when every provider said so; any other reply is no verdict.
func classifyFetchFailure(err error) error {
	var nntpErr *nntp.Error
	if err == nil || isArchiveRefusal(err) || !errors.As(err, &nntpErr) && !isUnanswered(err) {
		return err
	}
	verdict := ErrProbeInfrastructure
	if nntp.IsContentMissingError(err) {
		verdict = ErrArticlesUnavailable
	}
	return fmt.Errorf("%w: %w", verdict, err)
}

// isArchiveRefusal reports whether an archive failure fails the whole NZB. The
// others only say that this archive cannot be streamed.
func isArchiveRefusal(err error) bool {
	return errors.Is(err, ErrProbeInfrastructure) || errors.Is(err, ErrArticlesUnavailable) || errors.Is(err, errArchiveIncomplete)
}

// worseFailure picks the failure that decides the verdict: as long as one
// article got no answer, nothing is known about the release.
func worseFailure(a, b error) error {
	rank := func(err error) int {
		switch {
		case err == nil:
			return 0
		case errors.Is(err, ErrProbeInfrastructure):
			return 3
		case errors.Is(err, ErrArticlesUnavailable):
			return 2
		}
		return 1
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

var (
	// defaultMaxSnippetSize is used for content-type detection via magic bytes.
	// TS sync-byte check at offset 188 is the deepest we go, so 512 bytes is ample.
	defaultMaxSnippetSize = 512
	// metadataOnly requests the yEnc header (name/size/offsets) without any
	// decoded payload — the connection is drained and returned to the pool.
	metadataOnly = 0
)

// NZBParser provides a simplified, robust NZB parser
type NZBParser struct {
	logger        zerolog.Logger
	manager       *nntp.Client // Connection manager for parsing operations
	maxConcurrent int          // Max concurrent connections
}

type fileAnalysisResult struct {
	fileSize     int64 // Total decoded size of the NZB file entry.
	lastFileSize int64 // Total decoded size of the last NZB file entry in the group.
	segmentSize  int64 // Decoded size of a single yEnc part/segment.
}

type contentResult struct {
	file           nzbparser.NzbFile
	fileType       storage.NZBFileType
	actualFilename string
	fileSize       int64 // decoded size of the part (from yEnc), if available
	segmentSize    int64 // decoded size of a segment (from yEnc), if available
	partNumber     int64 // yEnc part number, if available
	partBegin      int64 // yEnc begin offset, if available
	err            error // detection error, if any (used to classify probe failures)
}

type filePartMeta struct {
	fileSize    int64
	segmentSize int64
	partNumber  int64
	partBegin   int64
}

type FileGroup struct {
	BaseName       string
	ActualFilename string
	Type           storage.NZBFileType
	Files          []nzbparser.NzbFile
	metadata       *fileAnalysisResult
	fileMeta       map[string]filePartMeta
	// volumeMeta holds the measured sizes of archive volumes by the ID of their
	// first segment. The others are as large as the reference volume.
	volumeMeta map[string]filePartMeta
	Groups     map[string]struct{}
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
	// Estimate actual segment size from reported bytes (account for ~3% yEnc overhead)
	reportedBytes := int64(f.Files[0].Segments[0].Bytes)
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

// NewParser creates a new simplified NZB parser with a connection manager
func NewParser(manager *nntp.Client, maxConcurrent int, logger zerolog.Logger) *NZBParser {
	return &NZBParser{
		logger:        logger,
		manager:       manager,
		maxConcurrent: maxConcurrent,
	}
}

var (
	// RAR file patterns - simplified and more accurate
	rarMainPattern       = regexp.MustCompile(`\.rar$`)
	rarPartPattern       = regexp.MustCompile(`\.r\d{2}$`) // .r00, .r01, etc.
	rarVolumePattern     = regexp.MustCompile(`\.part\d+\.rar$`)
	ignoreExtensions     = []string{".sfv", ".nfo", ".jpg", ".png", ".txt", ".srt", ".idx", ".sub"}
	sevenZMainPattern    = regexp.MustCompile(`\.7z$`)
	sevenZPartPattern    = regexp.MustCompile(`\.7z\.\d{3}$`)
	extWithNumberPattern = regexp.MustCompile(`\.[^ "\.]*\.\d+$`)
	volPar2Pattern       = regexp.MustCompile(`(?i)\.vol\d+\+\d+\.par2?$`)
	partPattern          = regexp.MustCompile(`(?i)\.part\d+\.[^ "\.]*$`)
	regularExtPattern    = regexp.MustCompile(`\.[^ "\.]*$`)
)

func (p *NZBParser) Parse(ctx context.Context, filename string, content []byte) (nzb *storage.NZB, groups map[string]*FileGroup, err error) {
	// Recover from panics to prevent crashes
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error().Interface("panic", r).Str("filename", filename).Msg("Panic recovered in Parse")
			err = fmt.Errorf("parse panic: %v", r)
		}
	}()

	// Parse raw XML
	raw, err := nzbparser.Parse(bytes.NewReader(content))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse NZB content: %w", err)
	}

	// Create base NZB structure
	nzb = &storage.NZB{
		Files:    []storage.NZBFile{},
		Status:   "parsed",
		Name:     determineNZBName(filename, raw.Meta),
		Title:    raw.Meta["title"],
		Password: raw.Meta["password"],
	}
	// Group files by base Name and type
	fileGroups, probeFailures := p.groupFiles(ctx, raw.Files)

	if len(fileGroups) == 0 {
		if probeFailures.total() > 0 && ctx.Err() == nil {
			// Every candidate group was dropped and at least one segment header
			// probe failed on the network: this is an availability problem, not a
			// malformed NZB. Only an all-genuine-430 failure set may carry the
			// "articles missing" verdict; any infrastructure-class failure makes
			// the availability of the content unknowable, so fail safe.
			verdict := error(ErrArticlesUnavailable)
			if probeFailures.infrastructure > 0 {
				verdict = ErrProbeInfrastructure
			}
			return nil, nil, fmt.Errorf("%w: no valid file groups found in NZB after %d segment header probe failure(s)", verdict, probeFailures.total())
		}
		return nil, nil, fmt.Errorf("no valid file groups found in NZB")
	}
	if probeFailures.refusal != nil && ctx.Err() == nil {
		// A posted file could not be identified. It may be a volume of one of the
		// groups or the content itself, so the groups may not be complete.
		return nil, nil, fmt.Errorf("could not identify every file in NZB: %w", probeFailures.refusal)
	}

	// Stat the first segment to confirm connectivity
	checked := false
	for _, group := range fileGroups {
		if len(group.Files) == 0 || len(group.Files[0].Segments) == 0 {
			continue
		}
		segment := group.Files[0].Segments[0]
		err = p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			_, _, statErr := conn.Stat(segment.Id)
			return statErr
		})
		if err != nil {
			if ctx.Err() == nil {
				// Structurally valid NZB whose first article could not be
				// confirmed. A genuine provider 430/423 answer is the "articles
				// missing" verdict (callers accept the add and record a failed
				// history entry so the arr blocklists the release); every other
				// failure is an infrastructure problem with no verdict at all,
				// and callers must keep the entry retryable instead.
				return nil, nil, fmt.Errorf("%w: failed to stat segment %s <%s>: %w", classifyProbeError(err), group.ActualFilename, segment.Id, err)
			}
			return nil, nil, fmt.Errorf("failed to stat segment %s <%s>: %w", group.ActualFilename, segment.Id, err)
		}
		checked = true
		break
	}
	if !checked {
		return nil, nil, fmt.Errorf("no segments available to stat in NZB")
	}

	nzb.ID = uuid.New().String()
	if !utils.IsUsableName(nzb.Name) {
		// No source (filename, meta Name/title) yielded a usable name. Fall back
		// to the unique, filesystem-safe NZB ID so the derived DownloadPath()
		// cannot collapse onto the category directory.
		p.logger.Warn().
			Str("nzb_id", nzb.ID).
			Str("filename", filename).
			Msg("NZB has no usable name; substituting the NZB ID to keep the download path unique")
		nzb.Name = nzb.ID
	}
	return nzb, fileGroups, nil
}

func (p *NZBParser) Process(ctx context.Context, nzb *storage.NZB, groups map[string]*FileGroup) (result *storage.NZB, err error) {
	// Recover from panics to prevent crashes
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error().Interface("panic", r).Str("nzb", nzb.Name).Msg("Panic recovered in Process")
			err = fmt.Errorf("process panic: %v", r)
		}
	}()

	// Parse each group (with deferred archive option)
	files, groupFailures := p.processFileGroups(ctx, groups, nzb.Password)

	if len(files) == 0 || groupFailures.refusal != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Cancellation (shutdown) or an expired processing deadline is a
			// workflow interruption, not a verdict about the NZB's content.
			// The generic "no valid files" text must never swallow it: during
			// the 2026-07-19 incident every group failed on a collapsed NNTP
			// substrate and the resulting bare verdict terminally error-parked
			// 1,891 perfectly revivable entries.
			return nil, ctxErr
		}
		if groupFailures.total() > 0 {
			// Every file group was dropped and at least one drop was caused by
			// a segment fetch failing on the network. Same verdict gating as
			// the parse-time probes: only an all-genuine-430 failure set may
			// carry the "articles missing" verdict; any infrastructure-class
			// failure makes the availability of the content unknowable, so
			// fail safe with the no-verdict sentinel.
			verdict := error(ErrArticlesUnavailable)
			if groupFailures.infrastructure > 0 {
				verdict = ErrProbeInfrastructure
			}
			if refusal := groupFailures.refusal; refusal != nil {
				if errors.Is(refusal, verdict) {
					return nil, refusal
				}
				return nil, fmt.Errorf("%w: %v", verdict, refusal)
			}
			return nil, fmt.Errorf("%w: no valid files found in NZB after %d file group failure(s)", verdict, groupFailures.total())
		}
		if groupFailures.refusal != nil {
			return nil, groupFailures.refusal
		}
		return nil, fmt.Errorf("no valid files found in NZB")
	}

	cfg := config.Get()

	// Change file name if there's only one file
	hasOneFile := len(files) == 1
	skippedFiles := 0
	var skippedErr error
	// Calculate total Size
	for _, file := range files {
		if hasOneFile {
			// Only append extension if NZB name doesn't already have the same extension
			fileExt := filepath.Ext(file.Name)
			nzbExt := filepath.Ext(nzb.Name)
			if fileExt != "" && !strings.EqualFold(nzbExt, fileExt) {
				file.Name = nzb.Name + fileExt
			} else {
				file.Name = nzb.Name
			}
		}
		if err := cfg.IsFileAllowed(file.Name, file.Size); err != nil {
			skippedFiles++
			skippedErr = err
			continue
		}
		nzb.TotalSize += file.Size
		file.NzbID = nzb.ID
		nzb.Files = append(nzb.Files, file)
	}
	if skippedFiles > 0 {
		p.logger.Info().Err(skippedErr).Int("skipped_files", skippedFiles).Str("nzb", nzb.Name).Msg("Some files were skipped due to size or extension restrictions")
	}
	if len(nzb.Files) == 0 {
		if skippedFiles > 0 {
			return nil, fmt.Errorf("all files were skipped due to size or extension restrictions(error %v)", skippedErr)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Same gating as above: never let an interruption masquerade as a
			// content verdict.
			return nil, ctxErr
		}
		return nil, fmt.Errorf("no valid files found in NZB after processing")
	}
	return nzb, nil
}

// groupFiles groups NZB files by base name/type. The second return value
// counts the segment header probes that failed on the network while detecting
// content types, split by verdict class; callers use it to distinguish an NZB
// that is structurally empty from one whose articles are unavailable — and,
// among the latter, a genuine missing-articles verdict from a substrate
// failure that carries no verdict.
func (p *NZBParser) groupFiles(ctx context.Context, files nzbparser.NzbFiles) (map[string]*FileGroup, probeFailureCounts) {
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

	var unknownFiles []nzbparser.NzbFile
	var allFiles []contentResult

	for _, file := range files {
		if len(file.Segments) == 0 {
			continue
		}

		fileType := p.detectFileType(file.Filename)
		if fileType == storage.NZBFileTypePar2 {
			// ignore PAR2 files for now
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

	unknownResults, probeFailures := p.batchDetectContentTypes(ctx, unknownFiles)

	// Add unknown results
	allFiles = append(allFiles, unknownResults...)

	groups := p.groupProcessedFiles(allFiles)

	// Merge obfuscated RAR groups - when subjects are random strings,
	// each RAR volume gets its own group. This merges them back together.
	groups = p.mergeObfuscatedRarGroups(groups)

	return groups, probeFailures
}

// mergeObfuscatedRarGroups detects and merges RAR FileGroups that likely belong
// to the same multi-volume archive but couldn't be grouped due to obfuscated
// subjects/filenames.
//
// Obfuscation detection: When an NZB has random subjects (e.g., "yXIBWWn7qKVUVpS6")
// instead of descriptive filenames (e.g., "movie.part01.rar"), each RAR volume
// ends up in its own single-file group. This function merges those back together.
func (p *NZBParser) mergeObfuscatedRarGroups(groups map[string]*FileGroup) map[string]*FileGroup {
	// Collect all single-file RAR groups (potential obfuscation victims)
	var singleFileRarGroups []*FileGroup
	var otherGroups []*FileGroup

	for _, group := range groups {
		if group.Type == storage.NZBFileTypeRar && len(group.Files) == 1 {
			singleFileRarGroups = append(singleFileRarGroups, group)
		} else {
			otherGroups = append(otherGroups, group)
		}
	}

	// If we have multiple single-file RAR groups, this is likely obfuscation
	// Merge them into a single group
	if len(singleFileRarGroups) > 1 {
		p.logger.Debug().
			Int("single_file_rar_groups", len(singleFileRarGroups)).
			Msg("Detected potential obfuscated RAR archive, merging groups")

		// Create a merged group using the first group as base
		mergedGroup := &FileGroup{
			BaseName:       singleFileRarGroups[0].BaseName,
			ActualFilename: singleFileRarGroups[0].ActualFilename,
			Type:           storage.NZBFileTypeRar,
			Files:          make([]nzbparser.NzbFile, 0, len(singleFileRarGroups)),
			Groups:         make(map[string]struct{}),
		}

		// Merge all files from single-file RAR groups
		for _, group := range singleFileRarGroups {
			mergedGroup.Files = append(mergedGroup.Files, group.Files...)
			for g := range group.Groups {
				mergedGroup.Groups[g] = struct{}{}
			}
		}

		// Sort merged files by their NZB file Number (index in original NZB)
		// This preserves upload order which typically matches volume order
		// for multi-volume RAR archives uploaded sequentially
		sort.Slice(mergedGroup.Files, func(i, j int) bool {
			// Use the NZB file Number field which represents order in NZB
			return mergedGroup.Files[i].Number < mergedGroup.Files[j].Number
		})

		// Rebuild the groups map with the merged group
		result := make(map[string]*FileGroup)
		result[mergedGroup.BaseName] = mergedGroup
		for _, group := range otherGroups {
			result[group.BaseName] = group
		}

		p.logger.Info().
			Int("merged_files", len(mergedGroup.Files)).
			Str("group_name", mergedGroup.BaseName).
			Msg("Merged obfuscated RAR groups into single group")

		return result
	}

	// No merging needed
	return groups
}

// probeFailureCounts tallies segment-header probe failures by verdict class.
type probeFailureCounts struct {
	// articlesMissing counts probes a provider genuinely answered 430/423 for.
	articlesMissing int
	// infrastructure counts probes that failed without any article verdict
	// (connection/timeout/auth/acquire failures and unknown errors).
	infrastructure int
	// refusal is the worst failure that fails the NZB even though other files
	// came through: without it a part of the release would be silently missing.
	refusal error
}

func (c probeFailureCounts) total() int {
	return c.articlesMissing + c.infrastructure
}

// countGroupFailure classifies a file-group processing failure into the
// probe-failure tally. Only failures that demonstrably came from the NNTP
// substrate (or carry a genuine article-not-found verdict) are counted;
// cancellation/deadline errors count as infrastructure because they leave no
// verdict either. Unknown errors (corrupt archives, unsupported types,
// inconsistent segment numbering) represent real content problems and are
// deliberately NOT counted, so a genuinely unusable NZB keeps producing the
// terminal "no valid files" outcome.
func countGroupFailure(counts *probeFailureCounts, err error) {
	switch {
	case err == nil:
	case errors.Is(err, ErrArticlesUnavailable) || nntp.IsArticleNotFoundError(err):
		counts.articlesMissing++
	case errors.Is(err, ErrProbeInfrastructure) ||
		nntp.IsInfrastructureError(err) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded):
		counts.infrastructure++
	}
}

// Batch process unknown files in parallel. The second return value counts
// files whose segment header probe failed on the network (as opposed to files
// that were merely unrecognized), split by verdict class.
func (p *NZBParser) batchDetectContentTypes(ctx context.Context, unknownFiles []nzbparser.NzbFile) ([]contentResult, probeFailureCounts) {
	if len(unknownFiles) == 0 {
		return nil, probeFailureCounts{}
	}

	// Use up to maxConcurrent workers — same budget as the rest of the parser.
	workers := min(len(unknownFiles), p.maxConcurrent)

	mapper := iter.Mapper[nzbparser.NzbFile, contentResult]{
		MaxGoroutines: workers, // limit concurrency
	}

	mapped := mapper.Map(unknownFiles, func(f *nzbparser.NzbFile) contentResult {
		// You can still pass ctx through to your inner function.
		detectedType, actualFilename, err := p.detectFileTypeByContent(ctx, *f)
		if err != nil {
			p.logger.Trace().
				Err(err).
				Str("file", f.Filename).
				Msg("Failed to detect file type by content")
		}

		return contentResult{
			file:           *f,
			fileType:       detectedType,
			actualFilename: actualFilename,
			err:            err,
		}
	})

	var probeFailures probeFailureCounts
	processed := make([]contentResult, 0, len(mapped))
	for _, r := range mapped {
		if errors.Is(r.err, ErrArticlesUnavailable) {
			probeFailures.articlesMissing++
		} else if errors.Is(r.err, ErrProbeInfrastructure) {
			probeFailures.infrastructure++
			if !nntp.IsContentMissingError(r.err) {
				probeFailures.refusal = worseFailure(probeFailures.refusal, r.err)
			}
		}
		if r.fileType != storage.NZBFileTypeUnknown {
			processed = append(processed, r)
		}
	}
	return processed, probeFailures
}

// Group already processed files (fast)
func (p *NZBParser) groupProcessedFiles(allFiles []contentResult) map[string]*FileGroup {
	groups := make(map[string]*FileGroup)

	for _, item := range allFiles {
		// Skip unwanted files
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
			groupKey = item.file.Basefilename
		}

		group, exists := groups[groupKey]
		if !exists {
			group = &FileGroup{
				ActualFilename: item.actualFilename,
				BaseName:       groupKey,
				Type:           item.fileType,
				Files:          []nzbparser.NzbFile{},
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

		// Update the filename only when content detection produced one; a
		// content-detected file whose yEnc header carried no name must keep
		// its subject-derived filename (it may be the only extension source).
		if item.actualFilename != "" {
			item.file.Filename = item.actualFilename
		}

		group.Files = append(group.Files, item.file)
		for _, g := range item.file.Groups {
			group.Groups[g] = struct{}{}
		}

		if item.fileSize > 0 || item.segmentSize > 0 || item.partNumber > 0 || item.partBegin > 0 {
			if group.fileMeta == nil {
				group.fileMeta = make(map[string]filePartMeta)
			}
			metaKey := fileMetaKey(item.file)
			if metaKey != "" {
				meta := group.fileMeta[metaKey]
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
				group.fileMeta[metaKey] = meta
			}
		}
	}

	return groups
}

func (p *NZBParser) getBaseFilename(filename string) string {
	if filename == "" {
		return ""
	}

	// First remove any quotes and trim spaces
	cleaned := strings.Trim(filename, `" -`)

	// Check for vol\d+\+\d+\.par2? (PAR2 Volume files)
	if volPar2Pattern.MatchString(cleaned) {
		return volPar2Pattern.ReplaceAllString(cleaned, "")
	}

	// Check for part\d+\.[^ "\.]* (part files like .part01.rar)

	if partPattern.MatchString(cleaned) {
		return partPattern.ReplaceAllString(cleaned, "")
	}

	// Check for [^ "\.]*\.\d+ (extensions with numbers like .7z.001, .r01, etc.)
	if extWithNumberPattern.MatchString(cleaned) {
		return extWithNumberPattern.ReplaceAllString(cleaned, "")
	}

	// Check for regular extensions [^ "\.]*

	if regularExtPattern.MatchString(cleaned) {
		return regularExtPattern.ReplaceAllString(cleaned, "")
	}

	return cleaned
}

// Simplified file type detection
func (p *NZBParser) detectFileType(filename string) storage.NZBFileType {
	lower := strings.ToLower(filename)

	// Check for media first
	if utils.IsMediaFile(lower) {
		return storage.NZBFileTypeMedia
	}

	// Check rar next
	if p.isRarFile(lower) {
		return storage.NZBFileTypeRar
	}

	if strings.HasSuffix(lower, ".par2") {
		return storage.NZBFileTypePar2
	}

	// Check for 7z files
	if sevenZMainPattern.MatchString(lower) || sevenZPartPattern.MatchString(lower) {
		return storage.NZBFileTypeSevenZip
	}

	if strings.HasSuffix(lower, ".zip") || strings.HasSuffix(lower, ".tar") ||
		strings.HasSuffix(lower, ".gz") || strings.HasSuffix(lower, ".bz2") {
		if strings.HasSuffix(lower, ".zip") {
			return storage.NZBFileTypeZip
		}
		return storage.NZBFileTypeUnknown
	}

	// Check for ignored file types
	for _, ext := range ignoreExtensions {
		if strings.HasSuffix(lower, ext) {
			return storage.NZBFileTypeIgnore
		}
	}
	// Default to unknown type
	return storage.NZBFileTypeUnknown
}

// Simplified RAR detection
func (p *NZBParser) isRarFile(filename string) bool {
	return rarMainPattern.MatchString(filename) ||
		rarPartPattern.MatchString(filename) ||
		rarVolumePattern.MatchString(filename)
}

// groupProcessResult carries one file group's processing outcome through the
// mapper so Process can distinguish "group failed on the substrate" from
// "group genuinely contained nothing usable".
type groupProcessResult struct {
	files []*storage.NZBFile
	err   error
}

// processFileGroups processes every file group and returns the usable files
// plus a tally of the groups that were dropped because of network probe
// failures (split by verdict class). Callers use the tally to keep an NZB
// whose groups all failed on a collapsed substrate from being misreported as
// containing "no valid files".
func (p *NZBParser) processFileGroups(ctx context.Context, groups map[string]*FileGroup, password string) ([]storage.NZBFile, probeFailureCounts) {
	if len(groups) == 0 {
		return nil, probeFailureCounts{}
	}
	rarCounts, sevenZCounts, zipCounts, mediaCounts, deferredCounts := 0, 0, 0, 0, 0

	// Convert map into slice of *values*, not pointers
	fileGroups := make([]FileGroup, 0, len(groups))
	for _, g := range groups {
		if len(g.Files) == 0 {
			continue
		}
		fileGroups = append(fileGroups, *g)
	}
	// Files that share a name are told apart by their position, so parsing the
	// same NZB again has to yield the same order.
	sort.Slice(fileGroups, func(i, j int) bool { return fileGroups[i].BaseName < fileGroups[j].BaseName })

	// Use a Mapper with limited concurrency to prevent goroutine explosion
	// when nested with RAR/archive parsers that also use parallel processing
	mapper := iter.Mapper[FileGroup, groupProcessResult]{
		MaxGoroutines: p.maxConcurrent,
	}

	results := mapper.Map(fileGroups, func(g *FileGroup) groupProcessResult {
		files, err := p.processFileGroup(ctx, g, password)
		if err != nil {
			p.logger.Warn().Err(err).Str("group", g.BaseName).Msg("Failed to process file group")
			return groupProcessResult{err: err}
		}
		return groupProcessResult{files: files}
	})

	// Filter nils and tally probe failures
	var groupFailures probeFailureCounts
	var files []storage.NZBFile
	for i, result := range results {
		if group := &fileGroups[i]; group.Type != storage.NZBFileTypePar2 { // no part of the release
			result.err = classifyFetchFailure(result.err)
			// A file without an answer may well be there, so going on would drop
			// it for nothing. An archive also fails the NZB for lost volumes.
			if errors.Is(result.err, ErrProbeInfrastructure) || isArchive(group.Type) && isArchiveRefusal(result.err) {
				groupFailures.refusal = worseFailure(groupFailures.refusal, fmt.Errorf("file group %q: %w", group.BaseName, result.err))
			}
		}
		countGroupFailure(&groupFailures, result.err)
		for _, f := range result.files {
			if f != nil {
				files = append(files, *f)
				// Count types
				switch f.FileType {
				case storage.NZBFileTypeRar:
					rarCounts++
				case storage.NZBFileTypeSevenZip:
					sevenZCounts++
				case storage.NZBFileTypeZip:
					zipCounts++
				case storage.NZBFileTypeMedia:
					mediaCounts++
				}
			}
		}
	}

	// Count deferred archives
	for _, g := range fileGroups {
		if isArchive(g.Type) {
			deferredCounts++
		}
	}

	return files, groupFailures
}

func isArchive(t storage.NZBFileType) bool {
	return t == storage.NZBFileTypeRar || t == storage.NZBFileTypeSevenZip || t == storage.NZBFileTypeZip
}

// Simplified individual group processing
func (p *NZBParser) processFileGroup(ctx context.Context, group *FileGroup, password string) ([]*storage.NZBFile, error) {
	if err := p.enrichGroupWithFileInfo(ctx, group); err != nil {
		return nil, err
	}

	switch group.Type {
	case storage.NZBFileTypeMedia:
		return wrapNZBFile(p.processMediaFile(group, password))
	case storage.NZBFileTypeRar:
		rarParser := NewRARParser(p.manager, p.maxConcurrent, p.logger)
		return rarParser.Process(ctx, group, password)
	case storage.NZBFileTypeSevenZip:
		zipParser := NewSevenZParser(p.manager, p.maxConcurrent, p.logger)
		return zipParser.Process(ctx, group, password)
	case storage.NZBFileTypeZip:
		zipParser := NewZIPParser(p.manager, p.maxConcurrent, p.logger)
		return zipParser.Process(ctx, group, password)
	default:
		return nil, fmt.Errorf("unsupported file type: %v", group.Type)
	}
}

func (p *NZBParser) enrichGroupWithFileInfo(ctx context.Context, group *FileGroup) error {
	sort.Slice(group.Files, func(i, j int) bool {
		if group.Files[i].Number != group.Files[j].Number {
			return group.Files[i].Number < group.Files[j].Number
		}
		return group.Files[i].Filename < group.Files[j].Filename
	})

	firstFile := group.Files[0]
	// Find the file with the most segments to use as the reference for segment size
	// This avoids issues where the first file is a small NFO/NZB with different characteristics
	maxSegments := 0
	for _, f := range group.Files {
		if len(f.Segments) > maxSegments {
			maxSegments = len(f.Segments)
			firstFile = f
		}
	}

	if len(firstFile.Segments) == 0 {
		return fmt.Errorf("no Segments in reference file of group %s", group.BaseName)
	}
	firstSegment := firstFile.Segments[0]

	lastFile := group.Files[len(group.Files)-1]
	lastSegment := lastFile.Segments[0]

	// If first and last are the same file, only need one fetch
	sameFile := len(group.Files) == 1

	type headerResult struct {
		data *nntp.YencMetadata
		err  error
	}

	// Fetch both headers in parallel
	firstCh := make(chan headerResult, 1)
	lastCh := make(chan headerResult, 1)

	go func() {
		var data *nntp.YencMetadata
		// GetHeaderPrefix drains the body and returns the connection to the pool;
		// we only need yEnc metadata (name/size/offsets), not a decoded snippet.
		err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			d, e := conn.GetHeaderPrefix(firstSegment.Id, metadataOnly)
			data = d
			return e
		})
		firstCh <- headerResult{data, err}
	}()

	if !sameFile {
		go func() {
			var data *nntp.YencMetadata
			err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
				d, e := conn.GetHeaderPrefix(lastSegment.Id, metadataOnly)
				data = d
				return e
			})
			lastCh <- headerResult{data, err}
		}()
	}

	// Wait for first result
	var firstResult headerResult
	select {
	case firstResult = <-firstCh:
	case <-ctx.Done():
		return ctx.Err()
	}

	if firstResult.err != nil {
		return fmt.Errorf("failed to fetch first segment header: %w", firstResult.err)
	}
	yencData := firstResult.data

	// Update the group's filename if the header provides a better one
	// This fixes issues where the group name is based on a small .nzb file or similar
	if yencData.Name != "" && group.Type == storage.NZBFileTypeMedia {
		// Only update if it looks like a valid filename
		cleanName := utils.RemoveInvalidChars(yencData.Name)
		if cleanName != "" {
			group.ActualFilename = cleanName
		}
	}

	segmentSize := yencData.End - yencData.Begin + 1
	fileSize := yencData.Size

	// get last file size
	var lastFileSize int64
	if sameFile {
		lastFileSize = fileSize
	} else {
		var lastResult headerResult
		select {
		case lastResult = <-lastCh:
		case <-ctx.Done():
			return ctx.Err()
		}

		if lastResult.err != nil {
			return fmt.Errorf("failed to fetch last segment header: %w", lastResult.err)
		}
		lastFileSize = lastResult.data.Size
		if isArchive(group.Type) {
			group.volumeMeta = map[string]filePartMeta{
				lastSegment.Id:  measuredSize(lastResult.data),
				firstSegment.Id: measuredSize(yencData),
			}
			if err := p.measureOddVolumes(ctx, group, len(firstFile.Segments)); err != nil {
				return err
			}
		}
	}

	group.metadata = &fileAnalysisResult{
		fileSize:     fileSize,
		lastFileSize: lastFileSize,
		segmentSize:  segmentSize,
	}
	return nil
}

func measuredSize(data *nntp.YencMetadata) filePartMeta {
	return filePartMeta{fileSize: data.Size, segmentSize: data.End - data.Begin + 1}
}

// measureOddVolumes reads the size of every volume that is posted in another
// number of segments than the reference volume. In a set that is the last one,
// but a group can hold several sets, or list the last volume elsewhere. An
// estimated size would cut the end off the file in that volume.
func (p *NZBParser) measureOddVolumes(ctx context.Context, group *FileGroup, segments int) error {
	var odd []string
	for _, file := range group.Files {
		if len(file.Segments) == 0 || len(file.Segments) == segments {
			continue
		}
		if id := file.Segments[0].Id; group.volumeMeta[id] == (filePartMeta{}) {
			odd = append(odd, id)
		}
	}
	type measured struct {
		size filePartMeta
		err  error
	}
	mapper := iter.Mapper[string, measured]{MaxGoroutines: p.maxConcurrent}
	results := mapper.Map(odd, func(id *string) measured {
		var data *nntp.YencMetadata
		err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			d, e := conn.GetHeaderPrefix(*id, metadataOnly)
			data = d
			return e
		})
		if err != nil {
			return measured{err: classifyFetchFailure(err)}
		}
		return measured{size: measuredSize(data)}
	})
	var failure error
	for i, result := range results {
		failure = worseFailure(failure, result.err)
		group.volumeMeta[odd[i]] = result.size
	}
	if failure != nil {
		return fmt.Errorf("failed to fetch volume header: %w", failure)
	}
	return nil
}

// Process regular media files
func (p *NZBParser) processMediaFile(group *FileGroup, password string) *storage.NZBFile {
	if len(group.Files) == 0 {
		return nil
	}

	// Sort files for consistent ordering
	sort.Slice(group.Files, func(i, j int) bool {
		return group.Files[i].Number < group.Files[j].Number
	})

	// Determine extension
	ext := determineExtension(group)
	if ext == "" {
		ext = filepath.Ext(group.ActualFilename)
	}
	if ext == "" {
		return nil
	}

	name := group.BaseName + ext

	file := &storage.NZBFile{
		Name:     name,
		Groups:   getGroupsList(group.Groups),
		Segments: []storage.NZBSegment{},
		Password: password,
		FileType: group.Type,
	}

	currentOffset := int64(0)
	for index, nzbFile := range group.Files {
		totalSize, segments := getNZBSegments(index, nzbFile, group)
		if len(segments) == 0 && len(nzbFile.Segments) > 0 {
			// getNZBSegments rejected the sub-file (missing/duplicate segment
			// numbers). Silently dropping it would splice a hole into the
			// middle of the merged stream; fail the whole file instead.
			p.logger.Warn().
				Str("group", group.BaseName).
				Str("file", nzbFile.Filename).
				Msg("Incomplete or inconsistent segment numbering; rejecting media file")
			return nil
		}
		file.Segments = append(file.Segments, segments...)
		currentOffset += totalSize
	}
	file.Size = currentOffset
	return file
}

func (p *NZBParser) detectFileTypeByContent(ctx context.Context, file nzbparser.NzbFile) (storage.NZBFileType, string, error) {
	if len(file.Segments) == 0 {
		return storage.NZBFileTypeUnknown, "", fmt.Errorf("no segments in file %s", file.Filename)
	}

	// Download first segment to check file signature
	firstSegment := file.Segments[0]
	var data *nntp.YencMetadata
	// GetHeaderPrefix returns the connection to the pool after draining;
	// only a small snippet is needed for magic-byte / filename detection.
	err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
		d, e := conn.GetHeaderPrefix(firstSegment.Id, defaultMaxSnippetSize)
		data = d
		return e
	})
	if err != nil {
		if ctx.Err() == nil {
			// Same verdict gating as the parse-time STAT probe: only a genuine
			// 430/423 becomes ErrArticlesUnavailable; infrastructure and unknown
			// failures become ErrProbeInfrastructure.
			return storage.NZBFileTypeUnknown, "", fmt.Errorf("%w: failed to fetch segment header for file %s: %w", classifyProbeError(err), file.Filename, err)
		}
		return storage.NZBFileTypeUnknown, "", fmt.Errorf("failed to fetch segment header for file %s: %w", file.Filename, err)
	}

	if data.Name != "" {
		fileType := p.detectFileType(data.Name)
		if fileType != storage.NZBFileTypeUnknown {
			return fileType, data.Name, nil
		}
	}

	return p.detectFileTypeFromContent(data.Snippet), data.Name, nil
}

func (p *NZBParser) detectFileTypeFromContent(data []byte) storage.NZBFileType {
	if len(data) == 0 {
		return storage.NZBFileTypeUnknown
	}

	// Check for RAR signatures (both RAR 4.x and 5.x)
	if len(data) >= 7 {
		// RAR 4.x signature
		if bytes.Equal(data[:7], []byte("Rar!\x1A\x07\x00")) {
			return storage.NZBFileTypeRar
		}
	}
	if len(data) >= 8 {
		// RAR 5.x signature
		if bytes.Equal(data[:8], []byte("Rar!\x1A\x07\x01\x00")) {
			return storage.NZBFileTypeRar
		}
	}

	// Check for ZIP signature
	if len(data) >= 4 && bytes.Equal(data[:4], []byte{0x50, 0x4B, 0x03, 0x04}) {
		return storage.NZBFileTypeZip
	}

	// Check for 7z signature
	if len(data) >= 6 && bytes.Equal(data[:6], []byte{0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C}) {
		return storage.NZBFileTypeSevenZip
	}

	// Check for common media file signatures
	if len(data) >= 4 {
		// Matroska (MKV/WebM)
		if bytes.Equal(data[:4], []byte{0x1A, 0x45, 0xDF, 0xA3}) {
			return storage.NZBFileTypeMedia
		}

		// MP4/MOV (check for 'ftyp' at offset 4)
		if len(data) >= 8 && bytes.Equal(data[4:8], []byte("ftyp")) {
			return storage.NZBFileTypeMedia
		}

		// AVI
		if len(data) >= 12 && bytes.Equal(data[:4], []byte("RIFF")) &&
			bytes.Equal(data[8:12], []byte("AVI ")) {
			return storage.NZBFileTypeMedia
		}
	}

	// MPEG checks need more specific patterns
	if len(data) >= 4 {
		// MPEG-1/2 Program Stream
		if bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xBA}) {
			return storage.NZBFileTypeMedia
		}

		// MPEG-1/2 Video Stream
		if bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xB3}) {
			return storage.NZBFileTypeMedia
		}
	}

	// Check for Transport Stream (TS files)
	if len(data) >= 1 && data[0] == 0x47 {
		// Additional validation: TS packets are 188 bytes, so the next
		// sync byte sits at index 188 (requires at least 189 bytes).
		if len(data) > 188 && data[188] == 0x47 {
			return storage.NZBFileTypeMedia
		}
	}

	return storage.NZBFileTypeUnknown
}
