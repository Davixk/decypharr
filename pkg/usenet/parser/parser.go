package parser

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
	"github.com/sourcegraph/conc/iter"
	"golang.org/x/sync/errgroup"
)

// NZBParser identifies and processes files in NZB manifests.
type NZBParser struct {
	logger        zerolog.Logger
	source        ArticleSource
	maxConcurrent int // Max concurrent connections
}

// NewParser creates an NZB parser with a connection manager.
func NewParser(manager *nntp.Client, maxConcurrent int, logger zerolog.Logger) *NZBParser {
	return NewParserWithBudget(manager, maxConcurrent, defaultArticleBodyCacheBytes, logger)
}

// NewParserWithBudget creates an NZB parser that uses at most articleBytes of
// memory for article bodies. That holds for all its concurrent jobs together,
// so one parser is meant to serve them all. maxConcurrent is per job.
func NewParserWithBudget(manager *nntp.Client, maxConcurrent int, articleBytes int64, logger zerolog.Logger) *NZBParser {
	return NewParserWithSource(
		newArticleBroker(nntpArticleBackend{manager: manager}, maxConcurrent, articleBytes),
		maxConcurrent,
		logger,
	)
}

// NewParserWithSource creates a parser with an explicit article source.
func NewParserWithSource(source ArticleSource, maxConcurrent int, logger zerolog.Logger) *NZBParser {
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	return &NZBParser{
		logger:        logger,
		source:        source,
		maxConcurrent: maxConcurrent,
	}
}

// Metrics returns cumulative article observation metrics for this analyzer.
func (p *NZBParser) Metrics() ArticleMetrics {
	if p == nil || p.source == nil {
		return ArticleMetrics{}
	}
	return p.source.Metrics()
}

// FilterUnobserved returns message IDs whose availability has not already
// been proven by parser BODY or STAT observations.
func (p *NZBParser) FilterUnobserved(messageIDs []string) []string {
	if p == nil || p.source == nil || len(messageIDs) == 0 {
		return messageIDs
	}
	result := make([]string, 0, len(messageIDs))
	for _, messageID := range messageIDs {
		if !p.source.IsAvailable(messageID) {
			result = append(result, messageID)
		}
	}
	return result
}

func (p *NZBParser) Parse(ctx context.Context, filename string, content []byte) (nzb *storage.NZB, groups map[string]*FileGroup, err error) {
	defer p.recoverParse(filename, &err)
	raw, err := manifest.Decode(bytes.NewReader(content))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse NZB content: %w", err)
	}
	return p.ParseManifest(ctx, filename, raw)
}

// recoverParse keeps a panic of the parser from ending the process. It has to be
// deferred directly.
func (p *NZBParser) recoverParse(filename string, err *error) {
	if r := recover(); r != nil {
		p.logger.Error().Interface("panic", r).Str("filename", filename).Msg("Panic recovered in Parse")
		*err = fmt.Errorf("parse panic: %v", r)
	}
}

// ParseManifest is Parse for an NZB that is already decoded.
func (p *NZBParser) ParseManifest(ctx context.Context, filename string, raw *manifest.Manifest) (nzb *storage.NZB, groups map[string]*FileGroup, err error) {
	ctx = withSlots(ctx, p.maxConcurrent)
	defer p.recoverParse(filename, &err)

	// Create base NZB structure
	nzb = &storage.NZB{
		ID:       uuid.New().String(),
		Files:    []storage.NZBFile{},
		Status:   "parsed",
		Name:     determineNZBName(filename, raw.Metadata),
		Title:    raw.Metadata["title"],
		Password: raw.Metadata["password"],
	}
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
	// Group files by base Name and type
	recording, probes := p.recordProbes()
	fileGroups, probeFailures := recording.groupFiles(ctx, chooseCopies(raw.Files))
	if ctxErr := ctx.Err(); ctxErr != nil {
		// The probes stopped halfway, so the groups are neither complete nor
		// evidence of anything.
		return nil, nil, ctxErr
	}

	if len(fileGroups) == 0 {
		// Every candidate file was dropped. If probes failed on the network this
		// is an availability problem, not a malformed NZB.
		if verdict := probeFailures.verdict(); verdict != nil {
			return nil, nil, fmt.Errorf("%w: no valid file groups found in NZB after %d segment header probe failure(s)", verdict, probeFailures.total())
		}
		return nil, nil, fmt.Errorf("no valid file groups found in NZB")
	}
	if outage := cmp.Or(probes.outage(), probeFailures.unread); outage != nil {
		// Some posted file could not be identified. It may be a volume of one of
		// the groups, or the content itself, so the groups are not known to be
		// complete. Going on would import a wrong file or blame the release.
		return nil, nil, fmt.Errorf("%w: could not identify every file in NZB: %w", ErrProbeInfrastructure, outage)
	}

	err = p.probeContentAvailability(ctx, fileGroups, p.source.Stat)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, ctxErr
		}
		return nil, fileGroups, err
	}

	return nzb, fileGroups, nil
}

type statArticleFunc func(context.Context, string) error

// probeContentAvailability tries one representative article from each content
// group. Operational failures stop immediately; definitively missing articles
// are accumulated so another group can still prove the post is available.
func (p *NZBParser) probeContentAvailability(
	ctx context.Context,
	groups map[string]*FileGroup,
	stat statArticleFunc,
) error {
	groupNames := make([]string, 0, len(groups))
	for name := range groups {
		groupNames = append(groupNames, name)
	}
	sort.Strings(groupNames)

	var missing []error
	probed := 0
	for _, name := range groupNames {
		group := groups[name]
		if group == nil || len(group.Files) == 0 || len(group.Files[0].Segments) == 0 {
			continue
		}
		if group.articleObserved {
			return nil
		}
		segment := group.Files[0].Segments[0]
		probed++
		if err := stat(ctx, segment.MessageID); err != nil {
			filename := group.ActualFilename
			if filename == "" {
				filename = group.BaseName
			}
			detail := fmt.Errorf("failed to stat segment %s <%s>: %w", filename, segment.MessageID, err)
			if nntp.IsArticleNotFoundError(err) {
				missing = append(missing, detail)
				continue
			}
			return fmt.Errorf("%w: %w", ErrProbeInfrastructure, detail)
		}
		return nil
	}

	if probed == 0 {
		return fmt.Errorf("no segments available to stat in NZB")
	}
	return fmt.Errorf("%w: %w (%w)", ErrArticlesUnavailable, errors.Join(missing...), customerror.UsenetSegmentMissingError)
}

func (p *NZBParser) Process(ctx context.Context, nzb *storage.NZB, groups map[string]*FileGroup) (result *storage.NZB, err error) {
	ctx = withSlots(ctx, p.maxConcurrent)
	// Recover from panics to prevent crashes
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error().Interface("panic", r).Str("nzb", nzb.Name).Msg("Panic recovered in Process")
			err = fmt.Errorf("process panic: %v", r)
		}
	}()

	files, groupErr := p.processFileGroups(ctx, groups, nzb.Password)
	if ctxErr := ctx.Err(); ctxErr != nil && len(files) == 0 {
		// Cancellation (shutdown) or an expired processing deadline is a
		// workflow interruption, not a verdict about the NZB's content. The
		// errors it causes must never pass for one: during the 2026-07-19
		// incident that terminally error-parked 1,891 perfectly good entries.
		return nil, ctxErr
	}
	if groupErr != nil {
		return nil, groupErr
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no valid files found in NZB")
	}
	return p.addFiles(nzb, files)
}

// addFiles puts the processed files into the NZB. A file with a wrong segment
// map refuses the whole NZB: it would be served with wrong bytes, and the fault
// that caused it can affect the other files as well.
func (p *NZBParser) addFiles(nzb *storage.NZB, files []storage.NZBFile) (*storage.NZB, error) {
	for i := range files {
		if err := CheckSegmentMap(&files[i]); err != nil {
			return nil, err
		}
	}

	cfg := config.Get()

	// Change file name if there's only one file
	hasOneFile := len(files) == 1
	skippedFiles := 0
	var skippedErr error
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
		return nil, fmt.Errorf("no valid files found in NZB after processing")
	}
	return nzb, nil
}

func (p *NZBParser) processFileGroups(ctx context.Context, groups map[string]*FileGroup, password string) ([]storage.NZBFile, error) {
	// Processing sets per-run metadata, so it works on copies.
	fileGroups := make([]*FileGroup, 0, len(groups))
	for _, g := range groups {
		if len(g.Files) > 0 {
			c := *g
			fileGroups = append(fileGroups, &c)
		}
	}
	sortFileGroups(fileGroups)

	// Network reads are bounded per NZB by the article broker's slots, so
	// this is the only level of fan-out.
	type groupResult struct {
		files   []*storage.NZBFile
		dropped []error
		err     error
		outage  error
	}
	mapper := iter.Mapper[*FileGroup, groupResult]{MaxGoroutines: p.maxConcurrent}
	results := mapper.Map(fileGroups, func(g **FileGroup) groupResult {
		recording, probes := p.recordProbes()
		files, err := recording.processFileGroup(ctx, *g, password)
		result := groupResult{files: files, dropped: (*g).dropped, err: err, outage: probes.outage()}
		if err == nil && len(result.dropped) > 0 && result.outage != nil {
			// The outage may be the reason why a file looked unusable.
			result.err = errors.Join(result.dropped...)
		}
		return result
	})

	// Never silently omit a supported group: an invalid volume map or missing
	// archive input must remain visible to the caller (and later repair path).
	// Only a group that cannot be streamed by its nature may be left out, and
	// only when a video remains.
	type droppedGroup struct {
		name   string
		reason error
	}
	var files []storage.NZBFile
	var groupErrors []error
	var groupFailures probeFailureCounts
	var dropped []droppedGroup
	refuse := false
	for i, result := range results {
		if result.err != nil {
			// Each group gets its verdict here, while its error is still its own.
			if result.outage != nil {
				refuse = true
				groupFailures.infrastructure++
				if !isUnanswered(result.err) {
					result.err = fmt.Errorf("%w (after an unanswered request: %w)", result.err, result.outage)
				}
			} else {
				countGroupFailure(&groupFailures, result.err)
				if isStructural(result.err) {
					dropped = append(dropped, droppedGroup{fileGroups[i].BaseName, result.err})
				} else {
					refuse = true
				}
			}
			groupErrors = append(groupErrors, result.err)
			continue
		}
		for _, reason := range result.dropped {
			dropped = append(dropped, droppedGroup{fileGroups[i].BaseName, reason})
		}
		for _, f := range result.files {
			files = append(files, *f)
		}
	}
	if len(groupErrors) == 0 && len(dropped) > 0 && !hasVideo(files) {
		var reasons []error
		for _, d := range dropped {
			reasons = append(reasons, d.reason)
		}
		return nil, fmt.Errorf("no video left that can be streamed: %w", errors.Join(reasons...))
	}
	if refuse || len(groupErrors) > 0 && !hasVideo(files) {
		// Obfuscated posts fail group by group for one reason, so each reason
		// is reported once.
		var causes []error
		seen := make(map[string]bool)
		for _, err := range groupErrors {
			if !seen[err.Error()] {
				seen[err.Error()] = true
				causes = append(causes, err)
			}
		}
		err := fmt.Errorf("%d of %d file groups failed: %w", len(groupErrors), len(fileGroups), errors.Join(causes...))
		if verdict := groupFailures.verdict(); verdict != nil {
			err = fmt.Errorf("%w: %w", verdict, err)
		}
		return nil, err
	}
	for _, d := range dropped {
		p.logger.Warn().Err(d.reason).Str("group", d.name).Msg("Left out files that cannot be streamed")
	}
	return files, nil
}

// hasVideo reports whether a video remains that is not just a sample or an
// extra. Process names a lone file after the release, so past this point a
// sample would pass for the video itself.
func hasVideo(files []storage.NZBFile) bool {
	cfg := config.Get()
	return slices.ContainsFunc(files, func(f storage.NZBFile) bool {
		return utils.IsMediaFile(f.Name) && !config.IsSample(f.Name) && cfg.IsFileAllowed(f.Name, f.Size) == nil
	})
}

func (p *NZBParser) processFileGroup(ctx context.Context, group *FileGroup, password string) ([]*storage.NZBFile, error) {
	if group.unusable != nil {
		return nil, group.unusable
	}
	if err := p.enrichGroupWithFileInfo(ctx, group); err != nil {
		return nil, err
	}
	switch group.Type {
	case storage.NZBFileTypeMedia:
		if err := group.checkArticles(); err != nil {
			return nil, err
		}
		file := p.processMediaFile(group, password)
		if file == nil {
			return nil, fmt.Errorf("media group has no usable file")
		}
		return []*storage.NZBFile{file}, nil
	case storage.NZBFileTypeRar, storage.NZBFileTypeSevenZip, storage.NZBFileTypeZip:
		if err := group.checkArticles(); err != nil {
			return nil, err
		}
		return p.processArchive(ctx, group, password)
	default:
		return nil, fmt.Errorf("file type %v: %w", group.Type, archive.ErrUnsupported)
	}
}

func (p *NZBParser) enrichGroupWithFileInfo(ctx context.Context, group *FileGroup) error {
	// Archive volumes go in volume order: the last volume is the short one,
	// and every volume without a header of its own is sized like the first.
	slices.SortFunc(group.Files, func(a, b manifest.File) int {
		return cmp.Or(
			cmp.Compare(volumeOrder(a.Filename), volumeOrder(b.Filename)),
			cmp.Compare(a.Number, b.Number),
			cmp.Compare(a.Filename, b.Filename),
		)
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
	lastFile := group.Files[len(group.Files)-1]

	// Every volume is sized like the reference unless its segment count
	// differs. Posters often split a shorter first volume, so such volumes
	// and the last one get their own header. So does a piece of a cut file that
	// could not be read before: its size has to be known. A file that has to be
	// exact is never sized like another one.
	fetch := []manifest.File{firstFile}
	for _, f := range group.Files {
		key := fileMetaKey(f)
		if key != fileMetaKey(firstFile) && (key == fileMetaKey(lastFile) || len(f.Segments) != len(firstFile.Segments) ||
			f.Exact || group.split && group.fileMeta[key].fileSize <= 0) {
			fetch = append(fetch, f)
		}
	}
	headers := make([]*nntp.YencMetadata, len(fetch))
	g, gctx := errgroup.WithContext(ctx)
	for i, f := range fetch {
		g.Go(func() error {
			data, err := fetchFileHeaderPrefix(gctx, p.source, f, metadataOnly)
			if err != nil {
				return fmt.Errorf("fetch header of %q: %w", f.Filename, err)
			}
			if data == nil {
				return fmt.Errorf("header of %q has no yEnc metadata", f.Filename)
			}
			headers[i] = data
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	for i, f := range fetch {
		p.recordFileMetadata(group, f, headers[i])
	}

	yencData := headers[0]
	if yencData.Name != "" && group.Type == storage.NZBFileTypeMedia {
		if cleanName := utils.RemoveInvalidChars(yencData.Name); cleanName != "" {
			group.ActualFilename = cleanName
		}
	}
	lastFileSize := yencData.Size
	if i := slices.IndexFunc(fetch, func(f manifest.File) bool { return fileMetaKey(f) == fileMetaKey(lastFile) }); i >= 0 {
		lastFileSize = headers[i].Size
	}
	group.metadata = &fileAnalysisResult{
		fileSize:     yencData.Size,
		lastFileSize: lastFileSize,
		segmentSize:  decodedPartSize(yencData),
		lastFileKey:  fileMetaKey(lastFile),
	}
	return nil
}

func (p *NZBParser) recordFileMetadata(group *FileGroup, file manifest.File, data *nntp.YencMetadata) {
	if group == nil || data == nil {
		return
	}
	segmentSize := decodedPartSize(data)
	key := fileMetaKey(file)
	if key != "" {
		if group.fileMeta == nil {
			group.fileMeta = make(map[string]filePartMeta)
		}
		meta := group.fileMeta[key]
		if data.Size > 0 {
			meta.fileSize = data.Size
		}
		if segmentSize > 0 {
			meta.segmentSize = segmentSize
		}
		if data.Part > 0 {
			meta.partNumber = data.Part
		}
		if data.Begin > 0 {
			meta.partBegin = data.Begin
		}
		group.fileMeta[key] = meta
	}
}

// Process regular media files
func (p *NZBParser) processMediaFile(group *FileGroup, password string) *storage.NZBFile {
	if len(group.Files) == 0 {
		return nil
	}

	slices.SortFunc(group.Files, func(a, b manifest.File) int {
		return cmp.Compare(a.Number, b.Number)
	})

	ext := filepath.Ext(group.ActualFilename)
	if i := slices.IndexFunc(group.Files, func(f manifest.File) bool { return filepath.Ext(f.Filename) != "" }); i >= 0 {
		ext = filepath.Ext(group.Files[i].Filename)
	}
	if ext == "" {
		return nil
	}

	name := group.BaseName + ext

	file := &storage.NZBFile{
		Name:     name,
		Groups:   slices.Sorted(maps.Keys(group.Groups)),
		Segments: []storage.NZBSegment{},
		Password: password,
		FileType: group.Type,
		Joined:   group.split,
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
		// getNZBSegments describes offsets within one raw posted file. A
		// logical media group can concatenate multiple posted files, so rebase
		// the logical output offsets for each appended file.
		for i := range segments {
			segments[i].StartOffset += currentOffset
			segments[i].EndOffset += currentOffset
		}
		file.Segments = append(file.Segments, segments...)
		currentOffset += totalSize
	}
	file.Size = currentOffset
	return file
}

func determineNZBName(filename string, meta map[string]string) string {
	// Try each name source in priority order and return the first that survives
	// invalid-char removal as a usable (non-collapsing) path component. A source
	// that cleans to nothing — ".nzb", "???.nzb", "***.nzb", "" — must NOT
	// shadow a usable meta fallback: an empty name makes DownloadPath() collapse
	// onto the category SavePath, which the deletion path would then wipe. When
	// no source is usable the caller substitutes the unique NZB ID.
	for _, candidate := range []string{
		strings.TrimSuffix(filename, filepath.Ext(filename)),
		meta["Name"],
		meta["title"],
	} {
		if cleaned := utils.RemoveInvalidChars(candidate); utils.IsUsableName(cleaned) {
			return cleaned
		}
	}
	return ""
}
