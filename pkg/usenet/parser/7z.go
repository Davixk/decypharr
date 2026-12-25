package parser

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/javi11/sevenzip"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/fs"
	"github.com/sirrobot01/decypharr/pkg/usenet/types"
)

// archiveReader reads the posted volumes of an archive laid end to end, and
// remembers the first failed fetch. The readers above it may take that for a
// broken archive, or for the end of the data: a dropped connection wraps io.EOF.
type archiveReader struct {
	fs.PrefetchableReaderAt
	size    int64
	close   func()
	failure atomic.Pointer[error]
}

func newArchiveReader(ctx context.Context, manager *nntp.Client, maxConcurrent int, baseSegments []storage.NZBSegment, logger zerolog.Logger) (*archiveReader, error) {
	// The segments carry offsets within their own volume.
	segments := slices.Clone(baseSegments)
	var size int64
	for i := range segments {
		segments[i].StartOffset = size
		size += segments[i].Bytes
		segments[i].EndOffset = size - 1
	}
	volume := &types.Volume{Name: "archive", Size: size, Segments: segments}
	usenetFS, err := fs.NewFS(ctx, manager, maxConcurrent, 0, []*types.Volume{volume}, logger) // 0 prefetch for parsing
	if err != nil {
		return nil, fmt.Errorf("failed to create usenet FS: %w", err)
	}
	readerAt, _, cleanup, err := usenetFS.CreateReaderAtForVolume(volume)
	if err != nil {
		return nil, err
	}
	return &archiveReader{PrefetchableReaderAt: readerAt, size: size, close: cleanup}, nil
}

func (r *archiveReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.PrefetchableReaderAt.ReadAt(p, off)
	if err != nil && err != io.EOF {
		r.failure.CompareAndSwap(nil, &err)
	}
	return n, err
}

// FetchErr returns the first failed fetch, or nil.
func (r *archiveReader) FetchErr() error {
	if err := r.failure.Load(); err != nil {
		return *err
	}
	return nil
}

// embeddedRarReader reads a RAR volume that is itself stored in an archive.
type embeddedRarReader struct {
	*io.SectionReader
	archive *archiveReader
}

func (r *embeddedRarReader) FetchErr() error { return r.archive.FetchErr() }

func (r *embeddedRarReader) Position() int64 {
	position, _ := r.Seek(0, io.SeekCurrent)
	return position
}

func (r *embeddedRarReader) Skip(n int64) error {
	if n > r.Size()-r.Position() {
		return io.EOF
	}
	_, err := r.Seek(n, io.SeekCurrent)
	return err
}

func (r *embeddedRarReader) AbsoluteToVolumeOffset(absolutePos int64) (int, int64) {
	return 0, absolutePos
}

// SevenZParser parses 7z archives from NNTP segments
type SevenZParser struct {
	manager       *nntp.Client
	maxConcurrent int
	logger        zerolog.Logger
	rarParser     *RARParser
}

// NewSevenZParser creates a new 7z parser
func NewSevenZParser(manager *nntp.Client, maxConcurrent int, logger zerolog.Logger) *SevenZParser {
	return &SevenZParser{
		manager:       manager,
		maxConcurrent: maxConcurrent,
		logger:        logger.With().Str("component", "7z_parser").Logger(),
		rarParser:     NewRARParser(manager, maxConcurrent, logger.With().Str("component", "rar_parser_embedded").Logger()),
	}
}

func (p *SevenZParser) Process(ctx context.Context, group *FileGroup, password string) ([]*storage.NZBFile, error) {
	sort.Slice(group.Files, func(i, j int) bool {
		return group.Files[i].Filename < group.Files[j].Filename
	})

	volumes, err := buildArchiveVolumeDescriptors(group)
	if err != nil {
		return nil, err
	}
	if len(volumes) == 0 {
		return nil, fmt.Errorf("no volumes built from group")
	}

	baseSegments, volumeInfos, _ := buildBaseSegments(group)
	if len(baseSegments) == 0 {
		return nil, fmt.Errorf("no base segments built from group")
	}

	readerAt, err := newArchiveReader(ctx, p.manager, p.maxConcurrent, baseSegments, p.logger)
	if err != nil {
		return nil, err
	}
	defer readerAt.close()

	fileList, err := listSevenZip(readerAt, password)
	if fetchErr := readerAt.FetchErr(); fetchErr != nil {
		return nil, fmt.Errorf("failed to read 7z archive: %w", fetchErr)
	}
	if err != nil {
		var readErr *sevenzip.ReadError
		if len(volumes) > 1 && !(errors.As(err, &readErr) && readErr.Encrypted) {
			// The headers are at the end, where a set lacks its last volume.
			err = fmt.Errorf("%w: %w", errArchiveIncomplete, err)
		}
		return nil, err
	}

	// Separate RAR files from non-RAR files
	var rarFiles []sevenzip.FileInfo
	var nonRARFiles []sevenzip.FileInfo

	for _, file := range fileList {
		if isRARFile(file.Name) {
			rarFiles = append(rarFiles, file)
		} else {
			nonRARFiles = append(nonRARFiles, file)
		}
	}

	var files []*storage.NZBFile

	// Parse RAR files by reading their headers directly from readerAt
	if len(rarFiles) > 0 {
		rarNZBFiles, err := p.processRARFilesFromPositions(rarFiles, group, readerAt, baseSegments, volumeInfos, password)
		if fetchErr := readerAt.FetchErr(); fetchErr != nil {
			return nil, fmt.Errorf("failed to read RAR files from 7z: %w", fetchErr)
		}
		if errors.Is(err, errArchiveIncomplete) {
			return nil, fmt.Errorf("failed to process RAR files from 7z: %w", err)
		}
		if err != nil {
			p.logger.Warn().
				Err(err).
				Msg("Failed to process RAR files from 7z, continuing with non-RAR files")
		} else {
			files = append(files, rarNZBFiles...)
		}
	}

	// Parse non-RAR files as regular files
	for _, file := range nonRARFiles {
		internal := NormalizeArchivePath(file.Name)
		if internal == "" {
			continue
		}

		name := utils.RemoveInvalidChars(filepath.Base(internal))
		if name == "" {
			name = path.Base(internal)
		}

		if file.Compressed {
			// Its bytes are not in the articles, so no segment map can serve it.
			p.logger.Warn().Str("file", internal).Msg("Skipping compressed file in 7z archive")
			continue
		}

		// Slice segments for this file's byte range using offset from sevenzip
		segments, err := sliceSegmentsForRangeSimple(baseSegments, file.Offset, int64(file.Size))
		if err != nil {
			return nil, fmt.Errorf("map %q to articles: %w", internal, err)
		}
		if _, err := storedFileSize(internal, int64(file.Size), segments); err != nil {
			return nil, err
		}

		files = append(files, &storage.NZBFile{
			Name:         name,
			InternalPath: internal,
			Size:         int64(file.Size),
			IsStored:     true,
			Groups:       getGroupsList(group.Groups),
			Segments:     segments,
			Password:     password,
			FileType:     storage.NZBFileTypeSevenZip,
		})
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no stored files found in 7z archive")
	}

	p.logger.Info().
		Int("total_extracted", len(files)).
		Msg("7z archive processing complete")

	return files, nil
}

func listSevenZip(readerAt *archiveReader, password string) ([]sevenzip.FileInfo, error) {
	reader, err := sevenzip.NewReaderWithPassword(readerAt, readerAt.size, password)
	if err != nil {
		return nil, fmt.Errorf("failed to open sevenzip reader: %w", err)
	}
	fileList, err := reader.ListFilesWithOffsets()
	if err != nil {
		return nil, fmt.Errorf("failed to list files with offsets: %w", err)
	}
	return fileList, nil
}

// processRARFilesFromPositions creates volume descriptors for RAR files based on their positions
// within the 7z archive and passes them to the RAR parser
func (p *SevenZParser) processRARFilesFromPositions(
	rarFiles []sevenzip.FileInfo,
	group *FileGroup,
	readerAt *archiveReader,
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
	password string,
) ([]*storage.NZBFile, error) {
	if len(rarFiles) == 0 {
		return nil, nil
	}

	// The files lie in any order within the 7z, often with .rar after .r00.
	sort.Slice(rarFiles, func(i, j int) bool {
		oi, oj := getRARVolumeOrder(rarFiles[i].Name), getRARVolumeOrder(rarFiles[j].Name)
		if oi != oj {
			return oi < oj
		}
		return rarFiles[i].Offset < rarFiles[j].Offset
	})

	rarVolumes := make([]rarVolume, len(rarFiles))
	for i, file := range rarFiles {
		if file.Compressed {
			return nil, fmt.Errorf("RAR volume %q is compressed within the 7z; cannot stream", file.Name)
		}
		rarVolumes[i] = rarVolume{
			name:   filepath.Base(file.Name),
			size:   int64(file.Size),
			stream: &embeddedRarReader{SectionReader: io.NewSectionReader(readerAt, file.Offset, int64(file.Size)), archive: readerAt},
		}
	}
	archiveInfo, err := p.rarParser.parseVolumes(rarVolumes, password)
	if err != nil {
		return nil, err
	}

	// Build NZBFile list
	var files []*storage.NZBFile
	for _, rarEntry := range archiveInfo.Files {
		if !rarEntry.hasData() {
			continue
		}

		// Only support stored RAR files for streaming
		if !rarEntry.IsStored {
			continue
		}

		filename := utils.RemoveInvalidChars(filepath.Base(rarEntry.Name))
		if filename == "" {
			filename = path.Base(rarEntry.Name)
		}

		// get segments for this file by processing all its volume parts
		fileSegments, err := p.buildSegmentsForRARFile(rarEntry, rarFiles, baseSegments, volumeInfos)
		if err != nil {
			return nil, err
		}
		size, err := storedFileSize(rarEntry.Name, rarEntry.UncompressedSize, fileSegments)
		if err != nil {
			return nil, err
		}

		p.logger.Debug().
			Str("file", rarEntry.Name).
			Int("segment_count", len(fileSegments)).
			Int64("file_size", size).
			Msg("Built segments for RAR file in 7z")

		files = append(files, &storage.NZBFile{
			Name:         filename,
			InternalPath: rarEntry.Name,
			Size:         size,
			IsStored:     true,
			Segments:     fileSegments,
			Groups:       getGroupsList(group.Groups),
			Password:     password,
			FileType:     storage.NZBFileTypeRar,
		})
	}

	return files, nil
}

// buildSegmentsForRARFile builds the segment list for a file across all RAR volume parts
func (p *SevenZParser) buildSegmentsForRARFile(
	rarEntry *RARFileEntry,
	rarFiles []sevenzip.FileInfo,
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
) ([]storage.NZBSegment, error) {
	if len(rarEntry.VolumeParts) == 0 {
		return nil, fmt.Errorf("no volume parts for file %s", rarEntry.Name)
	}

	var fileSegments []storage.NZBSegment
	var currentFileOffset int64 // Offset within the final extracted file

	// Parse each volume part of this file
	for partIdx, part := range rarEntry.VolumeParts {
		if part.PackedSize <= 0 {
			continue
		}

		rarFile := rarFiles[part.PartNumber]
		if part.DataOffset+part.PackedSize > int64(rarFile.Size) {
			return nil, fmt.Errorf("%w: %q ends after its volume %q", errArchiveIncomplete, rarEntry.Name, rarFile.Name)
		}

		// The file data starts at: RAR volume (in 7z) + part.DataOffset (in RAR volume)
		absoluteDataOffset := rarFile.Offset + part.DataOffset

		// Slice segments from the base 7z segments for this part's data range
		partSegments, err := sliceSegmentsForRange(
			baseSegments,
			volumeInfos,
			absoluteDataOffset,
			part.PackedSize,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to slice segments for part %d of %s: %w", partIdx, rarEntry.Name, err)
		}

		// Assign output-file positions cumulatively across parts (same
		// pattern as RARParser.buildSegmentsForFile), then append.
		for i := range partSegments {
			partSegments[i].StartOffset = currentFileOffset
			partSegments[i].EndOffset = currentFileOffset + partSegments[i].Bytes - 1
			currentFileOffset += partSegments[i].Bytes
		}
		fileSegments = append(fileSegments, partSegments...)
	}

	return fileSegments, nil
}

// sliceSegmentsForRange extracts segments covering [offset, offset+length) within the 7z archive
func sliceSegmentsForRange(
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
	offset int64,
	length int64,
) ([]storage.NZBSegment, error) {
	if length <= 0 {
		return nil, nil
	}
	if offset < 0 {
		return nil, fmt.Errorf("negative offset: %d", offset)
	}

	targetStart := offset
	targetEnd := offset + length - 1

	// Build cumulative offset map for volumes
	var absPos int64
	volumeOffsets := make([]struct {
		startOffset int64
		endOffset   int64
		info        storage.ArchiveVolumeInfo
	}, len(volumeInfos))

	for i, info := range volumeInfos {
		volumeOffsets[i].startOffset = absPos
		volumeOffsets[i].endOffset = absPos + info.Size
		volumeOffsets[i].info = info
		absPos += info.Size
	}

	var result []storage.NZBSegment

	// Parse each volume
	for _, volOffset := range volumeOffsets {
		// Check if this volume overlaps with target range
		if volOffset.endOffset <= targetStart || volOffset.startOffset > targetEnd {
			continue
		}

		// get segments for this volume
		segStart := volOffset.info.SegmentStart
		segEnd := volOffset.info.SegmentEnd

		if segStart < 0 || segEnd > len(baseSegments) || segStart >= segEnd {
			continue
		}

		// Parse each segment in this volume
		segAbsPos := volOffset.startOffset
		for idx := segStart; idx < segEnd; idx++ {
			seg := baseSegments[idx]
			segSize := seg.Bytes

			segAbsStart := segAbsPos
			segAbsEnd := segAbsPos + segSize - 1

			// Check if segment overlaps with target range
			if segAbsEnd < targetStart {
				segAbsPos += segSize
				continue
			}
			if segAbsStart > targetEnd {
				break
			}

			// Calculate overlap
			overlapStart := max(segAbsStart, targetStart)

			overlapEnd := min(segAbsEnd, targetEnd)

			// relStart = where to start reading within this NNTP segment's
			// decoded data (goes in SegmentDataStart, matching the other
			// slicers — sliceSegmentsForRangeSimple and
			// buildSegmentsForVolumePart). StartOffset/EndOffset are output-
			// file positions and are assigned by the caller once all parts of
			// the file have been collected.
			relStart := overlapStart - segAbsStart

			slicedSeg := storage.NZBSegment{
				Number:           seg.Number,
				MessageID:        seg.MessageID,
				Bytes:            overlapEnd - overlapStart + 1,
				SegmentDataStart: relStart,
				Group:            seg.Group,
			}

			result = append(result, slicedSeg)

			if overlapEnd == targetEnd {
				// We've covered the entire range
				return result, nil
			}

			segAbsPos += segSize
		}
	}

	return result, nil
}

// isRARFile checks if a filename is a RAR file
func isRARFile(filename string) bool {
	lower := strings.ToLower(filename)
	return strings.HasSuffix(lower, ".rar") ||
		strings.HasSuffix(lower, ".r00") ||
		strings.HasSuffix(lower, ".r01") ||
		strings.HasSuffix(lower, ".r02") ||
		strings.HasSuffix(lower, ".r03") ||
		strings.HasSuffix(lower, ".r04") ||
		strings.HasSuffix(lower, ".r05") ||
		strings.HasSuffix(lower, ".r06") ||
		strings.HasSuffix(lower, ".r07") ||
		strings.HasSuffix(lower, ".r08") ||
		strings.HasSuffix(lower, ".r09") ||
		(len(lower) > 3 && lower[len(lower)-4] == '.' && lower[len(lower)-3] == 'r' &&
			lower[len(lower)-2] >= '0' && lower[len(lower)-2] <= '9' &&
			lower[len(lower)-1] >= '0' && lower[len(lower)-1] <= '9')
}
