package parser

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"path"
	"slices"
	"strings"

	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive/rar"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive/sevenzip"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive/zip"
)

// processArchive lists the archive held by a group's posted volumes and maps
// each streamable entry onto the articles that carry its bytes.
// The group's files must be in volume order, as enrichGroupWithFileInfo
// leaves them.
func (p *NZBParser) processArchive(ctx context.Context, group *FileGroup, password string) ([]*storage.NZBFile, error) {
	var segments []storage.NZBSegment
	vols := make([]archive.Volume, 0, len(group.Files))
	for i, file := range group.Files {
		size, fileSegments := getNZBSegments(i, file, group)
		if size == 0 {
			return nil, fmt.Errorf("archive volume %q has incomplete or inconsistent segments: %w", file.Filename, archive.ErrVolumes)
		}
		segments = append(segments, fileSegments...)
		vols = append(vols, archive.Volume{Name: file.Filename, Size: size})
	}
	layout, err := newSegmentLayout(segments)
	if err != nil {
		return nil, err
	}
	return p.listArchive(ctx, group, group.Type, layout, vols, password)
}

// listArchive lists the archive whose volumes lie end to end in layout. Stored
// entries that are themselves archive volumes are listed in turn, so a RAR
// set packed into a 7z yields the files of the RAR set. Videos and archives that
// cannot be streamed are left out and noted in group.dropped.
func (p *NZBParser) listArchive(ctx context.Context, group *FileGroup, kind storage.NZBFileType, layout *segmentLayout, vols []archive.Volume, password string) ([]*storage.NZBFile, error) {
	var list func(io.ReaderAt, []archive.Volume, string) ([]archive.Entry, error)
	switch kind {
	case storage.NZBFileTypeRar:
		list = rar.List
	case storage.NZBFileTypeSevenZip:
		list = sevenzip.List
	case storage.NZBFileTypeZip:
		list = zip.List
	default:
		return nil, fmt.Errorf("archive type %q: %w", kind, archive.ErrUnsupported)
	}
	entries, err := list(&articleReaderAt{ctx: ctx, source: p.source, layout: layout, workers: p.maxConcurrent}, vols, password)
	if errors.Is(err, archive.ErrFormat) && (len(vols) > 1 || isNumberedVolume(vols[0].Name)) {
		// A set that lacks a volume can look like this too.
		err = fmt.Errorf("%w: %w", archive.ErrVolumes, err)
	}
	if err != nil {
		return nil, fmt.Errorf("list %s archive: %w", kind, err)
	}
	groups := slices.Sorted(maps.Keys(group.Groups))

	type nestedVolume struct {
		name     string
		size     int64
		segments []storage.NZBSegment
	}
	type nestedSet struct {
		kind    storage.NZBFileType
		base    string
		volumes []nestedVolume
	}
	var nested []*nestedSet
	var files []*storage.NZBFile
	var compressed, locked int
	for _, entry := range entries {
		internal := NormalizeArchivePath(entry.Path)
		if internal == "" || entry.Size <= 0 {
			continue
		}
		if !entry.Streamable() {
			reason := "compressed"
			if entry.Stored {
				reason = "encrypted without a usable key"
				locked++
			} else {
				compressed++
			}
			if utils.IsMediaFile(internal) || isArchive(p.detectFileType(internal)) {
				group.dropped = append(group.dropped, fmt.Errorf("%q in %s archive is %s", internal, kind, reason))
			}
			continue
		}
		var segments []storage.NZBSegment
		var packed int64
		for _, r := range entry.Ranges {
			s, err := layout.slice(r.Offset, r.Length, packed)
			if err != nil {
				return nil, fmt.Errorf("map %q to articles: %w", internal, err)
			}
			segments = append(segments, s...)
			packed += r.Length
		}
		name := cmp.Or(utils.RemoveInvalidChars(path.Base(internal)), path.Base(internal))

		if t := p.detectFileType(name); !entry.Encrypted && isArchive(t) {
			base := p.getBaseFilename(name)
			i := slices.IndexFunc(nested, func(s *nestedSet) bool { return s.kind == t && s.base == base })
			if i < 0 {
				i = len(nested)
				nested = append(nested, &nestedSet{kind: t, base: base})
			}
			nested[i].volumes = append(nested[i].volumes, nestedVolume{name: name, size: packed, segments: segments})
			continue
		}

		file := &storage.NZBFile{
			Name:         name,
			InternalPath: internal,
			Groups:       groups,
			Segments:     segments,
			Password:     password,
			FileType:     kind,
			Size:         entry.Size,
			IsStored:     true,
			IsEncrypted:  entry.Encrypted,
		}
		if entry.AES != nil {
			file.EncryptionKey, file.EncryptionIV = entry.AES.Key, entry.AES.IV
		}
		files = append(files, file)
	}

	var nestedErrs []error
	for _, set := range nested {
		slices.SortStableFunc(set.volumes, func(a, b nestedVolume) int {
			return cmp.Compare(volumeOrder(a.name), volumeOrder(b.name))
		})
		var segments []storage.NZBSegment
		vols := make([]archive.Volume, len(set.volumes))
		for i, v := range set.volumes {
			segments = append(segments, v.segments...)
			vols[i] = archive.Volume{Name: v.name, Size: v.size}
		}
		inner, err := newSegmentLayout(segments)
		if err != nil {
			return nil, err
		}
		innerFiles, err := p.listArchive(ctx, group, set.kind, inner, vols, password)
		if err != nil {
			err = fmt.Errorf("nested archive %q: %w", set.base, err)
			if !isStructural(err) {
				return nil, err
			}
			nestedErrs = append(nestedErrs, err)
			continue
		}
		files = append(files, innerFiles...)
	}

	if len(files) == 0 && len(nestedErrs) > 0 {
		return nil, errors.Join(nestedErrs...)
	}
	group.dropped = append(group.dropped, nestedErrs...)
	if len(files) == 0 {
		var reasons []string
		if compressed > 0 {
			reasons = append(reasons, fmt.Sprintf("%d compressed", compressed))
		}
		if locked > 0 {
			reasons = append(reasons, fmt.Sprintf("%d encrypted without a usable key", locked))
		}
		if len(reasons) == 0 {
			return nil, fmt.Errorf("%s archive has %w", kind, errNoFiles)
		}
		return nil, fmt.Errorf("%s archive has %w: %s", kind, errNoStreamableFiles, strings.Join(reasons, ", "))
	}
	return files, nil
}

// isNumberedVolume reports whether the name is that of one volume of a set.
func isNumberedVolume(name string) bool {
	n := volumeOrder(name)
	return n > 0 && n < math.MaxInt-1
}

func isArchive(t storage.NZBFileType) bool {
	return t == storage.NZBFileTypeRar || t == storage.NZBFileTypeSevenZip || t == storage.NZBFileTypeZip
}

func NormalizeArchivePath(name string) string {
	trimmed := strings.TrimSpace(name)
	trimmed = strings.TrimLeft(trimmed, "./")
	if trimmed == "" {
		return ""
	}
	trimmed = strings.ReplaceAll(trimmed, "\\", "/")
	trimmed = path.Clean(trimmed)
	return strings.Trim(trimmed, "/")
}
