package storage

import (
	"strconv"
	"strings"
	"time"
)

type NZBFileType string

const (
	NZBFileTypeMedia    NZBFileType = "media"   // Media files (.mkv, .mp4, .avi, .mp3, etc.)
	NZBFileTypeRar      NZBFileType = "rar"     // RAR archives (.rar, .r00, .r01, etc.)
	NZBFileTypeSevenZip NZBFileType = "7z"      // 7z archives (.7z, .001, .002, etc.)
	NZBFileTypeZip      NZBFileType = "zip"     // ZIP archives (.zip, .z01, .z02, etc.)
	NZBFileTypePar2     NZBFileType = "par2"    // PAR2 files (.par2)
	NZBFileTypeIgnore   NZBFileType = "ignore"  // Files to ignore (.nfo, .txt,par2 etc.)
	NZBFileTypeUnknown  NZBFileType = "unknown" // Unknown file type
)

// NZB represents a torrent-like structure for NZB files
type NZB struct {
	ID string `json:"id" msgpack:"id"`
	// Generation is an opaque lifecycle token. It changes whenever metadata for
	// the same ID is replaced, allowing long-running parsers and streams to
	// prove that they still own the durable NZB they started with.
	Generation     string    `json:"generation,omitempty" msgpack:"generation,omitempty"`
	Name           string    `json:"name" msgpack:"name"`
	Title          string    `json:"title,omitempty" msgpack:"title,omitempty"`
	Path           string    `json:"path,omitempty" msgpack:"path,omitempty"`
	TotalSize      int64     `json:"total_size" msgpack:"total_size"`
	DatePosted     time.Time `json:"date_posted" msgpack:"date_posted"`
	Category       string    `json:"category" msgpack:"category"`
	Groups         []string  `json:"groups" msgpack:"groups"`
	Files          []NZBFile `json:"logical_files" msgpack:"logical_files"`
	Downloaded     bool      `json:"downloaded" msgpack:"downloaded"`
	AddedOn        time.Time `json:"added_on" msgpack:"added_on"`
	LastActivity   time.Time `json:"last_activity" msgpack:"last_activity"`
	Status         string    `json:"status" msgpack:"status"`
	Progress       float64   `json:"progress" msgpack:"progress"`
	Percentage     float64   `json:"percentage" msgpack:"percentage"`
	SizeDownloaded int64     `json:"size_downloaded" msgpack:"size_downloaded"`
	ETA            int64     `json:"eta" msgpack:"eta"`
	Speed          int64     `json:"speed" msgpack:"speed"`
	CompletedOn    time.Time `json:"completed_on" msgpack:"completed_on"`
	IsBad          bool      `json:"is_bad" msgpack:"is_bad"`
	Storage        string    `json:"storage" msgpack:"storage"`
	FailMessage    string    `json:"fail_message,omitempty" msgpack:"fail_message,omitempty"`
	Password       string    `json:"password,omitempty" msgpack:"password,omitempty"`
}

// NZBFile represents a grouped file with its Segments
type NZBFile struct {
	NzbID         string       `json:"nzo_id" msgpack:"nzo_id"`
	Name          string       `json:"name" msgpack:"name"`
	InternalPath  string       `json:"internal_path,omitempty" msgpack:"internal_path,omitempty"` // Path within archive (for archived files)
	Size          int64        `json:"size" msgpack:"size"`
	StartOffset   int64        `json:"start_offset" msgpack:"start_offset"`
	Segments      []NZBSegment `json:"segments" msgpack:"segments"`
	Groups        []string     `json:"groups" msgpack:"groups"`
	FileType      NZBFileType  `json:"archive_type,omitempty" msgpack:"archive_type,omitempty"` // Type of the file (media, rar, 7z, zip, par2, ignore, unknown)
	Password      string       `json:"password,omitempty" msgpack:"password,omitempty"`
	IsDeleted     bool         `json:"is_deleted" msgpack:"is_deleted"`
	IsStored      bool         `json:"is_stored,omitempty" msgpack:"is_stored,omitempty"`           // True if stored without compression (seekable)
	SegmentSize   int64        `json:"segment_size,omitempty" msgpack:"segment_size,omitempty"`     // Size of each segment in bytes, if applicable
	EncryptionKey []byte       `json:"encryption_key,omitempty" msgpack:"encryption_key,omitempty"` // AES-256 key for encrypted files (32 bytes)
	EncryptionIV  []byte       `json:"encryption_iv,omitempty" msgpack:"encryption_iv,omitempty"`   // AES IV for encrypted files (16 bytes, from file extra area)
	IsEncrypted   bool         `json:"is_encrypted,omitempty" msgpack:"is_encrypted,omitempty"`     // True if file data is encrypted
}

// fileIDSeparator joins name and index in an index-based FileID. NUL cannot
// occur in a file name, so such an ID never collides with a real one.
const fileIDSeparator = "\x00"

// FileID returns the identity of Files[i] within this NZB.
//
// Name alone is not one: an archive with "a/x.ifo" and "b/x.ifo" yields two
// files named "x.ifo". The ID is the name while that is unique, else the
// InternalPath when that singles the file out, else name plus index. File order
// is durable, and replacing the metadata changes its generation, so an index is
// stable for as long as the ID is meaningful. Resolve one with ResolveFile.
func (nzb *NZB) FileID(i int) string {
	file := &nzb.Files[i]
	nameIsUnique, pathIsUnique := true, file.InternalPath != ""
	for j := range nzb.Files {
		if j != i && nzb.Files[j].Name == file.Name {
			nameIsUnique = false
		}
		if (j != i && nzb.Files[j].InternalPath == file.InternalPath) || nzb.Files[j].Name == file.InternalPath {
			pathIsUnique = false
		}
	}
	switch {
	case nameIsUnique:
		return file.Name
	case pathIsUnique:
		return file.InternalPath
	default:
		return file.Name + fileIDSeparator + strconv.Itoa(i)
	}
}

// ResolveFile returns the index of the one file ref designates, or -1.
//
// ref is a FileID, an unambiguous InternalPath, or a bare name. A bare name
// shared by several files means the first LIVE one, and the first one when all
// are deleted: a name is only dead once nothing carrying it can be served.
// Every size, read, probe and failure mark resolves through here, so they
// cannot disagree about which of two namesakes a name stands for.
//
// A deleted mark belongs to exactly the record that carries it, including marks
// written before file identities existed: those were always recorded against the
// same first name match whose articles had just been read.
func (nzb *NZB) ResolveFile(ref string) int {
	first := -1
	for i := range nzb.Files {
		if nzb.Files[i].Name != ref {
			continue
		}
		if !nzb.Files[i].IsDeleted {
			return i
		}
		if first < 0 {
			first = i
		}
	}
	if first >= 0 || ref == "" {
		return first
	}
	if name, index, ok := strings.Cut(ref, fileIDSeparator); ok {
		i, err := strconv.Atoi(index)
		if err != nil || i < 0 || i >= len(nzb.Files) || nzb.Files[i].Name != name {
			return -1
		}
		return i
	}
	for i := range nzb.Files {
		if nzb.Files[i].InternalPath != ref {
			continue
		}
		if first >= 0 {
			return -1 // the path is repeated across archives; it names no single file
		}
		first = i
	}
	return first
}

func (nzb *NZB) GetFiles() []NZBFile {
	files := make([]NZBFile, 0, len(nzb.Files))
	for _, file := range nzb.Files {
		if !file.IsDeleted {
			files = append(files, file)
		}
	}
	return files[:len(files):len(files)] // Return a slice to avoid aliasing
}

// NZBSegment represents a segment with all necessary download info
type NZBSegment struct {
	Number           int    `json:"number" msgpack:"number"`
	MessageID        string `json:"message_id" msgpack:"message_id"`
	Bytes            int64  `json:"bytes" msgpack:"bytes"`                           // Size of data to read from this segment
	StartOffset      int64  `json:"start_offset" msgpack:"start_offset"`             // Position in the OUTPUT file where this segment's data goes
	EndOffset        int64  `json:"end_offset" msgpack:"end_offset"`                 // End position in the OUTPUT file
	Group            string `json:"group"`                                           // Newsgroup
	SegmentDataStart int64  `json:"segment_data_start" msgpack:"segment_data_start"` // Offset within the decoded NNTP segment where reading should begin (for sliced reads)
}

// ArchiveVolumeInfo holds metadata about archive volumes (internal parser use only)
type ArchiveVolumeInfo struct {
	Name         string
	Size         int64
	SegmentStart int
	SegmentEnd   int
}

// ExtractedFileInfo contains metadata for an extracted file from an archive
type ExtractedFileInfo struct {
	FileName     string
	InternalPath string
	FileSize     int64
	DataOffset   int64 // Offset within the archive where file data starts
	IsStored     bool
	Segments     []NZBSegment
}
