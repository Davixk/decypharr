package storage

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/utils"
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
	EncryptionKey []byte       `json:"encryption_key,omitempty" msgpack:"encryption_key,omitempty"` // AES key: 16 bytes for RAR4, 32 for RAR5 and 7z
	EncryptionIV  []byte       `json:"encryption_iv,omitempty" msgpack:"encryption_iv,omitempty"`   // AES IV for encrypted files (16 bytes, from file extra area)
	IsEncrypted   bool         `json:"is_encrypted,omitempty" msgpack:"is_encrypted,omitempty"`     // True if file data is encrypted
	Joined        bool         `json:"-" msgpack:"-"`                                               // Joined from the pieces of a cut file. Only set by the parser, for the import
	// FailedArticles is the evidence behind IsDeleted: the articles whose BODY no
	// provider had. Empty on a mark written before this was recorded.
	FailedArticles []NZBFailedArticle `json:"failed_articles,omitempty" msgpack:"failed_articles,omitempty"`
}

// NZBFailedArticle is one article a read found permanently missing.
type NZBFailedArticle struct {
	MessageID string `json:"message_id" msgpack:"message_id"`
	Segment   int    `json:"segment" msgpack:"segment"` // index into NZBFile.Segments
}

// maxFileIDBytes is the longest name a filesystem accepts for one file.
const maxFileIDBytes = 255

// FileIDs returns the identity of every file within this NZB, by index. It is
// also the key of the file's row in the entry, and so its name on the mount.
//
// Name alone is not one: an archive with "a/x.ifo" and "b/x.ifo" yields two
// files named "x.ifo". The ID is the name while that is unique, else the path
// inside the archive written as one name ("a - x.ifo"), else the name with the
// file's position ("x (2).ifo"). The ID of a namesake never equals the Name of
// any file, so ResolveFile can tell the two apart.
func (nzb *NZB) FileIDs() []string {
	names := make(map[string]int, len(nzb.Files))
	for i := range nzb.Files {
		names[nzb.Files[i].Name]++
	}
	ids := make([]string, len(nzb.Files))
	paths := make(map[string]int)
	for i := range nzb.Files {
		file := &nzb.Files[i]
		if names[file.Name] == 1 {
			ids[i] = file.Name
		} else if ids[i] = flattenInternalPath(file); ids[i] != "" {
			paths[ids[i]]++
		}
	}
	taken := func(id string) bool { return names[id] > 0 || paths[id] > 0 }
	for i := range nzb.Files {
		name := nzb.Files[i].Name
		if names[name] == 1 || (paths[ids[i]] == 1 && names[ids[i]] == 0) {
			continue
		}
		number := i + 1
		for ids[i] = numberedName(name, number); taken(ids[i]); ids[i] = numberedName(name, number) {
			number += len(nzb.Files)
		}
		paths[ids[i]]++
	}
	return ids
}

// flattenInternalPath writes a file's path inside its archive as a single name,
// or returns "" when that does not make a usable one.
func flattenInternalPath(file *NZBFile) string {
	var parts []string
	for _, part := range strings.FieldsFunc(file.InternalPath, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part = strings.TrimSpace(utils.RemoveInvalidChars(part)); part != "" && part != "." && part != ".." {
			parts = append(parts, part)
		}
	}
	flat := strings.Join(parts, " - ")
	// Players and arrs go by the extension, and an obfuscated path may lack it.
	if len(flat) > maxFileIDBytes || !strings.EqualFold(path.Ext(flat), path.Ext(file.Name)) {
		return ""
	}
	return flat
}

func numberedName(name string, number int) string {
	ext := path.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	suffix := fmt.Sprintf(" (%d)%s", number, ext)
	if room := max(maxFileIDBytes-len(suffix), 0); len(stem) > room {
		stem = strings.ToValidUTF8(stem[:room], "")
	}
	return stem + suffix
}

// ResolveFile returns the index of the one file ref designates, or -1.
//
// ref is one of FileIDs, or a bare name. A bare name shared by several files
// always means the FIRST one, live or dead. Entries written before file
// identities existed hold one row for the shared name, and that is the file it
// has always served: moving on to a live namesake would put other bytes under
// the same path.
func (nzb *NZB) ResolveFile(ref string) int {
	for i := range nzb.Files {
		if nzb.Files[i].Name == ref {
			return i
		}
	}
	return slices.Index(nzb.FileIDs(), ref)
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
