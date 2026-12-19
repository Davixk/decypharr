package rar

import (
	"io"
	"net/http"
)

// File represents a file entry in a RAR archive
type File struct {
	Path           string
	Size           int64
	CompressedSize int64
	Method         byte
	CRC            uint32
	IsDirectory    bool
	DataOffset     int64
	NextOffset     int64

	// Encrypted, SplitBefore and SplitAfter come from the RAR4 file header
	// flags. Each one means the bytes at ByteRange are NOT the file's content,
	// so a ByteRange for such an entry must never be served. See Streamable.
	Encrypted   bool
	SplitBefore bool
	SplitAfter  bool
}

// HttpFile represents a RAR file accessible over HTTP
type HttpFile struct {
	URL        string
	Position   int64
	client     *http.Client
	FileSize   int64
	MaxRetries int
}

// Reader reads RAR3 format archives
type Reader struct {
	File         io.ReaderAt
	ChunkSize    int
	Marker       int64
	HeaderEndPos int64 // Position after the archive header
	Files        []*File
}
