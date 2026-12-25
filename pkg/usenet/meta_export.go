package usenet

import "github.com/sirrobot01/decypharr/pkg/storage"

// DecodeMeta decodes a stored NZB meta blob (codec v2 or legacy protobuf)
// without touching any store. Read-only; used by offline diagnostics such as
// cmd/parser-compare.
func DecodeMeta(data []byte) (*storage.NZB, error) {
	return decodeNZB(data)
}
