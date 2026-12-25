//go:build !cgo

package yenc

import "errors"

// ErrNoBinaryData mirrors rapidyenc.ErrDataMissing for builds without CGO.
//
// The pure-Go decoder raises it for a dot-terminated article that carried no
// "=ybegin" header, so both build modes reach the same verdict.
var ErrNoBinaryData = errors.New("no binary data")

// IsNoBinaryData reports whether err is (or wraps) the no-payload verdict.
func IsNoBinaryData(err error) bool {
	return err != nil && errors.Is(err, ErrNoBinaryData)
}
