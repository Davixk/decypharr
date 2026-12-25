package webdav

import (
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/manager"
)

// RFC 4918 defines getlastmodified as an rfc1123-date. The listed directory and
// its children are formatted at separate sites.
func TestConvertToXMLUsesHTTPDate(t *testing.T) {
	sb := convertToXML("/", &manager.FileInfo{}, []manager.FileInfo{{}})
	want := "<d:getlastmodified>Mon, 01 Jan 0001 00:00:00 GMT</d:getlastmodified>"
	if got := sb.String(); strings.Count(got, want) != 2 {
		t.Fatalf("PROPFIND body = %s, want %s for the directory and its child", got, want)
	}
}
