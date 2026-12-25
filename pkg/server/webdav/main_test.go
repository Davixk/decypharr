package webdav

import (
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
)

// The NNTP client takes its deadlines from the cached clock that main starts.
func TestMain(m *testing.M) {
	utils.StartGlobalCachedTime()
	code := m.Run()
	utils.StopGlobalCachedTime()
	os.Exit(code)
}
