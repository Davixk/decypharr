package usenet

import (
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
)

// TestMain starts the cached clock, as production and the internal/nntp tests
// do. The NNTP client takes its deadlines from it. Without the updater it stays
// at the start of the process, and every connection made some seconds later
// times out at once.
func TestMain(m *testing.M) {
	utils.StartGlobalCachedTime()
	code := m.Run()
	utils.StopGlobalCachedTime()
	os.Exit(code)
}
