package usenet

import (
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
)

// TestMain starts the cached clock, as production does. The idle eviction of
// open files measures from it.
func TestMain(m *testing.M) {
	utils.StartGlobalCachedTime()
	code := m.Run()
	utils.StopGlobalCachedTime()
	os.Exit(code)
}
