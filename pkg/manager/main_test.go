package manager

import (
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
)

// TestMain starts the global cached-time updater for the whole package, exactly
// as production does (cmd/decypharr/main.go). Without it, utils.Now() and
// utils.NowUnix() stay frozen at package-init time, so entry timestamps and
// stream ages never advance.
func TestMain(m *testing.M) {
	utils.StartGlobalCachedTime()
	code := m.Run()
	utils.StopGlobalCachedTime()
	os.Exit(code)
}
