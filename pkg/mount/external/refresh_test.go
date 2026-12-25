package external

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// Changed contents need a refresh of the folder. Forgetting it leaves rclone with
// its cached file.
func TestRefreshContentsRefreshesEveryFolder(t *testing.T) {
	var calls []string
	var args map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.URL.Path)
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			t.Error(err)
		}
		_, _ = fmt.Fprint(w, `{"result":{"__all__/A":"OK","movies/A":"broken"}}`)
	}))
	defer server.Close()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().Mount.ExternalRclone.RCUrl = server.URL

	if _, err := NewManager(nil).RefreshContents([]string{"__all__/A", "movies/A"}); err == nil {
		t.Error("the folder that rclone could not read is not reported")
	}
	if len(calls) != 1 || calls[0] != "/vfs/refresh" || !maps.Equal(args, map[string]any{"dir1": "__all__/A", "dir2": "movies/A"}) {
		t.Errorf("calls %q with %v", calls, args)
	}
}
