package rclone

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

func TestRefreshDirs(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	for _, tc := range []struct{ name, answer, want string }{
		{"all read", `{"result":{"__all__/A":"OK","nzbs/A":"OK"}}`, ""},
		{"one unknown to rclone", `{"result":{"__all__/A":"OK","nzbs/A":"file does not exist"}}`, ""},
		{"one failed", `{"result":{"__all__/A":"OK","nzbs/A":"couldn't list files: 503"}}`, "nzbs/A: couldn't list files: 503"},
		{"one left out", `{"result":{"__all__/A":"OK"}}`, "whether it refreshed nzbs/A"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			var args map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				calls = append(calls, r.URL.Path)
				if err := json.Unmarshal(body, &args); err != nil {
					t.Error(err)
				}
				_, _ = fmt.Fprint(w, tc.answer)
			}))
			defer server.Close()
			err := NewClient(server.URL, "", "", zerolog.Nop()).RefreshDirs(context.Background(), []string{"__all__/A", "nzbs/A"}, "")
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("err = %v, want %q", err, tc.want)
			}
			// Nothing asks for a recursive refresh, and rclone gets every folder at once.
			if len(calls) != 1 || calls[0] != "/vfs/refresh" || !maps.Equal(args, map[string]any{"dir1": "__all__/A", "dir2": "nzbs/A"}) {
				t.Errorf("calls %q with %v", calls, args)
			}
		})
	}
}
