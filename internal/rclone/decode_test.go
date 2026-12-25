package rclone

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

func TestTruncatedReplyIsAnError(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	for _, test := range []struct {
		body    string
		wantErr bool
	}{
		{body: `{"version":"v1.70"}`},
		{body: ""},
		{body: `{"version":"v1.70"`, wantErr: true},
		{body: `{"version":"v1.`, wantErr: true},
		{body: `{`, wantErr: true},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, test.body)
		}))
		version, err := NewClient(server.URL, "", "", zerolog.Nop()).GetVersion(context.Background())
		server.Close()
		if (err != nil) != test.wantErr {
			t.Errorf("reply %q: version = %+v, error = %v, want error %v", test.body, version, err, test.wantErr)
		}
	}
}
