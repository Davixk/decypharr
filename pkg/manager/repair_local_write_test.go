package manager

import (
	"context"
	"syscall"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
)

type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

// The sweep reads real bytes. When our own disk has no room for them, that is no
// verdict about the file.
func TestFullDiskLeavesTheSweepWithoutAVerdict(t *testing.T) {
	_, r, _ := newNZBProbeFixture(t)
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	server.AddArticle("<part@test>", nntpd.Encode(nntpd.Pattern(0, 1000), "movie.mkv", 1, 1000, 0))
	host, port := server.Addr()
	client, err := nntp.NewClient(&config.Config{Usenet: config.Usenet{
		Providers: []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 1}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	var readErr error
	res := r.verifyPayload(t.Context(), fileResult{name: "movie.mkv"}, "usenet", func(ctx context.Context) (int64, error) {
		readErr = client.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			_, err := conn.StreamBody("<part@test>", fullDisk{})
			return err
		})
		return 0, readErr
	})
	if !nntp.IsLocalWriteError(readErr) {
		t.Fatalf("the read failed with %v, want a local write error", readErr)
	}
	if res.broken || res.healthy || res.reason != "usenet_payload_indeterminate" {
		t.Fatalf("verdict: broken=%v healthy=%v reason=%q, want an indeterminate one", res.broken, res.healthy, res.reason)
	}
}
