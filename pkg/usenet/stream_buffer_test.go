package usenet

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
)

// newStreamTestUsenet imports a post of one plain file and returns it with its
// NZB id and name.
func newStreamTestUsenet(t *testing.T, configure func(*config.Usenet)) (u *Usenet, id, name string, content []byte) {
	t.Helper()
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	document := postDirectory(t, server, filepath.Join("archive", "testdata", "7z-tail"), "", 10000, false)

	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	host, port := server.Addr()
	cfg := config.Get()
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 4}}
	configure(&cfg.Usenet)
	if u, err = New(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })
	nzb, groups, err := u.Parse(t.Context(), "Release.nzb", document, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatal(err)
	}
	stored, err := u.GetNZB(nzb.ID)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := os.ReadFile(filepath.Join("archive", "testdata", "7z-tail", "movie.7z"))
	if err != nil {
		t.Fatal(err)
	}
	file := stored.Files[0]
	return u, nzb.ID, file.Name, archive[32 : 32+file.Size] // after the signature header
}

func TestStreamsUseTheDiskOnlyWhenAsked(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk_buffer=%v", enabled), func(t *testing.T) {
			folder := filepath.Join(t.TempDir(), "streams")
			u, id, name, content := newStreamTestUsenet(t, func(cfg *config.Usenet) {
				cfg.DiskBufferPath = folder
				cfg.DiskBuffer = enabled
			})
			var served bytes.Buffer
			if err := u.Stream(t.Context(), id, name, 0, int64(len(content)-1), &served); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(served.Bytes(), content) {
				t.Error("wrong bytes")
			}
			// The reader of the file is still open.
			buffers, _ := filepath.Glob(filepath.Join(folder, "cache-*", "segments.bin"))
			if (len(buffers) > 0) != enabled {
				t.Errorf("buffer files = %v", buffers)
			}
			if _, err := os.Stat(folder); (err == nil) != enabled {
				t.Errorf("stat of the streams folder = %v", err)
			}
		})
	}
}

// Without the disk tier nothing else would ever remove the files of an earlier run.
// The folder may be shared, so only those go.
func TestLeftoverBuffersAreRemoved(t *testing.T) {
	folder := t.TempDir()
	left, other := filepath.Join(folder, "cache-1", "segments.bin"), filepath.Join(folder, "cache-2", "other")
	for _, file := range []string{left, other} {
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	newStreamTestUsenet(t, func(cfg *config.Usenet) { cfg.DiskBufferPath = folder })
	if _, err := os.Stat(filepath.Dir(left)); !os.IsNotExist(err) {
		t.Errorf("the leftover buffer is still there (%v)", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("a foreign file was removed: %v", err)
	}
}

type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

func TestFullDiskDoesNotMarkTheFileFailed(t *testing.T) {
	u, id, name, content := newStreamTestUsenet(t, func(*config.Usenet) {})
	stored, err := u.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	article := stored.Files[0].Segments[0].MessageID
	err = u.nntp.ExecuteWithFailover(t.Context(), func(conn *nntp.Connection) error {
		_, err := conn.StreamBody(article, fullDisk{})
		return err
	})
	if got := u.classifyStreamFailure(t.Context(), id, "", name, err); !nntp.IsLocalWriteError(got) {
		t.Errorf("the stream fails with %v, want the local write error", got)
	}
	if err := u.IsFilePermanentlyFailed(id, name); err != nil {
		t.Errorf("a full disk marked the file failed: %v", err)
	}
	var served bytes.Buffer
	if err := u.Stream(t.Context(), id, name, 0, int64(len(content)-1), &served); err != nil || !bytes.Equal(served.Bytes(), content) {
		t.Errorf("the file is not served any more: %v", err)
	}
}
