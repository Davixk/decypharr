package usenet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// probeReaderFunc is a reader double for the readability probe.
type probeReaderFunc func(p []byte, off int64) (int, error)

func (f probeReaderFunc) ReadAtContext(_ context.Context, p []byte, off int64) (int, error) {
	return f(p, off)
}

func isDeadVerdict(err error) bool {
	return nntp.IsContentMissingError(err) || customerror.IsContentPermanentlyGone(err)
}

// A read that delivers nothing, or too little, is not a provider saying the
// articles are gone. It used to be converted into article-not-found, which is
// deletable, while every article sat on two of three providers.
func TestShortProbeReadIsNotADeathVerdict(t *testing.T) {
	const (
		size   = int64(1000)
		window = int64(100)
	)
	for _, tc := range []struct {
		name string
		read probeReaderFunc
	}{
		{"zero bytes and EOF mid-file", func(p []byte, off int64) (int, error) {
			if off >= 500 {
				return 0, io.EOF
			}
			return len(p), nil
		}},
		{"zero bytes and no error", func([]byte, int64) (int, error) { return 0, nil }},
		{"reader size exceeds its data", func(p []byte, off int64) (int, error) {
			const data = 950 // the tail window starts at 900
			if off+int64(len(p)) > data {
				return max(int(data-off), 0), io.EOF
			}
			return len(p), nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			u := newTestUsenet(newTestNZBStorage(t))
			u.logger = zerolog.New(&logs)

			_, err := u.probeReadable(context.Background(), tc.read, "movie.mkv", size, 990, window, 5)
			if err == nil {
				t.Fatal("a probe that could not read what the reader promised reported healthy")
			}
			if isDeadVerdict(err) {
				t.Fatalf("a short read was reported as dead content: %v", err)
			}
			if !errors.Is(err, ErrAvailabilityIndeterminate) {
				t.Fatalf("error = %v, want ErrAvailabilityIndeterminate", err)
			}
			for _, want := range []string{`"level":"warn"`, `"offset":`, `"window":100`, `"reader_size":1000`, `"segment_bytes":990`, `"error":`} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("log %q is missing %s", logs.String(), want)
				}
			}
		})
	}
}

func TestTypedContentMissingProbeReadStaysDead(t *testing.T) {
	u := newTestUsenet(newTestNZBStorage(t))
	verdict := nntp.WithProviderReplies(
		&nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"},
		[]nntp.ProviderReply{{Host: "news-a", Code: 430, Class: "article_not_found"}})
	read := probeReaderFunc(func(p []byte, off int64) (int, error) {
		if off > 0 {
			return 0, verdict
		}
		return len(p), nil
	})

	_, err := u.probeReadable(context.Background(), read, "movie.mkv", 1000, 1000, 100, 5)
	if !nntp.IsContentMissingError(err) {
		t.Fatalf("error = %v, want the all-provider 430 to stay a content verdict", err)
	}
	var probe *ReadProbeError
	if !errors.As(err, &probe) || probe.Offset != 250 {
		t.Fatalf("error = %#v, want the failing offset 250", err)
	}
	if len(nntp.ProviderReplies(err)) != 1 {
		t.Fatal("the provider replies were lost on the way out of the probe")
	}
}

func TestFullProbeReadIsHealthy(t *testing.T) {
	u := newTestUsenet(newTestNZBStorage(t))
	// io.ReaderAt may return EOF together with a full tail window.
	read := probeReaderFunc(func(p []byte, off int64) (int, error) {
		if off+int64(len(p)) == 1000 {
			return len(p), io.EOF
		}
		return len(p), nil
	})
	n, err := u.probeReadable(context.Background(), read, "movie.mkv", 1000, 1000, 100, 5)
	if err != nil || n != 500 {
		t.Fatalf("probe = %d, %v; want 500 bytes and no error", n, err)
	}
}
