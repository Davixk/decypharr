package nntp

import (
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
)

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

// A full disk on our side says nothing about the article or the provider that
// delivered it. It used to be a yEnc decode error.
func TestLocalWriteFailureBlamesNeitherArticleNorProvider(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writer io.Writer
		cause  error
	}{
		{"disk full", failingWriter{syscall.ENOSPC}, syscall.ENOSPC},
		{"short write", shortWriter{}, io.ErrShortWrite},
		// A destination error can look like one of the connection.
		{"closed cache", failingWriter{io.ErrClosedPipe}, io.ErrClosedPipe},
		{"destination timeout", failingWriter{context.DeadlineExceeded}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var providers []config.UsenetProvider
			for i, host := range []string{"127.0.0.1", "localhost"} { // pools are keyed by host
				server := newBodyTestServer(t)
				t.Cleanup(server.Close)
				providers = append(providers, config.UsenetProvider{Host: host, Port: server.port, MaxConnections: 1, Priority: i + 1})
			}
			client := newDialTestClient(providers...)
			client.retries = 2
			client.handshakeTimeout = 10 * time.Second

			attempts := 0
			err := client.ExecuteWithFailover(t.Context(), func(conn *Connection) error {
				attempts++
				_, err := conn.StreamBody("<seg-0@test>", tc.writer)
				return err
			})

			if !IsLocalWriteError(err) || !errors.Is(err, tc.cause) {
				t.Fatalf("error = %v, want a local write error caused by %v", err, tc.cause)
			}
			if attempts != 1 {
				t.Errorf("the article was requested %d times, want 1: another provider cannot help a full disk", attempts)
			}
			if replies := ProviderReplies(err); len(replies) != 0 {
				t.Errorf("the error carries provider verdicts: %s", FormatProviderReplies(replies))
			}
			if IsYencDecodeError(err) || IsContentMissingError(err) || customerror.IsContentPermanentlyGone(err) {
				t.Errorf("%v counts as a verdict about the article", err)
			}
			if !IsInfrastructureError(err) {
				t.Errorf("%v does not count as an infrastructure error", err)
			}
			var typed *Error
			if !errors.As(err, &typed) || !typed.IsRetryable() {
				t.Errorf("%v is not retryable", err)
			}
			for _, pool := range client.pools {
				waitForPoolSlots(t, pool, 0)
			}
		})
	}
}
