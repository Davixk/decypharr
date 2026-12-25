package parser

import (
	"bytes"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
)

// startNNTPD starts a server holding the articles, keyed by message ID without
// angle brackets.
func startNNTPD(t *testing.T, articles map[string][]byte) *nntpd.Server {
	t.Helper()
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	for id, encoded := range articles {
		server.AddArticle("<"+id+">", encoded)
	}
	return server
}

func newTestClient(t *testing.T, servers ...*nntpd.Server) *nntp.Client {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.Usenet.Providers = nil
	for i, server := range servers {
		host, port := server.Addr()
		// The client keys its pools by host, so the second server needs its own.
		if i > 0 {
			host = "localhost"
		}
		cfg.Usenet.Providers = append(cfg.Usenet.Providers, config.UsenetProvider{Host: host, Port: port, MaxConnections: 4})
	}
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// One provider saying 430 while another cannot be reached is no verdict. The
// parser must see the answer of ExecuteWithFailover, not that of a provider.
func TestBackendMissingNeedsEveryProvider(t *testing.T) {
	missing, dead := startNNTPD(t, nil), startNNTPD(t, nil)
	client := newTestClient(t, missing, dead)
	dead.Close()
	backend := nntpArticleBackend{manager: client}

	_, _, fetchErr := backend.Fetch(t.Context(), "gone@test")
	for call, err := range map[string]error{"Fetch": fetchErr, "Stat": backend.Stat(t.Context(), "gone@test")} {
		if nntp.IsArticleNotFoundError(err) || !nntp.IsInfrastructureError(err) {
			t.Errorf("%s with one provider down = %v, want an infrastructure error", call, err)
		}
	}
}

func TestBackendMissingOnEveryProvider(t *testing.T) {
	server := startNNTPD(t, nil)
	backend := nntpArticleBackend{manager: newTestClient(t, server)}

	_, _, fetchErr := backend.Fetch(t.Context(), "gone@test")
	for call, err := range map[string]error{"Fetch": fetchErr, "Stat": backend.Stat(t.Context(), "gone@test")} {
		if !nntp.IsArticleNotFoundError(err) {
			t.Errorf("%s = %v, want article not found", call, err)
		}
	}
}

func TestBackendReturnsExactBodyAndMetadata(t *testing.T) {
	data := make([]byte, 5000)
	for i := range data {
		data[i] = byte(i * 7)
	}
	server := startNNTPD(t, map[string][]byte{"part2@test": nntpd.Encode(data, "movie.mkv", 2, 12000, 5000)})
	backend := nntpArticleBackend{manager: newTestClient(t, server)}

	body, meta, err := backend.Fetch(t.Context(), "part2@test")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(body, data) {
		t.Fatalf("body = %d bytes, not the %d posted", len(body), len(data))
	}
	// The broker's cache counts lengths, so capacity is memory it cannot see.
	if cap(body) > 2*len(body) {
		t.Errorf("body of %d bytes holds %d bytes of memory", len(body), cap(body))
	}
	if meta.Name != "movie.mkv" || meta.Size != 12000 || meta.Part != 2 || meta.Begin != 5001 || meta.End != 10000 {
		t.Errorf("metadata = %+v", *meta)
	}
}
