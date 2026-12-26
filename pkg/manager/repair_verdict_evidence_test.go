package manager

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	json "github.com/bytedance/sonic"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// fakeNewsServer is a real TCP NNTP server whose answer about every article can
// be switched between probes.
type fakeNewsServer struct {
	mode atomic.Int32
	// onCommand, when set before the first probe, runs ahead of every reply.
	onCommand func()
	// missingID is the one article answered with a 430 while newsAlive.
	missingID string
	// bodyFault is the one article whose BODY fails although STAT answers 223.
	bodyFault atomic.Pointer[bodyFault]
	// head, when set, gives the first bytes of the article a BODY command names.
	// The rest is zeros.
	head func(command string) string
}

type bodyFault struct {
	id   string
	drop bool // drop the connection instead of answering 430
}

const (
	newsAlive       = iota // STAT and BODY both succeed
	newsStatMissing        // 430 to everything
	newsBodyMissing        // the article is listed, but its body is a 430
	newsDown               // drops every connection
)

func startFakeNewsServer(t *testing.T) (*fakeNewsServer, config.UsenetProvider) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := &fakeNewsServer{}
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go server.serve(conn)
		}
	}()
	host, portText, _ := net.SplitHostPort(listener.Addr().String())
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}
	return server, config.UsenetProvider{Host: host, Port: port, MaxConnections: 4}
}

func (s *fakeNewsServer) serve(conn net.Conn) {
	defer conn.Close()
	if s.mode.Load() == newsDown {
		return
	}
	_, _ = conn.Write([]byte("200 ready\r\n"))
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		if s.onCommand != nil {
			s.onCommand()
		}
		mode := s.mode.Load()
		if mode == newsDown {
			return
		}
		command, _, _ := strings.Cut(strings.ToUpper(scanner.Text()), " ")
		reply := "111 20260718000000\r\n"
		fault := s.bodyFault.Load()
		faulty := fault != nil && command == "BODY" && strings.Contains(scanner.Text(), fault.id)
		if faulty && fault.drop {
			return
		}
		switch {
		case command != "STAT" && command != "BODY":
		case mode == newsStatMissing, mode == newsBodyMissing && command == "BODY", faulty,
			s.missingID != "" && strings.Contains(scanner.Text(), s.missingID):
			reply = "430 No Such Article\r\n"
		case command == "STAT":
			reply = "223 0 <a@b>\r\n"
		default:
			payload := make([]byte, 4096)
			if s.head != nil {
				copy(payload, s.head(scanner.Text()))
			}
			var body bytes.Buffer
			body.WriteString("222 0 <a@b>\r\n=ybegin line=128 size=4096 name=movie.mkv\r\n")
			for line := range slices.Chunk(payload, 128) {
				for _, b := range line {
					if b += 42; b == 0 || b == '\n' || b == '\r' || b == '=' || b == '.' {
						body.WriteByte('=')
						b += 64
					}
					body.WriteByte(b)
				}
				body.WriteString("\r\n")
			}
			body.WriteString("=yend size=4096\r\n.\r\n")
			reply = body.String()
		}
		if _, err := conn.Write([]byte(reply)); err != nil {
			return
		}
	}
}

// newLiveNZBFixture is newNZBProbeFixture with a news server that answers, one
// imported entry, and the repair log captured.
func newLiveNZBFixture(t *testing.T, name string) (*Manager, *Repair, *usenet.Usenet, *fakeNewsServer, *syncBuffer) {
	t.Helper()
	m, r := newProbeFixture(t, nil)
	server, provider := startFakeNewsServer(t)
	config.Get().Usenet.Providers = []config.UsenetProvider{provider}
	u, err := usenet.New()
	if err != nil {
		t.Fatalf("usenet.New: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	m.usenet = u

	hash := "nzb-" + name
	if err := u.NZBStorage().AddNZB(&storage.NZB{
		ID: hash, TotalSize: 4096,
		Files: []storage.NZBFile{{
			Name: "movie.mkv", Size: 4096,
			Segments: []storage.NZBSegment{{Number: 1, MessageID: hash + "@seg", Bytes: 4096, EndOffset: 4095}},
		}},
	}); err != nil {
		t.Fatalf("AddNZB: %v", err)
	}
	if err := m.storage.AddOrUpdate(nzbProbeEntry(hash, name)); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	logs := &syncBuffer{}
	r.logger = zerolog.New(logs)
	return m, r, u, server, logs
}

func probeByName(t *testing.T, m *Manager, r *Repair, name string) *storage.EntryHealth {
	t.Helper()
	item, err := m.storage.GetEntryItem(name)
	if err != nil {
		t.Fatalf("GetEntryItem(%s): %v", name, err)
	}
	h, _ := r.probeEntry(context.Background(), "run-"+name, &candidate{name: name, item: item}, newHealCache(), RepairRunOptions{}, false)
	if h == nil {
		t.Fatal("probeEntry returned nil")
	}
	return h
}

// brokenVerdictLines returns every "file is broken" log line, decoded.
func brokenVerdictLines(t *testing.T, logs *syncBuffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(logs.String(), "\n") {
		if !strings.Contains(line, "CHECK: file is broken") {
			continue
		}
		var fields map[string]any
		if err := json.UnmarshalString(line, &fields); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		out = append(out, fields)
	}
	return out
}

func requireFields(t *testing.T, got map[string]any, want map[string]any) {
	t.Helper()
	for key, value := range want {
		if fmt.Sprint(got[key]) != fmt.Sprint(value) {
			t.Errorf("log field %s = %v, want %v (line %v)", key, got[key], value, got)
		}
	}
}

// 163 arr deletes could not be attributed because verifyPayload dropped the
// read's error. A usenet death must name the segment window and what every
// provider answered, in one log line and on the health record.
func TestBrokenUsenetPayloadLogsAndPersistsItsEvidence(t *testing.T) {
	m, r, _, server, logs := newLiveNZBFixture(t, "PayloadDead")
	server.mode.Store(newsBodyMissing)

	h := probeByName(t, m, r, "PayloadDead")
	if h.Status != storage.HealthBroken || h.BrokenFiles[0].Reason != "usenet_payload_missing" {
		t.Fatalf("health = %s %+v, want usenet_payload_missing", h.Status, h.BrokenFiles)
	}

	lines := brokenVerdictLines(t, logs)
	if len(lines) != 1 {
		t.Fatalf("%d verdict lines, want exactly 1: %s", len(lines), logs.String())
	}
	requireFields(t, lines[0], map[string]any{
		"level": "warn", "entry": "PayloadDead", "file": "movie.mkv", "kind": "usenet",
		"reason": "usenet_payload_missing", "provider_replies": "127.0.0.1: 430 article_not_found",
		"offset": 0, "window": 4096, "read": 0, "reader_size": 4096, "segment_bytes": 4096,
	})
	if text := fmt.Sprint(lines[0]["error"]); !strings.Contains(text, "430") {
		t.Errorf("error text %q does not carry the provider's answer", text)
	}

	saved, err := m.storage.GetEntryHealth("PayloadDead")
	if err != nil {
		t.Fatalf("GetEntryHealth: %v", err)
	}
	if detail := saved.BrokenFiles[0].Detail; !strings.Contains(detail, "127.0.0.1: 430 article_not_found") {
		t.Fatalf("persisted detail = %q, want the provider replies", detail)
	}
}

// The STAT half reaches a death without a payload read, so it needs the same
// evidence.
func TestBrokenUsenetStatLogsProviderReplies(t *testing.T) {
	m, r, _, server, logs := newLiveNZBFixture(t, "StatDead")
	server.mode.Store(newsStatMissing)

	h := probeByName(t, m, r, "StatDead")
	if h.Status != storage.HealthBroken || h.BrokenFiles[0].Reason != "usenet_segment_missing" {
		t.Fatalf("health = %s %+v, want usenet_segment_missing", h.Status, h.BrokenFiles)
	}
	lines := brokenVerdictLines(t, logs)
	if len(lines) != 1 {
		t.Fatalf("%d verdict lines, want exactly 1", len(lines))
	}
	requireFields(t, lines[0], map[string]any{
		"reason": "usenet_segment_missing", "provider_replies": "127.0.0.1: 430 article_not_found"})
	if !strings.Contains(h.BrokenFiles[0].Detail, "430 article_not_found") {
		t.Fatalf("detail = %q", h.BrokenFiles[0].Detail)
	}
}

func TestBrokenProviderPayloadLogsAndPersistsItsEvidence(t *testing.T) {
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusGone)
	}))
	defer cdn.Close()
	_, r := newProbeFixture(t, nil)
	logs := &syncBuffer{}
	r.logger = zerolog.New(logs)
	entry := probeTorrentEntry("gonehash", "Gone.Entry")

	res := r.verifyPayload(context.Background(), fileResult{name: "file.mkv", entryName: "Gone.Entry"}, "provider",
		func(ctx context.Context) (int64, error) {
			return r.readPayloadFromURL(ctx, entry, entry.Files["file.mkv"], "file.mkv", cdn.URL)
		})
	if !res.broken || res.detail == "" || len(res.detail) > maxVerdictDetail {
		t.Fatalf("result = %+v, want broken with a bounded detail", res)
	}
	lines := brokenVerdictLines(t, logs)
	if len(lines) != 1 {
		t.Fatalf("%d verdict lines, want exactly 1", len(lines))
	}
	requireFields(t, lines[0], map[string]any{
		"level": "warn", "entry": "Gone.Entry", "file": "file.mkv", "kind": "provider",
		"reason": "provider_payload_missing", "offset": 0, "window": 4096, "reader_size": 4096})
}

// A healthy or undecided probe must not produce a verdict line.
func TestOnlyBrokenVerdictsAreLoggedAsBroken(t *testing.T) {
	m, r, _, server, logs := newLiveNZBFixture(t, "Fine")
	if h := probeByName(t, m, r, "Fine"); h.Status != storage.HealthHealthy {
		t.Fatalf("status = %s (%s), want healthy", h.Status, h.FailureReason)
	}
	server.mode.Store(newsDown)
	if h := probeByName(t, m, r, "Fine"); h.Status != storage.HealthUnknown {
		t.Fatalf("status = %s (%s), want unknown while the provider is down", h.Status, h.FailureReason)
	}
	if lines := brokenVerdictLines(t, logs); len(lines) != 0 {
		t.Fatalf("logged %v for probes that condemned nothing", lines)
	}
}
