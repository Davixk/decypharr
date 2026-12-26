package nntp

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	nntpyenc "github.com/sirrobot01/decypharr/internal/nntp/yenc"
	"github.com/sirrobot01/decypharr/internal/utils"
)

// waitForStaleClock blocks until utils.Now() is at least age behind the real
// time. Only the daemon starts the cached clock; everywhere else (offline
// tools, tests) it stays at the start of the process. This package must not
// start it in a TestMain: that hides a client which depends on it.
func waitForStaleClock(t *testing.T, age time.Duration) {
	t.Helper()
	if wait := age - time.Since(utils.Now()); wait > 0 {
		time.Sleep(wait)
	}
	if got := time.Since(utils.Now()); got < age {
		t.Fatalf("cached clock is only %s old: something in this package started it", got)
	}
}

// newGreetingServer accepts connections and hands each one to greet.
func newGreetingServer(t *testing.T, greet func(net.Conn)) config.UsenetProvider {
	t.Helper()
	provider, _ := newCountingServer(t, greet)
	return provider
}

// dialLog lists the connections a server accepted, by remote address.
type dialLog struct {
	server   string
	accepted chan string
}

// newCountingServer is newGreetingServer with a log of who connected.
func newCountingServer(t *testing.T, greet func(net.Conn)) (config.UsenetProvider, *dialLog) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	dials := &dialLog{server: listener.Addr().String(), accepted: make(chan string, 64)}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			dials.accepted <- conn.RemoteAddr().String()
			go func() {
				defer conn.Close()
				greet(conn)
			}()
		}
	}()
	host, portText, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split listener address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse listener port: %v", err)
	}
	return config.UsenetProvider{Host: host, Port: port, MaxConnections: 2, Username: "user", Password: "pass"}, dials
}

// A process that never starts the cached clock used to fail every connection
// made HandshakeTimeout after its start with "read greeting: i/o timeout",
// after 0 s, because the deadline was already in the past when it was set.
func TestGreetingDeadlineDoesNotDependOnCachedClock(t *testing.T) {
	waitForStaleClock(t, timeouts.HandshakeTimeout+100*time.Millisecond)
	client := &Client{logger: zerolog.Nop()}

	t.Run("a slow greeting is waited for", func(t *testing.T) {
		provider := newGreetingServer(t, func(conn net.Conn) {
			time.Sleep(200 * time.Millisecond)
			_, _ = conn.Write([]byte("200 ready\r\n"))
			lines := bufio.NewScanner(conn)
			for lines.Scan() {
				reply := "281 welcome\r\n"
				if strings.HasPrefix(lines.Text(), "AUTHINFO USER") {
					reply = "381 password required\r\n"
				}
				_, _ = conn.Write([]byte(reply))
			}
		})
		started := time.Now()
		conn, err := client.createConnection(context.Background(), provider)
		if err != nil {
			t.Fatalf("createConnection failed after %s: %v", time.Since(started), err)
		}
		_ = conn.Close()
	})

	t.Run("a refusal is reported as the refusal", func(t *testing.T) {
		provider := newGreetingServer(t, func(conn net.Conn) {
			_, _ = conn.Write([]byte("502 too many connections\r\n"))
			_, _ = conn.Read(make([]byte, 1))
		})
		_, err := client.createConnection(context.Background(), provider)
		if err == nil || !strings.Contains(err.Error(), "502 too many connections") {
			t.Fatalf("createConnection error = %v, want the server's 502", err)
		}
		if !IsRetryableError(err) || IsContentMissingError(err) {
			t.Fatalf("a refused connection must stay a retryable infrastructure error, got %v", err)
		}
	})

	t.Run("a withheld greeting does not time out at once", func(t *testing.T) {
		provider := newGreetingServer(t, func(conn net.Conn) {
			_, _ = conn.Read(make([]byte, 1))
		})
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		// Only the order counts: the caller gives up first, however long that takes.
		_, err := client.createConnection(ctx, provider)
		if ctx.Err() == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("gave up with %v (caller: %v), want it to wait until the caller gives up", err, ctx.Err())
		}
	})
}

// deadlineRecorder notes how far in the future each deadline lay when it was set.
type deadlineRecorder struct {
	net.Conn
	read, write, both []time.Duration
}

func (r *deadlineRecorder) SetReadDeadline(at time.Time) error {
	if !at.IsZero() {
		r.read = append(r.read, time.Until(at))
	}
	return r.Conn.SetReadDeadline(at)
}

func (r *deadlineRecorder) SetWriteDeadline(at time.Time) error {
	if !at.IsZero() {
		r.write = append(r.write, time.Until(at))
	}
	return r.Conn.SetWriteDeadline(at)
}

func (r *deadlineRecorder) SetDeadline(at time.Time) error {
	if !at.IsZero() {
		r.both = append(r.both, time.Until(at))
	}
	return r.Conn.SetDeadline(at)
}

// Every command deadline is the full configured timeout, however old the cached
// clock is.
func TestCommandDeadlinesDoNotDependOnCachedClock(t *testing.T) {
	oldPureGo := nntpyenc.UsePureGo
	nntpyenc.UsePureGo = true
	t.Cleanup(func() { nntpyenc.UsePureGo = oldPureGo })

	const staleness = 2 * time.Second
	waitForStaleClock(t, staleness)
	server := newBodyTestServer(t)
	t.Cleanup(server.Close)
	provider := config.UsenetProvider{Host: server.host, Port: server.port, MaxConnections: 1}
	client := &Client{logger: zerolog.Nop()}

	const messageID = "<seg-0@test>"
	tests := []struct {
		name              string
		run               func(*Connection)
		read, write, both int // deadlines the command sets
	}{
		{"ping", func(c *Connection) { _ = c.ping() }, 0, 1, 1},
		{"Stat", func(c *Connection) { _, _, _ = c.Stat(messageID) }, 1, 1, 0},
		{"StatBatch", func(c *Connection) { _, _ = c.StatBatch([]string{messageID}) }, 1, 1, 0},
		{"GetHeader", func(c *Connection) { _, _ = c.GetHeader(messageID, 4) }, 2, 1, 0},
		{"GetHeaderPrefix", func(c *Connection) { _, _ = c.GetHeaderPrefix(messageID, 4) }, 2, 1, 0},
		{"GetBody", func(c *Connection) { _, _ = c.GetBody(messageID) }, 2, 1, 0},
		{"StreamBody", func(c *Connection) { _, _ = c.StreamBody(messageID, &strings.Builder{}) }, 1, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := client.createConnection(context.Background(), provider)
			if err != nil {
				t.Fatalf("createConnection: %v", err)
			}
			defer conn.Close()
			recorder := &deadlineRecorder{Conn: conn.conn}
			conn.conn = recorder
			tt.run(conn)

			check := func(kind string, got []time.Duration, count int, want time.Duration) {
				if len(got) != count {
					t.Fatalf("%s deadlines set = %d, want %d", kind, len(got), count)
				}
				for _, remaining := range got {
					if remaining < want-staleness/2 || remaining > want {
						t.Errorf("%s deadline was %s away when set, want %s", kind, remaining, want)
					}
				}
			}
			check("read", recorder.read, tt.read, timeouts.StreamBodyTimeout)
			check("write", recorder.write, tt.write, timeouts.HandshakeTimeout)
			check("read+write", recorder.both, tt.both, timeouts.PingTimeout)
		})
	}
}

// Pool ages and speed-test timings are measured from the real time too: against
// a stale clock an idle connection never expires, and latency gains the lag.
func TestPoolAndSpeedTestTimesDoNotDependOnCachedClock(t *testing.T) {
	const staleness = 2 * time.Second
	waitForStaleClock(t, staleness)

	client, pool, cleanup := newPoolTestClient(t, 0)
	defer cleanup()
	conn, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
	if err != nil {
		t.Fatalf("getAnyAvailableConnection: %v", err)
	}
	client.put(conn, provider)
	if age := time.Since(pool.conns[0].lastUsed); age > staleness/2 {
		t.Errorf("a connection returned just now is recorded as used %s ago", age)
	}

	// It answers pings, so only its age can make the reaper close it.
	pool = newTestPool(1)
	poolEntry(pool, newPipeConnection(t, true), 5*time.Minute+staleness/2)
	newReaperTestClient(pool).reapIdleConnections()
	if got := len(pool.conns); got != 0 {
		t.Errorf("pooled connections after the idle timeout = %d, want 0", got)
	}

	server := newBodyTestServer(t)
	t.Cleanup(server.Close)
	speed := &Client{
		providers:        []config.UsenetProvider{{Host: server.host, Port: server.port, MaxConnections: 1}},
		speedTestResults: xsync.NewMap[string, SpeedTestResult](),
		logger:           zerolog.Nop(),
	}
	result := speed.SpeedTest(context.Background(), server.host, "")
	if result.Error != "" || result.LatencyMs > (staleness/2).Milliseconds() {
		t.Errorf("speed test against a local server = %d ms, error %q", result.LatencyMs, result.Error)
	}
}
