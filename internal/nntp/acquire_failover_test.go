package nntp

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

const testHandshakeTimeout = 200 * time.Millisecond

// newDialTestClient wires one empty pool per provider, so each has to dial.
func newDialTestClient(providers ...config.UsenetProvider) *Client {
	client := &Client{
		pools:            make(map[string]*ProviderPool, len(providers)),
		providers:        providers,
		logger:           zerolog.Nop(),
		handshakeTimeout: testHandshakeTimeout,
	}
	for _, provider := range providers {
		client.pools[provider.Host] = &ProviderPool{
			slots:  make(chan struct{}, provider.MaxConnections),
			max:    provider.MaxConnections,
			config: provider,
		}
	}
	return client
}

// addPooledProvider adds a provider that has a live connection waiting.
func addPooledProvider(t *testing.T, client *Client, provider config.UsenetProvider) *ProviderPool {
	t.Helper()
	pool, cleanup := newTestProviderPool(provider, provider.MaxConnections)
	t.Cleanup(cleanup)
	client.pools[provider.Host] = pool
	client.providers = append(client.providers, provider)
	return pool
}

// newSilentProvider accepts connections and never greets. It logs them.
func newSilentProvider(t *testing.T) (config.UsenetProvider, *dialLog) {
	t.Helper()
	return newCountingServer(t, func(conn net.Conn) {
		_, _ = conn.Read(make([]byte, 1))
	})
}

// newRefusingProvider greets every connection with refusal. It has a different
// host name than newSilentProvider, because pools are keyed by host.
func newRefusingProvider(t *testing.T, greeting, reply string) (config.UsenetProvider, *dialLog) {
	t.Helper()
	provider, dials := newCountingServer(t, func(conn net.Conn) {
		_, _ = conn.Write([]byte(greeting))
		if _, err := conn.Read(make([]byte, 64)); err == nil {
			_, _ = conn.Write([]byte(reply))
			_, _ = conn.Read(make([]byte, 1))
		}
	})
	provider.Host = "localhost"
	return provider, dials
}

// wantDials checks how often a server was dialed. It empties the log, so call it
// once per server. The server may still have to accept a finished dial, and it
// accepts in order, so everything before a dial made here has been counted.
func wantDials(t *testing.T, name string, dials *dialLog, want int) {
	t.Helper()
	last, err := net.Dial("tcp", dials.server)
	if err != nil {
		t.Fatalf("dial %s: %v", name, err)
	}
	defer last.Close()
	got := 0
	for <-dials.accepted != last.LocalAddr().String() {
		got++
	}
	if got != want {
		t.Errorf("%s was dialed %d times, want %d", name, got, want)
	}
}

func wantNoSlotsHeld(t *testing.T, client *Client) {
	t.Helper()
	for host, pool := range client.pools {
		if got := len(pool.slots); got != 0 {
			t.Errorf("%s still holds %d slots", host, got)
		}
	}
}

// A provider that accepts and never greets costs one handshake timeout per
// acquire, not two, and the acquire goes on to the next eligible provider. Each
// dial costs one timeout, so the dials are counted, not timed.
func TestAcquireAsksASilentProviderOnlyOnce(t *testing.T) {
	healthy := config.UsenetProvider{Host: "healthy", MaxConnections: 1}

	t.Run("then uses a free provider", func(t *testing.T) {
		silent, dials := newSilentProvider(t)
		client := newDialTestClient(silent)
		addPooledProvider(t, client, healthy)

		conn, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
		if err != nil || provider.Host != healthy.Host {
			t.Fatalf("acquired %q with error %v, want %q", provider.Host, err, healthy.Host)
		}
		client.put(conn, provider)
		wantDials(t, "the silent provider", dials, 1)
		wantNoSlotsHeld(t, client)
	})

	t.Run("then uses the backup", func(t *testing.T) {
		silent, dials := newSilentProvider(t)
		client := newDialTestClient(silent)
		backup := healthy
		backup.Backup = true
		addPooledProvider(t, client, backup)

		conn, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
		if err != nil || provider.Host != backup.Host {
			t.Fatalf("acquired %q with error %v, want the backup: no primary is reachable", provider.Host, err)
		}
		client.put(conn, provider)
		wantDials(t, "the silent provider", dials, 1)
		wantNoSlotsHeld(t, client)
	})

	t.Run("then waits for a busy primary, not the backup", func(t *testing.T) {
		silent, dials := newSilentProvider(t)
		client := newDialTestClient(silent)
		busy := addPooledProvider(t, client, healthy)
		addPooledProvider(t, client, config.UsenetProvider{Host: "backup", MaxConnections: 1, Backup: true})

		// Long enough for a second dial of the silent provider to show up.
		busy.slots <- struct{}{}
		time.AfterFunc(testHandshakeTimeout+testHandshakeTimeout/2, func() { <-busy.slots })
		conn, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
		if err != nil || provider.Host != healthy.Host {
			t.Fatalf("acquired %q with error %v, want %q", provider.Host, err, healthy.Host)
		}
		client.put(conn, provider)
		wantDials(t, "the silent provider", dials, 1)
		wantNoSlotsHeld(t, client)
	})
}

// When every provider fails, the caller gets the real cause: it decides between
// retry and verdict on it.
func TestAcquireReportsWhyEveryProviderFailed(t *testing.T) {
	const authRefused = "481 authentication failed\r\n"

	t.Run("each provider is dialed once", func(t *testing.T) {
		silent, silentDials := newSilentProvider(t)
		refusing, refusingDials := newRefusingProvider(t, "502 too many connections\r\n", "")
		client := newDialTestClient(silent, refusing)

		_, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
		if !IsRetryableError(err) || !IsInfrastructureError(err) || !strings.Contains(err.Error(), "read greeting") {
			t.Fatalf("error = %v, want the retryable greeting timeout", err)
		}
		if provider.Host != silent.Host {
			t.Errorf("the error is attributed to %q, want %q", provider.Host, silent.Host)
		}
		wantDials(t, "the silent provider", silentDials, 1)
		wantDials(t, "the refusing provider", refusingDials, 1)
		wantNoSlotsHeld(t, client)
	})

	// A provider that merely timed out may answer the next time. A rejected
	// login elsewhere must not turn that into a failure nobody retries.
	for _, order := range []string{"silent first", "login rejected first"} {
		t.Run("a retryable cause wins, "+order, func(t *testing.T) {
			silent, _ := newSilentProvider(t)
			rejected, _ := newRefusingProvider(t, "200 ready\r\n", authRefused)
			providers := []config.UsenetProvider{silent, rejected}
			if order != "silent first" {
				providers = []config.UsenetProvider{rejected, silent}
			}
			client := newDialTestClient(providers...)

			_, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
			if !IsRetryableError(err) || provider.Host != silent.Host {
				t.Fatalf("error of %q = %v, want the greeting timeout of %q", provider.Host, err, silent.Host)
			}
		})
	}

	t.Run("failures after waiting for a slot count too", func(t *testing.T) {
		silent, _ := newSilentProvider(t)
		rejected, _ := newRefusingProvider(t, "200 ready\r\n", authRefused)
		client := newDialTestClient(silent, rejected)
		// The rejection arrives last, well after the silent one has timed out.
		for host, freeAfter := range map[string]time.Duration{silent.Host: 0, rejected.Host: 2 * testHandshakeTimeout} {
			pool := client.pools[host]
			for range pool.max {
				pool.slots <- struct{}{}
			}
			time.AfterFunc(freeAfter+50*time.Millisecond, func() {
				for range pool.max {
					<-pool.slots
				}
			})
		}

		_, provider, err := client.getAnyAvailableConnection(context.Background(), providerExclusions{})
		if !IsRetryableError(err) || provider.Host != silent.Host {
			t.Fatalf("error of %q = %v, want the greeting timeout of %q", provider.Host, err, silent.Host)
		}
	})

	t.Run("the operation reports it", func(t *testing.T) {
		silent, _ := newSilentProvider(t)
		client := newDialTestClient(silent)
		err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
			t.Error("ran without a connection")
			return nil
		})
		if !IsRetryableError(err) || !strings.Contains(err.Error(), "read greeting") {
			t.Fatalf("error = %v, want the retryable greeting timeout", err)
		}
	})
}

// The caller giving up is not a provider failure: no other provider is dialed.
func TestAcquireStopsWhenTheCallerGivesUp(t *testing.T) {
	silent, _ := newSilentProvider(t)
	refusing, refusingDials := newRefusingProvider(t, "502 too many connections\r\n", "")
	client := newDialTestClient(silent, refusing)

	ctx, cancel := context.WithTimeout(context.Background(), testHandshakeTimeout/4)
	defer cancel()
	_, _, err := client.getAnyAvailableConnection(ctx, providerExclusions{})
	if !errors.Is(err, context.DeadlineExceeded) || IsInfrastructureError(err) {
		t.Fatalf("error = %v, want the caller's own deadline", err)
	}
	wantDials(t, "the next provider", refusingDials, 0)
	wantNoSlotsHeld(t, client)
}

// A retry falls back to the provider whose operation failed when no other one
// can be reached. It must not dial the others a second time on the way.
func TestRetryFallbackDoesNotRedialUnreachableProviders(t *testing.T) {
	silent, dials := newSilentProvider(t)
	client := newDialTestClient(silent)
	client.retries = 1
	addPooledProvider(t, client, config.UsenetProvider{Host: "healthy", MaxConnections: 2})

	calls := 0
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		calls++
		if calls == 1 {
			return NewConnectionError(errors.New("dropped mid-operation"))
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("error = %v after %d calls, want success on the second", err, calls)
	}
	wantDials(t, "the silent provider", dials, 2) // first acquire and retry acquire
	wantNoSlotsHeld(t, client)
}

// An acquire that failed on every provider ends the operation. Another one
// would dial the same providers again and cost their timeouts once more.
func TestOperationStopsAfterEveryProviderFailedToConnect(t *testing.T) {
	newSilentPair := func(t *testing.T) (*Client, *dialLog, *dialLog) {
		first, firstDials := newSilentProvider(t)
		second, secondDials := newSilentProvider(t)
		second.Host = "localhost" // pools are keyed by host
		return newDialTestClient(first, second), firstDials, secondDials
	}

	t.Run("no provider can be reached", func(t *testing.T) {
		client, first, second := newSilentPair(t)
		err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
			t.Error("ran without a connection")
			return nil
		})
		if !IsRetryableError(err) || IsContentMissingError(err) || !strings.Contains(err.Error(), "read greeting") {
			t.Fatalf("error = %v, want the retryable greeting timeout", err)
		}
		wantDials(t, "the first provider", first, 1)
		wantDials(t, "the second provider", second, 1)
		wantNoSlotsHeld(t, client)
	})

	t.Run("one answered 430 and the rest cannot be reached", func(t *testing.T) {
		client, first, second := newSilentPair(t)
		answering := config.UsenetProvider{Host: "answering", MaxConnections: 1}
		addPooledProvider(t, client, answering)
		// Asked first, so that only the second acquire meets the silent ones.
		client.providers = append([]config.UsenetProvider{answering}, client.providers[:2]...)

		err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
			return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
		})
		if !IsInfrastructureError(err) || IsContentMissingError(err) {
			t.Fatalf("error = %v, want an infrastructure error: two providers never answered", err)
		}
		wantDials(t, "the first silent provider", first, 1)
		wantDials(t, "the second silent provider", second, 1)
		wantNoSlotsHeld(t, client)
	})

	t.Run("a retry finds no provider at all", func(t *testing.T) {
		client, first, second := newSilentPair(t)
		client.retries = 1
		// One live connection. Dialing for another one fails at once: the host is
		// no valid address.
		dropping := config.UsenetProvider{Host: "dropping::", MaxConnections: 1}
		addPooledProvider(t, client, dropping)
		client.providers = append([]config.UsenetProvider{dropping}, client.providers[:2]...)

		err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
			return NewConnectionError(errors.New("dropped mid-operation"))
		})
		if !IsRetryableError(err) || IsContentMissingError(err) {
			t.Fatalf("error = %v, want a retryable infrastructure error", err)
		}
		wantDials(t, "the first silent provider", first, 1)
		wantDials(t, "the second silent provider", second, 1)
		wantNoSlotsHeld(t, client)
	})

	t.Run("the caller gives up", func(t *testing.T) {
		client, _, second := newSilentPair(t)
		ctx, cancel := context.WithTimeout(context.Background(), testHandshakeTimeout/4)
		defer cancel()
		err := client.ExecuteWithFailover(ctx, func(*Connection) error { return nil })
		if !errors.Is(err, context.DeadlineExceeded) || IsInfrastructureError(err) {
			t.Fatalf("error = %v, want the caller's own deadline", err)
		}
		wantDials(t, "the second provider", second, 0)
	})
}
