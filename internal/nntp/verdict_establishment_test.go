package nntp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// A content verdict ("this article is not here") only generalises to "no
// configured provider serves this" once EVERY provider has actually answered.
// A provider that was unreachable said nothing, and must not be counted as
// agreeing.
//
// The tests below guard the two directions of that rule. The single-provider
// case is the one that matters most in practice: it is the shape the add-time
// refusal was built for, and a careless implementation of the multi-provider
// rule silently disables it by treating every 430 as unestablished.

// TestSingleProviderArticleNotFoundStaysAContentVerdict is the regression guard
// for the add-time usenet refusal. With one provider configured, that provider
// answering 430 IS the whole population — the verdict is established and must
// survive as a content verdict, or nothing would ever be refused at add time
// and the refusal feature would be silently dead.
func TestSingleProviderArticleNotFoundStaysAContentVerdict(t *testing.T) {
	client, _, cleanup := newPoolTestClient(t, 0)
	defer cleanup()

	err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
		return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
	})

	if !IsArticleNotFoundError(err) {
		t.Fatalf("ExecuteWithFailover error = %v, want a content verdict: with ONE provider configured, "+
			"its 430 establishes that no configured provider serves the article. Downgrading it to "+
			"indeterminate would silently disable the add-time refusal for every single-provider setup", err)
	}
}

// The mirror: with one provider that is unreachable, there is no verdict at all
// and the error must stay infrastructure-class so the caller queues for retry
// rather than condemning the release.
func TestSingleProviderConnectionFailureIsNotAContentVerdict(t *testing.T) {
	client, _, cleanup := newPoolTestClient(t, 0)
	defer cleanup()

	err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
		return &Error{Type: ErrorTypeConnection, Message: "provider unreachable"}
	})

	if IsArticleNotFoundError(err) {
		t.Fatalf("ExecuteWithFailover error = %v, want an infrastructure error: a provider we could not "+
			"reach has said nothing about the article", err)
	}
}

// With two providers that BOTH answer "not found", the verdict is established
// across the whole population and must be reported as a content verdict —
// otherwise a multi-provider setup could never refuse anything.
func TestAllProvidersAnsweringNotFoundEstablishesTheVerdict(t *testing.T) {
	providerA := config.UsenetProvider{Host: "provider-a", MaxConnections: 2, Priority: 1}
	providerB := config.UsenetProvider{Host: "provider-b", MaxConnections: 2, Priority: 1}
	poolA, cleanupA := newTestProviderPool(providerA, 2)
	defer cleanupA()
	poolB, cleanupB := newTestProviderPool(providerB, 2)
	defer cleanupB()

	client := &Client{
		pools: map[string]*ProviderPool{
			providerA.Host: poolA,
			providerB.Host: poolB,
		},
		providers: []config.UsenetProvider{providerA, providerB},
		retries:   0,
		logger:    zerolog.Nop(),
	}

	answered := map[string]bool{}
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		answered[conn.address] = true
		return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
	})

	if len(answered) != 2 {
		t.Fatalf("providers asked = %v, want both to be asked before any verdict is formed", answered)
	}
	if !IsArticleNotFoundError(err) {
		t.Fatalf("ExecuteWithFailover error = %v, want a content verdict: every configured provider "+
			"answered 'not found', so it is established", err)
	}
}

// newVerdictTestClient wires one pooled test provider per host, in order.
func newVerdictTestClient(t *testing.T, retries int, hosts ...string) *Client {
	t.Helper()
	client := &Client{
		pools:   make(map[string]*ProviderPool, len(hosts)),
		retries: retries,
		logger:  zerolog.Nop(),
	}
	for _, host := range hosts {
		// Enough pooled connections for every attempt: a released test
		// connection cannot be redialled.
		provider := config.UsenetProvider{Host: host, MaxConnections: 8, Priority: 1}
		pool, cleanup := newTestProviderPool(provider, 8)
		t.Cleanup(cleanup)
		client.pools[host] = pool
		client.providers = append(client.providers, provider)
	}
	return client
}

// A provider that only ever TIMED OUT must not be forgotten because the retry
// happened to land on a provider that had already answered 430.
//
// This is the "present on two of three providers, condemned during network
// degradation" shape: provider A does not carry the article, B and C do but are
// stalling. The retry after a timeout used to consider A eligible again, A's
// second 430 replaced the timeout as the terminal error, and after three rounds
// the article was reported missing on every provider.
func TestTimedOutProviderIsNotForgottenBehindARepeated430(t *testing.T) {
	client := newVerdictTestClient(t, 1, "provider-a", "provider-b", "provider-c")

	calls := map[string]int{}
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		calls[conn.address]++
		if conn.address == "provider-a" {
			return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
		}
		return &Error{Type: ErrorTypeTimeout, Message: "stalled"}
	})

	if IsContentMissingError(err) {
		t.Fatalf("error = %v (calls %v): ONE provider said 430 and two never answered, yet the article was "+
			"declared missing everywhere. That verdict deletes content", err, calls)
	}
	if calls["provider-a"] != 1 {
		t.Fatalf("provider-a was asked %d times (calls %v), want 1: it already answered 430", calls["provider-a"], calls)
	}
}

// A decoded body shorter than the segment map promises proves the article
// EXISTS. The other providers must still be asked, and if none delivers a
// complete copy the outcome is indeterminate, never "content missing".
func TestShortBodyFailsOverButIsNeverAContentVerdict(t *testing.T) {
	t.Run("another provider delivers", func(t *testing.T) {
		client := newVerdictTestClient(t, 0, "provider-a", "provider-b")
		err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
			if conn.address == "provider-a" {
				return NewShortBodyError(10, 100)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("error = %v, want failover to the provider with a complete copy", err)
		}
	})
	t.Run("the rest answer 430", func(t *testing.T) {
		client := newVerdictTestClient(t, 0, "provider-a", "provider-b")
		err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
			if conn.address == "provider-a" {
				return NewShortBodyError(10, 100)
			}
			return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
		})
		if err == nil || IsContentMissingError(err) {
			t.Fatalf("error = %v, want indeterminate: provider-a HAS the article", err)
		}
	})
	t.Run("every copy is short", func(t *testing.T) {
		client := newVerdictTestClient(t, 0, "provider-a", "provider-b")
		err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
			return NewShortBodyError(0, 100)
		})
		if err == nil || IsContentMissingError(err) {
			t.Fatalf("error = %v, want indeterminate: no provider said the article is gone", err)
		}
	})
}

// Every verdict must be auditable from the error alone: which provider said
// what, for the article that decided it.
func TestContentVerdictCarriesEveryProviderReply(t *testing.T) {
	client := newVerdictTestClient(t, 0, "provider-a", "provider-b", "provider-c")
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		if conn.address == "provider-b" {
			return payloadMissingError()
		}
		return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
	})
	if !IsContentMissingError(err) {
		t.Fatalf("error = %v, want a content verdict", err)
	}
	got := FormatProviderReplies(ProviderReplies(fmt.Errorf("segment 0: %w", err)))
	want := "provider-a: 430 article_not_found, provider-b: no_payload, provider-c: 430 article_not_found"
	if got != want {
		t.Fatalf("replies = %q, want %q", got, want)
	}
}

func TestIndeterminateFailoverCarriesEveryProviderReply(t *testing.T) {
	client := newVerdictTestClient(t, 0, "provider-a", "provider-b")
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		if conn.address == "provider-b" {
			return NewTimeoutError(errors.New("i/o timeout"))
		}
		return &Error{Type: ErrorTypeArticleNotFound, Code: 430, Message: "No Such Article"}
	})
	got := FormatProviderReplies(ProviderReplies(err))
	want := "provider-a: 430 article_not_found, provider-b: timeout"
	if got != want {
		t.Fatalf("replies = %q, want %q", got, want)
	}
}

// startScriptedServer answers every BODY/STAT with the scripted raw bytes and,
// when drop is set, closes the connection right after writing them.
func startScriptedServer(t *testing.T, reply string, drop bool) config.UsenetProvider {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = conn.Write([]byte("200 ready\r\n"))
				scanner := bufio.NewScanner(conn)
				for scanner.Scan() {
					command, _, _ := strings.Cut(strings.ToUpper(scanner.Text()), " ")
					if command != "BODY" && command != "STAT" {
						_, _ = conn.Write([]byte("111 20260718000000\r\n"))
						continue
					}
					_, _ = conn.Write([]byte(reply))
					if drop {
						return
					}
				}
			}()
		}
	}()
	host, portText, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}
	return config.UsenetProvider{Host: host, Port: port, MaxConnections: 2}
}

func newScriptedClient(t *testing.T, provider config.UsenetProvider) *Client {
	t.Helper()
	client := &Client{
		pools: map[string]*ProviderPool{provider.Host: {
			slots:  make(chan struct{}, provider.MaxConnections),
			max:    provider.MaxConnections,
			config: provider,
		}},
		providers: []config.UsenetProvider{provider},
		logger:    zerolog.Nop(),
	}
	return client
}

// A connection dropped right after the 222 status line delivers EOF before any
// yEnc header. That is a transport failure; the decoder used to see a clean end
// of article and report "no binary data", which condemns the content.
func TestConnectionDroppedAfterBodyStatusIsNotANoPayloadVerdict(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"right after the status line", "222 0 <a@b>\r\n"},
		{"inside the article headers", "222 0 <a@b>\r\nX-Header: 1\r\n"},
		{"mid payload", "222 0 <a@b>\r\n=ybegin line=128 size=4 name=t.bin\r\nkk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newScriptedClient(t, startScriptedServer(t, tc.reply, true))
			err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
				_, bodyErr := conn.GetDecodedBody("a@b")
				return bodyErr
			})
			if err == nil {
				t.Fatal("a dropped connection decoded successfully")
			}
			if IsContentMissingError(err) {
				t.Fatalf("a dropped connection was classified as missing content: %v", err)
			}
		})
	}
}

// The mirror: a COMPLETE article (dot terminator received) with no yEnc header
// is still the no-payload verdict.
func TestTerminatedArticleWithoutPayloadStaysAContentVerdict(t *testing.T) {
	client := newScriptedClient(t, startScriptedServer(t, "222 0 <a@b>\r\nnothing here\r\n.\r\n", false))
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		_, bodyErr := conn.GetDecodedBody("a@b")
		return bodyErr
	})
	if !IsArticlePayloadMissingError(err) {
		t.Fatalf("error = %v, want the no-payload content verdict", err)
	}
}

// The STAT path's verdict must carry the same evidence.
func TestBatchStatMissingCarriesProviderReplies(t *testing.T) {
	provider := startScriptedServer(t, "430 No Such Article\r\n", false)
	client := newScriptedClient(t, provider)
	results, err := client.batchStatAcrossProviders(context.Background(), []string{"a@b"})
	if err != nil {
		t.Fatalf("batchStatAcrossProviders: %v", err)
	}
	if !IsArticleNotFoundError(results[0].Error) {
		t.Fatalf("result = %v, want article-not-found", results[0].Error)
	}
	got := FormatProviderReplies(ProviderReplies(results[0].Error))
	if want := provider.Host + ": 430 article_not_found"; got != want {
		t.Fatalf("replies = %q, want %q", got, want)
	}
}
