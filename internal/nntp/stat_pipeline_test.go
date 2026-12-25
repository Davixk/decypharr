package nntp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// newStatTestClient wires one pooled pipe connection per provider and returns the
// server side of each.
func newStatTestClient(t *testing.T, providers ...config.UsenetProvider) (*Client, []net.Conn) {
	t.Helper()
	client := &Client{pools: make(map[string]*ProviderPool, len(providers)), logger: zerolog.Nop()}
	servers := make([]net.Conn, 0, len(providers))
	for _, provider := range providers {
		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() {
			_ = clientSide.Close()
			_ = serverSide.Close()
		})
		pool := newTestPool(1)
		pool.config = provider
		poolEntry(pool, &Connection{
			address: provider.Host,
			conn:    clientSide,
			reader:  bufio.NewReader(clientSide),
			writer:  bufio.NewWriter(clientSide),
		}, 0)
		client.pools[provider.Host] = pool
		client.providers = append(client.providers, provider)
		servers = append(servers, serverSide)
	}
	return client, servers
}

func statIDs(count int) []string {
	ids := make([]string, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("article-%d@example", i)
	}
	return ids
}

func readStatCommands(reader *bufio.Reader, commands int) error {
	for i := range commands {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("command %d: %w", i, err)
		}
		if !strings.HasPrefix(line, "STAT <") {
			return fmt.Errorf("command %d = %q, want STAT", i, line)
		}
	}
	return nil
}

// serveStatPipeline answers only once every command has arrived. A client that
// waits for each answer before sending the next command never gets one.
func serveStatPipeline(server net.Conn, responses []string) <-chan error {
	done := make(chan error, 1)
	go func() {
		_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
		err := readStatCommands(bufio.NewReader(server), len(responses))
		if err == nil {
			_, err = io.WriteString(server, strings.Join(responses, ""))
		}
		if err != nil {
			_ = server.Close()
		}
		done <- err
	}()
	return done
}

func TestBatchStatPipelinesCommandsAndMapsResponses(t *testing.T) {
	client, servers := newStatTestClient(t, config.UsenetProvider{Host: "only"})
	ids := statIDs(statPipelineDepth)
	responses := make([]string, len(ids))
	for i, id := range ids {
		responses[i] = "223 0 <" + id + ">\r\n"
	}
	responses[1] = "430 no such article\r\n"
	served := serveStatPipeline(servers[0], responses)

	results, err := client.batchStatOnProvider(t.Context(), client.providers[0], ids)
	if serveErr := <-served; serveErr != nil {
		t.Fatalf("the batch did not arrive in one round trip: %v", serveErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	for i, result := range results {
		if result.MessageID != ids[i] {
			t.Fatalf("result %d is for %q, want %q", i, result.MessageID, ids[i])
		}
		if i == 1 {
			if result.Available || !IsArticleNotFoundError(result.Error) {
				t.Fatalf("result 1 = %+v, want article-not-found", result)
			}
			continue
		}
		if !result.Available || result.Error != nil {
			t.Fatalf("result %d = %+v, want available", i, result)
		}
	}
	if got := len(client.pools["only"].conns); got != 1 {
		t.Fatalf("pooled connections = %d, want the healthy one back", got)
	}
}

// A connection lost mid-pipeline says nothing about the articles it never
// answered for, even when an earlier row was a genuine 430.
func TestDroppedStatPipelineIsNeverAContentVerdict(t *testing.T) {
	client, servers := newStatTestClient(t, config.UsenetProvider{Host: "only"})
	ids := statIDs(3)
	go func() {
		_ = readStatCommands(bufio.NewReader(servers[0]), 1)
		_, _ = io.WriteString(servers[0], "430 no such article\r\n")
		_ = servers[0].Close()
	}()

	results, err := client.batchStatAcrossProviders(t.Context(), ids)
	if err != nil {
		t.Fatal(err)
	}
	for i, result := range results[1:] {
		var nntpErr *Error
		if result.Available || !errors.As(result.Error, &nntpErr) || nntpErr.Type != ErrorTypeConnection {
			t.Fatalf("result %d = %+v, want a connection error", i+1, result)
		}
	}
	pool := client.pools["only"]
	if len(pool.conns) != 0 || len(pool.slots) != 0 {
		t.Fatalf("pooled = %d, checked out = %d; a dead connection must be dropped and its slot freed", len(pool.conns), len(pool.slots))
	}
}

func TestStatBatchPreservesMessageIDsAfterWriteFailure(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	_ = serverSide.Close()
	t.Cleanup(func() { _ = clientSide.Close() })
	conn := &Connection{conn: clientSide, writer: bufio.NewWriterSize(clientSide, 8)}
	ids := statIDs(3)

	results, err := conn.StatBatch(ids)
	if err == nil {
		t.Fatal("expected pipeline write failure")
	}
	for i, result := range results {
		if result.MessageID != ids[i] {
			t.Fatalf("result %d message ID = %q, want %q", i, result.MessageID, ids[i])
		}
		var nntpErr *Error
		if !errors.As(result.Error, &nntpErr) || nntpErr.Type != ErrorTypeConnection {
			t.Fatalf("result %d error = %v, want connection error", i, result.Error)
		}
	}
}

// A repair batch must not hold a provider slot from its first STAT to its last.
func TestBatchStatYieldsItsConnectionBetweenPipelines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, servers := newStatTestClient(t, config.UsenetProvider{Host: "only"})
		ids := statIDs(statPipelineDepth + 4)
		firstRead, answer, secondRead := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() {
			reader := bufio.NewReader(servers[0])
			reply := func(ids []string) {
				for _, id := range ids {
					_, _ = fmt.Fprintf(servers[0], "223 0 <%s>\r\n", id)
				}
			}
			if readStatCommands(reader, statPipelineDepth) != nil {
				return
			}
			close(firstRead)
			<-answer
			reply(ids[:statPipelineDepth])
			if readStatCommands(reader, len(ids)-statPipelineDepth) != nil {
				return
			}
			close(secondRead)
			reply(ids[statPipelineDepth:])
		}()

		batchErr := make(chan error, 1)
		go func() {
			_, err := client.batchStatOnProvider(t.Context(), client.providers[0], ids)
			batchErr <- err
		}()
		<-firstRead

		acquired, finish := make(chan struct{}), make(chan struct{})
		go func() {
			conn, provider, err := client.getConnectionFromProvider(t.Context(), client.providers[0])
			if err != nil {
				return
			}
			close(acquired)
			<-finish
			client.put(conn, provider)
		}()
		synctest.Wait() // the stream is parked on the provider's only slot
		close(answer)

		select {
		case <-acquired:
		case <-secondRead:
			t.Error("the batch kept its connection while a stream was waiting for it")
		}
		close(finish)
		if err := <-batchErr; err != nil {
			t.Fatal(err)
		}
	})
}

// Cancellation closes the connection. It must interrupt the read, and the closed
// connection must never be handed to the next borrower.
func TestCancelledStatPipelineDropsItsConnection(t *testing.T) {
	client, servers := newStatTestClient(t, config.UsenetProvider{Host: "only"})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	go func() {
		_ = readStatCommands(bufio.NewReader(servers[0]), 1)
		cancel()
	}()

	started := time.Now()
	results, err := client.batchStatOnProvider(ctx, client.providers[0], statIDs(3))
	if err == nil {
		t.Fatal("a cancelled pipeline reported success")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s to interrupt the read", elapsed)
	}
	for i, result := range results {
		if result.Available || IsContentMissingError(result.Error) {
			t.Fatalf("result %d = %+v; cancellation is no verdict", i, result)
		}
	}
	pool := client.pools["only"]
	if len(pool.conns) != 0 || len(pool.slots) != 0 {
		t.Fatalf("pooled = %d, checked out = %d, want 0 and 0", len(pool.conns), len(pool.slots))
	}
}

// Rows excluded by an earlier provider's backbone are skipped, so a provider's
// answers must map back onto the rows it was actually asked about.
func TestBatchStatPreservesMappingAcrossBackboneExclusions(t *testing.T) {
	client, servers := newStatTestClient(t,
		config.UsenetProvider{Host: "first", Backbone: "shared"},
		config.UsenetProvider{Host: "second", Backbone: "shared"},
		config.UsenetProvider{Host: "third", Backbone: "other"},
	)
	var served []<-chan error
	for i, responses := range [][]string{
		{"430 missing on this backbone\r\n", "500 temporary error\r\n", "223 0 <article-2@example>\r\n"},
		{"223 0 <article-1@example>\r\n"},
		{"223 0 <article-0@example>\r\n"},
	} {
		served = append(served, serveStatPipeline(servers[i], responses))
	}
	ids := statIDs(3)
	results, err := client.batchStatAcrossProviders(t.Context(), ids)
	if err != nil {
		t.Fatal(err)
	}
	for i, result := range results {
		if result.MessageID != ids[i] || !result.Available || result.Error != nil {
			t.Fatalf("result %d = %#v", i, result)
		}
	}
	for _, done := range served {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
