package parser

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Body returns an article beyond the time it is counted for. Only tests may do
// that.
func (b *ArticleBroker) Body(ctx context.Context, messageID string) (body []byte, err error) {
	err = b.Read(ctx, messageID, func(data []byte) error {
		body = data
		return nil
	})
	return body, err
}

// checkSettled compares the counters of an idle broker with what it really has.
func checkSettled(t *testing.T, b *ArticleBroker) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var cached int64
	for id, entry := range b.entries {
		if entry.body == nil {
			continue
		}
		cached += int64(cap(entry.body.data))
		if entry.body.readers != 0 {
			t.Errorf("body %s still has %d readers", id, entry.body.readers)
		}
	}
	if b.heldBytes != cached || b.bodyBytes != cached {
		t.Errorf("counted %d bytes held and %d cached, want %d for both", b.heldBytes, b.bodyBytes, cached)
	}
	if len(b.flights) != 0 || b.waiting.Len() != 0 {
		t.Errorf("%d requests and %d waiting downloads are left", len(b.flights), b.waiting.Len())
	}
}

// heapBackend serves each article in a buffer of its own, like the NNTP client.
type heapBackend struct {
	*memBackend
	active, maxActive atomic.Int64
}

func (b *heapBackend) Fetch(ctx context.Context, id string) ([]byte, *nntp.YencMetadata, error) {
	active := b.active.Add(1)
	defer b.active.Add(-1)
	for seen := b.maxActive.Load(); active > seen && !b.maxActive.CompareAndSwap(seen, active); seen = b.maxActive.Load() {
	}
	body, metadata, err := b.memBackend.Fetch(ctx, id)
	return bytes.Clone(body), metadata, err
}

func parseFixture(ctx context.Context, p *NZBParser, document []byte) ([]storage.NZBFile, string) {
	nzb, groups, err := p.Parse(ctx, "movie.nzb", document)
	if err == nil {
		nzb, err = p.Process(ctx, nzb, groups)
	}
	if err != nil {
		return nil, err.Error()
	}
	for i := range nzb.Files {
		nzb.Files[i].NzbID = ""
	}
	return nzb.Files, ""
}

// Many jobs share one parser whose budget holds 16 articles at a time. They must
// all get the results they get alone, and never use more than the budget.
func TestConcurrentParsesStayWithinTheBudget(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	_ = config.Get()

	const copies, budget = 4, int64(16 * articleSize)
	type job struct {
		name     string
		document []byte
		files    []storage.NZBFile
		err      string
	}
	var jobs []job
	all := &memBackend{articles: make(map[string]article), latency: time.Millisecond}
	var alone int64
	for _, c := range goldenCases {
		backend, document := newFixture(t, c)
		files, err := parseFixture(t.Context(), NewParserWithSource(newArticleBroker(backend, 8, 128<<20), 8, zerolog.Nop()), document)
		alone += backend.fetches.Load()

		// The tightest budget there is: one article at a time.
		tight := newArticleBroker(&heapBackend{memBackend: backend}, 8, articleSize)
		tight.reserve = articleSize
		tightFiles, tightErr := parseFixture(t.Context(), NewParserWithSource(tight, 8, zerolog.Nop()), document)
		if tightErr != err || !reflect.DeepEqual(tightFiles, files) {
			t.Errorf("%s: another result with room for one article (error %q, want %q)", c.name(), tightErr, err)
		}
		if peak := tight.Metrics().PeakBytes; peak > articleSize {
			t.Errorf("%s: used %d bytes of a budget of %d", c.name(), peak, articleSize)
		}
		checkSettled(t, tight)

		jobs = append(jobs, job{c.name(), document, files, err})
		for id, a := range backend.articles {
			all.articles[id] = a
		}
	}

	backend := &heapBackend{memBackend: all}
	broker := newArticleBroker(backend, 8, budget)
	p := NewParserWithSource(broker, 8, zerolog.Nop())
	var wg sync.WaitGroup
	for range copies {
		for _, job := range jobs {
			wg.Go(func() {
				files, err := parseFixture(t.Context(), p, job.document)
				if err != job.err {
					t.Errorf("%s: error %q, want %q", job.name, err, job.err)
				} else if !reflect.DeepEqual(files, job.files) {
					t.Errorf("%s: files differ from those of a parse on its own", job.name)
				}
			})
		}
	}
	wg.Wait()

	metrics := broker.Metrics()
	t.Logf("%d jobs: peak %d of %d bytes, %d waits, %d downloads at once, %d in total, %d for one copy of each alone",
		copies*len(jobs), metrics.PeakBytes, budget, metrics.BudgetWaits, backend.maxActive.Load(), backend.fetches.Load(), alone)
	if metrics.PeakBytes > budget || metrics.BudgetBytes != budget {
		t.Errorf("used %d bytes of a budget of %d", metrics.PeakBytes, budget)
	}
	// The counters above are the broker's own. This one is not: every running
	// download holds a full article.
	if got := backend.maxActive.Load() * articleSize; got > budget {
		t.Errorf("downloads held %d bytes at once, more than the budget of %d", got, budget)
	}
	if metrics.BudgetWaits == 0 {
		t.Error("no download had to wait, so this test proves nothing")
	}
	checkSettled(t, broker)
}

// A body being read counts, even when its place in the cache is wanted.
func TestDownloadWaitsForBodiesBeingRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 100
		backend := &fakeArticleBackend{bodySize: size}
		broker := newArticleBroker(backend, 8, 4*size)
		broker.reserve = size

		done, reading := make(chan struct{}), sync.WaitGroup{}
		for i := range 4 {
			reading.Go(func() {
				id := fmt.Sprint("held-", i)
				err := broker.Read(t.Context(), id, func(body []byte) error {
					<-done
					if !bytes.HasPrefix(body, []byte(id)) {
						t.Errorf("body of %s changed while it was read", id)
					}
					return nil
				})
				if err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()

		cancelled, cancel := context.WithCancel(t.Context())
		gaveUp, late := make(chan error, 1), make(chan error, 1)
		go func() { _, err := broker.Body(cancelled, "gives-up"); gaveUp <- err }()
		synctest.Wait()
		go func() { _, err := broker.Body(t.Context(), "late"); late <- err }()
		synctest.Wait()
		if got := backend.fetches.Load(); got != 4 {
			t.Fatalf("%d downloads with no memory left, want 4", got)
		}
		cancel()
		if err := <-gaveUp; err != context.Canceled {
			t.Fatalf("cancelled wait = %v, want context.Canceled", err)
		}
		synctest.Wait()

		close(done)
		if err := <-late; err != nil {
			t.Fatalf("waiting download failed: %v", err)
		}
		reading.Wait()
		if got := backend.fetches.Load(); got != 5 {
			t.Errorf("%d downloads, want 5", got)
		}
		if metrics := broker.Metrics(); metrics.PeakBytes != 4*size || metrics.BudgetWaits != 2 {
			t.Errorf("metrics = %+v, want a peak of %d and 2 waits", metrics, 4*size)
		}
		checkSettled(t, broker)
	})
}

// Failed downloads give their reservation back.
func TestFailedDownloadsReleaseTheirMemory(t *testing.T) {
	post := newPost("", 1000, posted{"a.mkv", media(5000)})
	ids := articleIDs(post.nzb)
	post.fail(errUnreachable, ids...)
	broker := newArticleBroker(post, 2, 1000)
	broker.reserve = 1000
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, id := range ids {
		if _, err := broker.Body(ctx, id); !errors.Is(err, errUnreachable) {
			t.Fatalf("Body = %v, want %v", err, errUnreachable)
		}
	}
	checkSettled(t, broker)
}

// Two jobs can wait for the same request. When the one that started it is
// cancelled, the other one must still get its answer.
func TestCancelledJobDoesNotFailAnother(t *testing.T) {
	for name, request := range map[string]func(*ArticleBroker, context.Context) error{
		"body": func(b *ArticleBroker, ctx context.Context) error { _, err := b.Body(ctx, "shared"); return err },
		"stat": func(b *ArticleBroker, ctx context.Context) error { return b.Stat(ctx, "shared") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				backend := &blockingBackend{release: make(chan struct{})}
				broker := newArticleBroker(backend, 8, 1<<20)
				first, cancelFirst := context.WithCancel(t.Context())
				firstErr, secondErr := make(chan error, 1), make(chan error, 1)
				go func() { firstErr <- request(broker, first) }()
				synctest.Wait()
				go func() { secondErr <- request(broker, t.Context()) }()
				synctest.Wait()

				cancelFirst()
				if err := <-firstErr; err != context.Canceled {
					t.Fatalf("cancelled job = %v, want context.Canceled", err)
				}
				synctest.Wait()
				close(backend.release)
				if err := <-secondErr; err != nil {
					t.Fatalf("other job = %v, want its article", err)
				}
				if got := backend.requests.Load(); got != 1 {
					t.Errorf("%d requests, want 1", got)
				}
				synctest.Wait()
				checkSettled(t, broker)
			})
		})
	}
}

// Without anyone left to wait for it, a request is cancelled. The next caller
// must not get that cancellation for an answer.
func TestAbandonedRequestIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &blockingBackend{release: make(chan struct{}), slowCancel: true}
		broker := newArticleBroker(backend, 8, 1<<20)
		ctx, cancel := context.WithCancel(t.Context())
		for range 2 {
			go func() { _, _ = broker.Body(ctx, "abandoned") }()
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		if got := backend.cancelled.Load(); got != 1 {
			t.Fatalf("%d requests cancelled, want 1", got)
		}

		next := make(chan error, 1)
		go func() { _, err := broker.Body(t.Context(), "abandoned"); next <- err }()
		synctest.Wait()
		close(backend.release)
		if err := <-next; err != nil {
			t.Fatalf("next request = %v, want its article", err)
		}
		synctest.Wait()
		checkSettled(t, broker)
	})
}

type blockingBackend struct {
	requests, cancelled atomic.Int64
	release             chan struct{}
	slowCancel          bool // a cancelled request returns only after release
}

func (b *blockingBackend) Stat(ctx context.Context, _ string) error {
	b.requests.Add(1)
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		b.cancelled.Add(1)
		if b.slowCancel {
			<-b.release
		}
		return ctx.Err()
	}
}

func (b *blockingBackend) Fetch(ctx context.Context, id string) ([]byte, *nntp.YencMetadata, error) {
	if err := b.Stat(ctx, id); err != nil {
		return nil, nil, err
	}
	return []byte(id), &nntp.YencMetadata{Name: id}, nil
}

// The broker outlives every job. It must neither vouch for an article it saw
// long ago nor keep its memory once nothing is parsed.
func TestArticlesAreForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := &fakeArticleBackend{}
		broker := newArticleBroker(backend, 1, 1<<20)
		// The first article sets the time of the clean-up. The next one gets too
		// old after that clean-up and before the following one.
		if _, err := broker.Body(t.Context(), "first"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		if _, err := broker.Body(t.Context(), "old"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(articleTTL - time.Second)
		if _, err := broker.Header(t.Context(), "old", 8); err != nil {
			t.Fatal(err)
		}
		if _, err := broker.Body(t.Context(), "new"); err != nil {
			t.Fatal(err)
		}
		if got := backend.fetches.Load(); got != 3 {
			t.Fatalf("%d downloads, want 3: a recent article comes from the cache", got)
		}

		// Reading "old" did not make it any newer.
		time.Sleep(time.Second)
		if broker.IsAvailable("old") {
			t.Error("still vouches for an article seen too long ago")
		}
		if !broker.IsAvailable("new") {
			t.Error("forgot an article seen just now")
		}

		time.Sleep(2 * articleTTL)
		synctest.Wait()
		if metrics := broker.Metrics(); metrics.CachedEntries != 0 || metrics.HeldBytes != 0 {
			t.Errorf("idle broker still has %d entries and %d bytes", metrics.CachedEntries, metrics.HeldBytes)
		}
		checkSettled(t, broker)

		// The clean-up starts again with the next article.
		if _, err := broker.Body(t.Context(), "old"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * articleTTL)
		synctest.Wait()
		if metrics := broker.Metrics(); metrics.CachedEntries != 0 {
			t.Error("the second clean-up did not run")
		}
	})
}

// A read over more articles than the budget holds must not wait for itself.
func TestReadLargerThanTheBudget(t *testing.T) {
	content := make([]byte, 50_000)
	for i := range content {
		content[i] = byte(i ^ i>>8) // no two articles or shifts look alike
	}
	post := newPost("", 1024, posted{"a.mkv", content})
	post.latency = time.Millisecond // so that downloads overlap
	broker := newArticleBroker(&heapBackend{memBackend: post.memBackend}, 8, 2*1024)
	broker.reserve = 1024
	var segments []storage.NZBSegment
	for _, id := range articleIDs(post.nzb) {
		segments = append(segments, storage.NZBSegment{MessageID: id, Bytes: 1024})
	}
	layout, err := newSegmentLayout(segments)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reader := &articleReaderAt{ctx: ctx, source: broker, layout: layout, workers: 8}
	got := make([]byte, 45_678)
	if n, err := reader.ReadAt(got, 1234); n != len(got) || err != nil {
		t.Fatalf("ReadAt = (%d, %v)", n, err)
	}
	if !bytes.Equal(got, content[1234:1234+45_678]) {
		t.Fatal("ReadAt returned wrong bytes")
	}
	if peak := broker.Metrics().PeakBytes; peak > 2*1024 {
		t.Errorf("used %d bytes of a budget of 2048", peak)
	}
	checkSettled(t, broker)
}
