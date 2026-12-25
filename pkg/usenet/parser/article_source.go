package parser

import (
	"bytes"
	"container/list"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

const (
	defaultArticleBodyCacheBytes  = int64(128 << 20)
	defaultArticleMetadataEntries = 32 << 10
	maxCachedArticlePrefix        = 512

	// articleReserve is what one download may take up before its size is known:
	// the decoder's buffer while it grows and the copy that trims it, for
	// articles up to 1.5 MB.
	articleReserve = int64(3 << 20)

	// articleTTL is how long an answer about an article is trusted and kept.
	// The cache outlives a job. An old answer would vouch for an article that
	// has expired since, and an idle cache would hold its memory for nothing.
	articleTTL = 5 * time.Minute
)

// ArticleSource is the only network-facing dependency used by NZB analysis.
type ArticleSource interface {
	Header(context.Context, string, int) (*nntp.YencMetadata, error)
	// Read calls the function with the complete decoded article body. The body
	// is shared and read-only, and it is only valid during the call: after it,
	// the memory no longer counts against the budget. The function must not
	// request other articles, because those may have to wait for this memory.
	Read(context.Context, string, func([]byte) error) error
	Stat(context.Context, string) error
	IsAvailable(string) bool
	Metrics() ArticleMetrics
}

// ArticleMetrics describes analyzer traffic independently of NNTP connection
// pool sizing. All counters are cumulative for the lifetime of the source.
type ArticleMetrics struct {
	HeaderRequests  int64
	BodyRequests    int64
	StatRequests    int64
	NetworkBodies   int64
	NetworkStats    int64
	CacheHits       int64
	SharedLoads     int64
	BytesFetched    int64
	CachedBodies    int
	CachedBodyBytes int64
	CachedEntries   int
	// HeldBytes is the memory in use for article bodies: cached, being read and
	// reserved for downloads. PeakBytes is its highest value and BudgetBytes its
	// limit. BudgetWaits counts the downloads that had to wait for memory.
	HeldBytes   int64
	PeakBytes   int64
	BudgetBytes int64
	BudgetWaits int64
}

type articleBackend interface {
	Fetch(context.Context, string) ([]byte, *nntp.YencMetadata, error)
	Stat(context.Context, string) error
}

// nntpArticleBackend asks the configured providers. Both calls must go through
// ExecuteWithFailover: it reports a missing article only when every provider
// said so, and callers condemn a release on that answer.
type nntpArticleBackend struct {
	manager *nntp.Client
}

func (b nntpArticleBackend) Fetch(ctx context.Context, messageID string) ([]byte, *nntp.YencMetadata, error) {
	var (
		body     []byte
		metadata *nntp.YencMetadata
	)
	err := b.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
		decoded, observed, fetchErr := conn.GetDecodedBodyWithMetadata(messageID)
		if fetchErr == nil {
			body = decoded
			metadata = observed
		}
		return fetchErr
	})
	// The decoder allocates 750 KB up front. A small article must not keep that
	// much memory alive.
	if cap(body) > len(body)+len(body)/4 {
		body = bytes.Clone(body)
	}
	return body, metadata, err
}

func (b nntpArticleBackend) Stat(ctx context.Context, messageID string) error {
	_, _, err := b.manager.Stat(ctx, messageID)
	return err
}

// articleBody is a decoded article and the memory it takes up. That memory is
// given back once the body is neither cached nor read by anyone.
type articleBody struct {
	data    []byte
	cost    int64
	readers int
	cached  bool
}

type articleCacheEntry struct {
	metadata     nntp.YencMetadata
	hasMetadata  bool
	available    bool
	observed     time.Time
	prefix       []byte
	body         *articleBody
	bodySize     int
	lruElement   *list.Element
	entryElement *list.Element
}

// articleFlight is one network request and the callers that wait for it. It
// belongs to all of them: it is cancelled when the last one gives up, not when
// the first one does. Callers can be different jobs.
type articleFlight struct {
	cancel  context.CancelFunc
	callers int

	done chan struct{} // closed once the fields below are set
	articleObservation
	err error
}

type articleObservation struct {
	body     *articleBody
	metadata nntp.YencMetadata
}

// ArticleBroker deduplicates, bounds, and caches every article observation
// made by the parser and archive analyzers. One broker serves all jobs.
//
// Bodies share one memory budget. It covers the cached ones, the ones being
// read and a reservation for each download. A download that finds no room first
// evicts the least recently used bodies, then waits. Waiting always ends:
// whoever holds memory needs nothing else to finish.
type ArticleBroker struct {
	backend    articleBackend
	slots      chan struct{}
	bodyLimit  int64
	reserve    int64
	entryLimit int

	mu        sync.Mutex
	flights   map[string]*articleFlight
	entries   map[string]*articleCacheEntry
	lru       list.List
	entryLRU  list.List
	bodyBytes int64     // cached bodies
	heldBytes int64     // cached, read and reserved
	peakBytes int64     // highest heldBytes
	waiting   list.List // of chan struct{}, downloads waiting for a reservation
	expiry    *time.Timer

	headerRequests atomic.Int64
	bodyRequests   atomic.Int64
	statRequests   atomic.Int64
	networkBodies  atomic.Int64
	networkStats   atomic.Int64
	cacheHits      atomic.Int64
	sharedLoads    atomic.Int64
	bytesFetched   atomic.Int64
	budgetWaits    atomic.Int64
}

func newArticleBroker(backend articleBackend, maxConcurrent int, bodyCacheBytes int64) *ArticleBroker {
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	if bodyCacheBytes < 0 {
		bodyCacheBytes = 0
	}
	return &ArticleBroker{
		backend:    backend,
		slots:      make(chan struct{}, maxConcurrent),
		bodyLimit:  bodyCacheBytes,
		reserve:    min(articleReserve, bodyCacheBytes/16),
		entryLimit: defaultArticleMetadataEntries,
		flights:    make(map[string]*articleFlight),
		entries:    make(map[string]*articleCacheEntry),
	}
}

// Header returns exact yEnc metadata and up to maxSnippet decoded bytes.
func (b *ArticleBroker) Header(ctx context.Context, messageID string, maxSnippet int) (*nntp.YencMetadata, error) {
	b.headerRequests.Add(1)
	if maxSnippet < 0 {
		maxSnippet = 0
	}
	if metadata, ok := b.cachedHeader(messageID, maxSnippet); ok {
		b.cacheHits.Add(1)
		return metadata, nil
	}

	observation, err := b.load(ctx, messageID)
	if err != nil {
		return nil, err
	}
	defer b.release(observation.body)
	metadata := observation.metadata
	if maxSnippet > 0 {
		data := observation.body.data
		metadata.Snippet = bytes.Clone(data[:min(maxSnippet, len(data))])
	}
	return &metadata, nil
}

// Read passes the complete decoded yEnc article body to read.
func (b *ArticleBroker) Read(ctx context.Context, messageID string, read func([]byte) error) error {
	b.bodyRequests.Add(1)
	observation, err := b.load(ctx, messageID)
	if err != nil {
		return err
	}
	defer b.release(observation.body)
	return read(observation.body.data)
}

// Stat checks article availability, reusing any successful BODY observation.
func (b *ArticleBroker) Stat(ctx context.Context, messageID string) error {
	b.statRequests.Add(1)
	b.mu.Lock()
	if entry := b.entryLocked(messageID); entry != nil && entry.available {
		b.mu.Unlock()
		b.cacheHits.Add(1)
		return nil
	}
	flight, shared := b.joinLocked(ctx, "stat\x00"+messageID, func(ctx context.Context, flight *articleFlight) {
		flight.err = b.stat(ctx, messageID)
	})
	b.mu.Unlock()
	_, err := b.wait(ctx, "stat\x00"+messageID, flight, shared)
	return err
}

func (b *ArticleBroker) stat(ctx context.Context, messageID string) error {
	slots, err := b.acquire(ctx)
	if err != nil {
		return err
	}
	defer func() { <-slots }()

	b.networkStats.Add(1)
	if err := b.backend.Stat(ctx, messageID); err != nil {
		return err
	}
	b.markAvailable(messageID)
	return nil
}

// IsAvailable reports whether a successful BODY or STAT has already proved
// that the article exists.
func (b *ArticleBroker) IsAvailable(messageID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entryLocked(messageID)
	return entry != nil && entry.available
}

// Metrics returns a consistent snapshot of broker counters and cache size.
func (b *ArticleBroker) Metrics() ArticleMetrics {
	b.mu.Lock()
	cachedBodies := b.lru.Len()
	cachedBytes := b.bodyBytes
	cachedEntries := len(b.entries)
	heldBytes, peakBytes := b.heldBytes, b.peakBytes
	b.mu.Unlock()

	return ArticleMetrics{
		HeaderRequests:  b.headerRequests.Load(),
		BodyRequests:    b.bodyRequests.Load(),
		StatRequests:    b.statRequests.Load(),
		NetworkBodies:   b.networkBodies.Load(),
		NetworkStats:    b.networkStats.Load(),
		CacheHits:       b.cacheHits.Load(),
		SharedLoads:     b.sharedLoads.Load(),
		BytesFetched:    b.bytesFetched.Load(),
		CachedBodies:    cachedBodies,
		CachedBodyBytes: cachedBytes,
		CachedEntries:   cachedEntries,
		HeldBytes:       heldBytes,
		PeakBytes:       peakBytes,
		BudgetBytes:     b.bodyLimit,
		BudgetWaits:     b.budgetWaits.Load(),
	}
}

// load returns an article from the cache or the network. The caller counts as
// a reader of its body and must release it.
func (b *ArticleBroker) load(ctx context.Context, messageID string) (articleObservation, error) {
	if messageID == "" {
		return articleObservation{}, fmt.Errorf("article message ID is empty")
	}
	b.mu.Lock()
	if entry := b.entryLocked(messageID); entry != nil && entry.body != nil {
		entry.body.readers++
		b.lru.MoveToFront(entry.lruElement)
		observation := articleObservation{body: entry.body, metadata: entry.metadata}
		b.mu.Unlock()
		b.cacheHits.Add(1)
		return observation, nil
	}
	flight, shared := b.joinLocked(ctx, "body\x00"+messageID, func(ctx context.Context, flight *articleFlight) {
		flight.articleObservation, flight.err = b.fetch(ctx, messageID)
	})
	b.mu.Unlock()
	return b.wait(ctx, "body\x00"+messageID, flight, shared)
}

// fetch downloads an article. The reservation becomes the memory of the body.
func (b *ArticleBroker) fetch(ctx context.Context, messageID string) (articleObservation, error) {
	slots, err := b.acquire(ctx)
	if err != nil {
		return articleObservation{}, err
	}
	defer func() { <-slots }()
	if err := b.reserveBody(ctx); err != nil {
		return articleObservation{}, err
	}

	b.networkBodies.Add(1)
	data, metadata, err := b.backend.Fetch(ctx, messageID)
	if err == nil && metadata == nil {
		err = fmt.Errorf("article %s returned no yEnc metadata", messageID)
	}
	if err != nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.holdLocked(-b.reserve)
		return articleObservation{}, err
	}
	b.bytesFetched.Add(int64(len(data)))
	return articleObservation{body: b.store(messageID, data, metadata), metadata: *metadata}, nil
}

// joinLocked adds a caller to the running request for key, or starts it.
func (b *ArticleBroker) joinLocked(ctx context.Context, key string, request func(context.Context, *articleFlight)) (_ *articleFlight, shared bool) {
	flight, shared := b.flights[key]
	if !shared {
		// The values of ctx stay: they carry the job's slots.
		ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		flight = &articleFlight{cancel: cancel, done: make(chan struct{})}
		b.flights[key] = flight
		go func() {
			defer cancel()
			request(ctx, flight)
			b.land(key, flight)
		}()
	}
	flight.callers++
	return flight, shared
}

// land hands the answer to the callers. Each of them becomes a reader of the
// body, in the place of the request itself.
func (b *ArticleBroker) land(key string, flight *articleFlight) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.flights[key] == flight {
		delete(b.flights, key)
	}
	if flight.body != nil {
		flight.body.readers += flight.callers
		b.releaseLocked(flight.body)
	}
	close(flight.done)
}

func (b *ArticleBroker) wait(ctx context.Context, key string, flight *articleFlight, shared bool) (articleObservation, error) {
	select {
	case <-flight.done:
		if shared {
			b.sharedLoads.Add(1)
		}
		return flight.articleObservation, flight.err
	case <-ctx.Done():
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	select {
	case <-flight.done:
		if flight.body != nil {
			b.releaseLocked(flight.body)
		}
	default:
		if flight.callers--; flight.callers == 0 {
			// Nobody may join a request that is being cancelled.
			delete(b.flights, key)
			flight.cancel()
		}
	}
	return articleObservation{}, ctx.Err()
}

// reserveBody takes memory for one download, in order of arrival.
func (b *ArticleBroker) reserveBody(ctx context.Context) error {
	b.mu.Lock()
	granted := make(chan struct{})
	waiter := b.waiting.PushBack(granted)
	b.grantLocked()
	b.mu.Unlock()

	select {
	case <-granted:
		return nil
	default:
		b.budgetWaits.Add(1)
	}
	select {
	case <-granted:
		return nil
	case <-ctx.Done():
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	select {
	case <-granted:
		b.holdLocked(-b.reserve)
	default:
		b.waiting.Remove(waiter)
	}
	return ctx.Err()
}

// grantLocked serves waiting downloads while there is room for them.
func (b *ArticleBroker) grantLocked() {
	for waiter := b.waiting.Front(); waiter != nil; waiter = b.waiting.Front() {
		b.evictLocked(b.reserve)
		if b.heldBytes+b.reserve > b.bodyLimit {
			return
		}
		b.heldBytes += b.reserve
		b.peakBytes = max(b.peakBytes, b.heldBytes)
		close(b.waiting.Remove(waiter).(chan struct{}))
	}
}

// holdLocked changes the memory in use and passes on what became free.
func (b *ArticleBroker) holdLocked(change int64) {
	b.heldBytes += change
	b.peakBytes = max(b.peakBytes, b.heldBytes)
	b.grantLocked()
}

func (b *ArticleBroker) release(body *articleBody) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.releaseLocked(body)
}

func (b *ArticleBroker) releaseLocked(body *articleBody) {
	body.readers--
	if body.readers > 0 {
		return
	}
	if !body.cached {
		b.heldBytes -= body.cost
	}
	b.grantLocked()
}

// entryLocked returns what is known about an article and marks it as used.
func (b *ArticleBroker) entryLocked(messageID string) *articleCacheEntry {
	entry := b.entries[messageID]
	if entry == nil {
		return nil
	}
	if time.Since(entry.observed) >= articleTTL {
		b.dropEntryLocked(messageID, entry)
		return nil
	}
	b.entryLRU.MoveToFront(entry.entryElement)
	return entry
}

func (b *ArticleBroker) cachedHeader(messageID string, maxSnippet int) (*nntp.YencMetadata, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	entry := b.entryLocked(messageID)
	if entry == nil || !entry.hasMetadata {
		return nil, false
	}
	want := min(maxSnippet, entry.bodySize)
	if want > len(entry.prefix) {
		return nil, false
	}
	metadata := entry.metadata
	if want > 0 {
		metadata.Snippet = bytes.Clone(entry.prefix[:want])
	}
	return &metadata, true
}

// store records a downloaded article and turns its reservation into the memory
// of the body. The caller counts as a reader of the returned body.
func (b *ArticleBroker) store(messageID string, data []byte, metadata *nntp.YencMetadata) *articleBody {
	// Own the key before it is retained. Message ids decoded from a v2 .meta
	// blob alias the file's whole decompressed message-id region, so a single
	// retained id pins that NZB's entire segment map - a repair sweep filled
	// this cache with ids from hundreds of NZBs and held ~1.4GB, because the
	// entry limit bounds the key count, not the bytes each key keeps alive.
	messageID = strings.Clone(messageID)

	b.mu.Lock()
	defer b.mu.Unlock()

	if entry := b.entries[messageID]; entry != nil {
		b.dropEntryLocked(messageID, entry)
	}
	entry := b.newEntryLocked(messageID)
	entry.metadata = *metadata
	entry.metadata.Snippet = nil
	entry.hasMetadata = true
	entry.available = true
	entry.bodySize = len(data)
	entry.prefix = bytes.Clone(data[:min(len(data), maxCachedArticlePrefix)])

	body := &articleBody{data: data, cost: int64(cap(data)), readers: 1}
	if b.bodyLimit > 0 && body.cost <= b.bodyLimit {
		body.cached = true
		entry.body = body
		entry.lruElement = b.lru.PushFront(messageID)
		b.bodyBytes += body.cost
	}
	b.evictLocked(body.cost - b.reserve)
	b.holdLocked(body.cost - b.reserve)
	b.evictEntriesLocked()
	return body
}

func (b *ArticleBroker) markAvailable(messageID string) {
	messageID = strings.Clone(messageID) // owned before retention; see store
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entryLocked(messageID)
	if entry == nil {
		entry = b.newEntryLocked(messageID)
	}
	entry.available = true
	b.evictEntriesLocked()
}

func (b *ArticleBroker) newEntryLocked(messageID string) *articleCacheEntry {
	entry := &articleCacheEntry{observed: time.Now()}
	entry.entryElement = b.entryLRU.PushFront(messageID)
	b.entries[messageID] = entry
	if b.expiry == nil {
		b.expiry = time.AfterFunc(articleTTL, b.expire)
	}
	return entry
}

// dropEntryLocked forgets an article. A body that is being read stays in use
// until its last reader is done.
func (b *ArticleBroker) dropEntryLocked(messageID string, entry *articleCacheEntry) {
	b.dropBodyLocked(entry)
	b.entryLRU.Remove(entry.entryElement)
	delete(b.entries, messageID)
}

func (b *ArticleBroker) dropBodyLocked(entry *articleCacheEntry) {
	body := entry.body
	if body == nil {
		return
	}
	b.lru.Remove(entry.lruElement)
	entry.body = nil
	entry.lruElement = nil
	b.bodyBytes -= body.cost
	body.cached = false
	if body.readers == 0 {
		b.heldBytes -= body.cost
	}
}

// expire forgets old articles, so that an idle broker gives its memory back.
func (b *ArticleBroker) expire() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for messageID, entry := range b.entries {
		if time.Since(entry.observed) >= articleTTL {
			b.dropEntryLocked(messageID, entry)
		}
	}
	b.grantLocked()
	b.expiry = nil
	if len(b.entries) > 0 {
		b.expiry = time.AfterFunc(articleTTL/5, b.expire)
	}
}

// evictLocked drops the least recently used bodies until there is room for
// more bytes. A body that is being read is passed over: to drop it frees
// nothing.
func (b *ArticleBroker) evictLocked(more int64) {
	for oldest := b.lru.Back(); oldest != nil && b.heldBytes+more > b.bodyLimit; {
		entry := b.entries[oldest.Value.(string)]
		oldest = oldest.Prev()
		if entry.body.readers == 0 {
			b.dropBodyLocked(entry)
		}
	}
}

func (b *ArticleBroker) evictEntriesLocked() {
	for b.entryLimit >= 0 && len(b.entries) > b.entryLimit {
		messageID := b.entryLRU.Back().Value.(string)
		b.dropEntryLocked(messageID, b.entries[messageID])
	}
}

type slotsKey struct{}

// withSlots gives one job its own connection limit of n. Article loads made
// with the returned context use these slots, not the broker-wide ones, so
// one NZB does not wait for another. The article cache stays shared.
func withSlots(ctx context.Context, n int) context.Context {
	if ctx.Value(slotsKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, slotsKey{}, make(chan struct{}, max(n, 1)))
}

// acquire takes a slot from the job limit in ctx, or else from the broker.
// The caller releases it by receiving from the returned channel.
func (b *ArticleBroker) acquire(ctx context.Context) (chan struct{}, error) {
	slots, ok := ctx.Value(slotsKey{}).(chan struct{})
	if !ok {
		slots = b.slots
	}
	select {
	case slots <- struct{}{}:
		return slots, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
