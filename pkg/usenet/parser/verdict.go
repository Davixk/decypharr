package parser

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
)

// This file holds the rules of this fork about what a failed parse may say
// about a release. Upstream's parser has none of them.

// ErrArticlesUnavailable classifies parse-time network probe failures: the NZB
// itself was structurally valid, but every provider answered that its articles
// do not exist. Callers refuse the add or record a failed history entry, which
// lets Sonarr/Radarr move on to another release.
var ErrArticlesUnavailable = errors.New("articles missing on provider")

// ErrProbeInfrastructure classifies parse-time probe failures where the NNTP
// substrate itself failed (connection refused/reset, timeouts, auth failures,
// no acquirable provider connection) so no verdict about the articles exists.
// Callers must NOT treat this as "content is missing": marking such an entry
// failed blocklists a release that may be perfectly available once the
// substrate recovers. Unknown/ambiguous errors deliberately classify here —
// a wrong "infrastructure" verdict merely retries later, while a wrong
// "missing" verdict permanently blocklists a good release.
var ErrProbeInfrastructure = errors.New("availability probe failed: provider connectivity problem")

// classifyProbeError wraps a segment-probe failure in the sentinel matching
// its verdict: a genuine provider answer that the content is gone (430/423, or
// an article without payload) becomes ErrArticlesUnavailable, everything else
// (infrastructure and unknown errors) becomes ErrProbeInfrastructure.
func classifyProbeError(err error) error {
	if nntp.IsContentMissingError(err) {
		return ErrArticlesUnavailable
	}
	return ErrProbeInfrastructure
}

// probeFailureCounts tallies probe failures by verdict class. Failures are
// counted one by one, before errors.Join: errors.As finds only the first match
// in a joined error, so a 430 would hide an unreachable provider behind it.
type probeFailureCounts struct {
	// articlesMissing counts probes a provider genuinely answered with 430/423
	// or with an article without payload.
	articlesMissing int
	// infrastructure counts probes that failed without any article verdict
	// (connection/timeout/auth/acquire failures and unknown errors).
	infrastructure int
	// unread is the first failure that left a file unidentified although no
	// provider said that its content is gone.
	unread error
}

func (c probeFailureCounts) total() int {
	return c.articlesMissing + c.infrastructure
}

// verdict returns the sentinel the counted failures justify, or nil when none
// of them came from the network. Only when every failure is a provider's word
// that the content is gone are the articles missing.
func (c probeFailureCounts) verdict() error {
	switch {
	case c.infrastructure > 0:
		return ErrProbeInfrastructure
	case c.articlesMissing > 0:
		return ErrArticlesUnavailable
	}
	return nil
}

// countGroupFailure classifies a file-group processing failure into the
// probe-failure tally. Only failures that demonstrably came from an article
// request are counted. Content is missing only when the providers said so: any
// other reply, a corrupt article and cancellation/deadline errors leave no
// verdict. Unknown errors (corrupt archives, unsupported types,
// inconsistent segment numbering) represent real content problems and are
// deliberately NOT counted, so a genuinely unusable NZB keeps its terminal
// outcome.
func countGroupFailure(counts *probeFailureCounts, err error) {
	switch {
	case err == nil:
	case errors.Is(err, ErrArticlesUnavailable) || nntp.IsContentMissingError(err):
		counts.articlesMissing++
	case errors.Is(err, ErrProbeInfrastructure) || isUnanswered(err) || nntp.IsYencDecodeError(err):
		counts.infrastructure++
	}
}

var (
	errNoFiles           = errors.New("no files")
	errNoStreamableFiles = errors.New("no streamable files")
)

// isStructural reports whether a file group failed only because it cannot be
// streamed by its nature: it is compressed, encrypted without a usable key, or
// not in a format that is read. Such a group says nothing about the rest of the
// release. Missing volumes and failed reads do: the release is incomplete.
func isStructural(err error) bool {
	var nntpErr *nntp.Error
	if errors.Is(err, archive.ErrVolumes) || errors.As(err, &nntpErr) || isUnanswered(err) {
		return false
	}
	for _, reason := range []error{errNoFiles, errNoStreamableFiles, archive.ErrPassword, archive.ErrUnsupported, archive.ErrFormat} {
		if errors.Is(err, reason) {
			return true
		}
	}
	return false
}

// isUnanswered reports whether a request ended without any provider saying
// something about the article. A reply that is neither the article nor a word
// that it is gone, like an unknown status code, says nothing about it.
func isUnanswered(err error) bool {
	var nntpErr *nntp.Error
	if errors.As(err, &nntpErr) {
		return !nntp.IsContentMissingError(err) && !nntp.IsYencDecodeError(err)
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// probeRecorder is an article source that remembers the first request no
// provider answered. Some readers drop a failed read and go on, and then report
// a broken archive. Judged by that error alone, an outage would become a
// verdict about the content.
type probeRecorder struct {
	ArticleSource
	unanswered atomic.Pointer[error]
}

// recordProbes returns a parser that sends its requests through a new recorder.
func (p *NZBParser) recordProbes() (*NZBParser, *probeRecorder) {
	recorder := &probeRecorder{ArticleSource: p.source}
	recording := *p
	recording.source = recorder
	return &recording, recorder
}

func (r *probeRecorder) Header(ctx context.Context, messageID string, maxSnippet int) (*nntp.YencMetadata, error) {
	metadata, err := r.ArticleSource.Header(ctx, messageID, maxSnippet)
	r.observe(ctx, err)
	return metadata, err
}

func (r *probeRecorder) Read(ctx context.Context, messageID string, read func([]byte) error) error {
	err := r.ArticleSource.Read(ctx, messageID, read)
	r.observe(ctx, err)
	return err
}

func (r *probeRecorder) Stat(ctx context.Context, messageID string) error {
	err := r.ArticleSource.Stat(ctx, messageID)
	r.observe(ctx, err)
	return err
}

// observe ignores requests whose own context is done: parallel reads cancel
// each other once one of them has failed, and that one decides.
func (r *probeRecorder) observe(ctx context.Context, err error) {
	if err != nil && ctx.Err() == nil && isUnanswered(err) {
		r.unanswered.CompareAndSwap(nil, &err)
	}
}

// outage returns the first request no provider answered, or nil.
func (r *probeRecorder) outage() error {
	if err := r.unanswered.Load(); err != nil {
		return *err
	}
	return nil
}
