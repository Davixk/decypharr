package customerror

import (
	"errors"
	"testing"
)

func TestOnlyProviderAnswersAreTerminal(t *testing.T) {
	for _, err := range []error{TorrentNotCachedError, TorrentFailedError} {
		if !IsTerminalTorrentError(err) {
			t.Errorf("IsTerminalTorrentError(%v) = false", err)
		}
		// These judge one transfer on one provider. Read as a content verdict
		// they would let repair condemn the entry.
		if IsContentPermanentlyGone(err) || IsContentTakedown(err) {
			t.Errorf("%v reads as a content death verdict", err)
		}
	}
	for _, err := range []error{
		errors.New("connection reset"), RateLimitedError, TooManyActiveDownloadsError,
		TorrentNotFoundError, HosterUnavailableError, NewBackendTimeoutError(nil),
	} {
		if IsTerminalTorrentError(err) {
			t.Errorf("IsTerminalTorrentError(%v) = true", err)
		}
	}
}
