package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// transientStatusErrors say that the question failed. None of them says
// anything about the torrent.
var transientStatusErrors = map[string]error{
	"give-up 5xx":     errors.New("GET /torrents/info gave up after 4 attempt(s): status 502: bad gateway"),
	"untyped 429":     errors.New("realdebrid API error: Status: 429"),
	"typed 429":       fmt.Errorf("%w: gave up", customerror.RateLimitedError),
	"status ceiling":  customerror.NewBackendTimeoutError(errors.New("stuck in waiting_files_selection")),
	"dropped request": context.DeadlineExceeded,
}

func TestQueuePollFailsARowOnlyOnAProviderVerdict(t *testing.T) {
	type testCase struct {
		err  error
		want storage.TorrentState
	}
	tests := map[string]testCase{
		"provider failure": {fmt.Errorf("torrent x: %w", customerror.TorrentFailedError), storage.EntryStateError},
		"not cached":       {fmt.Errorf("torrent x: %w", customerror.TorrentNotCachedError), storage.EntryStateError},
		"missing":          {customerror.TorrentNotFoundError, storage.EntryStateError},
	}
	for name, err := range transientStatusErrors {
		tests[name] = testCase{err, storage.EntryStateDownloading}
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			m := newProviderLifecycleManager(t)
			m.queue = newQueue(m.storage, "")
			m.processingEntries = xsync.NewMap[string, struct{}]()
			m.arr = arr.NewStorage()
			client := &lifecycleDebridClient{
				name: "rd",
				check: func(remote *debridTypes.Torrent) (*debridTypes.Torrent, error) {
					return remote, test.err
				},
			}
			m.clients.Store("rd", client)

			hash := strings.Repeat("a", 39) + "1"
			entry := lifecycleEntry(hash, "rd", "17")
			entry.State = storage.EntryStateDownloading
			entry.Status = debridTypes.TorrentStatusDownloading
			if err := m.queue.Add(entry); err != nil {
				t.Fatalf("queue.Add: %v", err)
			}

			m.processQueuedTorrent(entry)

			got, err := m.queue.GetTorrent(hash)
			if err != nil {
				t.Fatalf("read queue row: %v", err)
			}
			if got.State != test.want {
				t.Fatalf("row state = %q after %v, want %q", got.State, test.err, test.want)
			}
			// This path has never deleted the provider copy, whatever the verdict.
			if deleted := client.deleted(); len(deleted) != 0 {
				t.Fatalf("the queue poll deleted %v from the provider", deleted)
			}
		})
	}
}

func TestSendToDebridKeepsAnAcceptedTorrentWhenOnlyTheCheckFails(t *testing.T) {
	for name, checkErr := range transientStatusErrors {
		for _, uncached := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/uncached=%v", name, uncached), func(t *testing.T) {
				primary := &fakeDebridClient{
					cfg: config.Debrid{Name: "primary", DownloadUncached: boolPointer(uncached), Priority: 1},
					checkFn: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
						return nil, checkErr
					},
				}
				backup := &fakeDebridClient{cfg: config.Debrid{Name: "backup", DownloadUncached: boolPointer(true), Priority: 2}}

				torrent, err := fallbackTestManager(primary, backup).SendToDebrid(
					context.Background(), fallbackTestRequest("", true, boolPointer(true)))
				if err != nil {
					t.Fatalf("SendToDebrid() refused an add the provider had accepted: %v", err)
				}
				if deleted := primary.deleted(); len(deleted) != 0 {
					t.Fatalf("deleted the accepted torrent %v", deleted)
				}
				if submitted, _, _ := backup.counts(); submitted != 0 {
					t.Fatal("submitted the torrent to a second provider while the first one holds it")
				}
				if torrent.Id != "primary-id" || torrent.Debrid != "primary" ||
					torrent.Status != debridTypes.TorrentStatusDownloading || torrent.DownloadUncached != uncached {
					t.Fatalf("returned torrent cannot be polled: id=%q debrid=%q status=%q uncached=%v",
						torrent.Id, torrent.Debrid, torrent.Status, torrent.DownloadUncached)
				}
			})
		}
	}
}

func TestSendToDebridCleansUpAfterAProviderVerdict(t *testing.T) {
	for name, checkErr := range map[string]error{
		"failed":     fmt.Errorf("torrent x: %w", customerror.TorrentFailedError),
		"not cached": fmt.Errorf("torrent x: %w", customerror.TorrentNotCachedError),
		"missing":    customerror.TorrentNotFoundError,
		// RealDebrid has no slot for the file selection. The add is held and
		// submitted again, so a copy left behind would become a duplicate.
		"slots full": customerror.TooManyActiveDownloadsError,
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeDebridClient{
				cfg: config.Debrid{Name: "rd", DownloadUncached: boolPointer(true)},
				checkFn: func(torrent *debridTypes.Torrent) (*debridTypes.Torrent, error) {
					return nil, checkErr
				},
			}
			_, err := fallbackTestManager(client).SendToDebrid(
				context.Background(), fallbackTestRequest("rd", false, boolPointer(true)))
			if !errors.Is(err, checkErr) {
				t.Fatalf("SendToDebrid() error = %v, want it to keep the type of %v", err, checkErr)
			}
			if deleted := client.deleted(); len(deleted) != 1 || deleted[0] != "rd-id" {
				t.Fatalf("cleanup = %v, want [rd-id]", deleted)
			}
		})
	}
}
