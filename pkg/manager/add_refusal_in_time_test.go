package manager

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A refusal has to reach the arr while it still waits on the add. It was held
// back by a listing of the whole account, so the arr was told the grab is
// accepted, saw it fail, searched again and grabbed the same release: 1,594
// grabs of 216 releases in one day.
func TestRefusalReachesTheArrWithoutListingTheAccount(t *testing.T) {
	var listings atomic.Int32
	release := make(chan struct{})
	client := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
		recorder: &fallbackCallRecorder{},
		submitFn: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			return nil, customerror.NewAddNotCreated(errors.New("realdebrid API error: Status: 451"))
		},
		allTorrentsFn: func() ([]*debridTypes.Torrent, error) {
			listings.Add(1)
			<-release // a large account outlasts any window
			return nil, nil
		},
	}
	m := newSyncRefusalManager(t, client)
	m.reconcileList = newReconcileListing()
	t.Cleanup(m.addResolvers.Wait)
	t.Cleanup(func() { close(release) })

	// The second add is answered from the cooldown, without a request.
	for attempt := 1; attempt <= 2; attempt++ {
		req := fallbackTestRequest("", false, nil)
		if err := m.AddNewTorrent(context.Background(), req); err == nil {
			t.Fatalf("add %d was acknowledged although the provider had refused it", attempt)
		}
		if row, _ := m.queue.GetTorrent(req.Magnet.InfoHash); row != nil {
			t.Fatalf("add %d left a row in state %s behind", attempt, row.State)
		}
	}
	if got := listings.Load(); got != 0 {
		t.Fatalf("listed the account %d times for a refusal", got)
	}
	if client.submitCalls != 1 {
		t.Fatalf("asked the provider %d times, want once", client.submitCalls)
	}
}

// The control: when the answer was lost, the listing still finds the transfer.
func TestLostAnswerStillFindsTheTransfer(t *testing.T) {
	req := fallbackTestRequest("", false, nil)
	client := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
		recorder: &fallbackCallRecorder{},
		submitFn: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			return nil, errors.New("request failed after 1 attempt(s): EOF")
		},
		allTorrentsFn: func() ([]*debridTypes.Torrent, error) {
			return []*debridTypes.Torrent{{Id: "landed", InfoHash: req.Magnet.InfoHash}}, nil
		},
	}
	m := newSyncRefusalManager(t, client)
	m.reconcileList = newReconcileListing()
	jobs := make(chan *Job, 1)
	m.jobQueue = NewJobQueue(context.Background(), 1, func(_ context.Context, job *Job) { jobs <- job })
	t.Cleanup(m.jobQueue.Close)
	t.Cleanup(m.addResolvers.Wait)

	if err := m.AddNewTorrent(context.Background(), req); err != nil {
		t.Fatalf("the add landed, but it was refused: %v", err)
	}
	select {
	case job := <-jobs:
		if job.DebridTorrent == nil || job.DebridTorrent.Id != "landed" {
			t.Fatalf("job carries %+v, want the transfer that landed", job.DebridTorrent)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no job for the transfer that landed")
	}
}

// RealDebrid refuses to add some torrents that the account already holds. The
// library knows them, so the grab is served from there. The copy belongs to the
// library: a grab that cannot use it must not delete it.
func TestRefusedAddUsesTheCopyInTheLibrary(t *testing.T) {
	for name, test := range map[string]struct {
		edit    func(*storage.Entry)
		status  debridTypes.TorrentStatus
		err     error
		noFiles bool
		used    bool
	}{
		"finished copy":          {status: debridTypes.TorrentStatusDownloaded, used: true},
		"no longer served":       {status: debridTypes.TorrentStatusError, err: customerror.TorrentFailedError},
		"gone from account":      {err: customerror.TorrentNotFoundError},
		"not finished":           {status: debridTypes.TorrentStatusDownloading},
		"no links for its files": {status: debridTypes.TorrentStatusDownloaded, noFiles: true},
		"marked as bad":          {edit: func(e *storage.Entry) { e.Bad = true }, status: debridTypes.TorrentStatusDownloaded},
		"on another provider": {edit: func(e *storage.Entry) {
			e.Providers = map[string]*storage.ProviderEntry{"other": e.Providers["primary"]}
		}, status: debridTypes.TorrentStatusDownloaded},
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeDebridClient{
				cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
				recorder: &fallbackCallRecorder{},
				submitFn: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
					return nil, customerror.NewAddNotCreated(errors.New("realdebrid API error: Status: 451"))
				},
				updateFn: func(torrent *debridTypes.Torrent) error {
					if torrent.Id != "library-copy" {
						t.Errorf("checked %q, want the copy in the library", torrent.Id)
					}
					torrent.Status = test.status
					if !test.noFiles {
						torrent.Files = map[string]debridTypes.File{"a.mkv": {Name: "a.mkv", Size: 1}}
					}
					return test.err
				},
			}
			m := newSyncRefusalManager(t, client)
			req := fallbackTestRequest("", false, nil)
			entry := &storage.Entry{
				InfoHash: strings.ToLower(req.Magnet.InfoHash),
				Name:     "in the library",
				Protocol: config.ProtocolTorrent,
				Providers: map[string]*storage.ProviderEntry{
					"primary": {Provider: "primary", ID: "library-copy", Status: debridTypes.TorrentStatusDownloaded},
				},
			}
			if test.edit != nil {
				test.edit(entry)
			}
			if err := m.storage.AddOrUpdate(entry); err != nil {
				t.Fatal(err)
			}

			got, err := m.SendToDebrid(context.Background(), req)
			if used := err == nil && got != nil && got.Id == "library-copy"; used != test.used {
				t.Fatalf("used the copy = %v, want %v (torrent %+v, err %v)", used, test.used, got, err)
			}
			if len(client.deleteIDs) != 0 {
				t.Fatalf("deleted %v, which the library still uses", client.deleteIDs)
			}
		})
	}
}
