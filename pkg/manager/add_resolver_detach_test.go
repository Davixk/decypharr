package manager

import (
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// 🔴 THE ACKNOWLEDGEMENT MUST NOT KILL THE RESOLUTION IT ACKNOWLEDGED.
//
// Production, 2026-12-25: hash 38f5dcc7… submitted to RealDebrid at :43,
// downloaded on RealDebrid at :47, then declined at :47 with "context canceled",
// and the row was failed. The qBittorrent handler passes r.Context(); past
// addSyncWindow the handler answers 200, net/http cancels that context, and the
// background resolver died on it after a SUCCESSFUL status check. 5,578 of
// those in nine days, each one failing a grab the provider had already taken.
func TestAcknowledgedAddSurvivesTheRequestContextEnding(t *testing.T) {
	originalWindow := addSyncWindow
	addSyncWindow = 30 * time.Millisecond
	t.Cleanup(func() { addSyncWindow = originalWindow })

	client := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
		recorder: &fallbackCallRecorder{},
		submitFn: func(torrent *debridTypes.Torrent) (*debridTypes.Torrent, error) {
			// Slower than the window, so the grab is acknowledged first.
			time.Sleep(200 * time.Millisecond)
			torrent.Id = "rd-1"
			return torrent, nil
		},
	}
	m := newSyncRefusalManager(t, client)
	m.capacityHold = newCapacityHoldQueue()
	jobs := make(chan *Job, 1)
	m.jobQueue = NewJobQueue(context.Background(), 1, func(_ context.Context, job *Job) { jobs <- job })
	t.Cleanup(m.jobQueue.Close)
	t.Cleanup(m.addResolvers.Wait)

	req := fallbackTestRequest("", false, nil)
	requestCtx, endRequest := context.WithCancel(context.Background())
	if err := m.AddNewTorrent(requestCtx, req); err != nil {
		t.Fatalf("the add should have been acknowledged: %v", err)
	}
	// What net/http does the moment the handler returns.
	endRequest()

	select {
	case job := <-jobs:
		if job == nil || job.DebridTorrent == nil || job.DebridTorrent.Id != "rd-1" {
			t.Fatalf("queued job = %+v, want the provider's accepted torrent rd-1", job)
		}
	case <-time.After(3 * time.Second):
		row, _ := m.queue.GetTorrent(req.Magnet.InfoHash)
		state := "missing"
		if row != nil {
			state = string(row.State) + "/" + string(row.Status)
		}
		t.Fatalf("the resolution never completed after the request ended (row %s). It is still running on the "+
			"handler's context, so acknowledging the grab cancels it and fails a release the provider accepted", state)
	}
	if row, err := m.queue.GetTorrent(req.Magnet.InfoHash); err == nil && row != nil && row.State == storage.EntryStateError {
		t.Fatalf("row is in error (%q) after a successful provider walk", row.Status)
	}
}

// A cancellation of the resolver's OWN context (shutdown) says nothing about the
// release. It must hold the grab for retry, never fail it as a refusal the arr
// then blocklists and re-searches.
func TestCancelledResolutionIsHeldNotRefused(t *testing.T) {
	originalWindow := addSyncWindow
	addSyncWindow = 30 * time.Millisecond
	t.Cleanup(func() { addSyncWindow = originalWindow })

	managerCtx, shutdown := context.WithCancel(context.Background())
	t.Cleanup(shutdown)
	client := &fakeDebridClient{
		cfg:      config.Debrid{Name: "primary", Provider: "realdebrid"},
		recorder: &fallbackCallRecorder{},
		submitFn: func(torrent *debridTypes.Torrent) (*debridTypes.Torrent, error) {
			time.Sleep(100 * time.Millisecond) // past the window: the grab is acknowledged
			shutdown()                         // the process shuts down mid-walk
			time.Sleep(20 * time.Millisecond)
			torrent.Id = "rd-2"
			return torrent, nil
		},
	}
	m := newSyncRefusalManager(t, client)
	m.ctx = managerCtx
	m.capacityHold = newCapacityHoldQueue()
	m.jobQueue = NewJobQueue(context.Background(), 1, func(context.Context, *Job) {})
	t.Cleanup(m.jobQueue.Close)

	req := fallbackTestRequest("", false, nil)
	if err := m.AddNewTorrent(context.Background(), req); err != nil {
		t.Fatalf("the add should have been acknowledged: %v", err)
	}
	m.addResolvers.Wait()

	row, err := m.queue.GetTorrent(req.Magnet.InfoHash)
	if err != nil || row == nil {
		t.Fatalf("the reservation vanished after a cancelled resolution (err %v); it must be kept for retry", err)
	}
	if row.State == storage.EntryStateError {
		t.Fatalf("a cancelled resolution failed the row (%q). Cancellation is not a content refusal: the arr would "+
			"blocklist and re-search a release nobody refused", row.Status)
	}
	if m.capacityHold.len() == 0 {
		t.Fatal("a cancelled resolution was not held for retry")
	}
}
