package manager

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// newAddTestManager is newVerdictTestManager with workers that process the jobs,
// and a news server that has the articles.
func newAddTestManager(t *testing.T) (*Manager, *testutil.NewsServer) {
	t.Helper()
	server := testutil.NewNewsServer(t)
	m, _ := newVerdictTestManager(t, server.Host, server.Port)
	m.usenetTimeout = 30 * time.Second
	m.processSem = make(chan struct{}, 1)
	m.jobQueue = NewJobQueue(t.Context(), 1, m.processJob)
	t.Cleanup(m.jobQueue.Close)
	return m, server
}

func addTestNZB(t *testing.T, m *Manager, content []byte, importType ImportType) (string, time.Duration, error) {
	t.Helper()
	req := NewNZBRequest("movie.nzb", t.TempDir(), content, arr.New("radarr", "", "", false, nil, "", ""),
		config.DownloadActionNone, "", importType, false)
	start := time.Now()
	id, err := m.AddNewNZB(context.Background(), req)
	return id, time.Since(start), err
}

// shortMatroska starts an MKV of 16 MiB.
const shortMatroska = matroskaHead + "\x80\x18\x53\x80\x67\x01\x00\x00\x00\x01\x00\x00\x00"

func zeroMovie() testutil.PostedFile {
	return testutil.PostedFile{Name: "movie.mkv", Data: make([]byte, 9000)}
}

// waitForEntry polls the queued row until it satisfies ok.
func waitForEntry(t *testing.T, m *Manager, id string, ok func(*storage.Entry) bool) *storage.Entry {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		entry, err := m.storage.GetQueued(id)
		if err == nil && ok(entry) {
			return entry
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued entry = %+v, err = %v", entry, err)
		}
	}
}

func TestAddRefusesPayloadThatIsNotMediaAndLeavesNothing(t *testing.T) {
	m, server := newAddTestManager(t)
	for class, data := range map[usenet.PayloadClass][]byte{
		usenet.PayloadZeros:       make([]byte, 9000),
		usenet.PayloadArchive:     append([]byte("Rar!\x1A\x07\x01\x00"), make([]byte, 9000)...),
		usenet.PayloadNoContainer: bytes.Repeat([]byte{0xAB, 0x13}, 4500),
		// The rest is there, but the MKV goes on after it.
		usenet.PayloadSizeMismatch: append([]byte(shortMatroska), make([]byte, 9000)...),
	} {
		// One name each, or the parser reads the articles of the class before.
		file := testutil.PostedFile{Name: string(class) + ".mkv", Data: data}
		id, _, err := addTestNZB(t, m, server.Post(1000, file), ImportTypeSABnzbd)
		var invalid *usenet.InvalidPayloadError
		if id != "" || !errors.As(err, &invalid) || invalid.Class != class {
			t.Fatalf("AddNewNZB = %q, %v; want a refusal for %s", id, err, class)
		}
		queued, err := m.queue.ListFilter("", "", "", nil, "", false)
		if err != nil || len(queued) != 0 {
			t.Fatalf("%s: the refusal left %d queue rows (%v)", class, len(queued), err)
		}
		if ids, err := m.usenet.NZBStorage().GetAllNZBIDs(); err != nil || len(ids) != 0 {
			t.Fatalf("%s: the refusal left %d NZBs (%v)", class, len(ids), err)
		}
	}
}

// The add returns with the verdict, not with the end of the window.
func TestAddOfMediaIsAcceptedAsSoonAsItIsChecked(t *testing.T) {
	m, server := newAddTestManager(t)
	completed := make(chan string, 1)
	m.claimedActionTestHook = func(entry *storage.Entry) { completed <- entry.InfoHash }

	media := append([]byte("\x1A\x45\xDF\xA3"), make([]byte, 9000)...)
	id, took, err := addTestNZB(t, m, server.Post(1000, testutil.PostedFile{Name: "movie.mkv", Data: media}), ImportTypeSABnzbd)
	if err != nil || id == "" {
		t.Fatalf("AddNewNZB = %q, %v; want it accepted", id, err)
	}
	if took >= nzbAddSyncWindow/2 {
		t.Fatalf("the add of a good NZB took %s", took)
	}
	select {
	case got := <-completed:
		if got != id {
			t.Fatalf("completed %q, want %q", got, id)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the accepted NZB never reached its post-download action")
	}
}

// With every processing slot taken, the add does not wait out the backlog. The
// verdict comes later and has to be on record, for good.
func TestLatePayloadVerdictFailsTheAcceptedNZB(t *testing.T) {
	m, server := newAddTestManager(t)
	m.processSem <- struct{}{}
	id, took, err := addTestNZB(t, m, server.Post(1000, zeroMovie()), ImportTypeSABnzbd)
	if err != nil || id == "" {
		t.Fatalf("AddNewNZB = %q, %v; want it accepted", id, err)
	}
	if took >= nzbAddSyncWindow {
		t.Fatalf("the add took %s while no slot was free", took)
	}
	<-m.processSem

	entry := waitForEntry(t, m, id, func(e *storage.Entry) bool { return e.State == storage.EntryStateError })
	if !strings.Contains(entry.LastError, "(zeros, first bytes 0000") {
		t.Fatalf("LastError = %q, want the class", entry.LastError)
	}
	if m.isRevivableErrorEntry(entry, false) {
		t.Fatalf("a payload verdict is revivable: %q", entry.LastError)
	}
}

func TestUnreadablePayloadIsAcceptedAndStaysQueued(t *testing.T) {
	m, server := newAddTestManager(t)
	content := server.Post(1000, zeroMovie())
	server.Fail(testutil.ArticleID("movie.mkv", 1), 1, testutil.Reply("502 too many connections"))
	id, _, err := addTestNZB(t, m, content, ImportTypeSABnzbd)
	if err != nil || id == "" {
		t.Fatalf("AddNewNZB = %q, %v; want it accepted", id, err)
	}
	entry := waitForEntry(t, m, id, func(e *storage.Entry) bool { return e.ErrorCount > 0 || e.State == storage.EntryStateError })
	if entry.State == storage.EntryStateError || entry.Status != debridTypes.TorrentStatusQueued || entry.LastError != "" {
		t.Fatalf("entry = %s/%s %q, want it queued for a retry", entry.State, entry.Status, entry.LastError)
	}
}

// Nobody behind a watch folder can pick another candidate, so it never waits, and
// the failure has to stay visible.
func TestWatchImportDoesNotWaitForThePayload(t *testing.T) {
	m, server := newAddTestManager(t)
	m.processSem <- struct{}{}
	id, took, err := addTestNZB(t, m, server.Post(1000, zeroMovie()), ImportTypeWatch)
	if err != nil || took >= addSyncWindow {
		t.Fatalf("AddNewNZB took %s, err = %v; want it accepted at once", took, err)
	}
	<-m.processSem
	waitForEntry(t, m, id, func(e *storage.Entry) bool { return e.State == storage.EntryStateError })
}
