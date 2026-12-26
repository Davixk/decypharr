package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const matroskaHead = "\x1A\x45\xDF\xA3"

// The articles of all these files exist and can be read, so only the content tells
// them from a healthy one.
func TestVerifyContentCondemnsByClassAndOnlyOnTheSecondSighting(t *testing.T) {
	for class, tc := range map[string]struct{ head, hex string }{
		"zeros":             {"", "00000000000000000000000000000000"},
		"archive_signature": {"7z\xBC\xAF\x27\x1C\x00\x04", "377abcaf271c00040000000000000000"},
		"no_container":      {"\xAB\x13\x37", "ab133700000000000000000000000000"},
	} {
		t.Run(class, func(t *testing.T) {
			f := newReconfirmFixture(t, class)
			logs := &syncBuffer{}
			f.r.logger = f.r.logger.Output(logs)
			config.Get().Repair.VerifyContent = true
			f.server.head = func(string) string { return tc.head }

			run := f.sweep(t)
			f.requireUntouched(t, "after one sighting")
			h := f.health(t)
			reason := "payload_signature_invalid:" + class
			if h.Status != storage.HealthBroken || h.BrokenFiles[0].Reason != reason {
				t.Fatalf("health = %s %+v, want broken/%s", h.Status, h.BrokenFiles, reason)
			}
			if !strings.Contains(h.BrokenFiles[0].Detail, tc.hex) {
				t.Errorf("detail = %q, want the first bytes", h.BrokenFiles[0].Detail)
			}
			lines := brokenVerdictLines(t, logs)
			if len(lines) != 1 {
				t.Fatalf("%d verdict lines, want exactly 1", len(lines))
			}
			requireFields(t, lines[0], map[string]any{"reason": reason, "payload_class": class, "head": tc.hex})
			for _, component := range []string{componentPrune, componentArrDelete} {
				if got := h.ActionSkips[component]; got != reasonAwaitingReconfirmation {
					t.Errorf("%s skip = %q, want %q", component, got, reasonAwaitingReconfirmation)
				}
			}
			if run.Stats.AwaitingReconfirmation != 1 || run.Stats.Deletions != 0 {
				t.Errorf("stats = %+v, want one entry awaiting reconfirmation", run.Stats)
			}

			f.age(t, 5*time.Hour)
			f.sweep(t)
			f.requireUntouched(t, "after a second sighting only 5h later")

			f.age(t, 7*time.Hour)
			f.sweep(t)
			if entryExists(t, f.m, f.hash) || f.arrSrv.deleteCalls() != 1 {
				t.Fatalf("exists = %v, arr deletes = %d; want the confirmed verdict acted on",
					entryExists(t, f.m, f.hash), f.arrSrv.deleteCalls())
			}
		})
	}
}

func TestVerifyContentPassesMediaAndIsOffByDefault(t *testing.T) {
	m, r, _, server, _ := newLiveNZBFixture(t, "Signature")
	if h := probeByName(t, m, r, "Signature"); h.Status != storage.HealthHealthy {
		t.Fatalf("knob off: %s (%s), want healthy", h.Status, h.FailureReason)
	}
	config.Get().Repair.VerifyContent = true
	server.head = func(string) string { return matroskaHead }
	if h := probeByName(t, m, r, "Signature"); h.Status != storage.HealthHealthy {
		t.Fatalf("knob on: %s (%s), want healthy", h.Status, h.FailureReason)
	}
}

// One good file must not vouch for the others of its NZB.
func TestVerifyContentReadsEveryFile(t *testing.T) {
	m, r, u, server, _ := newLiveNZBFixture(t, "Other")
	config.Get().Repair.VerifyContent = true
	server.head = func(command string) string {
		if strings.Contains(command, "scrambled") {
			return "\xAB\x13\x37"
		}
		return matroskaHead
	}
	file := func(name, id string) storage.NZBFile {
		return storage.NZBFile{Name: name, Size: 4096, Segments: []storage.NZBSegment{{Number: 1, MessageID: id, Bytes: 4096, EndOffset: 4095}}}
	}
	if err := u.NZBStorage().AddNZB(&storage.NZB{ID: "nzb-Season", TotalSize: 8192,
		Files: []storage.NZBFile{file("e01.mkv", "good@seg"), file("e02.mkv", "scrambled@seg")}}); err != nil {
		t.Fatalf("AddNZB: %v", err)
	}
	entry := nzbProbeEntry("nzb-Season", "Season")
	entry.Files = map[string]*storage.File{}
	for _, name := range []string{"e01.mkv", "e02.mkv"} {
		entry.Files[name] = &storage.File{Name: name, InfoHash: entry.InfoHash, Size: 4096, AddedOn: entry.AddedOn}
	}
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	h := probeByName(t, m, r, "Season")
	if len(h.BrokenFiles) != 1 || h.BrokenFiles[0].FileName != "e02.mkv" {
		t.Fatalf("broken files = %+v, want only e02.mkv", h.BrokenFiles)
	}
}

func TestVerifyContentWithoutTheBytesIsNoPayloadVerdict(t *testing.T) {
	f := newReconfirmFixture(t, "Unread")
	config.Get().Repair.VerifyContent = true
	entry, err := f.m.storage.Get(f.hash)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	for mode, want := range map[int32]fileResult{
		newsDown:        {reason: "usenet_payload_indeterminate"},
		newsBodyMissing: {reason: "usenet_payload_missing", broken: true},
	} {
		f.server.mode.Store(mode)
		got := f.r.verifySignature(context.Background(), entry, "movie.mkv", fileResult{name: "movie.mkv"})
		if got.healthy || got.broken != want.broken || got.reason != want.reason {
			t.Errorf("mode %d: %+v, want %+v", mode, got, want)
		}
	}

	// Nor does an unanswered probe confirm an earlier verdict.
	f.server.mode.Store(newsAlive)
	f.sweep(t)
	f.age(t, 48*time.Hour)
	f.server.mode.Store(newsDown)
	f.sweep(t)
	f.requireUntouched(t, "a sighting followed by an outage")
}

// shortMatroskaReason is the finding for shortMatroska in a file of 4096 bytes, the
// size that all files of these fixtures have.
const shortMatroskaReason = "size_mismatch:16777233/4096"

// newReportOnlyFixture is a reconfirmFixture in which everything that deletes fails
// the test, and whose file was seen dead long enough ago that one more sighting
// would have it deleted.
func newReportOnlyFixture(t *testing.T, name string) *reconfirmFixture {
	t.Helper()
	f := newReconfirmFixture(t, name)
	forbidden := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		t.Errorf("the arr was called: %s %s", r.Method, r.URL)
	}))
	t.Cleanup(forbidden.Close)
	f.m.arr.AddOrUpdate(arr.NewWithOptions("radarr", forbidden.URL, "test-token", arr.Options{}))
	repair := &config.Get().Repair
	repair.VerifySize = true
	repair.Prune, repair.ArrDelete, repair.ArrSearch, repair.ArrBlocklist = true, new(bool), true, true
	*repair.ArrDelete = true
	f.server.head = func(string) string { return shortMatroska }

	prior := &storage.EntryHealth{EntryName: f.name}
	prior.ObserveDead(f.key, observedByCheck, time.Now().Add(-48*time.Hour))
	if err := f.m.storage.SaveEntryHealth(prior); err != nil {
		t.Fatal(err)
	}
	return f
}

// requireOnlyReported checks that the file is listed as short, and that nothing on
// record could make a component act on it.
func (f *reconfirmFixture) requireOnlyReported(t *testing.T, when string) {
	t.Helper()
	f.requireUntouched(t, when)
	h := f.health(t)
	if len(h.Findings) != 1 || h.Findings[0].Reason != shortMatroskaReason || h.Findings[0].FileName != "movie.mkv" ||
		h.Findings[0].InfoHash != f.hash || h.Findings[0].SeenAt.IsZero() {
		t.Fatalf("%s: findings = %+v, want %s", when, h.Findings, shortMatroskaReason)
	}
	if h.Status == storage.HealthBroken || len(h.BrokenFiles) != 0 || len(h.DeadObservations) != 0 {
		t.Fatalf("%s: health = %s %+v %+v, want nothing that can be acted on", when, h.Status, h.BrokenFiles, h.DeadObservations)
	}
	entry, err := f.m.storage.Get(f.hash)
	if err != nil || entry.Bad || len(entry.Files) != 1 || entry.Files["movie.mkv"].Deleted {
		t.Fatalf("%s: entry = %+v, %v; want it unchanged", when, entry, err)
	}
	nzb, err := f.m.usenet.GetNZB(f.hash)
	if err != nil || nzb.IsBad || nzb.Files[0].IsDeleted {
		t.Fatalf("%s: NZB = %+v, %v; want it unmarked", when, nzb, err)
	}
}

func TestVerifySizeOnlyReports(t *testing.T) {
	for name, verifyContent := range map[string]bool{"alone": false, "with verify_content": true} {
		t.Run(name, func(t *testing.T) {
			f := newReportOnlyFixture(t, "Short")
			config.Get().Repair.VerifyContent = verifyContent
			for _, when := range []string{"first sweep", "second sweep"} {
				run := f.sweep(t)
				f.requireOnlyReported(t, when)
				if h := f.health(t); h.Status != storage.HealthHealthy || h.FailureReason != "" {
					t.Fatalf("%s: health = %s (%s), want healthy", when, h.Status, h.FailureReason)
				}
				if s := run.Stats; s.Deletions != 0 || s.AwaitingReconfirmation != 0 || s.Broken != 0 {
					t.Fatalf("%s: stats = %+v", when, s)
				}
			}
			// The manual path acts on stored records without a new probe.
			if _, err := f.r.FixBroken(t.Context(), []string{f.name}, nil); err == nil || !strings.Contains(err.Error(), "no fixable broken entries") {
				t.Fatalf("FixBroken = %v, want nothing to fix", err)
			}
			f.requireOnlyReported(t, "after FixBroken")
		})
	}
}

// A size that could not be read is neither a finding nor the end of one, and even an
// article that is gone does not condemn from here.
func TestVerifySizeWithoutAnAnswerIsRetried(t *testing.T) {
	f := newReportOnlyFixture(t, "Unread")
	f.sweep(t)
	f.requireOnlyReported(t, "first sweep")

	entry, err := f.m.storage.Get(f.hash)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []int32{newsDown, newsBodyMissing} {
		f.server.mode.Store(mode)
		got := f.r.verifySize(t.Context(), entry, "movie.mkv", fileResult{name: "movie.mkv", healthy: true})
		if got.healthy || got.broken || got.sizeChecked || got.reason != reasonUsenetSizeIndeterminate || !probeReasonIsRetryable(got.reason) {
			t.Fatalf("mode %d: %+v, want no verdict", mode, got)
		}
	}
	f.server.mode.Store(newsDown)
	f.sweep(t)
	f.requireOnlyReported(t, "an outage")
	if h := f.health(t); h.Status != storage.HealthUnknown || !h.IsDue(time.Now().Add(repairIndeterminateRetry), 168*time.Hour) {
		t.Fatalf("health = %s, next check %s; want an early retry", h.Status, h.NextCheckDueAt)
	}

	// An answer replaces the finding.
	f.server.mode.Store(newsAlive)
	f.server.head = func(string) string { return matroskaHead }
	f.sweep(t)
	if h := f.health(t); h.Status != storage.HealthHealthy || len(h.Findings) != 0 {
		t.Fatalf("health = %s %+v, want it cleared", h.Status, h.Findings)
	}
}

func TestVerifySizeIsOffByDefault(t *testing.T) {
	m, r, _, server, _ := newLiveNZBFixture(t, "Off")
	server.head = func(string) string { return shortMatroska }
	if h := probeByName(t, m, r, "Off"); h.Status != storage.HealthHealthy || len(h.Findings) != 0 {
		t.Fatalf("health = %s %+v, want healthy without findings", h.Status, h.Findings)
	}
}
