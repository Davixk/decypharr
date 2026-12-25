package manager

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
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
