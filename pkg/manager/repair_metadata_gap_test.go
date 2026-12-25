package manager

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// These tests pin the rule that a gap in OUR OWN metadata is never a death
// verdict, the case-tolerant entry lookup, and the reasons every destructive log
// line must carry. Production context: repair runs with prune and arr_delete on
// and arr_search off, so a wrong `broken` deletes the entry and the arr's file
// record and nothing re-acquires it.

// refreshProbeClient is a probeClient whose GetTorrent — the call
// Manager.refreshTorrent makes, i.e. the placement refresh the read path uses —
// is scripted and counted.
type refreshProbeClient struct {
	probeClient
	refreshed       func() (*debridTypes.Torrent, error)
	getTorrentCalls atomic.Int32
}

func (c *refreshProbeClient) GetTorrent(string) (*debridTypes.Torrent, error) {
	c.getTorrentCalls.Add(1)
	if c.refreshed == nil {
		return nil, errors.New("provider: torrent not found")
	}
	return c.refreshed()
}

// payloadServer answers ranged reads with real bytes, so a payload-verified
// probe can come out healthy.
func payloadServer(t *testing.T, size int) *httptest.Server {
	t.Helper()
	payload := make([]byte, size)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, end := rangeBounds(r, len(payload))
		body := payload[start : end+1]
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("Content-Range", buildContentRange(int64(start), int64(end), int64(len(payload))))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server
}

// gapShapes are the three ways OUR placement record can lack a usable link.
var gapShapes = []struct {
	name   string
	apply  func(*storage.Entry)
	reason string
}{
	{
		name:   "no_active_placement",
		apply:  func(e *storage.Entry) { e.Providers = nil },
		reason: reasonPlacementNotFound,
	},
	{
		name: "filename_missing_from_placement",
		apply: func(e *storage.Entry) {
			e.Providers["prov"].Files = map[string]*storage.ProviderFile{"other.mkv": {Id: "f9", Link: "https://provider.invalid/f9"}}
		},
		reason: reasonPlacementFileNotFound,
	},
	{
		name: "empty_link_and_id",
		apply: func(e *storage.Entry) {
			e.Providers["prov"].Files = map[string]*storage.ProviderFile{"file.mkv": {Path: "/file.mkv"}}
		},
		reason: reasonPlacementLinkMissing,
	},
}

// TestMetadataGapIsNeverBrokenOnEitherProbePath: every gap shape, on the cheap
// CheckFile path AND the unrestrict path, is inconclusive with its precise
// reason. Before the fix the cheap path called all three broken
// (`missing_provider_link`) and the unrestrict path called empty Link+Id broken.
func TestMetadataGapIsNeverBrokenOnEitherProbePath(t *testing.T) {
	paths := []struct {
		name string
		opts RepairRunOptions
	}{
		{"checkfile_path", RepairRunOptions{}},
		{"unrestrict_path", RepairRunOptions{UnrestrictLink: true}},
	}
	for _, path := range paths {
		for _, shape := range gapShapes {
			t.Run(path.name+"/"+shape.name, func(t *testing.T) {
				client := &probeClient{linkURL: "http://127.0.0.1:1/never"}
				_, r := newProbeFixture(t, client)

				entry := probeTorrentEntry("gap-"+shape.name, "Gap.Entry")
				shape.apply(entry)
				res := r.probeTorrentFile(context.Background(), entry, entry.Files["file.mkv"], "file.mkv",
					fileResult{name: "file.mkv"}, path.opts, true, storage.HealthHealthy)

				if res.broken {
					t.Fatalf("a gap in OUR placement record probed BROKEN (reason %q). No provider was asked; with "+
						"prune+arr_delete on this deletes the entry and the arr file record", res.reason)
				}
				if res.healthy {
					t.Fatalf("a gap probed HEALTHY (reason %q); not knowing is not health either", res.reason)
				}
				if res.reason != shape.reason {
					t.Fatalf("reason = %q, want %q", res.reason, shape.reason)
				}
				if got := client.checkCalls.Load() + client.linkCalls.Load(); got != 0 {
					t.Fatalf("a gap spent %d provider probe calls; there is no link to probe", got)
				}
			})
		}
	}
}

// seedGapEntry stores a single-file torrent entry whose placement has the file
// but neither a Link nor an Id — the shape the read path refreshes on.
func seedGapEntry(t *testing.T, m *Manager, hash, name string) *storage.EntryItem {
	t.Helper()
	entry := probeTorrentEntry(hash, name)
	entry.SavePath = t.TempDir()
	entry.Providers["prov"].Files = map[string]*storage.ProviderFile{"file.mkv": {Path: "/file.mkv"}}
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("AddOrUpdate(%s): %v", hash, err)
	}
	item, err := m.storage.GetEntryItem(name)
	if err != nil || item == nil {
		t.Fatalf("GetEntryItem(%s): %v", name, err)
	}
	return item
}

// TestRefreshedGapIsReprobedAndHealthy: the provider refresh fills the gap, the
// file is re-probed once, and only the re-probe's verdict counts.
//
// Both prior states matter: a previously-healthy entry re-probes on the cheap
// CheckFile path, while a previously-broken one (the production population:
// every stored missing_provider_link record) is escalation-eligible once the
// refresh gives it a link, and re-probes on the unrestrict path.
func TestRefreshedGapIsReprobedAndHealthy(t *testing.T) {
	cases := []struct {
		name       string
		prior      storage.HealthStatus
		wantChecks int32
		wantLinks  int32
	}{
		{"prior_healthy_cheap_reprobe", storage.HealthHealthy, 1, 1},   // CheckFile, then the payload read's link
		{"prior_broken_escalated_reprobe", storage.HealthBroken, 0, 1}, // one unrestrict, reused for the payload read
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := payloadServer(t, 4096)
			const hash = "refresh-fills"
			client := &refreshProbeClient{probeClient: probeClient{linkURL: server.URL}}
			client.refreshed = func() (*debridTypes.Torrent, error) {
				return &debridTypes.Torrent{
					Id:       "placement-" + hash,
					InfoHash: hash,
					Name:     "Refreshed.Entry",
					Debrid:   "prov",
					Status:   debridTypes.TorrentStatusDownloaded,
					Files: map[string]debridTypes.File{
						"file.mkv": {Name: "file.mkv", Id: "f1", Link: "https://provider.invalid/f1", Path: "/file.mkv", Size: 4096},
					},
				}, nil
			}
			m, r := newProbeFixture(t, client)
			m.streamClient = server.Client()
			item := seedGapEntry(t, m, hash, "Refreshed.Entry")
			if err := m.storage.SaveEntryHealth(&storage.EntryHealth{EntryName: item.Name, Status: tc.prior}); err != nil {
				t.Fatalf("SaveEntryHealth: %v", err)
			}

			h, _ := r.probeEntry(context.Background(), "run-refresh-fills", &candidate{name: item.Name, item: item}, newHealCache(), RepairRunOptions{}, false)

			if h == nil || h.Status != storage.HealthHealthy {
				t.Fatalf("health = %+v, want healthy: the refresh filled the placement, so the re-probe must decide", h)
			}
			if got := client.getTorrentCalls.Load(); got != 1 {
				t.Fatalf("placement refreshes = %d, want exactly 1", got)
			}
			// The gap probe asks the provider nothing, so every probe call here
			// belongs to the single re-probe.
			if c, l := client.checkCalls.Load(), client.linkCalls.Load(); c != tc.wantChecks || l != tc.wantLinks {
				t.Fatalf("provider probe calls = check %d / link %d, want %d / %d (exactly one re-probe)", c, l, tc.wantChecks, tc.wantLinks)
			}
			stored, err := m.GetEntry(hash)
			if err != nil || stored == nil {
				t.Fatalf("GetEntry: %v", err)
			}
			if gap := placementGapReason(stored, "file.mkv"); gap != "" {
				t.Fatalf("stored placement still has gap %q after a successful refresh", gap)
			}
		})
	}
}

// TestRefreshFailureStaysInconclusive: a provider that errors, or no longer
// lists the torrent, leaves the gap inconclusive — never broken — and the
// refresh is asked once per entry per sweep even when two folders share it.
func TestRefreshFailureStaysInconclusive(t *testing.T) {
	cases := []struct {
		name      string
		refreshed func() (*debridTypes.Torrent, error)
	}{
		{"provider_error", func() (*debridTypes.Torrent, error) { return nil, debridTypes.ErrAvailabilityIndeterminate }},
		{"not_listed", nil},
		{"empty_answer", func() (*debridTypes.Torrent, error) { return nil, nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &refreshProbeClient{refreshed: tc.refreshed}
			m, r := newProbeFixture(t, client)
			item := seedGapEntry(t, m, "refresh-fails", "Gap.Movie")
			// A second folder over the SAME torrent: the sweep must not ask twice.
			twin := &storage.EntryItem{Name: "Gap.Movie.Alias", Files: item.Files}

			heal := newHealCache()
			for _, c := range []*candidate{{name: item.Name, item: item}, {name: twin.Name, item: twin}} {
				h, _ := r.probeEntry(context.Background(), "run-refresh-fails", c, heal, RepairRunOptions{}, false)
				if h == nil {
					t.Fatalf("%s: probeEntry returned nil", c.name)
				}
				if h.Status != storage.HealthUnknown {
					t.Fatalf("%s: health = %q, want unknown — a failed refresh must stay inconclusive", c.name, h.Status)
				}
				if h.BrokenCount != 0 || len(h.BrokenFiles) != 0 {
					t.Fatalf("%s: recorded %d broken files, want 0", c.name, h.BrokenCount)
				}
				if h.FailureReason != reasonPlacementLinkMissing {
					t.Fatalf("%s: failure_reason = %q, want %q", c.name, h.FailureReason, reasonPlacementLinkMissing)
				}
			}
			if got := client.getTorrentCalls.Load(); got != 1 {
				t.Fatalf("placement refreshes = %d across two folders of one torrent in one sweep, want 1", got)
			}
			if !entryExists(t, m, "refresh-fails") {
				t.Fatal("the entry row is gone; repair must never remove on a failed refresh")
			}
		})
	}
}

// refreshedTorrent is what the provider answers on refresh: the torrent, in the
// given status, carrying exactly files.
func refreshedTorrent(hash string, status debridTypes.TorrentStatus, files map[string]debridTypes.File) func() (*debridTypes.Torrent, error) {
	return func() (*debridTypes.Torrent, error) {
		return &debridTypes.Torrent{
			Id:       "placement-" + hash,
			InfoHash: hash,
			Name:     "Refreshed.Entry",
			Debrid:   "prov",
			Status:   status,
			Files:    files,
		}, nil
	}
}

// probeGapAfterRefresh seeds a gap entry, lets the provider answer the refresh
// with refreshed, and runs one probeEntry. The prior verdict is broken — the
// production population (every stored missing_provider_link record).
func probeGapAfterRefresh(t *testing.T, refreshed func() (*debridTypes.Torrent, error)) (*Manager, *refreshProbeClient, *storage.EntryHealth) {
	t.Helper()
	client := &refreshProbeClient{refreshed: refreshed}
	m, r := newProbeFixture(t, client)
	item := seedGapEntry(t, m, "after-refresh", "After.Refresh")
	if err := m.storage.SaveEntryHealth(&storage.EntryHealth{EntryName: item.Name, Status: storage.HealthBroken}); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
	h, _ := r.probeEntry(context.Background(), "run-after-refresh", &candidate{name: item.Name, item: item}, newHealCache(), RepairRunOptions{}, false)
	if h == nil {
		t.Fatal("probeEntry returned nil")
	}
	if got := client.getTorrentCalls.Load(); got != 1 {
		t.Fatalf("placement refreshes = %d, want 1", got)
	}
	return m, client, h
}

// TestRefreshedPlacementStillWithoutLinkIsBroken: the provider was just asked,
// holds the torrent `downloaded`, lists this exact file — and gives it no Link
// and no Id. That is the provider's current answer (the read path, which does
// the same refresh, fails these reads too: 8 of 8 measured in production), so
// it is broken, under a reason distinct from the old missing_provider_link.
func TestRefreshedPlacementStillWithoutLinkIsBroken(t *testing.T) {
	_, client, h := probeGapAfterRefresh(t, refreshedTorrent("after-refresh", debridTypes.TorrentStatusDownloaded,
		map[string]debridTypes.File{"file.mkv": {Name: "file.mkv", Path: "/file.mkv", Size: 4096}}))

	if h.Status != storage.HealthBroken || len(h.BrokenFiles) != 1 {
		t.Fatalf("health = %+v, want broken with one broken file: the provider's fresh answer has no link for it", h)
	}
	if got := h.BrokenFiles[0].Reason; got != reasonProviderNoLinkAfterRefresh {
		t.Fatalf("broken reason = %q, want %q (distinguishable from the legacy %q)", got, reasonProviderNoLinkAfterRefresh, reasonLegacyMissingProviderLink)
	}
	if got := client.checkCalls.Load() + client.linkCalls.Load(); got != 0 {
		t.Fatalf("%d provider probe calls with no link to probe, want 0", got)
	}
}

// TestRefreshedPlacementFileMappingMismatchIsInconclusive: the provider holds
// the torrent `downloaded`, but our filename is simply absent from the
// refreshed placement — RealDebrid packing both files into one synthetic .rar
// when unpack_rar is off, or more selected files than links yielding an empty
// file map. Content alive, mapping broken: never a death verdict.
func TestRefreshedPlacementFileMappingMismatchIsInconclusive(t *testing.T) {
	cases := []struct {
		name  string
		files map[string]debridTypes.File
	}{
		{"synthetic_rar_only", map[string]debridTypes.File{
			"Refreshed.Entry.rar": {Name: "Refreshed.Entry.rar", Id: "0", Link: "https://provider.invalid/rar", Path: "/Refreshed.Entry.rar", Size: 8192, IsRar: true},
		}},
		{"empty_file_map", map[string]debridTypes.File{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, _, h := probeGapAfterRefresh(t, refreshedTorrent("after-refresh", debridTypes.TorrentStatusDownloaded, tc.files))

			if h.Status == storage.HealthBroken || h.BrokenCount != 0 {
				t.Fatalf("health = %+v: a downloaded torrent whose files don't map onto our names was condemned. "+
					"That is our mapping, not the content", h)
			}
			if h.Status != storage.HealthUnknown || h.FailureReason != reasonProviderFileMappingMismatch {
				t.Fatalf("health = %q / %q, want unknown / %q", h.Status, h.FailureReason, reasonProviderFileMappingMismatch)
			}
			if !entryExists(t, m, "after-refresh") {
				t.Fatal("the entry row is gone")
			}
		})
	}
}

// TestRefreshedPlacementNotDownloadedStaysInconclusive: a provider that holds
// the torrent but is still downloading it has no links by design, so a missing
// link after that refresh says nothing yet.
func TestRefreshedPlacementNotDownloadedStaysInconclusive(t *testing.T) {
	_, _, h := probeGapAfterRefresh(t, refreshedTorrent("after-refresh", debridTypes.TorrentStatusDownloading,
		map[string]debridTypes.File{"file.mkv": {Name: "file.mkv", Path: "/file.mkv", Size: 4096}}))

	if h.Status != storage.HealthUnknown || h.BrokenCount != 0 {
		t.Fatalf("health = %+v, want unknown: a still-downloading placement has no links yet", h)
	}
	if h.FailureReason != reasonPlacementLinkMissing {
		t.Fatalf("failure_reason = %q, want %q", h.FailureReason, reasonPlacementLinkMissing)
	}
}

// seedCaseVariantRow stores a torrent row under an UPPER-case key and returns an
// entry item whose file carries the lower-case hash — the case-twin shape.
func seedCaseVariantRow(t *testing.T, m *Manager, upper string) *storage.EntryItem {
	t.Helper()
	entry := probeTorrentEntry(upper, "Case.Row")
	entry.SavePath = t.TempDir()
	entry.Files["file.mkv"].Size = 4096
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("AddOrUpdate(%s): %v", upper, err)
	}
	if ok, _ := m.storage.Exists(strings.ToLower(upper)); ok {
		t.Fatal("fixture invalid: the store normalised the key, so there is no case mismatch to test")
	}
	return &storage.EntryItem{
		Name: "Case.Folder",
		Files: map[string]*storage.File{
			"file.mkv": {Name: "file.mkv", InfoHash: strings.ToLower(upper), Size: 4096},
		},
	}
}

// TestCaseVariantRowIsProbedNotEntryNotFound: a file whose InfoHash differs in
// case from its live row is resolved to that row and probed, tagged
// case_variant — not condemned entry_not_found.
func TestCaseVariantRowIsProbedNotEntryNotFound(t *testing.T) {
	const upper = "ABCDEF0123456789CASE"

	t.Run("healthy_row", func(t *testing.T) {
		server := payloadServer(t, 4096)
		client := &probeClient{linkURL: server.URL}
		m, r := newProbeFixture(t, client)
		m.streamClient = server.Client()
		item := seedCaseVariantRow(t, m, upper)

		res := r.probeFile(context.Background(), item, "file.mkv", RepairRunOptions{}, false, storage.HealthHealthy, newHealCache())
		if res.broken || res.reason == "entry_not_found" {
			t.Fatalf("a live row stored under another casing probed %+v; it was condemned while alive", res)
		}
		if !res.healthy || !res.caseVariant || res.infoHash != upper {
			t.Fatalf("probed %+v, want healthy, caseVariant, infoHash=%q (the row's own key)", res, upper)
		}

		h, _ := r.probeEntry(context.Background(), "run-case", &candidate{name: item.Name, item: item}, newHealCache(), RepairRunOptions{}, false)
		if h == nil || h.Status != storage.HealthHealthy {
			t.Fatalf("health = %+v, want healthy", h)
		}
	})

	t.Run("broken_row_keeps_verdict_and_row_key", func(t *testing.T) {
		client := &probeClient{linkErr: customerror.NewContentGoneError(errors.New("410 gone"))}
		_, r := newProbeFixture(t, client)
		item := seedCaseVariantRow(t, repairManager(r), upper)

		h, _ := r.probeEntry(context.Background(), "run-case-broken", &candidate{name: item.Name, item: item}, newHealCache(), RepairRunOptions{}, false)
		if h == nil || h.Status != storage.HealthBroken || len(h.BrokenFiles) != 1 {
			t.Fatalf("health = %+v, want broken with one broken file (the provider said 410)", h)
		}
		bf := h.BrokenFiles[0]
		if bf.Reason != reasonCaseVariant+":provider_payload_missing" {
			t.Fatalf("broken reason = %q, want the case_variant tag on the real verdict", bf.Reason)
		}
		if bf.InfoHash != upper {
			t.Fatalf("broken file infohash = %q, want the row key %q — PRUNE/REPAIR look the row up by it", bf.InfoHash, upper)
		}
	})

	t.Run("truly_absent_hash_is_still_entry_not_found", func(t *testing.T) {
		_, r := newProbeFixture(t, &probeClient{})
		_ = seedCaseVariantRow(t, repairManager(r), upper)
		item := &storage.EntryItem{Name: "Ghost", Files: map[string]*storage.File{
			"file.mkv": {Name: "file.mkv", InfoHash: "abcdef0123456789cas3"},
		}}
		res := r.probeFile(context.Background(), item, "file.mkv", RepairRunOptions{}, false, storage.HealthHealthy, newHealCache())
		if !res.broken || res.reason != "entry_not_found" || res.caseVariant {
			t.Fatalf("a hash with no row in any casing probed %+v, want broken/entry_not_found", res)
		}
	})
}

func repairManager(r *Repair) *Manager { return r.manager }

// logLines parses the zerolog JSON lines whose message starts with prefix.
func logLines(t *testing.T, raw, prefix string) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(strings.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		var line map[string]any
		if err := json.Unmarshal(sc.Bytes(), &line); err != nil {
			continue
		}
		if msg, _ := line["message"].(string); strings.HasPrefix(msg, prefix) {
			out = append(out, line)
		}
	}
	return out
}

func assertReasonFields(t *testing.T, kind string, line map[string]any, wantFailure string, wantReasons []string) {
	t.Helper()
	if got, _ := line["failure_reason"].(string); got != wantFailure {
		t.Fatalf("%s line failure_reason = %q, want %q: %v", kind, got, wantFailure, line)
	}
	raw, ok := line["broken_reasons"].([]any)
	if !ok {
		t.Fatalf("%s line has no broken_reasons array: %v", kind, line)
	}
	got := make([]string, 0, len(raw))
	for _, v := range raw {
		s, _ := v.(string)
		got = append(got, s)
	}
	if !slices.Equal(got, wantReasons) {
		t.Fatalf("%s line broken_reasons = %v, want %v (sorted, de-duplicated)", kind, got, wantReasons)
	}
}

// TestDestructiveLinesCarryReasons: PRUNE (deleted AND failed) and ARR-DELETE
// lines carry the entry's failure_reason and the de-duplicated broken-file
// reasons. The health record is dropped on prune, so the line is the only trace.
func TestDestructiveLinesCarryReasons(t *testing.T) {
	m, r, arrSrv, buf := newRepairCapFixture(t, 0)
	seedBrokenEntry(t, m, "logs-a", "LogMovie")

	h := &storage.EntryHealth{
		EntryName:     "LogMovie",
		Protocol:      config.ProtocolTorrent,
		Status:        storage.HealthBroken,
		FileCount:     3,
		BrokenCount:   3,
		FailureReason: "provider_payload_missing",
		BrokenFiles: []storage.BrokenFile{
			{EntryName: "LogMovie", FileName: "file.mkv", InfoHash: "logs-a", Reason: "provider_payload_missing",
				ArrName: "radarr", ArrKind: storage.ArrKindRadarr, MediaID: 555, ArrFileID: 777},
			{EntryName: "LogMovie", FileName: "extra.mkv", InfoHash: "logs-a", Reason: "provider_payload_missing"},
			// No row behind this hash, so its DeleteEntry fails: the failure line
			// must carry the reasons too.
			{EntryName: "LogMovie", FileName: "ghost.mkv", InfoHash: "logs-ghost", Reason: "debrid_takedown"},
		},
	}
	confirmDead(h)
	run := &storage.RepairRun{ID: "run-logs"}
	var mu sync.Mutex
	r.actOnDeadEntry(context.Background(), run, &mu, "LogMovie", h, repairActions{prune: true, arrDelete: true}, nil)

	if entryExists(t, m, "logs-a") || arrSrv.deleteCalls() != 1 {
		t.Fatalf("fixture did not run the destructive path (exists=%v arr deletes=%d)", entryExists(t, m, "logs-a"), arrSrv.deleteCalls())
	}
	want := []string{"debrid_takedown", "provider_payload_missing"}
	out := buf.String()
	for _, check := range []struct{ kind, prefix string }{
		{"PRUNE deleted", "PRUNE: deleted dead entry"},
		{"PRUNE failed", "PRUNE: failed to delete dead entry"},
		{"ARR-DELETE", "ARR-DELETE: deleted arr file records"},
	} {
		lines := logLines(t, out, check.prefix)
		if len(lines) != 1 {
			t.Fatalf("%s: found %d lines, want 1; log:\n%s", check.kind, len(lines), out)
		}
		assertReasonFields(t, check.kind, lines[0], "provider_payload_missing", want)
	}
}

// TestLegacyMetadataGapVerdictIsNeverActedOn: a broken record written by the
// previous probe (`missing_provider_link`) is still on disk, and FixBroken and
// the stop-schedule pass act on stored records without re-probing. The
// destructive choke point must refuse it.
func TestLegacyMetadataGapVerdictIsNeverActedOn(t *testing.T) {
	m, r, arrSrv, _ := newRepairCapFixture(t, 0)
	seedBrokenEntry(t, m, "legacy-gap", "LegacyGap")
	h, _ := m.storage.GetEntryHealth("LegacyGap")
	h.BrokenCount = 1
	h.FailureReason = reasonLegacyMissingProviderLink
	h.BrokenFiles[0].Reason = reasonLegacyMissingProviderLink

	run := &storage.RepairRun{ID: "run-legacy"}
	var mu sync.Mutex
	r.actOnDeadEntry(context.Background(), run, &mu, "LegacyGap", h, repairActions{prune: true, arrDelete: true}, r.newDeletionBudget(run.ID))

	if !entryExists(t, m, "legacy-gap") {
		t.Fatal("PRUNE deleted an entry whose only verdict is a gap in our own record")
	}
	if got := arrSrv.totalCalls(); got != 0 {
		t.Fatalf("ARR-DELETE made %d arr calls on a metadata-gap verdict, want 0", got)
	}
	if h.ActionSkips[componentPrune] != reasonMetadataGapVerdict || h.ActionSkips[componentArrDelete] != reasonMetadataGapVerdict {
		t.Fatalf("action skips = %v, want both %q", h.ActionSkips, reasonMetadataGapVerdict)
	}
}

// countingDeleteClient fails the sweep test if the provider is asked to delete.
type countingDeleteClient struct {
	fakeDebridClient
	deletes atomic.Int32
}

func (c *countingDeleteClient) DeleteTorrent(string) error {
	c.deletes.Add(1)
	return nil
}

// TestSweepWithPruneAndArrDeleteDeletesNothingForMetadataGaps runs the sweep's
// per-entry pipeline (probeAndHealCandidates: CHECK -> REPAIR -> PRUNE /
// ARR-DELETE) with every destructive knob ON over entries whose only problem
// is a gap in our own placement record, every shape, with arr links attached so
// ARR-DELETE WOULD fire on a broken verdict. Nothing may be deleted on either
// side. The control subtest proves the doubles detect deletions.
func TestSweepWithPruneAndArrDeleteDeletesNothingForMetadataGaps(t *testing.T) {
	run := func(t *testing.T, seed func(*Manager, string, string)) (*Manager, *fakeArrServer, *countingDeleteClient, []string, map[string]*storage.EntryHealth) {
		t.Helper()
		m, r, arrSrv, _ := newRepairCapFixture(t, 0)
		client := &countingDeleteClient{fakeDebridClient: fakeDebridClient{cfg: config.Debrid{Name: "prov"}, linkErr: errProviderSaysGone, submitFn: refuseSubmit}}
		m.clients.Store("prov", client)

		cands := make(map[string]*candidate)
		names := make([]string, 0, len(gapShapes))
		hashes := make([]string, 0, len(gapShapes))
		for _, shape := range gapShapes {
			hash, name := "e2e-"+shape.name, "E2E."+shape.name
			seed(m, hash, name)
			// Seen dead yesterday, so the re-confirmation gate is open and only the
			// verdict decides what happens.
			seenDeadYesterday(t, m, name, hash)
			item, err := m.storage.GetEntryItem(name)
			if err != nil || item == nil {
				t.Fatalf("GetEntryItem(%s): %v", name, err)
			}
			cands[name] = &candidate{name: name, item: item, arrName: "radarr", arrKind: storage.ArrKindRadarr,
				contentMap: map[string]arr.ContentFile{"file.mkv": {Id: 555, FileId: 777, Name: "file.mkv"}}}
			names = append(names, name)
			hashes = append(hashes, hash)
		}
		sweep := &storage.RepairRun{ID: "run-e2e-" + t.Name(), Status: storage.RepairRunRunning}
		if err := m.storage.SaveRepairRun(sweep); err != nil {
			t.Fatalf("SaveRepairRun: %v", err)
		}
		actions := repairActions{repair: true, prune: true, arrDelete: true}
		if err := r.probeAndHealCandidates(context.Background(), sweep, cands, names, newHealCache(), RepairRunOptions{}, actions, r.newDeletionBudget(sweep.ID)); err != nil {
			t.Fatalf("probeAndHealCandidates: %v", err)
		}
		healths := make(map[string]*storage.EntryHealth)
		for _, name := range names {
			h, _ := m.storage.GetEntryHealth(name)
			healths[name] = h
		}
		return m, arrSrv, client, hashes, healths
	}

	t.Run("metadata_gaps_delete_nothing", func(t *testing.T) {
		shapeByHash := make(map[string]func(*storage.Entry))
		for _, shape := range gapShapes {
			shapeByHash["e2e-"+shape.name] = shape.apply
		}
		m, arrSrv, client, hashes, healths := run(t, func(m *Manager, hash, name string) {
			entry := probeTorrentEntry(hash, name)
			entry.SavePath = t.TempDir()
			shapeByHash[hash](entry)
			if err := m.storage.AddOrUpdate(entry); err != nil {
				t.Fatalf("AddOrUpdate(%s): %v", hash, err)
			}
		})
		if got := countExisting(t, m, hashes); got != len(hashes) {
			t.Fatalf("%d/%d metadata-gap entries remain; PRUNE deleted entries no provider condemned", got, len(hashes))
		}
		if got := arrSrv.totalCalls(); got != 0 {
			t.Fatalf("the arr received %d calls (deletes=%d); ARR-DELETE acted on a metadata gap", got, arrSrv.deleteCalls())
		}
		if got := client.deletes.Load(); got != 0 {
			t.Fatalf("the provider was asked to delete %d torrents", got)
		}
		for name, h := range healths {
			if h == nil || h.Status != storage.HealthUnknown || h.BrokenCount != 0 {
				t.Fatalf("%s health = %+v, want unknown with no broken files", name, h)
			}
		}
	})

	t.Run("control_real_provider_verdict_is_deleted", func(t *testing.T) {
		m, arrSrv, _, hashes, _ := run(t, func(m *Manager, hash, name string) {
			entry := probeTorrentEntry(hash, name)
			entry.SavePath = t.TempDir()
			entry.Providers = deadProviderPlacement(hash)
			if err := m.storage.AddOrUpdate(entry); err != nil {
				t.Fatalf("AddOrUpdate(%s): %v", hash, err)
			}
		})
		if got := countExisting(t, m, hashes); got != 0 {
			t.Fatalf("control: %d/%d provider-condemned entries remain; the doubles cannot see a delete", got, len(hashes))
		}
		if got := arrSrv.deleteCalls(); got != len(hashes) {
			t.Fatalf("control: arr deletes = %d, want %d", got, len(hashes))
		}
	})
}
