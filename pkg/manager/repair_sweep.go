package manager

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

const (
	// repairProbeReadBytes is how much REAL payload a CHECK probe transfers at
	// each sampled offset to prove a file is servable. Metadata-level probes
	// (NNTP STAT, a hoster availability call, a HEAD served from cached
	// metadata) move zero bytes, which is precisely how a 100%-unreadable entry
	// recorded `healthy` with broken_count 0.
	repairProbeReadBytes = 256 * 1024

	// repairProbeSamplePoints is how many offsets the payload verification
	// samples: head, evenly spaced interior offsets, and the tail. A GOOD HEAD
	// IS NOT PROOF OF HEALTH — a live 3.2 GB file served 0%, 25% and 50%
	// correctly, returned a success status with ZERO bytes at 75%, and a
	// permanent 410 at the tail. Head-only verification would have called it
	// healthy. Tunable: raising it linearly raises sweep cost.
	repairProbeSamplePoints = 5

	// repairProbeReadTimeout bounds one file's whole payload verification (all
	// sample points) so a stalled provider degrades the probe to `unknown`
	// instead of hanging the sweep.
	repairProbeReadTimeout = 2 * time.Minute

	// repairIndeterminateRetry is how soon an entry whose CHECK reached no
	// verdict is re-examined. Far shorter than the recheck interval so
	// `unknown` cannot become a permanent resting state.
	repairIndeterminateRetry = 6 * time.Hour

	// repairProbeVersion is the identity of the probe algorithm implemented in
	// THIS file, stamped onto every verdict it writes so a verdict produced by an
	// older algorithm can be recognised and re-probed rather than trusted.
	//
	// BUMP IT WHENEVER THE PROBE LOGIC BELOW CHANGES IN A WAY THAT COULD CHANGE A
	// VERDICT — a new sentinel classified as dead, a different sample ladder, a
	// path that stops failing open. The constant itself lives in pkg/storage
	// because its READER, EntryHealth.IsDue, cannot import pkg/manager; bump it
	// there (storage.RepairProbeVersion) and this alias follows.
	repairProbeVersion = storage.RepairProbeVersion
)

// candidate is the unit of work for a sweep. One per entry-folder.
//
// item is loaded lazily: enumeration records only the entry name (cheap,
// index-only) so a sweep doesn't decode and hold every entry body at once.
// probeEntry populates item just before probing and the worker releases it
// straight after, bounding resident entry bodies to the in-flight worker count
// rather than the whole store.
type candidate struct {
	name       string
	item       *storage.EntryItem
	arrName    string
	arrKind    storage.ArrKind
	contentMap map[string]arr.ContentFile // file_name -> Arr metadata when source=arr
}

// healCache is the per-sweep memo. It started as the auto-heal memo — per-infohash
// re-insert results, so duplicate torrent sightings don't trigger repeated
// re-inserts (a stored nil means "healed"; a non-nil error means "previously
// failed") — and also carries the two other things a sweep must do at most once:
// the placement refresh asked of a provider when OUR record has a gap
// (refreshes), and the case-insensitive index of main-store keys (caseIndex).
type healCache struct {
	sf      singleflight.Group
	results *xsync.Map[string, error] // infohash -> heal error (nil if healed)

	refreshSF singleflight.Group
	refreshes *xsync.Map[string, error] // row key -> placement refresh error (nil if refreshed)

	caseOnce  sync.Once
	caseIndex map[string][]string // strings.ToLower(key) -> every main-store key in that casing family
}

func newHealCache() *healCache {
	return &healCache{
		results:   xsync.NewMap[string, error](),
		refreshes: xsync.NewMap[string, error](),
	}
}

// do runs fix at most once per infohash, deduplicating concurrent callers via
// singleflight and memoizing the result for subsequent calls.
func (c *healCache) do(infoHash string, fix func() error) error {
	if c == nil || infoHash == "" {
		return fix()
	}
	if v, ok := c.results.Load(infoHash); ok {
		return v
	}
	_, err, _ := c.sf.Do(infoHash, func() (any, error) {
		if v, ok := c.results.Load(infoHash); ok {
			return nil, v
		}
		err := fix()
		c.results.Store(infoHash, err)
		return nil, err
	})
	return err
}

// refreshOnce runs refresh at most once per row key per sweep, with the same
// singleflight + memo discipline as do. A nil cache (no sweep context) simply
// runs refresh.
func (c *healCache) refreshOnce(key string, refresh func() error) error {
	if c == nil || key == "" {
		return refresh()
	}
	if v, ok := c.refreshes.Load(key); ok {
		return v
	}
	_, err, _ := c.refreshSF.Do(key, func() (any, error) {
		if v, ok := c.refreshes.Load(key); ok {
			return nil, v
		}
		err := refresh()
		c.refreshes.Store(key, err)
		return nil, err
	})
	return err
}

// caseVariants returns every main-store key that equals hash case-insensitively
// but is not hash itself, sorted for determinism. The index is built once per
// sweep, lazily, and only when an exact lookup has already missed — a library
// with no case twins never pays for it. A nil cache scans on demand.
func (c *healCache) caseVariants(s *storage.Storage, hash string) []string {
	var index map[string][]string
	if c == nil {
		index = buildCaseIndex(s)
	} else {
		c.caseOnce.Do(func() { c.caseIndex = buildCaseIndex(s) })
		index = c.caseIndex
	}
	var out []string
	for _, key := range index[strings.ToLower(hash)] {
		if key != hash && strings.EqualFold(key, hash) {
			out = append(out, key)
		}
	}
	return out
}

// buildCaseIndex walks the main store's in-memory key index (ForEachMeta: no
// disk reads, no decode) and groups keys by lower-cased form.
func buildCaseIndex(s *storage.Storage) map[string][]string {
	index := make(map[string][]string)
	if s == nil {
		return index
	}
	_ = s.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
		if meta == nil || meta.InfoHash == "" || strings.HasPrefix(meta.InfoHash, "__") {
			return nil
		}
		lower := strings.ToLower(meta.InfoHash)
		index[lower] = append(index[lower], meta.InfoHash)
		return nil
	})
	for _, keys := range index {
		sort.Strings(keys)
	}
	return index
}

// fileResult is the outcome of probing one file in an entry.
type fileResult struct {
	name      string
	entryName string // entry folder the file belongs to, for the log
	infoHash  string
	protocol  config.Protocol
	healthy   bool
	broken    bool
	reason    string // populated only when broken or unknown
	detail    string // error text behind a broken verdict, see condemn
	// recordedOnly: broken, but on the strength of an earlier verdict alone. The
	// provider was asked again and gave no answer, so this probe is not a
	// sighting and cannot confirm a deletion.
	recordedOnly bool
	// caseVariant is set when the file's InfoHash had no exact main-store row
	// and the probe resolved it to a row stored under another casing; infoHash
	// then holds that row's key. tagCaseVariant folds it into reason once the
	// probe (and any re-probe) is final, so the retry and gap logic still see
	// the plain verdict reason.
	caseVariant bool
	// sizeChecked is set once the size check got an answer. short then holds what
	// it found, if anything. Neither has a say in healthy or broken.
	sizeChecked bool
	short       *usenet.SizeMismatch
}

// recordFindings puts what the size check found on the health record. A file that
// was not checked, or gave no answer, keeps its earlier finding: a repair that
// changes the file drops the whole record.
func recordFindings(h *storage.EntryHealth, item *storage.EntryItem, results []fileResult, at time.Time) {
	earlier := h.Findings
	h.Findings = nil
	for _, res := range results {
		infoHash := res.infoHash
		if file := item.Files[res.name]; infoHash == "" && file != nil {
			infoHash = file.InfoHash
		}
		switch {
		case res.short != nil:
			h.Findings = append(h.Findings, storage.FileFinding{FileName: res.name, InfoHash: infoHash, Reason: res.short.String(), SeenAt: at})
		case !res.sizeChecked:
			for _, f := range earlier {
				if f.FileName == res.name && f.InfoHash == infoHash {
					h.Findings = append(h.Findings, f)
				}
			}
		}
	}
}

// Sources of a storage.DeadObservation.
const (
	observedByCheck     = "check"
	observedByEnumerate = "enumerate"
	observedByRead      = "read"
)

// recordDeadObservations folds one finished probe into the sightings PRUNE and
// ARR-DELETE wait on. Seen dead again: extend. Alive, or asked without reaching a
// verdict: start over, because the earlier sighting may have been the anomaly.
// Not asked at all: leave as is.
//
// ENUMERATE's sightings survive an undecided CHECK. Both visit a provider-
// reported-dead entry in the same run, and a CHECK that cannot decide about it
// would otherwise reset the clock every night. A healthy CHECK still clears them.
func recordDeadObservations(h *storage.EntryHealth, item *storage.EntryItem, results []fileResult, at time.Time) {
	current := make(map[string]struct{}, len(results))
	for _, res := range results {
		infoHash := res.infoHash
		if file := item.Files[res.name]; infoHash == "" && file != nil {
			infoHash = file.InfoHash
		}
		key := storage.DeadObservationKey(infoHash, res.name)
		current[key] = struct{}{}
		switch {
		case res.broken && !res.recordedOnly:
			h.ObserveDead(key, observedByCheck, at)
		case !res.broken && !res.healthy && (!probeAsked(res.reason) || h.DeadObservations[key].Source == observedByEnumerate):
		default:
			delete(h.DeadObservations, key)
		}
	}
	for key := range h.DeadObservations {
		if _, ok := current[key]; !ok {
			delete(h.DeadObservations, key)
		}
	}
}

// probeAsked reports whether an undecided result came from a probe that ran.
func probeAsked(reason string) bool {
	switch strings.TrimPrefix(reason, reasonCaseVariant+":") {
	case "protocol_skipped", "context_cancelled":
		return false
	}
	return true
}

// unconfirmedBrokenFile returns the first broken file that has not been seen dead
// twice, interval apart, or nil when the whole verdict is confirmed. It covers
// every reason and both protocols on purpose: a reason somebody adds later is
// gated without anyone remembering to list it.
func unconfirmedBrokenFile(h *storage.EntryHealth, interval time.Duration) *storage.BrokenFile {
	for i := range h.BrokenFiles {
		bf := &h.BrokenFiles[i]
		if !h.DeadConfirmed(storage.DeadObservationKey(bf.InfoHash, bf.FileName), interval) {
			return bf
		}
	}
	return nil
}

// maxVerdictDetail bounds the error text persisted per broken file, in bytes.
const maxVerdictDetail = 300

// condemn records a broken verdict on res together with the evidence for it:
// one Warn line now, and the error text on the health record (BrokenFile.Detail)
// for as long as that record lives. A broken verdict is what PRUNE and
// ARR-DELETE act on, and once the error was discarded nothing could say which
// provider answered what.
func (r *Repair) condemn(res fileResult, kind, reason string, err error) fileResult {
	res.broken = true
	res.reason = reason
	if err == nil {
		err = errors.New("the read reported success but returned no bytes")
	}
	replies := nntp.FormatProviderReplies(nntp.ProviderReplies(err))
	res.detail = err.Error()
	if replies != "" {
		// First, so truncation cuts the prose and not the answers.
		res.detail = "[" + replies + "] " + res.detail
	}
	if len(res.detail) > maxVerdictDetail {
		res.detail = strings.ToValidUTF8(res.detail[:maxVerdictDetail], "")
	}

	event := r.logger.Warn().
		Err(err).
		Str("component", "CHECK").
		Str("entry", res.entryName).
		Str("file", res.name).
		Str("infohash", res.infoHash).
		Str("kind", kind).
		Str("reason", reason)
	if replies != "" {
		event = event.Str("provider_replies", replies)
	}
	var probe *usenet.ReadProbeError
	if errors.As(err, &probe) {
		event = event.Int64("offset", probe.Offset).
			Int64("window", probe.Window).
			Int64("read", probe.Read).
			Int64("reader_size", probe.ReaderSize)
		if probe.SegmentBytes > 0 {
			event = event.Int64("segment_bytes", probe.SegmentBytes)
		}
	}
	var invalid *usenet.InvalidPayloadError
	if errors.As(err, &invalid) {
		event = event.Str("payload_class", string(invalid.Class)).Str("head", invalid.HeadHex())
	}
	event.Msg("CHECK: file is broken")
	return res
}

// reasonCaseVariant tags a file whose InfoHash only matched its entry row
// case-insensitively. On a healthy file it is the whole reason; on a broken or
// unknown one it prefixes the verdict reason so neither is lost.
const reasonCaseVariant = "case_variant"

// Our-own-metadata gap reasons. Each says OUR record lacks something — the
// active placement, the placement's entry for this filename, or any Link/Id on
// it — and none of them asked a provider anything. They are therefore never a
// death verdict: always inconclusive, and the trigger for one placement refresh
// and re-probe per entry per sweep (refreshMetadataGaps).
const (
	reasonPlacementNotFound     = "placement_not_found"
	reasonPlacementFileNotFound = "placement_file_not_found"
	reasonPlacementLinkMissing  = "placement_link_missing"

	// reasonLegacyMissingProviderLink is what the previous probe algorithm
	// recorded, as BROKEN, for all three gap shapes above. The probe no longer
	// emits it; it survives only on stored health records, which the
	// destructive pipeline refuses to act on (see actOnDeadEntry).
	reasonLegacyMissingProviderLink = "missing_provider_link"

	// Outcomes of a re-probe after a SUCCESSFUL refresh (classifyAfterRefresh).
	// reasonProviderNoLinkAfterRefresh is a provider verdict and broken;
	// reasonProviderFileMappingMismatch is our mapping and inconclusive. Neither
	// is a metadata-gap reason: they are answers, and must not re-trigger a
	// refresh or be filtered by the destructive guard.
	reasonProviderNoLinkAfterRefresh  = "provider_no_link_after_refresh"
	reasonProviderFileMappingMismatch = "provider_file_mapping_mismatch"

	// reasonMetadataGapVerdict: PRUNE / ARR-DELETE declined because a broken
	// file's recorded reason is a gap in our own metadata, not a provider
	// verdict. The entry stays broken-and-due, so the next CHECK re-probes it.
	reasonMetadataGapVerdict = "metadata_gap_not_a_verdict"
)

// isMetadataGapReason reports whether reason says only that OUR record is
// incomplete.
func isMetadataGapReason(reason string) bool {
	switch reason {
	case reasonPlacementNotFound, reasonPlacementFileNotFound, reasonPlacementLinkMissing, reasonLegacyMissingProviderLink:
		return true
	}
	return false
}

// placementGapReason returns "" when the active placement holds a usable
// Link/Id for name, otherwise the precise gap. It is the ONE definition both
// torrent probe paths use, so they cannot classify the same record differently
// again (one path used to call these shapes broken and the other inconclusive).
func placementGapReason(entry *storage.Entry, name string) string {
	placement := entry.GetActiveProvider()
	if placement == nil {
		return reasonPlacementNotFound
	}
	placementFile := placement.Files[name]
	if placementFile == nil {
		return reasonPlacementFileNotFound
	}
	if placementFile.Link == "" && placementFile.Id == "" {
		return reasonPlacementLinkMissing
	}
	return ""
}

// tagCaseVariant applies reasonCaseVariant to a final result.
func tagCaseVariant(res fileResult) fileResult {
	if !res.caseVariant {
		return res
	}
	switch {
	case res.reason == "" || res.healthy:
		res.reason = reasonCaseVariant
	default:
		res.reason = reasonCaseVariant + ":" + res.reason
	}
	return res
}

// Component names used as EntryHealth.ActionSkips keys.
const (
	componentRepair    = "repair"
	componentPrune     = "prune"
	componentArrDelete = "arr_delete"
	componentEnumerate = "enumerate"
)

// Machine-readable reasons recorded when a component DECLINES to act, or when a
// probe reaches a verdict no future probe can change. Every one of these used
// to be a bare `continue` / `return` with no counter and no trace, which is how
// a correct refusal became indistinguishable from a broken action path.
const (
	// reasonRepairUnsupportedProtocol: REPAIR re-acquires by re-inserting the
	// item across debrid providers (Fixer.FixTorrent). Only a torrent can be
	// re-inserted — Entry.CanBeFixed() is literally IsTorrent(). Usenet has no
	// analogue: the articles either exist on the news servers or they do not,
	// and re-parsing the same NZB asks the same providers for the same message
	// ids. A dead nzb is recovered by ARR-DELETE (a fresh NZB from the indexer) or
	// PRUNE, never by REPAIR.
	reasonRepairUnsupportedProtocol = "repair_unsupported_protocol"
	// reasonRepairEntryMissing: the health record names an infohash whose entry
	// row is gone, so there is nothing to re-insert.
	reasonRepairEntryMissing = "repair_entry_missing"
	// reasonRepairNoInfohash: nothing broken on this entry carries an infohash,
	// so REPAIR has no handle to act on.
	reasonRepairNoInfohash = "repair_no_infohash"
	// reasonRepairCancelled: the run's context ended before the re-acquire was
	// answered. Nothing is known about the entry, so this is not a failure.
	reasonRepairCancelled = "repair_cancelled"
	// reasonRepairInProgress: someone else's repair of this entry was still
	// running when the sweep stopped waiting. Its outcome decides, next run.
	reasonRepairInProgress = "repair_in_progress"
	// reasonRepairInconclusive: a debrid the re-acquire could use did not answer
	// it definitively (an outage, a timeout, a throttle). Only a refusal by every
	// usable debrid is a failed repair.
	reasonRepairInconclusive = "repair_inconclusive"

	// reasonPruneNoBrokenFiles / reasonPrunePartialEntry / reasonPruneNoInfohash
	// are the three ways pruneEligible declines. reasonPrunePartialEntry is the
	// important one: refusing to delete a 13-file entry because 5 of its files
	// are dead is CORRECT — it keeps the surviving files' symlinks — and it is
	// also the single most confusing "PRUNE did nothing" outcome, because
	// nothing recorded that the refusal happened.
	reasonPruneNoBrokenFiles = "prune_no_broken_files"
	reasonPrunePartialEntry  = "prune_partial_entry"
	reasonPruneNoInfohash    = "prune_no_infohash"

	// reasonArrNoLink: no broken file resolved to an arr file record, so
	// there is no arr to delete from, blocklist in, or re-search.
	reasonArrNoLink = "arr_no_link"

	// reasonDeletionCapReached: the per-run destructive budget was exhausted
	// before this entry, so ALL destructive components were skipped for it.
	reasonDeletionCapReached = "deletion_cap_reached"

	// reasonAwaitingReconfirmation: the entry is dead and would be acted on, but
	// at least one broken file has only been seen dead once, or not yet
	// repair.reconfirm_interval apart.
	reasonAwaitingReconfirmation = "awaiting_reconfirmation"

	// reasonUsenetMarkContradicted: the file is marked permanently failed, so
	// reads of it are refused, yet the articles that caused the mark can be
	// downloaded again and every other check and read succeeds. Not broken, because
	// nothing proves it dead, and not healthy, because it is not served. The mark
	// is left for the operator (clear-bad).
	reasonUsenetMarkContradicted = "usenet_mark_contradicted"
	// reasonUsenetMarkContradictedUnverified: the same, but the mark does not say
	// which article failed. The verdict rests on STAT and a few sampled reads, and
	// STAT also answers for articles whose body is gone.
	reasonUsenetMarkContradictedUnverified = "usenet_mark_contradicted_unverified"

	// reasonEntryHasNoFiles is a STRUCTURAL verdict: the entry-item exists but
	// lists no probeable file (empty, or every file soft-deleted). Nothing can
	// be served from it and no probe can ever say otherwise.
	reasonEntryHasNoFiles = "entry_has_no_files"
)

// repairAttempt is the per-entry outcome of the REPAIR component. It exists so
// a repair that was ATTEMPTED AND FAILED is distinguishable from one that was
// never attempted: previously both produced reacquired=0, repair_failed=0 and
// last_repair_at=never, simultaneously, which is an unreadable run record.
type repairAttempt struct {
	reacquired   int    // infohashes successfully re-acquired
	failed       int    // re-acquire attempts that every usable debrid refused
	inconclusive int    // re-acquire attempts some usable debrid never answered
	unsupported  int    // dead placements REPAIR structurally cannot re-acquire
	attempted    bool   // at least one re-acquire was actually invoked
	err          string // why the last attempt that did not succeed did not
	skip         string // reason REPAIR declined or reached no outcome
	hold         string // reason PRUNE and ARR-DELETE must wait: REPAIR has no outcome yet
}

// undecided records that REPAIR has no outcome, so nothing may be deleted this run.
func (a *repairAttempt) undecided(reason string) {
	a.skip = reason
	a.hold = reason
}

// executeSweep is the body of a sweep: enumerate, filter due, probe, repair.
func (r *Repair) executeSweep(ctx context.Context, run *storage.RepairRun, opts RepairRunOptions, stopState *repairStopState) {
	cfg := r.cfg()
	log := r.logger.With().Str("run_id", run.ID).Logger()

	// Resolve the action set once from the configured REPAIR/PRUNE/ARR-DELETE knobs.
	// There is no master gate: the sweep is CHECK-only (probe + record, no
	// REPAIR/PRUNE/ARR-DELETE) exactly when all three knobs are off. A one-off run
	// (Run modal) may pass opts.Actions to override the configured knobs for that
	// run. This also decides what happens to whatever was found broken so far if
	// a StopSchedule cuts the sweep short.
	actions := resolveActions(cfg)
	if opts.Actions != nil {
		actions = opts.Actions.toActions(cfg)
	}

	// One destructive-deletion budget for the whole sweep. It bounds how many
	// entries this run may destructively act on (PRUNE decypharr-delete and/or
	// ARR-DELETE arr-delete), so a provider-wide false "unavailable" can't mass-act
	// on the entire due set in one run. Shared by the inline action pass and any
	// StopSchedule post-stop pass.
	budget := r.newDeletionBudget(run.ID)

	// ENUMERATE runs FIRST and is a separate operation, not a pre-filter: it
	// neither narrows nor reorders the candidate set CHECK builds below, which
	// still covers the whole managed library. It goes first only because it is
	// seconds of bulk provider calls against ~13 hours of payload probing, so
	// anything the provider already knows is dead gets acted on immediately
	// instead of waiting for a probe pass to rediscover it by download.
	//
	// Skipped entirely when no component could act on what it finds — with
	// REPAIR, PRUNE and ARR-DELETE all off the sweep is CHECK-only, and
	// enumerating providers to write verdicts nothing will use is just load.
	if actions.any() {
		var enumMu sync.Mutex
		run.Stage = storage.RepairStageEnumerating
		r.saveRun(run)
		r.runProviderEnumeration(ctx, run, &enumMu, cfg, actions, budget)
		if ctx.Err() != nil {
			r.finishCancelledRepairSweep(ctx, run, stopState, actions, "context cancelled during enumeration", nil, budget)
			return
		}
	}

	log.Info().
		Bool("repair", actions.repair).
		Bool("prune", actions.prune).
		Bool("arr_delete", actions.arrDelete).
		Msg("Sweep: selecting candidates (CHECK: whole managed library)")
	// CHECK always enumerates the whole hosted library via the managed path.
	// ARR-DELETE targeting (arr linkage) is merged in only when regrab is enabled.
	candidates, arrErr, err := r.enumerateCandidates(ctx, cfg, actions)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			r.finishCancelledRepairSweep(ctx, run, stopState, actions, "context cancelled during selection", nil, budget)
			return
		}
		log.Error().Err(err).Msg("Sweep: enumeration failed")
		r.finalizeRun(run, storage.RepairRunFailed, err.Error(), "")
		return
	}
	if ctx.Err() != nil {
		r.finishCancelledRepairSweep(ctx, run, stopState, actions, "context cancelled after selection", nil, budget)
		return
	}

	if arrErr != nil {
		// Recorded on the run, not failed: CHECK, REPAIR and PRUNE need no arr.
		// Left to the log alone, a sweep that could arr-delete nothing would
		// read as a clean one in the run history.
		run.Error = "ARR-DELETE had no targets: " + arrErr.Error()
	}

	due, skipped := r.filterDueCandidates(candidates, opts.IgnoreLastChecked)
	// The full candidate set is only needed to compute `due`; drop it now so the
	// EntryItems we filtered out don't pin memory for the whole probe pass.
	candidates = nil
	protocolScope := r.effectiveProtocolScope(opts)
	due = r.filterCandidatesByProtocol(due, protocolScope)
	run.Stats.Candidates = len(due)
	run.Stats.SkippedFresh = skipped

	// Order candidates by sweep tier, then oldest-checked-first WITHIN each tier
	// (see sweepTier): entries with no usable verdict, then broken, then routine
	// re-verification of everything already known healthy. A sweep is far more
	// likely to be truncated than to finish — a full pass is ~13 hours at the
	// probe rate — so the first minutes must spend themselves on the ~129 entries
	// that carry information, not on 60 arbitrary healthy ones.
	//
	// Forward progress is unchanged, just per-tier: any entry probed today gets
	// LastCheckedAt = now and moves to the back of its own tier, so tomorrow's
	// truncated sweep picks up where today's left off instead of re-rolling a
	// random subset of `due`.
	//
	// This slice also doubles as the candidate list considered by this run,
	// used to scope a stop-schedule repair pass.
	names := r.orderCandidatesBySweepPriority(due)

	run.Stage = storage.RepairStageProbing
	r.saveRun(run)
	log.Info().Int("due", len(due)).Int("skipped_fresh", skipped).Str("protocol", protocolScope).Bool("repair", actions.repair).Bool("prune", actions.prune).Bool("arr_delete", actions.arrDelete).Msg("Sweep: probing")

	heal := newHealCache()
	err = r.probeAndHealCandidates(ctx, run, due, names, heal, opts, actions, budget)
	due = nil
	if err != nil {
		if errors.Is(err, context.Canceled) {
			r.finishCancelledRepairSweep(ctx, run, stopState, actions, "context cancelled during probing", names, budget)
			return
		}
		log.Error().Err(err).Msg("Sweep: probing failed")
		r.finalizeRun(run, storage.RepairRunFailed, err.Error(), "")
		return
	}
	if ctx.Err() != nil {
		r.finishCancelledRepairSweep(ctx, run, stopState, actions, "context cancelled after probing", names, budget)
		return
	}

	recordBudgetStats(run, budget)
	r.finalizeRun(run, storage.RepairRunCompleted, "", "")
	log.Info().
		Int("enum_scanned", run.Stats.EnumScanned).
		Int("enum_reported_dead", run.Stats.EnumReportedDead).
		Int("enum_marked_broken", run.Stats.EnumMarkedBroken).
		Int("enum_providers_failed", run.Stats.EnumProvidersFailed).
		Int("probed", run.Stats.Probed).
		Int("broken", run.Stats.Broken).
		Int("healthy", run.Stats.Healthy).
		Int("reacquired", run.Stats.Reacquired).
		Int("repair_failed", run.Stats.RepairFailed).
		Int("repair_inconclusive", run.Stats.RepairInconclusive).
		Int("repair_skipped_unsupported", run.Stats.RepairSkippedUnsupported).
		Int("pruned", run.Stats.Pruned).
		Int("prune_skipped_not_eligible", run.Stats.PruneSkippedNotEligible).
		Int("awaiting_reconfirmation", run.Stats.AwaitingReconfirmation).
		Int("arr_deleted", run.Stats.ArrDeleted).
		Int("arr_blocklisted", run.Stats.ArrBlocklisted).
		Int("arr_searched", run.Stats.ArrSearched).
		Int("arr_delete_failed", run.Stats.ArrDeleteFailed).
		Int("arr_skipped_no_link", run.Stats.ArrSkippedNoLink).
		Int("deletions", run.Stats.Deletions).
		Int("deletion_cap_skipped", run.Stats.DeletionCapSkipped).
		Msg("Sweep: completed")
}

// finishCancelledRepairSweep is reached whenever the repair sweep's context is cancelled
// (StopRun, StopSchedule, or process shutdown). When the cancellation came
// from a StopSchedule firing, the run is finalized as completed (not
// cancelled) and, when autoRepair is on, a final repair pass runs over
// whatever this repair sweep found broken among the candidates it considered
// (names). When autoRepair is off, nothing further happens to those entries.
//
// A user-initiated StopRun already wrote RepairRunCancelled to storage before
// calling cancel; finalizeRun preserves that status regardless of what's
// passed here, so the StopRun path is unaffected.
func (r *Repair) finishCancelledRepairSweep(ctx context.Context, run *storage.RepairRun, stopState *repairStopState, actions repairActions, reason string, names []string, budget *repairDeletionBudget) {
	stopped := stopState != nil && stopState.get()
	if !stopped {
		r.finalizeRun(run, storage.RepairRunCancelled, "", reason)
		return
	}

	log := r.logger.With().Str("run_id", run.ID).Logger()
	log.Info().Bool("prune", actions.prune).Bool("arr_delete", actions.arrDelete).Msg("Repair sweep: stop schedule fired; finishing run")

	if actions.destructive() && len(names) > 0 {
		// Use a fresh, un-cancelled context for the final action pass: the
		// probe pass was cut short, but the destructive pass over what's already
		// known-broken is a short, bounded set of actions and should be
		// allowed to complete. Bound it so a misbehaving Arr can't hang.
		repairCtx, cancel := context.WithTimeout(detachedRepairContext(ctx, r.parentCtx), repairStopFinalRepairTimeout)
		defer cancel()

		// Require an arr file only when ARR-DELETE is the sole destructive action;
		// PRUNE can act on entries with no arr link, so don't filter them out.
		healths, _ := r.collectBrokenHealths(names, actions.arrDelete && !actions.prune)
		if healths.Size() > 0 {
			run.Stage = storage.RepairStageRepairing
			r.saveRun(run)
			r.repairBroken(repairCtx, run, healths, actions, budget)
		}
	}

	run.CancelReason = ""
	recordBudgetStats(run, budget)
	r.finalizeRun(run, storage.RepairRunCompleted, "", "stopped by schedule: "+reason)
}

// detachedRepairContext returns a context that is not already cancelled, for
// use by the post-stop repair pass. Falls back to the repair service's parent
// context (or background) when the run's own context has already been
// cancelled.
func detachedRepairContext(runCtx, parentCtx context.Context) context.Context {
	if runCtx.Err() == nil {
		return runCtx
	}
	if parentCtx != nil {
		return parentCtx
	}
	return context.Background()
}

// probeAndHealCandidates fans out across candidates with cfg.Repair.Workers
// concurrency. Each entry then probes its own files internally with at most
// repairFilesPerEntry concurrency, so total file probes in flight = workers × 2.
//
// names gives the iteration order (see orderCandidatesBySweepPriority): g.Go is
// called in this order, so with N workers the N highest-priority candidates —
// no-verdict first, then broken, oldest-checked-first within each tier — start
// first. If the run is cut short by a StopSchedule, the candidates that didn't
// get a chance to start retain that same order for the next repair sweep.
//
// The pipeline is folded into the per-entry pass. Per dead item, components are
// independent and knob-gated:
//   - REPAIR:  probeEntry runs the debrid re-acquire inline; on success the item
//     becomes healthy and the pipeline stops for it.
//   - PRUNE:   if still dead, delete the item decypharr-side only (no arr).
//   - ARR-DELETE: independently, if still dead, delete+blocklist+re-search via the
//     arr (whether or not PRUNE ran).
//
// PRUNE and ARR-DELETE are bounded per-item by the shared per-run deletion budget.
func (r *Repair) probeAndHealCandidates(ctx context.Context, run *storage.RepairRun, candidates map[string]*candidate, names []string, heal *healCache, opts RepairRunOptions, actions repairActions, budget *repairDeletionBudget) error {
	// run.Stats has plain int fields, so a single mutex guards every mutation
	// and the saveRun that follows it.
	var runMu sync.Mutex

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, r.workers()))

	for _, name := range names {
		c := candidates[name]
		if c == nil {
			continue
		}
		g.Go(func() error {
			if gctx.Err() != nil {
				return gctx.Err()
			}

			h, attempt := r.probeEntry(gctx, run.ID, c, heal, opts, actions.repair)
			if h == nil {
				// Entry body could not be loaded between enumeration and probe;
				// skip without counting. Release any loaded body.
				c.item = nil
				c.contentMap = nil
				return nil
			}

			// Still dead after REPAIR (re-acquire): run the destructive
			// components (PRUNE and/or ARR-DELETE) for just this item, bounded by
			// the per-run deletion budget. Independent and knob-gated.
			if h.Status == storage.HealthBroken {
				if attempt.hold != "" {
					r.holdDeadEntry(run, &runMu, name, h, actions, attempt.hold)
				} else {
					r.actOnDeadEntry(gctx, run, &runMu, name, h, actions, budget)
				}
			}

			runMu.Lock()
			run.Stats.Probed++
			run.Stats.Reacquired += attempt.reacquired
			run.Stats.RepairFailed += attempt.failed
			run.Stats.RepairInconclusive += attempt.inconclusive
			run.Stats.RepairSkippedUnsupported += attempt.unsupported
			switch h.Status {
			case storage.HealthHealthy:
				run.Stats.Healthy++
			case storage.HealthBroken:
				run.Stats.Broken++
			case storage.HealthUnknown, storage.HealthUnsupported:
				run.Stats.Unknown++
			}
			r.saveRun(run)
			runMu.Unlock()

			// Release this entry's body so it can be collected immediately
			// rather than lingering until the run ends.
			c.item = nil
			c.contentMap = nil
			return nil
		})
	}
	return g.Wait()
}

// probeEntry probes one entry (CHECK): marks it repairing, probes its files
// (≤2 in parallel), runs the REPAIR re-acquire on broken torrents (only when
// repair is set), then persists final health. When REPAIR heals the item its
// rolled-up status becomes healthy, which is what stops the downstream
// PRUNE/ARR-DELETE pipeline for it.
func (r *Repair) probeEntry(ctx context.Context, runID string, c *candidate, heal *healCache, opts RepairRunOptions, repair bool) (*storage.EntryHealth, repairAttempt) {
	s := r.manager.storage
	// Lazily load the entry body. Enumeration only recorded the name, so the
	// store isn't fully decoded up front. A body that cannot be READ is a skip
	// (nil tells the worker not to count it); a body that reads fine but lists
	// nothing probeable is a real, countable verdict handled below.
	if c.item == nil {
		item, err := s.GetEntryItem(c.name)
		if err != nil || item == nil {
			// The entry body could not be loaded, so nothing can be verified.
			// Skipping silently used to leave a STALE `healthy` record in place
			// forever — an entry whose content had vanished from the mount kept
			// reporting healthy with last_failed_at never set. Downgrade any
			// such record to `unknown` instead: it stops asserting health while
			// staying non-actionable (a storage read failure must never trigger
			// PRUNE/ARR-DELETE).
			r.downgradeUnverifiableHealth(c.name)
			return nil, repairAttempt{}
		}
		c.item = item
	}

	h, _ := s.GetEntryHealth(c.name)
	if h == nil {
		h = &storage.EntryHealth{EntryName: c.name}
	}
	previous := h.Status
	startedAt := time.Now()

	// Live update: surface 'repairing' before we start the probes.
	h.PreviousStatus = previous
	h.Status = storage.HealthRepairing
	h.ActiveRunID = runID
	h.Protocol = ""
	r.saveHealth(h)

	names := orderedFilenames(c.item)
	if len(names) == 0 {
		// STRUCTURAL: the entry-item read fine but lists no probeable file —
		// empty, or every file soft-deleted. Nothing behind it can be served,
		// and no probe on any future run can say otherwise.
		//
		// This used to roll up `unknown` (rollupStatus of an empty result set),
		// which is a lie twice over: it asserted "this run could not reach a
		// verdict" when the verdict is certain, and `unknown` is non-actionable,
		// so the entry sat on the indeterminate retry forever, re-probed every
		// run, stamped, and instantly returning the same non-answer with
		// last_ok_at AND last_failed_at both never set.
		return r.recordStructurallyEmptyEntry(h, c.item)
	}

	results := r.probeFiles(ctx, c.item, names, opts, previous, heal)
	// A gap in OUR record is not a verdict: ask the provider to refill the
	// placement (once per entry per sweep) and let a re-probe decide.
	results = r.refreshMetadataGaps(ctx, c.item, results, opts, previous, heal)
	for i := range results {
		results[i] = tagCaseVariant(results[i])
	}
	var attempt repairAttempt
	if repair {
		// REPAIR component: re-acquire dead items across providers. On success
		// the file's result flips to healthy so the entry rolls up healthy and
		// the destructive pipeline never runs for it.
		attempt = r.autoHealResults(ctx, results, heal)
	}

	broken := r.brokenFiles(c, results)
	final := rollupStatus(results)

	h.Status = final
	h.Structural = false
	h.FileCount = len(names)
	h.BrokenFiles = broken
	h.BrokenCount = len(broken)
	h.Fingerprint = storage.EntryItemRepairFingerprint(c.item)
	h.LastCheckedAt = time.Now()
	// Stamp WHICH algorithm reached this verdict, not just when. A future probe
	// change bumps repairProbeVersion and this record becomes due on sight.
	h.ProbeVersion = repairProbeVersion
	h.NextCheckDueAt = h.LastCheckedAt.Add(r.verdictRecheckDelay(final))
	h.Dirty = false
	h.DirtyReason = ""
	h.ActiveRunID = ""
	h.PreviousStatus = ""
	if proto := firstProtocol(results); proto != "" {
		h.Protocol = proto
	}
	switch final {
	case storage.HealthHealthy:
		h.LastOKAt = h.LastCheckedAt
		h.FailureReason = ""
	case storage.HealthBroken:
		h.LastFailedAt = h.LastCheckedAt
		h.FailureReason = topReason(broken)
	default:
		// `unknown` used to record NO reason at all: brokenFiles() only
		// collects results with broken=true, so the per-file reason that
		// produced the non-verdict (usenet_probe_indeterminate,
		// provider_probe_error, usenet_client_not_configured, …) was computed
		// and then dropped. An operator staring at a library of `unknown`
		// entries had literally nothing to go on. Carry the dominant reason.
		h.FailureReason = topIndeterminateReason(results)
	}
	if repair {
		r.applyRepairAttempt(h, attempt)
	}
	recordDeadObservations(h, c.item, results, h.LastCheckedAt)
	recordFindings(h, c.item, results, h.LastCheckedAt)

	r.updateHealth(c.name, func(stored *storage.EntryHealth) *storage.EntryHealth {
		if stored == nil {
			return h
		}
		// A read that found a file dead while this probe ran has the newer answer.
		// Keep its sighting and have the next sweep look again.
		for key, observation := range stored.DeadObservations {
			if _, seen := h.DeadObservations[key]; seen || !observation.First.After(startedAt) {
				continue
			}
			h.ObserveDead(key, observation.Source, observation.First)
			h.Dirty = true
			h.DirtyReason = stored.DirtyReason
		}
		return h
	})
	return h, attempt
}

// recordStructurallyEmptyEntry persists the terminal verdict for an entry-item
// that lists no probeable file.
//
// It records `broken`, which is a DESTRUCTIVE-ELIGIBLE class, so state the
// consequence plainly: an entry with zero probeable files carries zero
// BrokenFiles, therefore BrokenCount == 0, therefore pruneEligible() is false
// and entryHealthHasArrLink() is false. Neither PRUNE nor ARR-DELETE can act on
// it — it is honest and visible without being deletable. `broken` is chosen
// over `unknown` because the statement being made is "nothing here can be
// served", which is true and permanent, not "this run could not tell".
func (r *Repair) recordStructurallyEmptyEntry(h *storage.EntryHealth, item *storage.EntryItem) (*storage.EntryHealth, repairAttempt) {
	now := time.Now()
	h.Status = storage.HealthBroken
	h.Structural = true
	h.FileCount = 0
	h.BrokenFiles = nil
	h.BrokenCount = 0
	h.DeadObservations = nil
	h.Findings = nil
	h.Fingerprint = storage.EntryItemRepairFingerprint(item)
	h.LastCheckedAt = now
	h.ProbeVersion = repairProbeVersion
	h.LastFailedAt = now
	h.FailureReason = reasonEntryHasNoFiles
	// A structural verdict takes the FULL recheck interval, never the short
	// indeterminate retry: there is nothing to retry sooner for. IsDue also
	// stops treating it as always-due, so it leaves the every-run treadmill.
	h.NextCheckDueAt = now.Add(r.verdictRecheckDelay(storage.HealthBroken))
	h.Dirty = false
	h.DirtyReason = ""
	h.ActiveRunID = ""
	h.PreviousStatus = ""
	r.saveHealth(h)
	return h, repairAttempt{}
}

// applyRepairAttempt folds the REPAIR component's outcome onto the health
// record. LastRepairAt is stamped whenever an attempt was MADE, successful or
// not — stamping only on success is what made a failed repair and a
// never-attempted repair look identical from storage.
func (r *Repair) applyRepairAttempt(h *storage.EntryHealth, attempt repairAttempt) {
	if h == nil {
		return
	}
	if attempt.attempted {
		h.LastRepairAt = time.Now()
	}
	h.LastRepairError = attempt.err
	h.SetActionSkip(componentRepair, attempt.skip)
}

// verdictRecheckDelay schedules the next CHECK. A definitive verdict (healthy
// or broken) waits the full recheck interval; an INDETERMINATE one does not.
//
// `unknown` means this run could not reach a verdict — a provider 429, an auth
// failure, a stalled substrate. Parking that for a week would turn `unknown`
// into a permanent resting state where an entry is neither trusted nor
// re-examined, which is how a silently-dead entry hides. Retry it soon instead,
// never later than the configured interval.
func (r *Repair) verdictRecheckDelay(status storage.HealthStatus) time.Duration {
	interval := r.recheckInterval()
	if status != storage.HealthUnknown {
		return interval
	}
	if repairIndeterminateRetry < interval {
		return repairIndeterminateRetry
	}
	return interval
}

// downgradeUnverifiableHealth clears a stale positive verdict for an entry the
// probe could not load at all. It never asserts broken: the load failure says
// nothing about the content, only that this run could not check it.
func (r *Repair) downgradeUnverifiableHealth(name string) {
	h, _ := r.manager.storage.GetEntryHealth(name)
	if h == nil || (h.Status == storage.HealthUnknown && len(h.DeadObservations) == 0) {
		return
	}
	h.DeadObservations = nil
	h.PreviousStatus = h.Status
	h.Status = storage.HealthUnknown
	h.ActiveRunID = ""
	h.FailureReason = "entry_item_unreadable"
	h.LastCheckedAt = time.Now()
	// This IS a CHECK outcome from the current algorithm ("could not verify"),
	// and it carries the short indeterminate retry. Stamping it is what lets that
	// retry actually gate scheduling instead of the record staying permanently
	// version-stale and re-attempted every single run.
	h.ProbeVersion = repairProbeVersion
	h.NextCheckDueAt = h.LastCheckedAt.Add(r.verdictRecheckDelay(storage.HealthUnknown))
	r.saveHealth(h)
}

// probeFiles fans per-file probes inside a single entry, capped at
// repairFilesPerEntry concurrent workers.
func (r *Repair) probeFiles(ctx context.Context, item *storage.EntryItem, names []string, opts RepairRunOptions, prior storage.HealthStatus, memo *healCache) []fileResult {
	results := make([]fileResult, len(names))
	payloadProbe := selectPayloadProbeFiles(item, names)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(repairFilesPerEntry)
	for i, name := range names {
		g.Go(func() error {
			if gctx.Err() != nil {
				results[i] = fileResult{name: name, reason: "context_cancelled"}
				return nil
			}
			results[i] = r.probeFileWithRetry(gctx, item, name, opts, payloadProbe[name], prior, memo)
			return nil
		})
	}
	_ = g.Wait()
	return results
}

// refreshMetadataGaps turns "our record has a gap" into a real answer where it
// can, and leaves it inconclusive where it cannot.
//
// 🛑 WHY THIS EXISTS. The CheckFile path used to record `missing_provider_link`
// — BROKEN, so PRUNE- and ARR-DELETE-eligible — whenever the active placement,
// its entry for this filename, or that entry's Link/Id was missing from OUR
// record. No provider was asked. In production that was the single largest
// broken reason (74 files in one health snapshot), and with prune and arr_delete
// on and arr_search off, a broken verdict deletes the entry and the arr's file
// record with nothing to re-acquire it. The read path, faced with the same gap,
// refreshes the placement from the provider (link service getPlacementFile ->
// entryRefresher, which is Manager.refreshTorrent); this does the same.
//
// Per row key (the main-store entry the file resolved to), at most ONE refresh
// per sweep, memoised on the sweep's healCache so sibling folders sharing a
// torrent don't each ask. After a successful refresh every gap file of that row
// is re-probed once, and only the re-probe's verdict counts
// (classifyAfterRefresh):
//
//	link now present                   -> whatever the provider says (usually healthy)
//	file present, still no Link/Id     -> BROKEN, provider_no_link_after_refresh:
//	                                      the provider's current answer has no
//	                                      link for it (the read path, which does
//	                                      the same refresh, fails it too)
//	file absent from the placement     -> inconclusive, provider_file_mapping_mismatch:
//	                                      the provider holds the torrent but its
//	                                      file set does not map onto our names
//	                                      (e.g. RealDebrid packing files into one
//	                                      synthetic .rar) — our mapping, not the
//	                                      content
//
// A failed refresh (provider error, torrent no longer listed, no placement id
// to ask about, or a placement that is not `downloaded`) leaves the gap results
// exactly as they were: inconclusive. Absence from the provider's listing is
// the refresh loop's call, behind its own removal guard, never repair's.
func (r *Repair) refreshMetadataGaps(ctx context.Context, item *storage.EntryItem, results []fileResult, opts RepairRunOptions, prior storage.HealthStatus, memo *healCache) []fileResult {
	gaps := make(map[string][]int)
	for i, res := range results {
		if res.healthy || res.broken || res.infoHash == "" || !isMetadataGapReason(res.reason) {
			continue
		}
		gaps[res.infoHash] = append(gaps[res.infoHash], i)
	}
	if len(gaps) == 0 {
		return results
	}

	names := make([]string, len(results))
	for i, res := range results {
		names[i] = res.name
	}
	payloadProbe := selectPayloadProbeFiles(item, names)

	keys := make([]string, 0, len(gaps))
	for key := range gaps {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if ctx.Err() != nil {
			return results
		}
		indices := gaps[key]
		log := r.logger.With().
			Str("component", "CHECK").
			Str("entry", item.Name).
			Str("infohash", key).
			Str("reason", results[indices[0]].reason).
			Int("files", len(indices)).
			Logger()
		if err := memo.refreshOnce(key, func() error { return r.refreshPlacement(key) }); err != nil {
			log.Info().Err(err).Msg("CHECK: our placement record has a gap and the provider refresh did not fill it; " +
				"leaving the file(s) inconclusive (a gap in our own metadata is never a death verdict)")
			continue
		}
		for _, i := range indices {
			results[i] = classifyAfterRefresh(r.probeFileWithRetry(ctx, item, results[i].name, opts, payloadProbe[results[i].name], prior, memo))
		}
		log.Debug().Msg("CHECK: re-probed after refreshing a placement gap from the provider")
	}
	return results
}

// classifyAfterRefresh interprets a re-probe that ran against a freshly
// refreshed, `downloaded` placement. Only a residual gap is reinterpreted;
// every real verdict passes through untouched.
func classifyAfterRefresh(res fileResult) fileResult {
	if res.healthy || res.broken {
		return res
	}
	switch res.reason {
	case reasonPlacementLinkMissing:
		// The provider was just asked, listed this exact file, and gave it no
		// Link and no Id. That is the provider's answer, not a gap in ours.
		res.broken = true
		res.reason = reasonProviderNoLinkAfterRefresh
	case reasonPlacementFileNotFound:
		// The provider holds the torrent, downloaded, but none of its files is
		// ours by name. Content alive, mapping broken: never a death verdict.
		res.reason = reasonProviderFileMappingMismatch
	}
	return res
}

// errRefreshedPlacementNotReady: the provider answered, but its placement is
// not `downloaded`, so a missing link says nothing yet (a torrent still
// downloading has no links by design).
var errRefreshedPlacementNotReady = errors.New("refreshed placement is not downloaded")

// refreshPlacement asks the active provider for this row's torrent and merges
// the answer into the stored placement, through the exact refresher the read
// path uses (Manager.refreshTorrent). It never deletes anything: a provider that
// no longer has the torrent is an error here, and the caller stays inconclusive.
// It succeeds only when the refreshed active placement is `downloaded`, because
// only then can a re-probe's residual gap be read as the provider's answer.
func (r *Repair) refreshPlacement(key string) error {
	entry, err := r.manager.GetEntry(key)
	if err != nil {
		return fmt.Errorf("load entry %s: %w", key, err)
	}
	if entry == nil {
		return fmt.Errorf("entry %s not found", key)
	}
	if entry.ActiveProvider == "" {
		// refreshTorrent treats this as a no-op success; nothing was asked, so
		// nothing was learned.
		return fmt.Errorf("entry %s has no active provider to refresh from", key)
	}
	updated, err := r.manager.refreshTorrent(entry)
	if err != nil {
		return err
	}
	if updated == nil {
		return fmt.Errorf("refresh of %s returned no entry", key)
	}
	placement := updated.GetActiveProvider()
	if placement == nil {
		return fmt.Errorf("refresh of %s left no active placement", key)
	}
	if placement.Status != debridTypes.TorrentStatusDownloaded {
		return fmt.Errorf("%w: %s is %q", errRefreshedPlacementNotReady, key, placement.Status)
	}
	return nil
}

// selectPayloadProbeFiles picks which files get the expensive "move real bytes"
// verification: exactly one per infohash, deterministically the first in probe
// order.
//
// The failure modes this verification exists to catch are placement-scoped, not
// file-scoped — an entry marked bad, an unresolvable/expired link, a stubbed
// post — so one verified file per infohash is enough to condemn the entry:
// rollupStatus fails the whole entry if ANY file is broken. Verifying every file
// would multiply a sweep's cost by the file count (a 23-file NZB would pull
// ~17 MB of segments per probe), which is not viable across a large library.
//
// The trade-off, stated plainly: a single dead file inside an otherwise-healthy
// multi-file entry is still caught only by the metadata-level probe (STAT /
// hoster check) that already ran on every file — the byte-level check does not
// run on the unselected siblings.
func selectPayloadProbeFiles(item *storage.EntryItem, names []string) map[string]bool {
	if item == nil {
		return nil
	}
	selected := make(map[string]bool, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		file := item.Files[name]
		if file == nil || file.InfoHash == "" {
			continue
		}
		if _, ok := seen[file.InfoHash]; ok {
			continue
		}
		seen[file.InfoHash] = struct{}{}
		selected[name] = true
	}
	return selected
}

// isDeadContentVerdict reports whether err is a DEFINITIVE statement that the
// content is gone, as opposed to a failure of the machinery that was asked.
// Only these may flip a file to broken; everything else (auth, rate limits,
// 5xx, timeouts, cancellations, unclassified failures) must degrade to
// `unknown`, which is non-actionable.
//
// Deliberately NOT included: link.CategoryPermanent as a whole. That category
// also covers ErrUnauthorized (a 401 is an ACCOUNT problem), and treating it as
// dead content would condemn an entire library the moment a token expired.
func isDeadContentVerdict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// The provider holds the torrent and our link-to-file mapping is what's
	// wrong (realdebrid.go: a link resolving to a different file). That is a
	// verdict about OUR bookkeeping, never the content, so it must never reach
	// a destructive outcome, whatever else the error wraps.
	if errors.Is(err, debridTypes.ErrProviderFileMappingMismatch) {
		return false
	}
	// A usenet 430 or an article that decoded to no payload at all.
	if nntp.IsContentMissingError(err) {
		return true
	}
	// Two errors are absent on purpose, because neither is an answer about the
	// content:
	//
	//   - HosterUnavailableError is the transient class everywhere else in this
	//     codebase (reinsertReason, Fixer, IsContentPermanentlyGone).
	//   - EmptyDownloadLinkError never comes from a provider. Those that can answer
	//     with an empty link (RealDebrid, AllDebrid) return an untyped error for
	//     it. The typed one is our own record handed back: DebridLink copies the
	//     placement's link without a request, and Account.GetDownloadLink replays
	//     its cache.
	//
	// One predicate, shared with the SERVE path. handlePropfind drops a child
	// from a collection listing on exactly this condition; the probe condemns a
	// file on exactly this condition. They were separate expressions once, and
	// they drifted: PROPFIND hid every child of an entry while the probe recorded
	// "no verdict" for the same files. See customerror.IsContentPermanentlyGone.
	return customerror.IsContentPermanentlyGone(err)
}

// deadContentReason names WHICH definitive verdict condemned a file, so the
// stored failure_reason distinguishes "the provider says the articles are gone"
// from "the hoster says the content is gone" without an operator having to
// re-run anything.
func deadContentReason(err error, fallback string) string {
	var custom *customerror.Error
	if errors.As(err, &custom) && custom.Code != "" {
		return custom.Code
	}
	return fallback
}

// countingWriter counts payload bytes without retaining them. Probe reads must
// prove bytes flowed, not keep them.
type countingWriter struct{ n int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

// probeFile checks one file. NZB probes use usenet.CheckFile. Torrent probes
// use the provider CheckFile endpoint unless this run requests unrestrict-link
// probing.
// targetedProbeRetries and targetedProbeBackoff bound the retry an
// operator-initiated check performs when a probe cannot reach a verdict.
//
// 🔴 WHY THIS EXISTS. A forced check answering `unknown` tells an operator
// nothing they can act on, and the ruling behind it was that a targeted check
// must ALWAYS resolve. It cannot, honestly: when a provider is unreachable there
// is no true answer, and manufacturing one means calling dead content healthy or
// live content broken at library scale. What it CAN stop doing is reporting a
// momentary blip as though it were the provider's considered answer.
//
// 3 attempts, ~1s then ~3s. The job is to separate a single 429/5xx/timeout —
// which clears in under a second — from a sustained condition, and three
// attempts across ~4s does that while staying invisible to someone watching a
// forced check. Longer would only be waiting: a limit that outlives 4s IS "your
// provider is limiting you", which is precisely the actionable meaning `unknown`
// should now carry.
//
// ⚠️ TARGETED ONLY, and that boundary is the entire reason the cost is
// acceptable. A scheduled sweep probes ~47,000 files; turning every inconclusive
// one into N attempts with backoff there is a different cost conversation and
// was explicitly out of scope. One entry can afford seconds. A sweep cannot
// afford them three thousand times.
const (
	targetedProbeRetries = 2
	targetedProbeBackoff = time.Second
)

// probeReasonIsRetryable reports whether a non-verdict could plausibly become a
// verdict on a second look.
//
// The split is between "the provider did not answer" and "there is nothing here
// to answer about". Retrying the second kind adds seconds to every hopeless
// entry and can never change the outcome — a missing infohash is still missing
// on the next attempt.
func probeReasonIsRetryable(reason string) bool {
	switch reason {
	case "provider_probe_indeterminate",
		"provider_payload_indeterminate",
		"provider_probe_error",
		"unrestrict_link_error",
		"usenet_probe_error",
		"usenet_payload_indeterminate",
		reasonUsenetSizeIndeterminate:
		return true
	}
	return false
}

// probeFileWithRetry runs the probe and, for a TARGETED check only, retries a
// non-verdict a bounded number of times.
//
// It never retries a verdict. Healthy and broken are answers; re-asking would
// only manufacture a chance to disagree with one already in hand.
func (r *Repair) probeFileWithRetry(ctx context.Context, item *storage.EntryItem, name string, opts RepairRunOptions, payloadProbe bool, prior storage.HealthStatus, memo *healCache) fileResult {
	res := r.probeFile(ctx, item, name, opts, payloadProbe, prior, memo)
	if !opts.Targeted {
		return res
	}
	for attempt := range targetedProbeRetries {
		if res.healthy || res.broken || !probeReasonIsRetryable(res.reason) {
			return res
		}
		select {
		case <-ctx.Done():
			return res
		case <-time.After(targetedProbeBackoff * time.Duration(1+2*attempt)):
		}
		r.logger.Debug().
			Str("component", "CHECK").
			Str("entry", item.Name).
			Str("file", name).
			Str("reason", res.reason).
			Int("attempt", attempt+2).
			Msg("Targeted check could not reach a verdict; retrying before reporting unknown")
		res = r.probeFile(ctx, item, name, opts, payloadProbe, prior, memo)
	}
	return res
}

// lookupProbeEntry resolves a file's InfoHash to its main-store row.
//
// The exact lookup is case-sensitive, and the store holds case-twin rows (one
// hash stored under two casings). A file whose InfoHash differs only in case
// from its row's key used to be condemned `entry_not_found` — broken, and
// therefore deletable — while its row was alive. On an exact miss this consults
// the sweep's case index (built once, from the in-memory key scan) and returns
// the first live row in another casing, with its key and caseVariant=true. Only
// a hash with no row in ANY casing comes back nil.
func (r *Repair) lookupProbeEntry(hash string, memo *healCache) (entry *storage.Entry, key string, caseVariant bool) {
	if e, err := r.manager.GetEntry(hash); err == nil && e != nil {
		return e, hash, false
	}
	for _, variant := range memo.caseVariants(r.manager.storage, hash) {
		if e, err := r.manager.GetEntry(variant); err == nil && e != nil {
			return e, variant, true
		}
	}
	return nil, "", false
}

func (r *Repair) probeFile(ctx context.Context, item *storage.EntryItem, name string, opts RepairRunOptions, payloadProbe bool, prior storage.HealthStatus, memo *healCache) fileResult {
	file := item.Files[name]
	res := fileResult{name: name, entryName: item.Name}

	if file == nil || file.InfoHash == "" {
		// A listed file with no infohash cannot be resolved to any placement or
		// NZB, so the read path can never serve it. That is a durable data
		// defect, not a transient substrate failure: it must be broken, not
		// `unknown`. Leaving it unknown let entries whose content is entirely
		// absent from the mount roll up healthy off their surviving siblings.
		res.broken = true
		res.reason = "missing_infohash"
		return res
	}
	res.infoHash = file.InfoHash

	entry, key, caseVariant := r.lookupProbeEntry(file.InfoHash, memo)
	if entry == nil {
		// Same reasoning: the entry item still lists this file, but no entry
		// row exists for its hash in ANY casing, so there is no placement, no
		// link and no segment map behind it. Nothing can serve it.
		res.broken = true
		res.reason = "entry_not_found"
		return res
	}
	if caseVariant {
		// Probe the row that actually exists, and carry ITS key: REPAIR, PRUNE
		// and the placement refresh all look the row up by res.infoHash, and the
		// file's own casing would miss it exactly as the probe used to.
		res.infoHash = key
		res.caseVariant = true
		// Debug, not Info: production holds ~2,142 case-twin rows, and this fires
		// on every probe and re-probe. The verdict itself carries the
		// case_variant tag in the health record, which is where it's audited.
		r.logger.Debug().
			Str("component", "CHECK").
			Str("entry", item.Name).
			Str("file", name).
			Str("file_infohash", file.InfoHash).
			Str("row_infohash", key).
			Msg("CHECK: file's infohash matches its entry row only case-insensitively; probing that row (reason case_variant)")
	}
	res.protocol = entry.Protocol
	if !repairProtocolMatches(r.effectiveProtocolScope(opts), entry.Protocol) {
		res.reason = "protocol_skipped"
		return res
	}

	if entry.IsNZB() {
		return r.probeNZBFile(ctx, entry, name, res, payloadProbe)
	}
	return r.probeTorrentFile(ctx, entry, file, name, res, opts, payloadProbe, prior)
}

func (r *Repair) probeNZBFile(ctx context.Context, entry *storage.Entry, name string, res fileResult, payloadProbe bool) fileResult {
	if r.manager.usenet == nil {
		res.reason = "usenet_client_not_configured"
		return res
	}
	err := r.manager.usenet.CheckFile(ctx, entry.InfoHash, name)
	switch {
	case err == nil:
		// The STAT sample passed. That only proves the message ids exist; it
		// moved ZERO bytes, so it cannot see a post that is present but carries
		// no decodable payload. Fall through to the byte-level verification.
	case errors.Is(err, usenet.ErrNZBNotFound):
		// THE SEGMENT MAP IS GONE FROM DISK — decypharr lost its own index, which
		// says NOTHING about whether the content is still on the providers.
		//
		// This is checked FIRST and given its own reason on purpose. It used to
		// fall through to `usenet_probe_error`, sharing a single reason code with
		// the genuinely-dead case below; separating them is the whole point. A
		// lost index must never be able to masquerade as dead content, because
		// dead content is deletable and a missing local file is not a reason to
		// delete anything. Non-actionable: rolls up to `unknown`.
		res.reason = "usenet_meta_missing"
		return res
	case errors.Is(err, usenet.ErrAvailabilityIndeterminate):
		// The substrate failed, the content did not. Neither healthy nor broken
		// — rolls up to `unknown`, which no destructive component acts on.
		//
		// ORDERED AHEAD OF THE DEAD-CONTENT CASES DELIBERATELY. The two are
		// disjoint today (classifyAvailability formats the underlying error with
		// %v, not %w, so an indeterminate never wraps a typed content verdict),
		// but if that ever changes the SAFE outcome must be the one that wins by
		// default. Mis-reading a collapsed substrate as dead content deletes data;
		// mis-reading dead content as indeterminate only delays a cleanup.
		res.reason = "usenet_probe_indeterminate"
		return res
	case errors.Is(err, customerror.UsenetSegmentMissingError):
		return r.condemn(res, "usenet", "usenet_segment_missing", err)
	case errors.Is(err, usenet.ErrFilePermanentlyFailed):
		return r.recheckMarkedFile(ctx, entry, name, res, err)
	case isDeadContentVerdict(err):
		// A DEFINITIVE statement that the content is gone — today, the durable
		// IsDeleted flag, which only a 430/423 or a zero-payload article can set.
		// The serve path already answers 410 Gone and hides this file from its
		// parent listing; before this case existed the probe called the identical
		// condition `usenet_probe_error` and left the entry non-actionable, so an
		// entry that served an EMPTY directory to every client was recorded as
		// "could not reach a verdict" rather than dead.
		return r.condemn(res, "usenet", deadContentReason(err, "usenet_content_missing"), err)
	default:
		// Everything unclassified — including a file with a genuinely empty
		// segment list — stays here: never healthy, never broken.
		res.reason = "usenet_probe_error"
		return res
	}

	if payloadProbe {
		res = r.verifyPayload(ctx, res, "usenet", func(probeCtx context.Context) (int64, error) {
			return r.manager.usenet.CheckFileReadable(probeCtx, entry.InfoHash, name, repairProbeReadBytes, repairProbeSamplePoints)
		})
		if !res.healthy {
			return res
		}
	}
	res.healthy = true
	if r.cfg().VerifyContent {
		if res = r.verifySignature(ctx, entry, name, res); !res.healthy {
			return res
		}
	}
	if r.cfg().VerifySize {
		return r.verifySize(ctx, entry, name, res)
	}
	return res
}

// reasonUsenetSizeIndeterminate: a read failed during the size check, so nothing is
// known about the size.
const reasonUsenetSizeIndeterminate = "usenet_size_indeterminate"

// verifySize compares a file to the size its container declares, see
// RepairConfig.VerifySize. It only reports. A short file plays in part and can be
// repaired in place, so it stays healthy, and nothing here may condemn: even an
// article that turns out to be gone is left to the checks above.
func (r *Repair) verifySize(ctx context.Context, entry *storage.Entry, name string, res fileResult) fileResult {
	probeCtx, cancel := context.WithTimeout(ctx, repairProbeReadTimeout)
	defer cancel()

	short, err := r.manager.usenet.CheckFileSize(probeCtx, entry.InfoHash, name)
	if err != nil {
		r.logger.Info().
			Err(err).
			Str("component", "CHECK").
			Str("entry", res.entryName).
			Str("file", name).
			Str("infohash", entry.InfoHash).
			Msg("CHECK: could not read the declared size of a file; checking again later")
		res.healthy = false
		res.reason = reasonUsenetSizeIndeterminate
		return res
	}
	res.sizeChecked, res.short = true, short
	if short != nil {
		r.logger.Warn().
			Str("component", "CHECK").
			Str("entry", res.entryName).
			Str("file", name).
			Str("infohash", entry.InfoHash).
			Str("reason", short.String()).
			Int64("declared", short.Declared).
			Int64("served", short.Served).
			Msg("CHECK: file is shorter than its container declares; reported only, nothing acts on it")
	}
	return res
}

// reasonPayloadSignatureInvalid: every article answered, but the file does not
// start like a media file. The usenet.PayloadClass follows after a colon. Opt-in,
// see RepairConfig.VerifyContent.
const reasonPayloadSignatureInvalid = "payload_signature_invalid"

// verifySignature runs the import check on a file that is already in the library.
// It covers every file, not one per infohash: the files of an archive are scrambled
// or intact on their own.
func (r *Repair) verifySignature(ctx context.Context, entry *storage.Entry, name string, res fileResult) fileResult {
	probeCtx, cancel := context.WithTimeout(ctx, repairProbeReadTimeout)
	defer cancel()

	err := r.manager.usenet.CheckFilePayload(probeCtx, entry.InfoHash, name)
	res.healthy = err == nil
	var invalid *usenet.InvalidPayloadError
	switch {
	case err == nil:
	case errors.As(err, &invalid):
		return r.condemn(res, "usenet", reasonPayloadSignatureInvalid+":"+string(invalid.Class), err)
	case isDeadContentVerdict(err):
		return r.condemn(res, "usenet", "usenet_payload_missing", err)
	default:
		res.reason = "usenet_payload_indeterminate"
	}
	return res
}

// recheckMarkedFile probes a file whose durable metadata already says it is
// permanently failed. The serve path refuses it whatever the providers say, so an
// unanswered recheck leaves it broken. But the flag is one earlier sighting, and
// only a fresh answer may count as the second one.
func (r *Repair) recheckMarkedFile(ctx context.Context, entry *storage.Entry, name string, res fileResult, mark error) fileResult {
	reason := deadContentReason(mark, "usenet_content_missing")
	refetched, err := r.manager.usenet.RecheckFailedFile(ctx, entry.InfoHash, name, repairProbeReadBytes, repairProbeSamplePoints, repairProbeReadTimeout)
	switch {
	case err == nil:
		res.reason = reasonUsenetMarkContradicted
		message := "CHECK: file is marked permanently failed, but the articles that caused the mark can be downloaded again, " +
			"every segment is present and the sampled reads succeed; leaving the mark for the operator, who can clear it with clear-bad"
		if refetched == 0 {
			res.reason = reasonUsenetMarkContradictedUnverified
			message = "CHECK: file is marked permanently failed, and STAT finds every segment and the sampled reads succeed, but the " +
				"mark does not say which article failed and STAT cannot prove that a body still exists; leaving the mark. " +
				"Download the whole file before clearing it with clear-bad"
		}
		r.logger.Warn().
			Str("component", "CHECK").
			Str("entry", res.entryName).
			Str("file", name).
			Str("infohash", entry.InfoHash).
			Str("reason", res.reason).
			Int("refetched_articles", refetched).
			Msg(message)
		return res
	case !errors.Is(err, usenet.ErrAvailabilityIndeterminate) && isDeadContentVerdict(err):
		return r.condemn(res, "usenet", reason, err)
	default:
		res.recordedOnly = true
		return r.condemn(res, "usenet", reason, fmt.Errorf("recorded earlier, not confirmed by this probe: %w", err))
	}
}

// THE DEFAULT PROBE IS STRUCTURALLY BLIND TO TAKEDOWNS, AND THAT IS MEASURED.
//
// `/unrestrict/check` — what CheckFile calls, and the default for every sweep —
// answers a DIFFERENT QUESTION than the one being asked. It is a hoster-support
// check: "can this account download from this host", not "does this link still
// resolve". Measured against a known taken-down link and a known-live one, the
// two responses are structurally identical: both return a full `filename`, a
// full `filesize`, and `supported:1`. There is no field to read, so no amount of
// retrying or status-reading makes the cheap probe see a 451.
//
// Only the real unrestrict does, and running it for the whole library would mint
// a download link per file per sweep.
//
// So it is spent where the doubt already is. A suspect entry is one the system
// has ALREADY recorded trouble against; asking those the conclusive question
// costs a probe per already-doubted entry rather than per file in the library,
// and asks the cheap question everywhere else.
//
// Entries with no prior trouble keep the cheap probe and a takedown on one stays
// invisible to the sweep until a read trips it. That is accepted, and it is not
// a hole: the read path IS the primary detector — it condemns and prunes on the
// first confirmed 451 — and this is a second net under it, not a replacement.
func entryIsProbeSuspect(entry *storage.Entry, prior storage.HealthStatus) bool {
	if entry == nil {
		return false
	}
	// Condemned, cause unknown. This is the population the takedown work
	// deliberately would not act on: a legacy Bad cannot be told apart from a
	// fresh takedown, and "probably" was not a verdict worth encoding. A real
	// unrestrict is what turns it into evidence.
	if entry.Bad {
		return true
	}
	// A durable record that a previous run could not verify this entry. Broken
	// is the strong case; unknown is included because the cheap probe answering
	// "indeterminate" repeatedly is precisely the loop that never resolves.
	//
	// Deliberately NOT the in-memory per-debrid failure markers: those are
	// process-lifetime only, so after a restart the nightly sweep would see an
	// empty ledger and quietly stop escalating. A signal that silently
	// evaporates is worse than none.
	return prior == storage.HealthBroken || prior == storage.HealthUnknown
}

// canEscalateProbe reports whether the conclusive probe is even POSSIBLE for
// this file — it needs a provider placement with something to unrestrict.
//
// History: this gate was added when the two paths disagreed about a placement
// gap — the cheap path called it broken (`missing_provider_link`), the
// unrestrict path called it a non-verdict — so routing a gap to the unrestrict
// path silently changed its verdict. Both paths now classify every gap
// identically and inconclusively (placementGapReason), because a gap in OUR
// record says nothing about the content; the gate remains so an escalation is
// only spent where there is a link to unrestrict.
func canEscalateProbe(entry *storage.Entry, name string) bool {
	return placementGapReason(entry, name) == ""
}

func (r *Repair) probeTorrentFile(ctx context.Context, entry *storage.Entry, file *storage.File, name string, res fileResult, opts RepairRunOptions, payloadProbe bool, prior storage.HealthStatus) fileResult {
	client := r.manager.ProviderClient(entry.ActiveProvider)
	suspect := entryIsProbeSuspect(entry, prior) && canEscalateProbe(entry, name)

	// decypharr's own read path refuses a bad-marked entry outright ("can't
	// repair X since it's been marked as bad") before it even asks the
	// provider, so EVERY read of it fails. Bad is durable and only set after
	// re-insertion was already exhausted. No metadata-level probe — not the
	// hoster availability call, certainly not a HEAD served from cached
	// metadata in half a millisecond — ever notices, which is exactly how a
	// 100%-unreadable entry recorded healthy with broken_count 0.
	if entry.Bad {
		res.broken = true
		res.reason = "entry_marked_bad"
		// 🛑 EVIDENCE ONLY. The escalation may refine WHY this entry is broken;
		// it may never decide it is healthy.
		//
		// That is not caution, it is the defect the guard above exists for. Bad
		// is durable, so the read path refuses the entry no matter what the
		// provider says about the link — letting a resolving unrestrict flip
		// this to healthy would record a 100%-unreadable entry as fine, which is
		// the exact bug this function was written to fix.
		//
		// What it buys: a confirmed 451 upgrades the reason to debrid_takedown,
		// which is an actionable content verdict rather than "this was condemned
		// at some point for some reason".
		if client != nil && r.suspectConfirmsTakedown(ctx, entry, file, name, client) {
			res.reason = "debrid_takedown"
		}
		return res
	}
	if client == nil {
		res.reason = "provider_client_not_found"
		return res
	}
	if opts.UnrestrictLink || suspect {
		// A non-Bad suspect MAY come back healthy, and that is correct: nothing
		// blocks its read path, so a previously-broken entry whose link resolves
		// again has genuinely recovered.
		return r.probeTorrentFileByUnrestrict(ctx, entry, file, name, res, client, payloadProbe)
	}
	if !client.SupportsCheck() {
		res.reason = "provider_check_unsupported"
		return res
	}
	// 🛑 A GAP IN OUR OWN RECORD IS NOT A VERDICT. No provider has been asked
	// anything yet, so this cannot be broken: it is inconclusive with the precise
	// gap, and refreshMetadataGaps asks the provider to refill the placement and
	// re-probes. It used to be broken/`missing_provider_link` — deletable.
	if gap := placementGapReason(entry, name); gap != "" {
		res.reason = gap
		return res
	}
	link := linkOf(entry, name)
	err := client.CheckFile(ctx, file.InfoHash, link)
	switch {
	case err == nil:
		// Availability claimed. Prove it with bytes below.
	case errors.Is(err, customerror.HosterUnavailableError):
		// 🛑 NOT BROKEN. THIS SENTINEL IS THE TRANSIENT CLASS EVERYWHERE ELSE.
		//
		// reinsertReason treats HosterUnavailableError as a re-insertion trigger,
		// Fixer wraps its INCONCLUSIVE result in it to say "no provider reached a
		// verdict about the content", and IsContentPermanentlyGone excludes it by
		// name. Recording it as broken here made it destructive-eligible, so the
		// one function that condemns disagreed with every function that refuses
		// to — a classification carrying two opposite meanings depending on which
		// caller produced it.
		//
		// Production consequence, measured: a sweep logged "Re-insertion
		// inconclusive: no provider reached a verdict about the content; entry
		// left unmarked" and PRUNE deleted the entry ONE SECOND LATER. Both
		// audited survivors unlock 200 OK on the provider today, and one was
		// re-grabbed and fully re-downloaded afterwards. The code that correctly
		// declined to condemn was overruled by the code that deletes.
		//
		// Indeterminate is the honest verdict: never healthy, never broken,
		// re-checked on the short indeterminate retry rather than parked for a
		// full recheck interval. Real death is detected by 451, by a torrent
		// resolving with zero links, and by absence from the account listing —
		// none of which route through here.
		res.reason = "provider_probe_indeterminate"
		return res
	case errors.Is(err, debridTypes.ErrAvailabilityIndeterminate):
		// 401/403/429/5xx/transport: the provider never gave a verdict about the
		// content. Mirrors usenet.ErrAvailabilityIndeterminate — never healthy,
		// never broken, and re-checked soon rather than parked for a full
		// recheck interval (see probeEntry).
		res.reason = "provider_probe_indeterminate"
		return res
	default:
		res.reason = "provider_probe_error"
		return res
	}

	if !payloadProbe {
		res.healthy = true
		return res
	}
	return r.verifyPayload(ctx, res, "provider", func(probeCtx context.Context) (int64, error) {
		return r.readTorrentPayload(probeCtx, entry, file, name, client)
	})
}

// suspectConfirmsTakedown asks the provider the one question the cheap probe
// cannot answer, for an entry already marked Bad.
//
// It returns true ONLY for an unambiguous legal takedown. Every other outcome —
// a resolving link, an outage, an indeterminate answer, a transport failure —
// returns false and leaves the caller's existing verdict exactly as it was.
// There is no path here that makes anything less broken than it already was.
//
// ⚠️ IT CALLS THE PROVIDER CLIENT DIRECTLY, ON PURPOSE. Going through the link
// service would short-circuit on entry.Bad before reaching the provider, which
// is precisely the wall that keeps a condemned entry's cause unknowable. The
// cost is one unrestrict per already-condemned file, and nothing here mints a
// link for an entry the system had no complaint about.
func (r *Repair) suspectConfirmsTakedown(ctx context.Context, entry *storage.Entry, file *storage.File, name string, client debrid.Client) bool {
	placement := entry.GetActiveProvider()
	if placement == nil {
		return false
	}
	placementFile := placement.Files[name]
	if placementFile == nil || (placementFile.Link == "" && placementFile.Id == "") {
		return false
	}
	_, err := client.GetDownloadLink(ctx, placement.ID, torrentProbeFile(placementFile, file))
	if err == nil {
		return false
	}
	if !customerror.IsContentTakedown(err) {
		return false
	}
	r.logger.Warn().
		Str("component", "CHECK").
		Str("infohash", entry.InfoHash).
		Str("name", entry.Name).
		Str("filename", name).
		Msg("Escalated probe: this entry was already condemned and the provider now states the content was " +
			"removed for legal reasons. The default availability check cannot see that — it answers a " +
			"hoster-support question and reports a taken-down link as supported.")
	return true
}

func (r *Repair) probeTorrentFileByUnrestrict(ctx context.Context, entry *storage.Entry, file *storage.File, name string, res fileResult, client debrid.Client, payloadProbe bool) fileResult {
	// Same rule as the CheckFile path, from the same helper: every gap in our
	// own placement record — including an entry with neither Link nor Id, which
	// this path alone used to call broken — is inconclusive until a refreshed
	// placement lets a re-probe ask the provider.
	if gap := placementGapReason(entry, name); gap != "" {
		res.reason = gap
		return res
	}
	placement := entry.GetActiveProvider()
	placementFile := placement.Files[name]

	downloadLink, err := client.GetDownloadLink(ctx, placement.ID, torrentProbeFile(placementFile, file))
	if err == nil && !downloadLink.Empty() {
		if !payloadProbe {
			res.healthy = true
			return res
		}
		// An unrestricted link that resolves still proves nothing about the
		// bytes behind it; fetch a bounded window of them.
		return r.verifyPayload(ctx, res, "provider", func(probeCtx context.Context) (int64, error) {
			return r.readPayloadFromURL(probeCtx, entry, file, name, downloadLink.DownloadLink)
		})
	}
	// Checked FIRST, before any branch that can condemn: the provider holds the
	// torrent and only our link-to-file mapping failed. Inconclusive, with its
	// own reason so it's visible in health and on PRUNE/ARR-DELETE lines.
	if errors.Is(err, debridTypes.ErrProviderFileMappingMismatch) {
		res.reason = "provider_file_mapping_mismatch"
		return res
	}
	// A confirmed legal takedown is a statement about the CONTENT, so it is the
	// one refusal here that may condemn a file. It used to fall through to
	// `unrestrict_link_error` (never actionable) because it arrived indistinguishable
	// from a hoster flap; splitting it out is what lets a sweep find dead content
	// the read path may never have touched.
	if customerror.IsContentTakedown(err) {
		return r.condemn(res, "provider", "debrid_takedown", err)
	}
	// 🔴 ANY DEFINITIVE "CANNOT BE SERVED" IS BROKEN, not just a legal takedown.
	//
	// A 404/410 from the link mint fell past every test here onto
	// `unrestrict_link_error`, which is a NON-VERDICT — so the entry rolled up
	// `unknown`, never became prune-eligible, its arr symlink never dangled,
	// nothing reaped it, and Plex opened a file that reads zero bytes. Measured
	// at 3,017 entries `unknown` against 64 `broken` in one sweep, while the
	// SERVE path answered 500/404 for the very same file with no doubt at all.
	//
	// Ordered before the HosterUnavailable branch on purpose. The two sentinels
	// cannot overlap — an outage is 503 and retryable, this is 410 and permanent
	// — and testing the definitive one first keeps that separation legible
	// instead of relying on the reader to know it.
	if customerror.IsContentPermanentlyGone(err) {
		return r.condemn(res, "provider", "provider_content_gone", err)
	}
	if errors.Is(err, debridTypes.ErrAvailabilityIndeterminate) {
		res.reason = "provider_probe_indeterminate"
		return res
	}
	if errors.Is(err, customerror.HosterUnavailableError) {
		// NOT A CONTENT VERDICT ON THIS PATH, and the distinction is the whole
		// reason MaxDeletionsPerRun exists ("a debrid outage returning
		// HosterUnavailable for everything could otherwise mark the whole due set
		// broken and mass-delete").
		//
		// HosterUnavailableError is double-booked: from CheckFile it means the
		// provider answered 404/410 for the link, which IS a content verdict and
		// is still treated as one in probeTorrentFile. From the unrestrict
		// endpoint, which is what this function calls, it means RealDebrid error
		// 19 or 24 — the hoster is having a bad day. Condemning on that made a
		// provider outage destructive-eligible for an entire library, capped only
		// by a per-run budget. Indeterminate is the honest verdict: never healthy,
		// never broken, re-checked soon.
		res.reason = "provider_probe_indeterminate"
		return res
	}
	if err == nil || errors.Is(err, debridTypes.EmptyDownloadLinkError) {
		// Our placement record or link cache had no URL; no provider said the file
		// is gone. See isDeadContentVerdict.
		res.reason = "empty_download_link"
		return res
	}
	res.reason = "unrestrict_link_error"
	return res
}

func torrentProbeFile(placementFile *storage.ProviderFile, file *storage.File) *debridTypes.File {
	return &debridTypes.File{
		Id:        placementFile.Id,
		Link:      placementFile.Link,
		Path:      placementFile.Path,
		Name:      file.Name,
		Size:      file.Size,
		ByteRange: file.ByteRange,
		Deleted:   file.Deleted,
	}
}

// verifyPayload runs one bounded real-payload read and folds its outcome into
// the three-way probe discipline:
//
//	bytes transferred            -> healthy
//	definitive dead-content      -> broken
//	zero bytes without an error  -> broken (a "successful" empty body is the
//	                                exact shape of the bug this exists to catch).
//	                                Usenet never gets here: CheckFileReadable
//	                                reports an empty read as indeterminate
//	anything else (transport,    -> unknown; NEVER healthy, and never actionable
//	timeout, cancellation, auth)
func (r *Repair) verifyPayload(ctx context.Context, res fileResult, kind string, read func(context.Context) (int64, error)) fileResult {
	probeCtx, cancel := context.WithTimeout(ctx, repairProbeReadTimeout)
	defer cancel()

	n, err := read(probeCtx)
	switch {
	case err == nil && n > 0:
		res.healthy = true
	case isDeadContentVerdict(err):
		return r.condemn(res, kind, kind+"_payload_missing", err)
	case err == nil:
		return r.condemn(res, kind, kind+"_payload_empty", nil)
	default:
		res.reason = kind + "_payload_indeterminate"
	}
	return res
}

// readTorrentPayload resolves a download link directly through the provider
// client and transfers a bounded window of real bytes.
//
// It deliberately does NOT go through Manager.Stream / linkService.GetLink: that
// path triggers re-insertion cycles as a side effect of a failed link, which a
// read-only CHECK must never do to a whole library.
func (r *Repair) readTorrentPayload(ctx context.Context, entry *storage.Entry, file *storage.File, name string, client debrid.Client) (int64, error) {
	placement := entry.GetActiveProvider()
	if placement == nil {
		return 0, fmt.Errorf("placement not found for entry %s", entry.InfoHash)
	}
	placementFile := placement.Files[name]
	if placementFile == nil {
		return 0, fmt.Errorf("placement file %q not found", name)
	}
	probeFile := torrentProbeFile(placementFile, file)
	downloadLink, err := client.GetDownloadLink(ctx, placement.ID, probeFile)
	if err != nil {
		return 0, err
	}
	if downloadLink.Empty() {
		return 0, debridTypes.EmptyDownloadLinkError
	}
	n, readErr := r.readPayloadFromURL(ctx, entry, file, name, downloadLink.DownloadLink)
	status, refused := upstreamLinkRefusal(readErr)
	if !refused || n > 0 || ctx.Err() != nil {
		return n, readErr
	}

	// 🔴 THE CACHED URL WAS REFUSED, WHICH MEASURES OUR CACHE, NOT THE PROVIDER.
	//
	// GetDownloadLink answers from the account's link cache, so the URL just read
	// may be one the CDN expired hours ago. A 404/403 from it is the CDN refusing
	// the URL, not a statement about the content (stream.go treats only 410 as
	// dead), so drop it and ask the provider once for a current URL.
	//
	// Still directly through the client, never linkService: a CHECK must not
	// trigger re-insertion as a side effect. And conservative on failure: if the
	// re-mint itself fails, the probe reports the ORIGINAL refusal (indeterminate)
	// rather than the re-mint's error, so a re-mint can only ever turn this
	// probe healthy or let the fresh URL's own bytes decide. It cannot turn a
	// refused cached URL into a broken verdict.
	_ = client.DeleteLink(downloadLink)
	fresh, mintErr := client.GetDownloadLink(ctx, placement.ID, probeFile)
	if mintErr != nil || fresh.Empty() {
		r.logger.Debug().Err(mintErr).
			Str("component", "CHECK").
			Str("infohash", entry.InfoHash).
			Str("filename", name).
			Int("status", status).
			Msg("Cached download link was refused and re-minting it failed; probe stays indeterminate")
		return n, readErr
	}
	return r.readPayloadFromURL(ctx, entry, file, name, fresh.DownloadLink)
}

// readPayloadFromURL transfers a bounded window at each sampled offset through
// the same HTTP streaming code a client read uses, so a definitive 410 or a
// truncated/empty body is classified identically to a real playback failure.
//
// It samples a ladder of offsets rather than just the head: a file can serve its
// head perfectly and be dead mid-file (measured in production at the 75% mark),
// so a head-only read would report such a file healthy.
func (r *Repair) readPayloadFromURL(ctx context.Context, entry *storage.Entry, file *storage.File, name, url string) (int64, error) {
	if url == "" {
		return 0, debridTypes.EmptyDownloadLinkError
	}
	target := file
	if entry.Files != nil {
		if authoritative, ok := entry.Files[name]; ok && authoritative != nil {
			target = authoritative
		}
	}
	if target == nil {
		return 0, fmt.Errorf("file %q not found in entry %s", name, entry.InfoHash)
	}
	if target.Size <= 0 {
		return 0, fmt.Errorf("file %q has no readable bytes", name)
	}
	window := int64(repairProbeReadBytes)
	if window > target.Size {
		window = target.Size
	}

	var total int64
	for _, off := range usenet.SampleOffsets(target.Size, window, repairProbeSamplePoints) {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		counter := &countingWriter{}
		accepted := false
		err := r.manager.streamHTTPURL(ctx, url, entry.ActiveProvider, target, name, off, off+window-1, true, counter,
			func(*StreamMetadata) error {
				// Reached only after the upstream status was accepted, i.e. the
				// server promised this range.
				accepted = true
				return nil
			})
		if accepted && counter.n == 0 {
			// The upstream committed a success status for the range and then
			// delivered NOTHING. That is the exact signature of a dead region
			// (curl reports CURLE_PARTIAL_FILE), not a transport hiccup: a
			// dropped connection normally fails before the status or after some
			// bytes. Treat it as definitively gone rather than healthy.
			return total, &usenet.ReadProbeError{Offset: off, Window: window, ReaderSize: target.Size,
				Err: customerror.NewContentGoneError(
					fmt.Errorf("file %q returned a success status with zero bytes at offset %d", name, off))}
		}
		if err != nil {
			return total + counter.n, &usenet.ReadProbeError{
				Offset: off, Window: window, Read: counter.n, ReaderSize: target.Size, Err: err}
		}
		total += counter.n
	}
	return total, nil
}

// autoHealResults walks every broken infohash and tries one re-insert per
// infohash (singleflighted). On success, every file in that infohash group is
// marked healthy.
//
// The protocol gate lives on the ENTRY, not on the fileResult. The old filter
// (`res.protocol != config.ProtocolTorrent`) was wrong in both directions: it
// silently excluded every nzb entry — so an nzb could never be repaired and,
// worse, nothing said so — and it also excluded TORRENTS whose fileResult never
// got a protocol stamped (the `entry_not_found` path returns before
// `res.protocol = entry.Protocol`). Grouping by infohash and asking the
// authoritative Entry.CanBeFixed() fixes both and turns every exclusion into a
// counted, named skip instead of a bare `continue`.
//
// nzb is genuinely NOT repairable here, and that is a statement about usenet,
// not an oversight: REPAIR means "re-insert the item across debrid providers"
// (Fixer.FixTorrent, gated by Entry.CanBeFixed() == IsTorrent()). A usenet
// entry has no placement to re-insert; its articles either still exist on the
// news servers or they do not. Re-parsing the staged NZB asks the same
// providers for the same message ids and cannot resurrect a 430 or a
// payload-less article. A dead nzb is recovered by ARR-DELETE (a fresh NZB from
// the indexer) or PRUNE.
func (r *Repair) autoHealResults(ctx context.Context, results []fileResult, heal *healCache) repairAttempt {
	byHash := make(map[string][]int)
	noHash := false
	for i, res := range results {
		if !res.broken {
			continue
		}
		if res.infoHash == "" {
			noHash = true
			continue
		}
		byHash[res.infoHash] = append(byHash[res.infoHash], i)
	}
	if len(byHash) == 0 {
		if noHash {
			return repairAttempt{skip: reasonRepairNoInfohash}
		}
		return repairAttempt{}
	}

	var attempt repairAttempt
	for infoHash, indices := range byHash {
		takenDown := !slices.ContainsFunc(indices, func(i int) bool { return !isTakedownReason(results[i].reason) })
		if !r.tryReacquireInfoHash(ctx, infoHash, "", takenDown, heal, &attempt) {
			continue
		}
		for _, i := range indices {
			results[i].broken = false
			results[i].healthy = true
			results[i].reason = "repaired"
		}
	}
	return attempt
}

// tryReacquireInfoHash runs the REPAIR component for ONE infohash and folds the
// outcome into attempt. It is the single definition of "what REPAIR can act
// on", shared by the inline sweep path (autoHealResults) and the batch
// no-reprobe path (reacquireDeadEntry) so the two cannot drift — they had
// already drifted into two different, and differently wrong, protocol filters.
//
// takenDown says the active provider answered a legal takedown for every broken
// file of infoHash. That is its definitive refusal, whatever it answers to the
// resubmission: RealDebrid's own takedown answer there is not a trusted one.
//
// heal may be nil (the batch path has no per-run memo); healCache.do handles it.
// Every negative outcome is counted and named on attempt rather than dropped.
func (r *Repair) tryReacquireInfoHash(ctx context.Context, infoHash, entryName string, takenDown bool, heal *healCache, attempt *repairAttempt) bool {
	log := r.logger.With().Str("component", "REPAIR").Str("infohash", infoHash).Logger()
	if entryName != "" {
		log = log.With().Str("entry", entryName).Logger()
	}

	entry, err := r.manager.GetEntry(infoHash)
	if err != nil || entry == nil {
		attempt.unsupported++
		attempt.skip = reasonRepairEntryMissing
		log.Debug().Msg("REPAIR: entry row is gone; nothing to re-acquire")
		return false
	}
	if !entry.CanBeFixed() {
		attempt.unsupported++
		attempt.skip = reasonRepairUnsupportedProtocol + ":" + string(entry.Protocol)
		log.Debug().Str("protocol", string(entry.Protocol)).
			Msg("REPAIR: protocol has no re-acquire path (only torrents can be re-inserted); leaving dead for PRUNE/ARR-DELETE")
		return false
	}

	takenDownBy := ""
	if takenDown {
		takenDownBy = entry.ActiveProvider
	}
	err = heal.do(infoHash, func() error { return r.manager.ReinsertEntry(ctx, entry) })
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		attempt.undecided(reasonRepairCancelled)
		log.Debug().Err(err).Msg("REPAIR: cancelled before any answer; not counted as an attempt")
		return false
	}
	if errors.Is(err, errRepairInProgress) {
		attempt.undecided(reasonRepairInProgress)
		log.Info().Err(err).Msg("REPAIR: another repair of this entry is still running; leaving it alone this run")
		return false
	}
	attempt.attempted = true
	if repairUnanswered(err, takenDownBy) {
		// 🛑 UNKNOWN IS NOT A VERDICT. Some debrid that could serve this never said
		// it cannot. The entry stays broken, so the next sweep asks again.
		attempt.undecided(reasonRepairInconclusive)
		attempt.inconclusive++
		attempt.err = err.Error()
		log.Info().Err(err).Msg("REPAIR: not every usable debrid answered; leaving the entry alone this run")
		return false
	}
	if err != nil {
		// A FAILED repair must be counted and named. As a bare `continue` it
		// produced reacquired=0 AND repair_failed=0 AND last_repair_at=never,
		// all at once — a run record in which a failed attempt and no attempt
		// at all look exactly the same.
		attempt.failed++
		attempt.err = err.Error()
		log.Debug().Err(err).Msg("REPAIR: re-acquire failed; leaving dead for PRUNE/ARR-DELETE")
		return false
	}
	attempt.reacquired++
	return true
}

// brokenFiles flattens broken results into BrokenFile records, attaching Arr
// identifiers so the repair pass can delete + re-search.
func (r *Repair) brokenFiles(c *candidate, results []fileResult) []storage.BrokenFile {
	out := make([]storage.BrokenFile, 0)
	for _, res := range results {
		if !res.broken {
			continue
		}
		bf := storage.BrokenFile{
			EntryName: c.name,
			FileName:  res.name,
			InfoHash:  res.infoHash,
			Protocol:  res.protocol,
			Reason:    res.reason,
			Detail:    res.detail,
		}
		if file, ok := c.item.Files[res.name]; ok && file != nil {
			bf.Size = file.Size
			if bf.InfoHash == "" {
				bf.InfoHash = file.InfoHash
			}
		}
		if cf, ok := c.contentMap[res.name]; ok {
			bf.ArrName = c.arrName
			bf.ArrKind = c.arrKind
			bf.MediaID = cf.Id
			bf.EpisodeID = cf.EpisodeId
			bf.ArrFileID = cf.FileId
			bf.TargetPath = cf.TargetPath
			bf.SourcePath = cf.Path
			if bf.Size == 0 {
				bf.Size = cf.Size
			}
		}
		out = append(out, bf)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FileName < out[j].FileName })
	return out
}

// rollupStatus collapses per-file results into a single EntryHealth status.
// Any broken file fails the entry; otherwise healthy wins over unknown.
func rollupStatus(results []fileResult) storage.HealthStatus {
	if len(results) == 0 {
		return storage.HealthUnknown
	}
	hasBroken, hasHealthy := false, false
	for _, res := range results {
		if res.broken {
			hasBroken = true
		}
		if res.healthy {
			hasHealthy = true
		}
	}
	switch {
	case hasBroken:
		return storage.HealthBroken
	case hasHealthy:
		return storage.HealthHealthy
	default:
		return storage.HealthUnknown
	}
}

func firstProtocol(results []fileResult) config.Protocol {
	for _, res := range results {
		if res.protocol != "" {
			return res.protocol
		}
	}
	return ""
}

// repairBroken runs the selected components over a set of already-known dead
// entries without reprobing. Used by the batch entry-points (FixBroken,
// media/entry rechecks) and the StopSchedule post-stop pass. Per entry the
// components apply in the same order the sweep uses:
//
//	REPAIR  — re-acquire across providers; on success the item is servable and
//	          the destructive components are skipped for it.
//	PRUNE / ARR-DELETE — if still dead, the destructive pass via actOnDeadEntry.
//
// The scheduled sweep instead applies REPAIR inline during probing (probeEntry)
// and only reaches actOnDeadEntry for what's still dead.
func (r *Repair) repairBroken(ctx context.Context, run *storage.RepairRun, healths *xsync.Map[string, *storage.EntryHealth], actions repairActions, budget *repairDeletionBudget) {
	var statsMu sync.Mutex
	healths.Range(func(name string, h *storage.EntryHealth) bool {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		if actions.repair {
			healed, hold := r.reacquireDeadEntry(ctx, run, &statsMu, name, h)
			if hold != "" {
				r.holdDeadEntry(run, &statsMu, name, h, actions, hold)
			}
			if healed || hold != "" {
				return true
			}
		}
		r.actOnDeadEntry(ctx, run, &statsMu, name, h, actions, budget)
		return true
	})
}

// reacquireDeadEntry is the REPAIR component on the batch (no-reprobe) path used
// by FixBroken and the stop-schedule post-stop pass: it re-inserts the dead
// item's broken infohashes across providers. On success (every broken infohash
// re-acquired) it clears the entry's broken health so the next CHECK confirms
// it, records the Reacquired outcome, and returns healed so the caller skips the
// destructive components for this item. hold is why they must wait instead, when a
// repair reached no outcome. Non-destructive: it never consumes a deletion slot
// and makes ZERO arr calls.
//
// THIS IS WHERE `/api/repair/fix` WENT INERT. The old selector was
//
//	if bf.Protocol == config.ProtocolTorrent && bf.InfoHash != "" { ... }
//	if len(hashes) == 0 { return false }
//
// so a FixBroken run with REPAIR selected over broken entries that are nzb — or
// whose BrokenFile.Protocol was never stamped, which is what the
// `missing_infohash` / `entry_not_found` probe paths produce — collected zero
// hashes and returned false WITHOUT a counter, a log line or a reason. Control
// then fell into actOnDeadEntry, which with prune=false and regrab=false
// returned just as silently. The result is a completed run over N candidates
// with every counter at zero and started_at == completed_at.
//
// Now: the protocol capability is asked of the authoritative Entry
// (CanBeFixed), every exclusion is counted and named, and a failed attempt
// stamps LastRepairAt so it is distinguishable from no attempt at all.
func (r *Repair) reacquireDeadEntry(ctx context.Context, run *storage.RepairRun, statsMu *sync.Mutex, name string, h *storage.EntryHealth) (healed bool, hold string) {
	if h == nil || h.Status != storage.HealthBroken {
		return false, ""
	}
	hashes := make(map[string]bool) // infohash -> every broken file of it was taken down
	for _, bf := range h.BrokenFiles {
		if bf.InfoHash != "" {
			takenDown, seen := hashes[bf.InfoHash]
			hashes[bf.InfoHash] = (takenDown || !seen) && isTakedownReason(bf.Reason)
		}
	}

	var attempt repairAttempt
	if len(hashes) == 0 {
		attempt.skip = reasonRepairNoInfohash
	}
	// The entry is only healed when EVERY broken infohash re-acquires; a
	// partial success leaves it dead for the destructive components.
	healed = len(hashes) > 0
	for hash, takenDown := range hashes {
		if ctx != nil && ctx.Err() != nil {
			healed = false
			break
		}
		// The takedown was the word of the provider that was active at that probe,
		// so an entry changed since then does not count. The store keeps UpdatedAt
		// in whole seconds.
		if takenDown {
			entry, err := r.manager.GetEntry(hash)
			takenDown = err == nil && entry != nil && entry.UpdatedAt.Before(h.LastCheckedAt.Truncate(time.Second))
		}
		if !r.tryReacquireInfoHash(ctx, hash, name, takenDown, nil, &attempt) {
			healed = false
		}
	}

	if statsMu != nil && run != nil && (attempt.failed > 0 || attempt.inconclusive > 0 || attempt.unsupported > 0 || (healed && attempt.reacquired > 0)) {
		statsMu.Lock()
		run.Stats.RepairFailed += attempt.failed
		run.Stats.RepairInconclusive += attempt.inconclusive
		run.Stats.RepairSkippedUnsupported += attempt.unsupported
		if healed && attempt.reacquired > 0 {
			run.Stats.Reacquired++
		}
		r.saveRun(run)
		statsMu.Unlock()
	}

	if !healed || attempt.reacquired == 0 {
		// Record the attempt on the health record BEFORE returning so the
		// failure is durable, then let the destructive components have their
		// turn. markBrokenHealthCleared is not reached, so this save is the
		// only thing that writes the reason.
		r.applyRepairAttempt(h, attempt)
		r.saveHealth(h)
		return false, attempt.hold
	}

	r.logger.Info().Str("component", "REPAIR").Str("entry", name).Msg("REPAIR: re-acquired dead item across providers")
	r.applyRepairAttempt(h, attempt)
	r.markBrokenHealthCleared(h, time.Now())
	return true, ""
}

// isTakedownReason reports whether a broken file's reason is a legal takedown
// stated by the entry's active provider.
func isTakedownReason(reason string) bool {
	return strings.TrimPrefix(reason, reasonCaseVariant+":") == "debrid_takedown"
}

// holdDeadEntry leaves a dead entry alone because REPAIR has no outcome for it,
// and names that on the destructive components that would have run.
func (r *Repair) holdDeadEntry(run *storage.RepairRun, statsMu *sync.Mutex, name string, h *storage.EntryHealth, actions repairActions, reason string) {
	pruneSkip, arrSkip := "", ""
	if actions.prune {
		pruneSkip = reason
	}
	if actions.arrDelete {
		arrSkip = reason
	}
	if actions.destructive() {
		r.logger.Info().Str("component", "PRUNE").Str("entry", name).
			Str("reason", reason).
			Msg("PRUNE/ARR-DELETE: deferred until REPAIR has an outcome")
	}
	r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)
}

// isRepairHoldReason reports whether reason is one holdDeadEntry records.
func isRepairHoldReason(reason string) bool {
	return reason == reasonRepairInconclusive || reason == reasonRepairInProgress || reason == reasonRepairCancelled
}

// entryHealthHasArrLink reports whether a dead entry carries the arr
// identifiers ARR-DELETE needs to delete + re-search. Best-effort: an entry with
// no resolved arr link simply can't be ARR-DELETE'd (logged, then skipped).
func entryHealthHasArrLink(h *storage.EntryHealth) bool {
	for _, bf := range h.BrokenFiles {
		if bf.ArrName != "" && bf.ArrFileID != 0 {
			return true
		}
	}
	return false
}

// pruneIneligibleReason returns "" when PRUNE may delete this entry
// decypharr-side, otherwise the machine-readable reason it may not.
//
// Only fully-broken entries (every file dead) are deletable, so a
// partially-broken entry keeps its healthy files' symlinks. Requires at least
// one infohash to delete by. THIS POLICY IS CORRECT AND UNCHANGED — refusing to
// delete a 13-file entry because 5 of its files are dead is the right call.
//
// What was wrong is that the refusal was invisible. A run over three
// partially-broken entries reported pruned=0 with no counter, no reason and
// nothing in the run record: identical to PRUNE being broken. The reason now
// lands on the health record (EntryHealth.ActionSkips) and the count lands on
// the run (RepairRunStats.PruneSkippedNotEligible).
func pruneIneligibleReason(h *storage.EntryHealth) string {
	if h == nil || h.BrokenCount == 0 {
		return reasonPruneNoBrokenFiles
	}
	if h.BrokenCount != h.FileCount {
		return reasonPrunePartialEntry
	}
	for _, bf := range h.BrokenFiles {
		if bf.InfoHash != "" {
			return ""
		}
	}
	return reasonPruneNoInfohash
}

// pruneEligible reports whether PRUNE may delete this entry decypharr-side.
func pruneEligible(h *storage.EntryHealth) bool { return pruneIneligibleReason(h) == "" }

// metadataGapBrokenReason returns the first broken file reason that is a gap in
// our own metadata (see isMetadataGapReason), or "" when every broken file rests
// on a real verdict.
func metadataGapBrokenReason(h *storage.EntryHealth) string {
	if h == nil {
		return ""
	}
	for _, bf := range h.BrokenFiles {
		reason := strings.TrimPrefix(bf.Reason, reasonCaseVariant+":")
		if isMetadataGapReason(reason) {
			return reason
		}
	}
	return ""
}

// brokenFileReasons is the sorted, de-duplicated set of broken-file reasons on a
// health record — what every destructive log line carries, so a deletion can be
// attributed after the fact. The health record is dropped on prune, so the log
// line is the only durable trace of WHY.
func brokenFileReasons(h *storage.EntryHealth) []string {
	if h == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(h.BrokenFiles))
	out := make([]string, 0, len(h.BrokenFiles))
	for _, bf := range h.BrokenFiles {
		if bf.Reason == "" {
			continue
		}
		if _, ok := seen[bf.Reason]; ok {
			continue
		}
		seen[bf.Reason] = struct{}{}
		out = append(out, bf.Reason)
	}
	sort.Strings(out)
	return out
}

// actOnDeadEntry runs the destructive pipeline for one dead item after CHECK
// found it dead and REPAIR (if enabled) failed to re-acquire it. PRUNE and
// ARR-DELETE are INDEPENDENT and individually knob-gated — ARR-DELETE is not gated
// behind PRUNE and vice-versa. Both are bounded by the shared per-run deletion
// budget: one slot is reserved per dead entry that undergoes any destructive
// action this run (a provider-wide false "unavailable" therefore can't mass-act
// on the whole due set in one run). A nil / unlimited budget (single-item
// paths) always grants. statsMu guards run.Stats across concurrent entries.
//
// INVARIANT: PRUNE (pruneDeadEntry) makes ZERO arr API calls — only ARR-DELETE
// (arrDeleteDeadEntry) touches the arr.
func (r *Repair) actOnDeadEntry(ctx context.Context, run *storage.RepairRun, statsMu *sync.Mutex, name string, h *storage.EntryHealth, actions repairActions, budget *repairDeletionBudget) {
	if h == nil || h.Status != storage.HealthBroken {
		return
	}
	// 🛑 A CANCELLED RUN DELETES NOTHING. Its REPAIR may have been cut short, so
	// "still dead" is not established. The entry stays broken and due.
	if ctx != nil && ctx.Err() != nil {
		return
	}

	// 🛑 A STORED BROKEN VERDICT THAT RESTS ON OUR OWN METADATA GAP IS NOT ONE.
	// The probe no longer produces these, but records written by the previous
	// algorithm (`missing_provider_link`, recorded broken) are still on disk, and
	// the batch paths — FixBroken and the stop-schedule post-stop pass — act on
	// stored records WITHOUT re-probing. Refuse here, at the one choke point every
	// destructive path goes through; the entry stays broken and always-due, so
	// the next CHECK re-probes it under the current rules.
	if gap := metadataGapBrokenReason(h); gap != "" {
		pruneSkip, arrSkip := "", ""
		if actions.prune {
			pruneSkip = reasonMetadataGapVerdict
		}
		if actions.arrDelete {
			arrSkip = reasonMetadataGapVerdict
		}
		if pruneSkip != "" || arrSkip != "" {
			r.logger.Info().Str("component", "PRUNE").Str("entry", name).
				Str("failure_reason", h.FailureReason).
				Strs("broken_reasons", brokenFileReasons(h)).
				Str("gap_reason", gap).
				Msg("PRUNE/ARR-DELETE: declined — the broken verdict rests on a gap in our own placement record, " +
					"not on any provider answer; leaving it for the next CHECK to re-probe")
		}
		r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)
		return
	}

	// Every decline below is counted on the run and named on the health record.
	// A destructive component that correctly refuses to act is otherwise
	// indistinguishable from one that is broken: the operator sees pruned=0 and
	// has no way to learn whether PRUNE declined, errored, or never ran.
	pruneSkip := ""
	if actions.prune {
		pruneSkip = pruneIneligibleReason(h)
	}
	arrSkip := ""
	if actions.arrDelete && !entryHealthHasArrLink(h) {
		arrSkip = reasonArrNoLink
	}

	wantArrDelete := actions.arrDelete && arrSkip == ""
	wantPrune := actions.prune && pruneSkip == ""

	if arrSkip != "" {
		r.logger.Debug().Str("component", "ARR-DELETE").Str("entry", name).Msg("ARR-DELETE: no arr link resolved for dead item; cannot arr-delete it")
	}
	if pruneSkip != "" {
		r.logger.Debug().Str("component", "PRUNE").Str("entry", name).
			Str("reason", pruneSkip).
			Int("broken_files", h.BrokenCount).Int("total_files", h.FileCount).
			Msg("PRUNE: declined to delete dead item decypharr-side (partial entries keep their surviving files' symlinks)")
	}

	if !wantArrDelete && !wantPrune {
		// Nothing destructive to do (no arr link and not prune-eligible): don't
		// consume a deletion slot. Non-destructive probes/re-inserts never count
		// against the cap.
		r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)
		return
	}

	// 🛑 ONE SIGHTING NEVER DELETES. A dead verdict is one probe's word at one
	// moment, and a degraded network has produced false ones. PRUNE and ARR-DELETE
	// both wait until every broken file was seen dead by two independent probes at
	// least repair.reconfirm_interval apart. This is the one choke point the
	// sweep, ENUMERATE, FixBroken, the post-stop pass and rechecks all go through.
	if pending := unconfirmedBrokenFile(h, r.reconfirmInterval()); pending != nil {
		if wantPrune {
			pruneSkip = reasonAwaitingReconfirmation
		}
		if wantArrDelete {
			arrSkip = reasonAwaitingReconfirmation
		}
		event := r.logger.Info().Str("component", "PRUNE").Str("entry", name).
			Str("file", pending.FileName).
			Strs("broken_reasons", brokenFileReasons(h)).
			Bool("prune_deferred", wantPrune).
			Bool("arr_delete_deferred", wantArrDelete).
			Dur("reconfirm_interval_ms", r.reconfirmInterval())
		if seen, ok := h.DeadObservations[storage.DeadObservationKey(pending.InfoHash, pending.FileName)]; ok {
			event = event.Time("first_seen_dead", seen.First)
		}
		event.Msg("PRUNE/ARR-DELETE: deferred until a later probe sees every broken file dead again")
		r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)
		return
	}

	// Reserve one destructive slot for this dead entry (covers ARR-DELETE and/or
	// PRUNE). If the run's cap is exhausted, skip ALL destructive actions for
	// this entry and leave it dead so it is re-picked next run.
	if !budget.reserve() {
		if wantPrune {
			pruneSkip = reasonDeletionCapReached
		}
		if wantArrDelete {
			arrSkip = reasonDeletionCapReached
		}
		r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)
		return
	}
	r.recordActionSkips(run, statsMu, h, pruneSkip, arrSkip)

	// ARR-DELETE first (arr-side), then PRUNE (decypharr-side). Both read only from
	// the in-memory health record, so order doesn't couple them; ARR-DELETE runs
	// whether or not PRUNE deletes the entry.
	if wantArrDelete {
		r.arrDeleteDeadEntry(ctx, run, statsMu, name, h, actions)
	}
	if wantPrune && r.pruneDeadEntry(name, h) {
		statsMu.Lock()
		run.Stats.Pruned++
		r.saveRun(run)
		statsMu.Unlock()
	}
}

// recordActionSkips persists why PRUNE / ARR-DELETE declined to act on this entry
// and counts the decline on the run. An empty reason CLEARS that component's
// stale skip, so the health record always describes the most recent run that
// considered the entry rather than accumulating history.
//
// A repair hold is not counted either: it is no eligibility decline, and an
// inconclusive repair has its own counter.
//
// A deletion-cap skip is deliberately NOT counted here: it already has its own
// run counter (DeletionCapSkipped, from the budget) and counting it as an
// eligibility decline would misreport a capped run as a policy refusal. The
// reason still lands on the health record so a per-entry lookup explains it.
func (r *Repair) recordActionSkips(run *storage.RepairRun, statsMu *sync.Mutex, h *storage.EntryHealth, pruneSkip, arrSkip string) {
	if h == nil {
		return
	}
	h.SetActionSkip(componentPrune, pruneSkip)
	h.SetActionSkip(componentArrDelete, arrSkip)

	awaiting := pruneSkip == reasonAwaitingReconfirmation || arrSkip == reasonAwaitingReconfirmation
	countPrune := pruneSkip != "" && pruneSkip != reasonDeletionCapReached && pruneSkip != reasonAwaitingReconfirmation &&
		!isRepairHoldReason(pruneSkip)
	// ArrSkippedNoLink counts exactly that; a metadata-gap refusal is not a
	// missing arr link and would misreport one.
	countRegrab := arrSkip != "" && arrSkip != reasonDeletionCapReached && arrSkip != reasonMetadataGapVerdict &&
		arrSkip != reasonAwaitingReconfirmation && !isRepairHoldReason(arrSkip)
	if (countPrune || countRegrab || awaiting) && run != nil && statsMu != nil {
		statsMu.Lock()
		if countPrune {
			run.Stats.PruneSkippedNotEligible++
		}
		if countRegrab {
			run.Stats.ArrSkippedNoLink++
		}
		if awaiting {
			run.Stats.AwaitingReconfirmation++
		}
		r.saveRun(run)
		statsMu.Unlock()
	}
	r.saveHealth(h)
}

// arrDeleteDeadEntry is the ARR-DELETE component: the ONLY arr-coupled action. For a
// dead item it deletes the arr file record, and — each only when separately
// enabled — blocklists the grab and/or triggers a search, per arr. It does not
// delete anything decypharr-side and does not verify the outcome
// (SearchMissing/MarkHistoryFailed only queue work; the next sweep verifies).
// statsMu guards run.Stats across concurrent entries.
func (r *Repair) arrDeleteDeadEntry(ctx context.Context, run *storage.RepairRun, statsMu *sync.Mutex, name string, h *storage.EntryHealth, actions repairActions) {
	// An entry's broken files normally all belong to one arr, but a merged
	// candidate can span more — group defensively.
	byArr := make(map[string][]arr.ContentFile)
	for _, bf := range h.BrokenFiles {
		if bf.ArrName == "" || bf.ArrFileID == 0 {
			continue
		}
		byArr[bf.ArrName] = append(byArr[bf.ArrName], arr.ContentFile{
			Id:        bf.MediaID,
			EpisodeId: bf.EpisodeID,
			FileId:    bf.ArrFileID,
			Name:      bf.FileName,
			Path:      bf.SourcePath,
			Size:      bf.Size,
			IsBroken:  true,
		})
	}
	if len(byArr) == 0 {
		return
	}

	// Every ARR-DELETE line carries the verdict it acted on. A deletion whose
	// reason is not in the log cannot be attributed afterwards.
	log := r.logger.With().
		Str("component", "ARR-DELETE").
		Str("entry", name).
		Str("failure_reason", h.FailureReason).
		Strs("broken_reasons", brokenFileReasons(h)).
		Logger()
	for arrName, files := range byArr {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		a := r.manager.arr.Get(arrName)
		if a == nil {
			continue
		}
		if r.repairArrFiles(ctx, run, statsMu, a, files, actions, log) {
			// Report exactly what was done. The old line asserted all three acts
			// unconditionally, so it claimed a blocklist and a re-search on runs
			// that performed neither — and after the split, neither is the
			// default. A log line that overstates the action is worse than none:
			// it is the record the operator reasons from afterwards.
			log.Info().Str("arr", arrName).
				Int("files", len(files)).
				Bool("blocklisted", actions.wantBlocklist()).
				Bool("searched", actions.wantSearch()).
				Msg("ARR-DELETE: deleted arr file records")
		}
	}
	h.LastRepairAt = time.Now()
	r.saveHealth(h)
}

// pruneDeadEntry is the PRUNE component: a decypharr-side-ONLY deletion. It
// removes the provider placements, the symlink/download folder (via the guarded
// deleteEntryFiles — the category-dir data-loss guard stays in the path), and
// the db entry through DeleteEntry(hash, true). It makes ZERO arr API calls, and
// there is no decypharr->arr coupling here. Only fully-broken entries reach here
// (pruneEligible), so a partially-broken entry keeps its healthy files. Returns
// true when at least one infohash was deleted decypharr-side, so the caller can
// record the PRUNE outcome.
//
// WHAT THIS DOES NOT DO — this comment previously claimed "the arr keeps the item
// MONITORED so its own next disk scan sees the file missing and re-searches".
// THAT IS FALSE. Traced in Sonarr/Radarr source: MediaFileTableCleanupService.Clean
// builds its on-disk key set from Directory.EnumerateFiles and compares with
// PathEqualityComparer — a pure string comparison, no stat, no target resolution.
// A DANGLING SYMLINK STILL ENUMERATES as a directory entry, so it is in the set,
// so the file row is KEPT. The arr therefore never notices, and MissingFromDisk
// never fires for it. Measured on the production host: 1,707 dangling symlinks
// against 17 MissingFromDisk events in Radarr's entire history, and those 17 were
// real deletions rather than dangling links. Independent clincher: Clean runs at
// DiskScanService.cs:134, BEFORE the size loop at :149 that throws
// FileNotFoundException on a dead link — for that throw to happen at all, the row
// must have survived Clean.
//
// So after PRUNE the arr is left holding a dangling symlink indefinitely. For an
// entry WITH an arr link, ARR-DELETE (when enabled) is what actually clears the arr
// side. For the regrab_no_arr_link population there is currently NO path that
// cleans it up from either side — closing that is arr-side work, not a reason to
// add coupling here.
func (r *Repair) pruneDeadEntry(name string, h *storage.EntryHealth) bool {
	hashes := make(map[string]struct{})
	for _, bf := range h.BrokenFiles {
		if bf.InfoHash != "" {
			hashes[bf.InfoHash] = struct{}{}
		}
	}
	if len(hashes) == 0 {
		return false
	}

	// Every PRUNE line carries the verdict it acted on. The health record is
	// dropped on a successful prune, so without this a deletion cannot be
	// attributed to any reason afterwards.
	log := r.logger.With().
		Str("component", "PRUNE").
		Str("entry", name).
		Str("failure_reason", h.FailureReason).
		Strs("broken_reasons", brokenFileReasons(h)).
		Logger()
	deleted := false
	for hash := range hashes {
		if err := r.manager.DeleteEntry(hash, true); err != nil {
			log.Warn().Err(err).Str("infohash", hash).Msg("PRUNE: failed to delete dead entry decypharr-side")
			continue
		}
		deleted = true
		// The wording used to assert the arr "will NOT self-heal" the dangling
		// symlink. That is not a property of decypharr and is no longer true
		// everywhere: an arr configured to reap dangling symlinks detects the
		// break, removes it, and nulls the file record on its next scan. Stating
		// it as a certainty had operators planning around a hazard they had
		// already fixed, so this now describes only what PRUNE itself does and
		// leaves the consequence to the arr's own configuration.
		log.Info().Str("infohash", hash).Msg("PRUNE: deleted dead entry decypharr-side (no arr call is made, so any arr symlink is left dangling; whether it is reaped depends on the arr's own dangling-symlink handling)")
	}
	if !deleted {
		return false
	}

	// The entry is gone decypharr-side. Clear its now-orphan health record so
	// the dashboard stops counting it broken. If the item somehow still exists
	// (multi-infohash edge), just stamp the repair time instead.
	if _, err := r.manager.storage.GetEntryItem(name); err != nil {
		_ = r.manager.storage.DeleteEntryHealth(name)
	} else {
		h.LastRepairAt = time.Now()
		r.saveHealth(h)
	}
	return true
}

// repairArrFiles performs ARR-DELETE's arr-side work for one Arr: it ALWAYS deletes
// the broken file records, and then — only when separately enabled — searches for
// replacements and/or blocklists the grabs. Returns true when the delete
// succeeded (so the caller may consider the files handled). Concurrency is
// bounded by the sweep's worker count; Sonarr/Radarr handle that many in-flight
// API calls fine, and the actual search/grab work is paced by the Arr's own
// command queue regardless of how the calls arrive.
//
// THE THREE ACTS ARE INDEPENDENT, AND THE ARR ALWAYS ALLOWED THEM TO BE.
// `DELETE /api/v3/moviefile/{id}` takes no blocklist parameter, and a search can
// be dispatched immediately afterwards with no history or blocklist interaction
// whatsoever. The coupling was decypharr's alone.
//
// It arose from a shortcut: files whose grab-history record still existed were
// blocklisted via MarkHistoryFailed and NOT searched, because Sonarr/Radarr
// auto-re-search on a failed history row when "Redownload Failed" is on (the
// default). SearchMissing was called only for the leftovers. So the blocklist —
// a global, permanent record — was doing double duty as the search trigger for
// most files, and the two could not be separated by configuration.
//
// The consequence of that shortcut is why the split exists: every ordinary
// bytes-unavailable cleanup wrote a permanent global ban for a transient,
// provider-scoped fact, recorded in the arr as "Manually marked as failed" with
// no reason attached and therefore unauditable afterwards.
func (r *Repair) repairArrFiles(ctx context.Context, run *storage.RepairRun, statsMu *sync.Mutex, a *arr.Arr, files []arr.ContentFile, actions repairActions, log zerolog.Logger) bool {
	// Resolve grab-history ids up front — only needed for blocklisting, and only
	// worth the API calls when blocklisting is actually on. Deduped per arr: a
	// season-pack grab covers multiple broken files but needs one failed POST.
	historyIDs := make(map[int]struct{})
	if actions.wantBlocklist() {
		for _, f := range files {
			if ctx != nil && ctx.Err() != nil {
				return false
			}
			var mediaID int
			switch a.Type {
			case arr.Sonarr:
				mediaID = f.EpisodeId
			case arr.Radarr:
				mediaID = f.Id
			}
			if mediaID == 0 {
				continue
			}
			id, _, herr := a.FindGrabHistoryID(mediaID)
			if herr != nil || id == 0 {
				continue
			}
			historyIDs[id] = struct{}{}
		}
	}

	// ACT 1 — DELETE. Always runs; this is what ARR-DELETE now means on its own.
	// Clearing the EpisodeFile/MovieFile rows first also keeps any subsequent
	// search from being rejected by upgrade-only quality logic.
	if err := a.DeleteFiles(ctx, files); err != nil {
		log.Warn().Err(err).Str("arr", a.Name).Msg("ARR-DELETE: DeleteFiles failed")
		statsMu.Lock()
		// ArrDeleteFailed, not RepairFailed: this is an arr-side ARR-DELETE delete
		// that errored, which is a different event from a REPAIR (re-acquire)
		// attempt failing. They shared a counter, so `repair_failed` could not
		// answer "did REPAIR fail?" — the question the operator actually had.
		run.Stats.ArrDeleteFailed += len(files)
		r.saveRun(run)
		statsMu.Unlock()
		return false
	}

	// ACT 2 — BLOCKLIST, only when explicitly enabled. Errors are non-fatal: the
	// rows are already cleared and a search (if enabled) can still recover.
	blocklisted := 0
	for id := range historyIDs {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if err := a.MarkHistoryFailed(id); err != nil {
			log.Warn().Err(err).Str("arr", a.Name).Int("history_id", id).Msg("ARR-DELETE: MarkHistoryFailed failed")
			continue
		}
		blocklisted++
	}

	// ACT 3 — SEARCH, only when explicitly enabled, over EVERY deleted file.
	//
	// Not just the files that lack a grab record. Relying on MarkHistoryFailed's
	// auto-re-search for the rest is exactly the coupling this split removes: it
	// would make the search knob a silent no-op for the majority of files
	// whenever blocklisting is off, which is now the default.
	searched := 0
	if actions.wantSearch() && len(files) > 0 {
		if err := a.SearchMissing(ctx, files); err != nil {
			log.Warn().Err(err).Str("arr", a.Name).Msg("ARR-DELETE: SearchMissing failed")
		} else {
			searched = len(files)
		}
	}

	statsMu.Lock()
	run.Stats.ArrDeleted += len(files)
	run.Stats.ArrBlocklisted += blocklisted
	run.Stats.ArrSearched += searched
	r.saveRun(run)
	statsMu.Unlock()
	return true
}

// === Candidate enumeration ===

// enumerateCandidates builds the CHECK candidate set. CHECK always enumerates
// the WHOLE hosted library via the managed path (every live entry-item, no arr
// / TMDB / symlink dependency), replacing the old arr-gated enumeration as the
// default detection. When ARR-DELETE is enabled, the arr enumeration is run once
// and its arr targeting (arrName/arrKind/contentMap) is merged onto the managed
// candidates so dead items can be routed to the arr; entries with no arr match
// are still CHECK'd/REPAIR'd/PRUNE'd, they just can't be ARR-DELETE'd. The
// configured cfg.Source no longer switches detection — it is retained for
// backward compat only.
//
// arrErr reports an arr enumeration that produced no targets because it failed.
// The candidate set is complete and usable regardless.
func (r *Repair) enumerateCandidates(ctx context.Context, cfg config.RepairConfig, actions repairActions) (out map[string]*candidate, arrErr, err error) {
	out, err = r.enumerateManagedCandidates(ctx)
	if err != nil {
		return out, nil, err
	}
	if !actions.arrDelete {
		return out, nil, nil
	}

	arrCands, arrErr := r.enumerateArrCandidates(ctx, cfg)
	if arrErr != nil {
		if errors.Is(arrErr, context.Canceled) {
			return out, nil, arrErr
		}
		r.logger.Warn().Err(arrErr).Msg("Sweep: arr enumeration for ARR-DELETE targeting failed; dead items without an arr link can't be arr-deleted this run")
		return out, arrErr, nil
	}
	mergeArrContext(out, arrCands)
	return out, nil, nil
}

// mergeArrContext folds ARR-DELETE arr targeting (arrName/arrKind/contentMap) from
// an arr enumeration into the already-enumerated managed candidate set without
// retaining the arr enumeration's loaded entry bodies (managed loads bodies
// lazily per-entry to bound memory). Arr entries with no managed counterpart are
// ignored — the managed pass already covers the whole hosted library.
func mergeArrContext(dst, arrCands map[string]*candidate) {
	for name, ac := range arrCands {
		existing, ok := dst[name]
		if !ok {
			continue
		}
		if existing.arrName == "" {
			existing.arrName = ac.arrName
			existing.arrKind = ac.arrKind
		}
		if len(ac.contentMap) == 0 {
			continue
		}
		if existing.contentMap == nil {
			existing.contentMap = make(map[string]arr.ContentFile, len(ac.contentMap))
		}
		maps.Copy(existing.contentMap, ac.contentMap)
	}
}

func (r *Repair) filterCandidatesByProtocol(in map[string]*candidate, scope string) map[string]*candidate {
	if repairProtocolMatches(scope, config.ProtocolAll) {
		return in
	}
	out := make(map[string]*candidate, len(in))
	for name, c := range in {
		filtered := r.filterCandidateByProtocol(c, scope)
		if filtered != nil {
			out[name] = filtered
		}
	}
	return out
}

func (r *Repair) filterCandidateByProtocol(c *candidate, scope string) *candidate {
	if c == nil {
		return nil
	}
	// Restricted scope needs per-file protocols, so the body must be present.
	// For lazily-enumerated candidates load it here (only the due subset
	// reaches this point, so it doesn't reintroduce a whole-store decode).
	if c.item == nil {
		item, err := r.manager.GetEntryItem(c.name)
		if err != nil || item == nil {
			return nil
		}
		c.item = item
	}
	files := make(map[string]*storage.File, len(c.item.Files))
	for name, file := range c.item.Files {
		if file == nil || file.Deleted || file.InfoHash == "" {
			continue
		}
		entry, err := r.manager.GetEntry(file.InfoHash)
		if err != nil || entry == nil {
			continue
		}
		if repairProtocolMatches(scope, entry.Protocol) {
			files[name] = file
		}
	}
	if len(files) == 0 {
		return nil
	}

	item := *c.item
	item.Files = files
	filtered := *c
	filtered.item = &item
	if c.contentMap != nil {
		filtered.contentMap = make(map[string]arr.ContentFile, len(c.contentMap))
		for name, content := range c.contentMap {
			if _, ok := files[name]; ok {
				filtered.contentMap[name] = content
			}
		}
	}
	return &filtered
}

func (r *Repair) enumerateManagedCandidates(ctx context.Context) (map[string]*candidate, error) {
	// Names only: GetEntryItems walks the in-memory index without reading or
	// decoding any entry body. Bodies are loaded per-entry in probeEntry and
	// released by the worker, so the sweep never holds the whole store's worth
	// of decoded EntryItems in memory at once. Entries that turn out to be
	// empty are skipped when their body is loaded.
	out := make(map[string]*candidate)
	for name := range r.manager.storage.GetEntryItems() {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		default:
		}
		out[name] = &candidate{name: name}
	}
	return out, nil
}

// enumerateArrCandidates maps every eligible arr's library onto our entries.
// An arr that fails is skipped, but when nothing mapped and any arr failed the
// result is an error: an unreachable arr must not read as an empty library.
func (r *Repair) enumerateArrCandidates(ctx context.Context, cfg config.RepairConfig) (map[string]*candidate, error) {
	out := make(map[string]*candidate)
	var mu sync.Mutex
	var failures []error

	arrs := r.eligibleArrs(cfg.Arrs)
	if len(arrs) == 0 {
		return out, nil
	}

	g, gctx := errgroup.WithContext(ctx)
	for _, a := range arrs {
		g.Go(func() error {
			sub, err := r.collectArrMediaCandidates(gctx, a, "")
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return err
				}
				r.logger.Warn().Err(err).Str("arr", a.Name).Msg("Sweep: arr library could not be mapped; skipping arr")
				mu.Lock()
				failures = append(failures, fmt.Errorf("arr %s: %w", a.Name, err))
				mu.Unlock()
				return nil
			}
			mu.Lock()
			mergeCandidates(out, sub)
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	if len(out) == 0 && len(failures) > 0 {
		return nil, errors.Join(failures...)
	}
	return out, nil
}

// collectArrMediaCandidates resolves an Arr's media (or a specific media-id
// within that Arr) to entry-keyed candidates. An arr that reports files of
// which none belong to an entry of ours is an error, since that is what an
// unmounted library looks like. Only a symlink target maps a file: guessing by
// size would feed ARR-DELETE a heuristic match.
func (r *Repair) collectArrMediaCandidates(ctx context.Context, a *arr.Arr, mediaID string) (map[string]*candidate, error) {
	out := make(map[string]*candidate)
	media, err := a.GetMedia(ctx, mediaID)
	if err != nil {
		return nil, err
	}
	kind := arrKindFromType(a.Type)
	total, symlinks := 0, 0
	for _, content := range media {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		default:
		}
		total += len(content.Files)
		for entryPath, files := range collectArrFiles(content) {
			symlinks += len(files)
			name := filepath.Clean(filepath.Base(entryPath))
			item, err := r.manager.GetEntryItem(name)
			if err != nil || item == nil {
				continue
			}
			c, ok := out[name]
			if !ok {
				c = &candidate{
					name:       name,
					item:       item,
					arrName:    a.Name,
					arrKind:    kind,
					contentMap: make(map[string]arr.ContentFile),
				}
				out[name] = c
			}
			if c.contentMap == nil {
				c.contentMap = make(map[string]arr.ContentFile)
			}
			for _, f := range files {
				f.EntryName = name
				f.IsSymlink = true
				c.contentMap[f.TargetPath] = f
			}
		}
	}
	if len(out) == 0 && total > 0 {
		return nil, fmt.Errorf("arr returned %d media files but none mapped to a managed entry "+
			"(%d readable as symlinks here); check that the arr's library paths are mounted in decypharr", total, symlinks)
	}
	return out, nil
}

func mergeCandidates(dst, src map[string]*candidate) {
	for name, c := range src {
		existing, ok := dst[name]
		if !ok {
			dst[name] = c
			continue
		}
		if existing.arrName == "" {
			existing.arrName = c.arrName
			existing.arrKind = c.arrKind
		}
		if existing.contentMap == nil {
			existing.contentMap = make(map[string]arr.ContentFile)
		}
		maps.Copy(existing.contentMap, c.contentMap)
	}
}

func (r *Repair) eligibleArrs(filter []string) []*arr.Arr {
	all := r.manager.arr.GetAll()
	wanted := make(map[string]struct{}, len(filter))
	for _, name := range filter {
		if name = strings.TrimSpace(name); name != "" {
			wanted[name] = struct{}{}
		}
	}
	out := make([]*arr.Arr, 0, len(all))
	for _, a := range all {
		if a == nil || a.Host == "" || a.Token == "" || a.SkipRepair {
			continue
		}
		if len(wanted) > 0 {
			if _, ok := wanted[a.Name]; !ok {
				continue
			}
		}
		out = append(out, a)
	}
	return out
}

func (r *Repair) filterDueCandidates(in map[string]*candidate, ignoreLastChecked bool) (map[string]*candidate, int) {
	if ignoreLastChecked {
		return in, 0
	}
	recheck := r.recheckInterval()
	now := time.Now()
	out := make(map[string]*candidate, len(in))
	skipped := 0
	for name, c := range in {
		h, _ := r.manager.storage.GetEntryHealth(name)
		if h != nil && !h.IsDue(now, recheck) {
			skipped++
			continue
		}
		out[name] = c
	}
	return out, skipped
}

// sweepTier ranks a due candidate by how much PROBING IT RIGHT NOW is worth.
// Candidates are probed tier by tier; the oldest-checked-first ordering the
// sweep has always used applies WITHIN a tier rather than across the whole set.
//
// WHY THIS IS NOT ONE SORT KEY — the asymmetry, measured in production over a
// ~47,600-entry library:
//
//	fleet                                        healthy 47,543 · unknown 117 · broken 12
//	probe rate (multi-offset byte verification)   ~1 entry/sec
//	a full pass over every candidate              ≈ 13 HOURS
//	the 129 entries carrying no usable verdict    ≈ 2 MINUTES
//
// A single global oldest-LastCheckedAt-first sort — which is exactly what this
// used to be — does guarantee forward progress, and that property is worth
// keeping. But it buries those 2 minutes of actionable work at the back of a
// 13-hour queue, and it does so for a reason that gets WORSE the more attention
// an operator pays: examining an entry stamps its LastCheckedAt, and anything
// recently touched sorts to the rear. Force-rechecking 128 `unknown` entries
// pushed all 128 to the very end of a 47,672-entry queue. The ordering actively
// punished investigation.
//
// Run 0f97fa65 is the bill for that: started 06:59:02, cut by a stop schedule at
// 07:00:00, probed 60 of 47,672 — 60 arbitrary healthy entries, zero actionable
// work, and not one of the 129 entries anybody was waiting on. Those same 58
// seconds spent tier-first would have cleared most of the actionable backlog.
// Wall-clock stopping and candidate ordering are one feature, not two: a stop is
// only safe if the ordering front-loads what matters.
//
// DO NOT "simplify" this back into a single sort key.
type sweepTier int

const (
	// tierNoVerdict — NO USABLE VERDICT EXISTS. Either the entry was never
	// checked at all, or its stored status is not a verdict: `unknown` (this
	// run could not tell — a provider 429, an auth failure, a stalled
	// substrate), `repairing` (a record abandoned mid-probe by an interrupted
	// run), `stale`, or an empty/unrecognised status. Highest information gain
	// per probe: every one of these converts a non-answer into an answer, and
	// there are ~100 of them against ~47,500 settled entries.
	tierNoVerdict sweepTier = iota

	// tierBroken — `broken`. A verdict exists and it is ACTIONABLE NOW: this is
	// the only tier where REPAIR / PRUNE / ARR-DELETE have anything to do. It sits
	// behind tierNoVerdict only because an entry with no verdict may turn out to
	// be broken too, and finding that out is what makes it actionable.
	tierBroken

	// tierRoutine — everything else: `healthy`, plus `unsupported`, which
	// EntryHealth.IsDue deliberately groups with healthy. Routine
	// re-verification of entries that already carry a usable verdict. This tier
	// IS the 13 hours, and it is the only one that is safe to leave unfinished
	// when a stop schedule fires.
	tierRoutine
)

// sweepTierFor classifies one health record into its probe tier.
//
// A nil record (no health row at all) and a record whose LastCheckedAt is zero
// are BOTH tierNoVerdict: "never probed" is the strongest form of "no usable
// verdict", and it must not fall through to tierRoutine on the strength of a
// status field no probe ever wrote. This check therefore comes FIRST, ahead of
// the status switch.
func sweepTierFor(h *storage.EntryHealth) sweepTier {
	if h == nil || h.LastCheckedAt.IsZero() {
		return tierNoVerdict
	}
	switch h.Status {
	case storage.HealthBroken:
		return tierBroken
	case storage.HealthHealthy, storage.HealthUnsupported:
		return tierRoutine
	default:
		// storage.HealthUnknown, storage.HealthRepairing, storage.HealthStale,
		// "" and any status added later. Defaulting an UNRECOGNISED status to
		// tierNoVerdict is deliberate: a status this function does not know is,
		// by definition, not a verdict it can trust.
		return tierNoVerdict
	}
}

// sweepCandidate is one entry's sort key. tier is computed ONCE per candidate,
// outside the comparator.
type sweepCandidate struct {
	name          string
	tier          sweepTier
	lastCheckedAt time.Time
}

// sortSweepCandidates imposes the probe order in place: tier ascending, then
// LastCheckedAt ascending (oldest first — never-checked entries carry the zero
// time and lead their tier), then name ascending.
//
// The name tiebreak is what makes the order TOTAL rather than merely sorted:
// names are the keys of the candidate map, so they are unique, so no two
// elements ever compare equal and an unstable sort.Slice still yields exactly
// one possible permutation. Identical input therefore produces identical output
// no matter what order Go's map iteration handed the elements over in.
func sortSweepCandidates(items []sweepCandidate) {
	sort.Slice(items, func(i, j int) bool {
		a, b := &items[i], &items[j]
		if a.tier != b.tier {
			return a.tier < b.tier
		}
		if !a.lastCheckedAt.Equal(b.lastCheckedAt) {
			return a.lastCheckedAt.Before(b.lastCheckedAt)
		}
		return a.name < b.name
	})
}

// orderCandidatesBySweepPriority returns the names of `due` in probe order: by
// sweepTier first, then oldest-LastCheckedAt-first within each tier, then name.
//
// It is PURELY A PERMUTATION of `due` — every candidate goes in and every
// candidate comes out. It decides nothing about which entries are candidates,
// which are due, what verdict they get, or which components run on them.
//
// The forward-progress property the previous global oldest-first ordering
// existed for is preserved, just per-tier: probing an entry stamps
// LastCheckedAt = now, so it sorts to the back of ITS OWN tier for the next run,
// and a run cut short by a StopSchedule resumes at the head of the highest tier
// that still has work rather than re-treading the head it already probed.
//
// Cost at library scale: one GetEntryHealth per candidate (the read the previous
// ordering already performed, unchanged) plus one O(n log n) sort over a flat
// slice of {string, int, time.Time} — at ~47,600 entries that is ~2 MB in a
// single allocation and log₂n ≈ 16 comparisons per element, i.e. milliseconds
// against a 13-hour probe pass.
func (r *Repair) orderCandidatesBySweepPriority(due map[string]*candidate) []string {
	items := make([]sweepCandidate, 0, len(due))
	for name := range due {
		h, _ := r.manager.storage.GetEntryHealth(name)
		item := sweepCandidate{name: name, tier: sweepTierFor(h)}
		if h != nil {
			item.lastCheckedAt = h.LastCheckedAt
		}
		items = append(items, item)
	}
	sortSweepCandidates(items)
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.name
	}
	return out
}

// === Manual rechecks (webhooks + API) ===

func (r *Repair) collectBrokenHealths(names []string, requireArrFile bool) (*xsync.Map[string, *storage.EntryHealth], int) {
	wanted := make(map[string]struct{}, len(names))
	for _, n := range names {
		if n = strings.TrimSpace(n); n != "" {
			wanted[n] = struct{}{}
		}
	}

	healths := xsync.NewMap[string, *storage.EntryHealth]()
	_ = r.manager.storage.ForEachEntryHealth(func(h *storage.EntryHealth) error {
		if h == nil || h.Status != storage.HealthBroken {
			return nil
		}
		if len(wanted) > 0 {
			if _, ok := wanted[h.EntryName]; !ok {
				return nil
			}
		}
		if requireArrFile {
			if len(h.BrokenFiles) == 0 {
				return nil
			}
			hasArrFile := false
			for _, bf := range h.BrokenFiles {
				if bf.ArrName != "" && bf.ArrFileID != 0 {
					hasArrFile = true
					break
				}
			}
			if !hasArrFile {
				return nil
			}
		}
		healths.Store(h.EntryName, h)
		return nil
	})
	return healths, len(wanted)
}

func (r *Repair) markBrokenHealthCleared(h *storage.EntryHealth, at time.Time) {
	if h == nil {
		return
	}
	if _, err := r.manager.storage.GetEntryItem(h.EntryName); err != nil {
		_ = r.manager.storage.DeleteEntryHealth(h.EntryName)
		return
	}
	h.Status = storage.HealthUnknown
	h.BrokenFiles = nil
	h.DeadObservations = nil
	h.FailureReason = ""
	h.LastRepairAt = at
	h.Dirty = false
	h.DirtyReason = ""
	h.NextCheckDueAt = time.Time{}
	r.saveHealth(h)
}

// FixBroken acts on currently-broken entries WITHOUT reprobing, applying the
// selected components: REPAIR (re-acquire across providers), PRUNE (delete
// decypharr-side only) and/or ARR-DELETE (arr delete + blocklist + search). When
// names is empty every entry with Status=broken is acted on. Returns the new
// RepairRun record immediately; the work runs in the background.
//
// Component precedence (resolveManualActions): an explicit selection runs
// exactly those components — single-component invocation (e.g. PRUNE-only) is
// supported; a nil selection falls back to the configured REPAIR/PRUNE/ARR-DELETE
// knobs — never force-all.
//
// Use this from the UI when a previous sweep already identified broken entries
// and the user wants to act on them without paying for another probe pass.
func (r *Repair) FixBroken(ctx context.Context, names []string, sel *ManualActions) (*storage.RepairRun, error) {
	if ctx == nil {
		ctx = r.parentCtx
	}

	// Pass the caller's REAL intent as the legacy fix flag instead of a
	// hardcoded true: the fallback to the configured knobs is what "no
	// selection supplied" means, and nothing else. Hardcoding true here is
	// what compounded the all-false footgun — an explicit "run no components"
	// selection resolved to the operator's configured (possibly destructive)
	// knobs. resolveManualActions now short-circuits that shape on its own, and
	// this keeps the two consistent: sel == nil ⇒ configured knobs, an explicit
	// all-false sel ⇒ no components ⇒ the error below.
	actions := r.resolveManualActions(sel, sel == nil)
	if !actions.any() {
		return nil, errors.New("no repair action selected: enable REPAIR, PRUNE, or ARR-DELETE")
	}

	// Require an arr link only when ARR-DELETE is the ONLY thing that can act:
	// PRUNE and REPAIR act on entries with no arr link too, so requiring one
	// would wrongly exclude prune-/repair-eligible broken entries.
	requireArr := actions.arrDelete && !actions.prune && !actions.repair
	healths, wantedCount := r.collectBrokenHealths(names, requireArr)
	if healths.Size() == 0 {
		return nil, errors.New("no fixable broken entries")
	}

	r.mu.Lock()
	if r.activeRunID != "" {
		id := r.activeRunID
		r.mu.Unlock()
		return nil, fmt.Errorf("repair already running (run %s)", id)
	}
	runCtx, cancel := context.WithCancel(ctx)
	scope := "all"
	if wantedCount > 0 {
		scope = fmt.Sprintf("%d", wantedCount)
	}
	run := &storage.RepairRun{
		ID:        uuid.NewString(),
		Trigger:   storage.RepairTriggerManual,
		Status:    storage.RepairRunRunning,
		Stage:     storage.RepairStageRepairing,
		StartedAt: time.Now(),
		Source:    fmt.Sprintf("fix-broken:%s:%s", scope, actions.label()),
	}
	run.Stats.Candidates = healths.Size()
	r.activeRunID = run.ID
	r.cancelRun = cancel
	r.mu.Unlock()

	if err := r.manager.storage.SaveRepairRun(run); err != nil {
		r.mu.Lock()
		r.activeRunID = ""
		r.cancelRun = nil
		r.mu.Unlock()
		cancel()
		return nil, fmt.Errorf("failed to persist repair run: %w", err)
	}

	// FixBroken is a bulk path (it can act on every broken entry at once), so its
	// destructive components (PRUNE/ARR-DELETE) are bounded by the same per-run
	// deletion cap as the scheduled sweep: at most maxDeletionsPerRun entries get
	// deleted per invocation, the rest stay broken for the next run. REPAIR
	// re-acquires are non-destructive and never consume a slot.
	budget := r.newDeletionBudget(run.ID)

	r.runWG.Go(func() {
		defer func() {
			r.mu.Lock()
			if r.activeRunID == run.ID {
				r.activeRunID = ""
				r.cancelRun = nil
			}
			r.mu.Unlock()
			cancel()
		}()
		r.repairBroken(runCtx, run, healths, actions, budget)
		recordBudgetStats(run, budget)
		if runCtx.Err() != nil {
			r.finalizeRun(run, storage.RepairRunCancelled, "", "context cancelled during repair")
			return
		}
		r.finalizeRun(run, storage.RepairRunCompleted, "", "")
		r.logger.Info().
			Str("run_id", run.ID).
			Int("candidates", run.Stats.Candidates).
			Int("reacquired", run.Stats.Reacquired).
			Int("repair_failed", run.Stats.RepairFailed).
			Int("repair_inconclusive", run.Stats.RepairInconclusive).
			Int("repair_skipped_unsupported", run.Stats.RepairSkippedUnsupported).
			Int("pruned", run.Stats.Pruned).
			Int("prune_skipped_not_eligible", run.Stats.PruneSkippedNotEligible).
			Int("awaiting_reconfirmation", run.Stats.AwaitingReconfirmation).
			Int("arr_deleted", run.Stats.ArrDeleted).
			Int("arr_blocklisted", run.Stats.ArrBlocklisted).
			Int("arr_searched", run.Stats.ArrSearched).
			Int("arr_delete_failed", run.Stats.ArrDeleteFailed).
			Int("arr_skipped_no_link", run.Stats.ArrSkippedNoLink).
			Int("deletions", run.Stats.Deletions).
			Int("deletion_cap_skipped", run.Stats.DeletionCapSkipped).
			Msg("FixBroken: completed")
	})
	return run, nil
}

// RecheckEntry kicks off a recheck (CHECK) for a single entry and returns
// immediately with an in-progress EntryHealth ack. CHECK always runs; the
// selected components (sel / legacy fix flag, resolved via resolveManualActions)
// then act on it if it probes broken. A CHECK-only recheck (no components / no
// fix) just re-probes and records health.
func (r *Repair) RecheckEntry(ctx context.Context, entryName string, sel *ManualActions, fix bool) (*storage.EntryHealth, error) {
	if entryName == "" {
		return nil, errors.New("entry name is empty")
	}
	h, _ := r.manager.storage.GetEntryHealth(entryName)
	if h != nil && h.ActiveRunID != "" {
		return nil, fmt.Errorf("entry is being probed by run %s", h.ActiveRunID)
	}

	item, err := r.manager.GetEntryItem(entryName)
	if err != nil || item == nil {
		return nil, fmt.Errorf("entry %q not found", entryName)
	}

	actions := r.resolveManualActions(sel, fix)
	runID := "recheck-" + entryName
	c := &candidate{name: entryName, item: item}

	if ctx == nil {
		ctx = r.parentCtx
	}
	r.runWG.Go(func() {
		// Arr targeting is only needed when ARR-DELETE is selected.
		if actions.arrDelete {
			r.attachArrContext(ctx, c)
		}
		heal := newHealCache()
		// REPAIR runs inline during the probe (actions.repair). If it re-acquires
		// the item, final rolls up healthy and the destructive pass is skipped.
		// TARGETED: an operator asked for this entry by name, so a non-verdict is
		// retried inside the check rather than reported as `unknown` on the first
		// inconclusive answer. See probeFileWithRetry.
		final, attempt := r.probeEntry(ctx, runID, c, heal, RepairRunOptions{Targeted: true}, actions.repair)
		if final == nil || final.Status != storage.HealthBroken || !actions.destructive() {
			return
		}
		pseudo := &storage.RepairRun{ID: runID, Stats: storage.RepairRunStats{}}
		var statsMu sync.Mutex
		if attempt.hold != "" {
			r.holdDeadEntry(pseudo, &statsMu, entryName, final, actions, attempt.hold)
			return
		}
		// Carry a real budget even though a single entry is inherently bounded.
		// max_deletions_per_run is the ONLY guard against a mass-delete, so no
		// path that can reach a destructive action may run uncapped: nil here
		// meant this entry point silently opted out of the cap. actOnDeadEntry
		// applies only the destructive components (PRUNE/ARR-DELETE); REPAIR
		// already ran inline above.
		budget := r.newDeletionBudget(runID)
		r.actOnDeadEntry(ctx, pseudo, &statsMu, entryName, final, actions, budget)
		recordBudgetStats(pseudo, budget)
	})

	// Return an in-memory ack reflecting the freshly-started recheck. The
	// real EntryHealth in storage is updated by probeEntry shortly after.
	if h == nil {
		h = &storage.EntryHealth{EntryName: entryName}
	}
	h.Status = storage.HealthRepairing
	h.ActiveRunID = runID
	return h, nil
}

// RecheckMedia kicks off a recheck (CHECK) for every entry that an Arr's
// media-id resolves to and returns immediately with the in-progress RepairRun.
// The actual probing + action runs in the background so HTTP callers don't have
// to block. With arrName="" the first eligible Arr that resolves entries wins.
// CHECK always runs; the selected components (sel / legacy fix flag) then act on
// anything that probes broken. Honors the singleton run lock.
func (r *Repair) RecheckMedia(ctx context.Context, arrName, mediaID string, sel *ManualActions, fix bool) (*storage.RepairRun, error) {
	mediaID = strings.TrimSpace(mediaID)
	if mediaID == "" {
		return nil, errors.New("media_id is required")
	}
	if ctx == nil {
		ctx = r.parentCtx
	}

	// Validate arr selection synchronously so callers fail-fast on bad input.
	arrs, err := r.resolveArrsForMedia(arrName)
	if err != nil {
		return nil, err
	}
	actions := r.resolveManualActions(sel, fix)

	r.mu.Lock()
	if r.activeRunID != "" {
		id := r.activeRunID
		r.mu.Unlock()
		return nil, fmt.Errorf("repair already running (run %s)", id)
	}
	runCtx, cancel := context.WithCancel(ctx)
	run := &storage.RepairRun{
		ID:        uuid.NewString(),
		Trigger:   storage.RepairTriggerManual,
		Status:    storage.RepairRunRunning,
		Stage:     storage.RepairStageSelecting,
		StartedAt: time.Now(),
		Source:    fmt.Sprintf("media:%s/%s:%s", arrName, mediaID, actions.label()),
	}
	r.activeRunID = run.ID
	r.cancelRun = cancel
	r.mu.Unlock()

	if err := r.manager.storage.SaveRepairRun(run); err != nil {
		r.mu.Lock()
		r.activeRunID = ""
		r.cancelRun = nil
		r.mu.Unlock()
		cancel()
		return nil, fmt.Errorf("failed to persist repair run: %w", err)
	}

	r.runWG.Go(func() {
		defer func() {
			r.mu.Lock()
			if r.activeRunID == run.ID {
				r.activeRunID = ""
				r.cancelRun = nil
			}
			r.mu.Unlock()
			cancel()
		}()
		r.executeRecheckMedia(runCtx, run, arrs, arrName, mediaID, actions)
	})
	return run, nil
}

// executeRecheckMedia is the body of a media recheck. Mirrors executeSweep
// but scoped to a specific media-id resolved through one or more Arrs. CHECK
// always runs; actions selects which components act on anything that probes
// broken.
func (r *Repair) executeRecheckMedia(ctx context.Context, run *storage.RepairRun, arrs []*arr.Arr, arrName, mediaID string, actions repairActions) {
	candidates := make(map[string]*candidate)
	var lastErr error
	for _, a := range arrs {
		if ctx.Err() != nil {
			break
		}
		sub, err := r.collectArrMediaCandidates(ctx, a, mediaID)
		if err != nil {
			lastErr = err
			r.logger.Trace().Err(err).Str("arr", a.Name).Str("media_id", mediaID).Msg("RecheckMedia: GetMedia failed")
			continue
		}
		mergeCandidates(candidates, sub)
		// When the caller didn't pin a specific Arr, the first Arr to resolve
		// non-empty entries wins. Avoids double-probing when sonarr+radarr
		// share a folder root.
		if arrName == "" && len(sub) > 0 {
			break
		}
	}

	if len(candidates) == 0 {
		msg := fmt.Sprintf("media id %q resolved no entries", mediaID)
		if lastErr != nil {
			msg += " (last error: " + lastErr.Error() + ")"
		}
		r.finalizeRun(run, storage.RepairRunCompleted, msg, "")
		return
	}

	run.Stats.Candidates = len(candidates)
	run.Stage = storage.RepairStageProbing
	r.saveRun(run)

	heal := newHealCache()
	mediaNames := make([]string, 0, len(candidates))
	for name := range candidates {
		mediaNames = append(mediaNames, name)
	}
	// A media id can resolve to a whole series' worth of entries, so this path
	// is NOT inherently bounded and must honour max_deletions_per_run exactly
	// like the scheduled sweep. It previously passed a nil (unlimited) budget,
	// which bypassed the cap entirely.
	budget := r.newDeletionBudget(run.ID)
	// TARGETED: a media id the operator named. Same reasoning as the single-entry
	// recheck — bounded, because a media id resolves to one series at most.
	err := r.probeAndHealCandidates(ctx, run, candidates, mediaNames, heal, RepairRunOptions{Targeted: true}, actions, budget)
	recordBudgetStats(run, budget)
	candidates = nil
	if err != nil {
		if errors.Is(err, context.Canceled) {
			r.finalizeRun(run, storage.RepairRunCancelled, "", "context cancelled during probing")
			return
		}
		r.finalizeRun(run, storage.RepairRunFailed, err.Error(), "")
		return
	}
	if ctx.Err() != nil {
		r.finalizeRun(run, storage.RepairRunCancelled, "", "context cancelled during repair")
		return
	}

	r.finalizeRun(run, storage.RepairRunCompleted, "", "")
	r.logger.Info().
		Str("run_id", run.ID).
		Str("arr", arrName).
		Str("media_id", mediaID).
		Int("candidates", run.Stats.Candidates).
		Int("broken", run.Stats.Broken).
		Int("reacquired", run.Stats.Reacquired).
		Int("pruned", run.Stats.Pruned).
		Str("actions", actions.label()).
		Msg("RecheckMedia: completed")
}

func (r *Repair) resolveArrsForMedia(arrName string) ([]*arr.Arr, error) {
	if arrName != "" {
		a := r.manager.arr.Get(arrName)
		if a == nil {
			return nil, fmt.Errorf("arr %q not found", arrName)
		}
		if a.Host == "" || a.Token == "" {
			return nil, fmt.Errorf("arr %q is not configured", arrName)
		}
		if a.SkipRepair {
			return nil, fmt.Errorf("arr %q has skip_repair set", arrName)
		}
		return []*arr.Arr{a}, nil
	}
	all := r.eligibleArrs(nil)
	if len(all) == 0 {
		return nil, errors.New("no eligible arrs configured")
	}
	return all, nil
}

// attachArrContext walks Arrs looking for the entry's symlink targets so a
// single-entry fix can reach back into the Arr that owns the file.
func (r *Repair) attachArrContext(ctx context.Context, c *candidate) {
	for _, a := range r.eligibleArrs(nil) {
		if ctx.Err() != nil {
			return
		}
		media, err := a.GetMedia(ctx, "")
		if err != nil {
			continue
		}
		kind := arrKindFromType(a.Type)
		for _, content := range media {
			for entryPath, files := range collectArrFiles(content) {
				if filepath.Clean(filepath.Base(entryPath)) != c.name {
					continue
				}
				if c.contentMap == nil {
					c.contentMap = make(map[string]arr.ContentFile)
				}
				c.arrName = a.Name
				c.arrKind = kind
				for _, f := range files {
					f.EntryName = c.name
					f.IsSymlink = true
					c.contentMap[f.TargetPath] = f
				}
			}
		}
	}
}

// === helpers ===

func orderedFilenames(item *storage.EntryItem) []string {
	if item == nil {
		return nil
	}
	out := make([]string, 0, len(item.Files))
	for name, f := range item.Files {
		if f == nil || f.Deleted {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// topIndeterminateReason returns the dominant reason among results that reached
// NO verdict (neither healthy nor broken), so an `unknown` entry can say WHY it
// is unknown. Without it the per-file reason was computed by every probe path
// and then thrown away, because only broken results are flattened into
// BrokenFiles — leaving a library of `unknown` entries with an empty
// failure_reason and no way to tell a mis-configured usenet client from a
// rate-limited provider from a stalled substrate.
func topIndeterminateReason(results []fileResult) string {
	counts := make(map[string]int)
	for _, res := range results {
		if res.healthy || res.broken || res.reason == "" {
			continue
		}
		counts[res.reason]++
	}
	best, bestN := "", 0
	for reason, n := range counts {
		// Ties break on the lexicographically smaller reason so the recorded
		// value is deterministic across runs (map iteration is not).
		if n > bestN || (n == bestN && reason < best) {
			best, bestN = reason, n
		}
	}
	return best
}

func topReason(files []storage.BrokenFile) string {
	if len(files) == 0 {
		return ""
	}
	counts := make(map[string]int)
	for _, f := range files {
		if f.Reason != "" {
			counts[f.Reason]++
		}
	}
	best, bestN := "", 0
	for reason, n := range counts {
		if n > bestN {
			best = reason
			bestN = n
		}
	}
	if best != "" {
		return best
	}
	return files[0].Reason
}

// collectArrFiles groups Arr content files by their resolved symlink-target
// parent directory. The parent is the on-disk entry-folder name.
func collectArrFiles(media arr.Content) map[string][]arr.ContentFile {
	out := make(map[string][]arr.ContentFile)
	for _, f := range media.Files {
		target := readSymlinkTarget(f.Path)
		if target == "" {
			continue
		}
		f.IsSymlink = true
		dir, name := filepath.Split(target)
		f.TargetPath = name
		entryPath := filepath.Clean(dir)
		out[entryPath] = append(out[entryPath], f)
	}
	return out
}

func readSymlinkTarget(path string) string {
	path = filepath.Clean(path)
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return ""
	}
	target, err := os.Readlink(path)
	if err != nil {
		return ""
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(path), target)
	}
	return target
}

func arrKindFromType(t arr.Type) storage.ArrKind {
	switch t {
	case arr.Sonarr:
		return storage.ArrKindSonarr
	case arr.Radarr:
		return storage.ArrKindRadarr
	case arr.Lidarr:
		return storage.ArrKindLidarr
	case arr.Readarr:
		return storage.ArrKindReadarr
	default:
		return storage.ArrKindOther
	}
}
