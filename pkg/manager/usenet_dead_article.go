package manager

import (
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// WHAT A READ THAT HITS DEAD USENET CONTENT DOES TO THE ENTRY.
//
// NNTP 430 No-Such-Article from every provider means the file cannot be served,
// so the entry stops serving at once. Deleting it is the repair sweep's job, and
// only after it has seen the same thing for itself. No arr calls.
//
// WHAT WAS ALREADY TRUE, AND WHAT WAS MISSING. The verdict itself was already
// solid and already durable: a 430 reaches recordPermanentArticleFailure only
// after per-segment failover across every configured provider, the file is
// written IsDeleted, the NZB is IsBad/Failed, its cached readers are retired and
// every later read short-circuits to a permanent 410. What was missing was the
// consequence. Nothing touched the storage.Entry, so the entry stayed listed in
// the mount, its library symlink kept resolving, and the *arr went on believing
// it had a file it could not play. The nightly sweep would eventually classify
// it broken — "eventually" being up to a day of a dead episode sitting in the
// library looking fine.
//
// THE THREE JUDGEMENTS:
//
// HOW MUCH EVIDENCE. One confirmed 430 per file, and no knob for it, unlike the
// debrid side. That asymmetry is deliberate. DebridTakedownThreshold exists
// because a 451 is ONE provider's classification and can be re-tested by reading
// again. A 430 has already been corroborated across every configured provider
// before it arrives here, and the file is marked deleted the moment it does — so
// a second read never reaches a provider and a threshold above one would be a
// number that could never be counted to.
//
// HOW MUCH TO CONDEMN. The whole entry, and only once EVERY file in it is
// confirmed dead. This is the rule that needed the census: markFilePermanently-
// Failed sets IsBad on the FIRST dead file, so an entry with one dead episode
// and twelve live ones carries the identical flag as one with nothing left.
// Condemning on IsBad would delete a thirteen-file pack because one episode
// expired.
//
// WHAT DELETION IS ALLOWED. None. A read is one sighting, and a stream dying on
// a degraded network has produced false ones: mark the entry Bad now, which is
// reversible, and leave PRUNE and ARR-DELETE to a sweep that sees the same files
// dead again at least repair.reconfirm_interval later (see actOnDeadEntry). What
// the read contributes is the first sighting, so the wait starts here.
func (m *Manager) onUsenetDeadContent(nzoID, filename string, dead, total int, cause error) {
	if nzoID == "" {
		return
	}

	logger := m.logger.With().
		Str("nzo_id", nzoID).
		Str("filename", filename).
		Int("dead_files", dead).
		Int("total_files", total).
		Logger()

	// The nzoID IS the entry's InfoHash for usenet entries — see the usenet add
	// path, which stamps entry.InfoHash = meta.ID. No lookup table, and nothing
	// to fall out of sync.
	entry, err := m.GetEntry(nzoID)
	if err != nil || entry == nil {
		logger.Debug().Err(err).
			Msg("No decypharr entry for a dead usenet NZB; nothing to condemn")
		return
	}
	m.recordLiveDeadObservation(entry, filename)

	if total <= 0 || dead < total {
		// Partially dead, or a census we could not take. The surviving files
		// still stream, so their symlinks stay valid and the arr keeps the
		// release. Said out loud, because a correct refusal to act is otherwise
		// indistinguishable from a broken one.
		logger.Info().Err(cause).
			Msg("Usenet article confirmed permanently missing; the entry still has live files so it stays in place " +
				"and keeps serving them")
		return
	}

	// persistLinkEntryBad, NOT queue.Update. It was queue.Update here first, and
	// that is the wrong-store defect this codebase has already shipped twice: an
	// imported entry being streamed lives in the MAIN store, so the flag landed
	// in the queue store where nothing serving the file would ever read it. The
	// existing primitive writes both stores under generation-safe snapshot
	// mutation and is the identical call the debrid takedown path makes.
	entry.Bad = true
	if saveErr := m.persistLinkEntryBad(entry); saveErr != nil {
		logger.Warn().Err(saveErr).
			Msg("Failed to persist the Bad flag for an NZB whose articles are all confirmed missing")
	}
	logger.Warn().Err(cause).
		Str("name", entry.Name).
		Str("skip_reason", reasonAwaitingReconfirmation).
		Msg("Every file in this NZB is missing on every configured provider; condemning the entry. It stops serving " +
			"now and is deleted only if a later repair sweep finds the same files dead again")
}

// recordLiveDeadObservation notes on the entry's health record that a read found
// filename dead, and makes the entry due so the next sweep looks for itself. It
// only ever starts the clock: a read never extends or confirms a sighting,
// whatever the time since the first one.
func (m *Manager) recordLiveDeadObservation(entry *storage.Entry, filename string) {
	folder := entry.GetFolder()
	if folder == "" {
		return
	}
	err := m.storage.UpdateEntryHealth(folder, func(h *storage.EntryHealth) *storage.EntryHealth {
		if h == nil {
			h = &storage.EntryHealth{EntryName: folder, Status: storage.HealthUnknown, Protocol: entry.Protocol}
		}
		key := storage.DeadObservationKey(entry.InfoHash, filename)
		if _, seen := h.DeadObservations[key]; !seen {
			h.ObserveDead(key, observedByRead, time.Now())
		}
		h.Dirty = true
		h.DirtyReason = "usenet_read_found_dead_content"
		h.NextCheckDueAt = time.Time{}
		return h
	})
	if err != nil {
		m.logger.Warn().Err(err).Str("infohash", entry.InfoHash).Str("filename", filename).
			Msg("Could not record a dead usenet read for the next repair sweep")
	}
}
