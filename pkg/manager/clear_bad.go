package manager

import (
	"errors"
	"fmt"

	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// Clearing the Bad flag, by explicit operator request.
//
// WHY THIS EXISTS. Bad is durable: once set, the read path refuses the entry
// before asking any provider, and the repair sweep classifies it broken
// (`entry_marked_bad`), which makes it PRUNE- and ARR-DELETE-eligible. Bad was
// also set WRONGLY in production builds: the stale-link recovery's persistence
// hook was wired to the bad-marker, so a successful link refresh condemned the
// entry it had just healed. Those entries need a way back that does not
// involve editing the database by hand.
//
// 🛑 IT TAKES AN EXPLICIT LIST AND NOTHING ELSE. There is no "clear all" and no
// filter: an empty list is refused. Most Bad flags are earned (a confirmed
// takedown, every provider confirming the content gone, every usenet article
// missing), and clearing those would only send reads back to a provider that
// will refuse them again. The operator derives the list from evidence, such as
// the log lines of the miswired recovery, and this endpoint clears exactly
// that list.
//
// DRY RUN BY DEFAULT, at the API layer. A dry run reads only.
//
// A cleared entry's repair health record is deleted too. That record still
// says broken/entry_marked_bad, and leaving it would keep the entry
// destructive-eligible on a verdict whose premise was just withdrawn. With no
// record the next sweep probes the entry fresh, against the provider. It never
// calls a provider itself, never touches placements, and never calls an arr.
//
// A usenet entry's verdict also lives in its NZB metadata, per file, and the
// read path refuses those files whatever the entry says. So a listed usenet
// entry has that state cleared too, and it counts as bad on that state alone.

// MaxClearBadBatch bounds one request.
const MaxClearBadBatch = 5000

var (
	ErrClearBadEmpty   = errors.New("an explicit, non-empty infohash list is required")
	ErrClearBadTooMany = fmt.Errorf("at most %d infohashes per request", MaxClearBadBatch)
)

// Clear-Bad outcomes, one per requested infohash.
const (
	ClearBadWouldClear = "would_clear"
	ClearBadCleared    = "cleared"
	ClearBadNotBad     = "not_bad"
	ClearBadNotFound   = "not_found"
	ClearBadError      = "error"
)

// ClearBadResult is one infohash's outcome.
type ClearBadResult struct {
	InfoHash    string `json:"infohash"`
	Name        string `json:"name,omitempty"`
	Folder      string `json:"folder,omitempty"`
	MainBad     *bool  `json:"main_bad,omitempty"`
	QueueBad    *bool  `json:"queue_bad,omitempty"`
	HealthReset bool   `json:"health_reset,omitempty"`
	// Usenet is the failure state in the entry's NZB metadata that was cleared,
	// or would be on a dry run. It lists every file mark.
	Usenet *usenet.ClearedFailure `json:"usenet,omitempty"`
	Action string                 `json:"action"`
	Error  string                 `json:"error,omitempty"`
}

// ClearBadReport summarises one request.
type ClearBadReport struct {
	DryRun    bool             `json:"dry_run"`
	Requested int              `json:"requested"`
	Counts    map[string]int   `json:"counts"`
	Results   []ClearBadResult `json:"results"`
}

// ClearBadEntries clears Bad on the main and queue rows of exactly the given
// infohashes, each matched EXACTLY as given. With dryRun it writes nothing.
func (m *Manager) ClearBadEntries(infohashes []string, dryRun bool) (*ClearBadReport, error) {
	if len(infohashes) == 0 {
		return nil, ErrClearBadEmpty
	}
	if len(infohashes) > MaxClearBadBatch {
		return nil, ErrClearBadTooMany
	}

	report := &ClearBadReport{DryRun: dryRun, Counts: map[string]int{}}
	seen := make(map[string]struct{}, len(infohashes))
	anyCleared := false
	for _, hash := range infohashes {
		if hash == "" {
			continue
		}
		if _, dup := seen[hash]; dup {
			continue
		}
		seen[hash] = struct{}{}
		result := m.clearBadOne(hash, dryRun)
		if result.Action == ClearBadCleared {
			anyCleared = true
		}
		report.Counts[result.Action]++
		report.Results = append(report.Results, result)
	}
	report.Requested = len(report.Results)
	if report.Requested == 0 {
		return nil, ErrClearBadEmpty
	}
	if anyCleared {
		m.refreshEntryCache()
	}
	return report, nil
}

func (m *Manager) clearBadOne(hash string, dryRun bool) ClearBadResult {
	result := ClearBadResult{InfoHash: hash}

	var main, queued *storage.Entry
	if exists, _ := m.storage.Exists(hash); exists {
		entry, err := m.storage.Get(hash)
		if err != nil {
			result.Action, result.Error = ClearBadError, fmt.Sprintf("read main row: %v", err)
			return result
		}
		main = entry
	}
	if m.storage.QueueExists(hash) {
		entry, err := m.storage.GetQueued(hash)
		if err != nil {
			result.Action, result.Error = ClearBadError, fmt.Sprintf("read queue row: %v", err)
			return result
		}
		queued = entry
	}
	if main == nil && queued == nil {
		result.Action = ClearBadNotFound
		return result
	}
	if main != nil {
		bad := main.Bad
		result.MainBad = &bad
		result.Name = main.Name
		result.Folder = main.GetFolder()
	}
	if queued != nil {
		bad := queued.Bad
		result.QueueBad = &bad
		if result.Name == "" {
			result.Name = queued.Name
		}
	}
	// The NZB goes first: if it cannot be cleared the entry stays Bad, rather
	// than looking healthy while every read is still refused.
	missingNZB := false
	nzbEntry := main
	if nzbEntry == nil {
		nzbEntry = queued
	}
	if nzbEntry.IsNZB() && m.usenet != nil {
		failure, err := m.usenet.ClearFailure(hash, nzbEntry.NZBGeneration, dryRun)
		if missingNZB = errors.Is(err, usenet.ErrNZBNotFound); err != nil && !missingNZB {
			result.Action, result.Error = ClearBadError, fmt.Sprintf("clear NZB failure state: %v", err)
			return result
		}
		result.Usenet = failure
	}

	if !(main != nil && main.Bad) && !(queued != nil && queued.Bad) && result.Usenet == nil {
		result.Action = ClearBadNotBad
		return result
	}
	if missingNZB {
		result.Error = "the NZB metadata is missing, so there is no usenet failure state to clear and the entry still cannot be read"
	}
	if dryRun {
		result.Action = ClearBadWouldClear
		return result
	}

	unmark := func(entry *storage.Entry) (bool, error) { return unmarkBad(entry), nil }
	if main != nil && main.Bad {
		if _, _, err := m.storage.MutateEntryIfPresent(hash, unmark); err != nil {
			result.Action, result.Error = ClearBadError, fmt.Sprintf("clear main row: %v", err)
			return result
		}
	}
	if queued != nil && queued.Bad {
		if _, _, err := m.storage.MutateQueuedIfPresent(hash, unmark); err != nil {
			result.Action, result.Error = ClearBadError, fmt.Sprintf("clear queue row: %v", err)
			return result
		}
	}
	if result.Folder != "" {
		if err := m.storage.DeleteEntryHealth(result.Folder); err != nil {
			// The flag is already cleared, so the read path works again. Say the
			// health record survived rather than failing the whole result.
			result.Action, result.Error = ClearBadCleared, fmt.Sprintf("cleared, but the repair health record survived: %v", err)
			m.logger.Warn().Err(err).Str("infohash", hash).Str("folder", result.Folder).
				Msg("Cleared Bad, but could not delete the entry's repair health record")
			return result
		}
		result.HealthReset = true
	}
	result.Action = ClearBadCleared
	m.logger.Info().Str("infohash", hash).Str("name", result.Name).Str("folder", result.Folder).
		Interface("usenet", result.Usenet).
		Msg("Cleared Bad by operator request; the next sweep re-probes the entry")
	return result
}

// unmarkBad withdraws the Bad flag of an entry and what came with it. It reports
// whether the entry changed.
func unmarkBad(entry *storage.Entry) bool {
	if !entry.Bad {
		return false
	}
	entry.Bad = false
	// A usenet read failure also stamps a finished download as errored. Left
	// behind without Bad, that reads as a failed download to retry.
	if entry.IsNZB() && entry.IsComplete && entry.State == storage.EntryStateError {
		entry.State = storage.EntryStatePausedUP
		entry.Status = debridTypes.TorrentStatusDownloaded
		entry.LastError = ""
	}
	return true
}
