package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

func (m *Manager) restoreActiveDownloadJobs() {
	// The restore loop must respect shutdown: the job queue's lifecycle
	// context is cancelled by Close, which Stop always invokes.
	ctx := context.Background()
	if m.jobQueue != nil {
		ctx = m.jobQueue.Context()
	}

	// Boot-time revival: terminal-error NZB entries whose recorded failure
	// carries an infrastructure/availability signature (and whose ErrorCount
	// is still below the configured retries) are reset BEFORE the passes list
	// the queue, so they flow through the normal restore paths below — the
	// queued rebuild path or the claimed-action resume path.
	m.reviveErrorEntries(ctx, 0, false)

	// Boot-time recovery: completed entries whose download folder disappeared
	// (the category-directory data-loss incident) are reset to the claimed shape
	// BEFORE the passes list the queue, so the claimed-action resume path below
	// re-creates their symlinks from still-intact content. resubmit is false —
	// the reset rows now read as EntryStateDownloading and are picked up by the
	// pass below exactly like a mount-timeout revival.
	m.reconcileMissingDownloads(ctx, missingDownloadSweepLimit, false)

	entries, err := m.queue.ListFilter("", config.ProtocolAll, storage.EntryStateDownloading, nil, "", false)
	if err != nil {
		m.logger.Error().Err(err).Msg("Failed to read the download queue; boot restore did not run and active downloads were not resumed")
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].AddedOn.Before(entries[j].AddedOn)
	})

	// Restore is a BOOT-TIME pass and runs exactly once, so the only evidence
	// that it walked the whole set is what it says on the way out. Without this
	// summary the sole line it emitted was the per-entry adoption notice — which
	// fires only for the narrow crash-window case — so a healthy run that
	// resumed thousands of entries and adopted seventeen looked identical to a
	// run that processed seventeen entries and then died.
	startedAt := time.Now()
	var resumed, rebuilt, restoreFailed int
	// Declared here rather than at its first use so the summary can read its
	// adoption count on EVERY exit path, including the early returns for
	// shutdown. A summary that only prints on the happy path would be missing
	// exactly when it is most worth having.
	var reconciliation *restoreReconciliation
	defer func() {
		adopted := 0
		if reconciliation != nil {
			adopted = reconciliation.adopted
		}
		m.logger.Info().
			Int("candidates", len(entries)).
			Int("resumed", resumed).
			Int("rebuilt", rebuilt).
			Int("adopted", adopted).
			Int("failed", restoreFailed).
			Dur("took", time.Since(startedAt)).
			Msg("Boot restore completed")
	}()

	// Existing active downloads reserve slots before queued imports are resumed.
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		current, err := m.queue.RefreshSnapshot(entry)
		if err != nil {
			m.logger.Warn().Err(err).Str("infohash", entry.InfoHash).Msg("Failed to refresh active queue entry during restore")
			continue
		}
		if !current {
			continue
		}
		if entry.IsNZB() {
			job, rebuild, restoreErr := m.restoredActiveNZBJob(entry)
			if restoreErr != nil {
				entry.MarkAsError(restoreErr)
				if updateErr := m.queue.Update(entry); updateErr != nil {
					m.logger.Debug().Err(updateErr).Str("infohash", entry.InfoHash).Msg("Skipped stale NZB restore error update")
				}
				continue
			}
			if rebuild {
				continue
			}
			if job != nil {
				if err := m.SubmitJob(job); err != nil {
					restoreFailed++
					entry.MarkAsError(err)
					_ = m.queue.Update(entry)
				} else {
					resumed++
				}
			}
			continue
		}
		if entry.Status == debridTypes.TorrentStatusQueued || m.nzbNeedsReprocessing(entry) {
			continue
		}
		if err := m.SubmitJob(&Job{
			ID:           entry.InfoHash,
			Type:         jobTypeForEntry(entry),
			Entry:        entry,
			ResumeAction: entry.IsDownloading && entry.Status == debridTypes.TorrentStatusDownloaded,
		}); err != nil {
			restoreFailed++
		} else {
			resumed++
		}
	}

	// Capture the providers' own view ONCE, before pass 2 rebuilds anything.
	// Pass 2 decides per entry whether to re-submit a torrent, and it used to
	// decide that from our record alone — so a torrent the provider already
	// holds, whose placement write we never completed, was silently added
	// again. Built only when at least one torrent would actually reach that
	// branch, so a queue of NZBs or of already-placed entries costs nothing.
	if m.queuedTorrentNeedsReconciliation(entries) {
		reconciliation = m.buildRestoreReconciliation(ctx)
	}

	// Pass 2 re-parses queued NZBs over the network. When the NNTP substrate
	// has collapsed, ploughing ahead serially converts one outage into
	// thousands of failed rebuilds — the breaker pauses the loop after
	// consecutive infrastructure failures and resumes on a healthy canary.
	canary := m.probeNNTPHealth
	if m.restoreCanaryTestHook != nil {
		canary = m.restoreCanaryTestHook
	}
	breaker := newRestoreCircuitBreaker(m.logger, canary)
	for _, entry := range entries {
		if !breaker.pauseUntilHealthy(ctx) {
			// Shutdown while paused (or between entries).
			return
		}
		current, err := m.queue.RefreshSnapshot(entry)
		if err != nil {
			m.logger.Warn().Err(err).Str("infohash", entry.InfoHash).Msg("Failed to refresh queued entry during restore")
			continue
		}
		if !current {
			continue
		}
		if entry.Status != debridTypes.TorrentStatusQueued && !m.nzbNeedsReprocessing(entry) {
			continue
		}
		job, err := m.rebuildQueuedJob(entry, reconciliation)
		if err != nil {
			if errors.Is(err, parser.ErrProbeInfrastructure) {
				// The rebuild failed on the NNTP substrate, not on the content:
				// there is no verdict about the articles, so the entry must NOT
				// become a terminal error (a Failed history entry would make the
				// arr blocklist a possibly healthy release). Leave it queued and
				// eligible, and schedule a capped job-queue retry so a later pass
				// reparses it once the substrate recovers (parking it for the slow
				// sweep once the fast-retry budget is exhausted).
				m.logger.Warn().
					Err(err).
					Str("infohash", entry.InfoHash).
					Str("name", entry.Name).
					Msg("Restore rebuild hit an NNTP infrastructure failure; leaving entry eligible for retry")
				if deferErr := m.deferInfraRetry(entry); deferErr != nil {
					m.logger.Debug().Err(deferErr).Str("infohash", entry.InfoHash).Msg("Failed to record restore infrastructure retry")
				}
				breaker.recordFailure()
				continue
			}
			// Terminal, non-infrastructure outcome: the substrate answered, so
			// the consecutive-infrastructure chain is broken.
			breaker.recordSuccess()
			restoreFailed++
			entry.MarkAsError(err)
			if updateErr := m.queue.Update(entry); updateErr != nil {
				m.logger.Debug().Err(updateErr).Str("infohash", entry.InfoHash).Msg("Skipped stale restore error update")
			}
			continue
		}
		breaker.recordSuccess()
		if job.DebridTorrent == nil && job.NZBMeta == nil {
			entry.Status = debridTypes.TorrentStatusQueued
		}
		if err := m.queue.Update(entry); err != nil {
			m.logger.Debug().Err(err).Str("infohash", entry.InfoHash).Msg("Stopped stale queued-job restore")
			continue
		}
		job.Entry = entry
		if err := m.SubmitJob(job); err != nil {
			restoreFailed++
			entry.MarkAsError(err)
			if updateErr := m.queue.Update(entry); updateErr != nil {
				m.logger.Debug().Err(updateErr).Str("infohash", entry.InfoHash).Msg("Skipped stale restore submission error")
			}
		} else {
			rebuilt++
		}
	}
}

func (m *Manager) restoredActiveNZBJob(entry *storage.Entry) (*Job, bool, error) {
	if entry.IsDownloading && entry.Status == debridTypes.TorrentStatusDownloaded {
		return &Job{ID: entry.InfoHash, Type: JobTypeNZB, Entry: entry, ResumeAction: true}, false, nil
	}
	if entry.Status == debridTypes.TorrentStatusQueued {
		return nil, true, nil
	}
	meta, err := m.usenet.GetNZBHeader(entry.InfoHash)
	if err != nil {
		if errors.Is(err, usenet.ErrNZBNotFound) && entry.Magnet != "" {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("load active NZB metadata: %w", err)
	}
	if meta == nil {
		if entry.Magnet != "" {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("active NZB metadata is missing")
	}
	if entry.NZBGeneration != "" && meta.Generation != "" && entry.NZBGeneration != meta.Generation {
		return nil, true, nil
	}
	switch meta.Status {
	case usenet.NZBStatusCompleted:
		generation, err := m.ensureNZBGeneration(entry)
		if err != nil {
			return nil, false, err
		}
		if meta.Generation == "" {
			meta, err = m.usenet.GetNZBHeader(entry.InfoHash)
			if err != nil {
				return nil, false, err
			}
		}
		if meta.Generation != generation {
			return nil, false, fmt.Errorf("%w: queued generation %q, metadata generation %q", usenet.ErrStaleNZBGeneration, generation, meta.Generation)
		}
		return &Job{ID: entry.InfoHash, Type: JobTypeNZB, Entry: entry, NZBMeta: meta, ResumeExisting: true}, false, nil
	case usenet.NZBStatusFailed:
		return nil, false, fmt.Errorf("NZB processing failed: %s", meta.FailMessage)
	case usenet.NZBStatusParsing, usenet.NZBStatusDownloading, usenet.NZBStatusPending:
		return nil, true, nil
	default:
		return nil, false, fmt.Errorf("unknown NZB status during restore: %s", meta.Status)
	}
}

func jobTypeForEntry(entry *storage.Entry) JobType {
	if entry != nil && entry.IsNZB() {
		return JobTypeNZB
	}
	return JobTypeTorrent
}

func (m *Manager) nzbNeedsReprocessing(entry *storage.Entry) bool {
	if entry == nil || !entry.IsNZB() || m.usenet == nil {
		return false
	}
	meta, err := m.usenet.GetNZBHeader(entry.InfoHash)
	if err != nil || meta == nil {
		return entry.Magnet != ""
	}
	if entry.NZBGeneration != "" && meta.Generation != "" && meta.Generation != entry.NZBGeneration {
		return true
	}
	return meta.Status == usenet.NZBStatusParsing || meta.Status == usenet.NZBStatusDownloading || meta.Status == usenet.NZBStatusPending
}

func (m *Manager) rebuildQueuedJob(entry *storage.Entry, rec *restoreReconciliation) (*Job, error) {
	if entry.IsNZB() {
		return m.rebuildQueuedNZBJob(entry)
	}
	return m.rebuildQueuedTorrentJob(entry, rec)
}

func (m *Manager) rebuildQueuedTorrentJob(entry *storage.Entry, rec *restoreReconciliation) (*Job, error) {
	if entry.ActiveProvider != "" && entry.GetActiveProvider() != nil {
		return &Job{
			ID:             entry.InfoHash,
			Type:           JobTypeTorrent,
			Entry:          entry,
			ResumeExisting: true,
		}, nil
	}

	// We hold no placement — which is a statement about OUR record, not about
	// the provider's. Ask the providers before concluding this was never
	// submitted: adopting a copy they already hold is what stops a crash in the
	// add/persist window from becoming a duplicate add. A negative or
	// unavailable answer falls through to the re-submit below, unchanged.
	if job, adopted := m.adoptProviderPlacement(entry, rec); adopted {
		return job, nil
	}

	magnet, err := utils.GetMagnetInfo(entry.Magnet, m.config.AlwaysRmTrackerUrls)
	if err != nil {
		magnet = utils.ConstructMagnet(entry.InfoHash, entry.Name)
	}

	downloadUncached := entry.DownloadUncached
	req := NewTorrentRequest(
		entry.ActiveProvider,
		downloadFolderForEntry(m.config.DownloadFolder, entry),
		magnet,
		m.arr.GetOrCreate(entry.Category),
		entry.Action,
		&downloadUncached,
		entry.CallbackURL,
		ImportTypeAPI,
		entry.SkipMultiSeason,
	)
	req.Id = entry.InfoHash
	job := NewJob(JobTypeTorrent, req)
	job.ID = entry.InfoHash
	job.Entry = entry
	return job, nil
}

func (m *Manager) rebuildQueuedNZBJob(entry *storage.Entry) (*Job, error) {
	if m.usenet == nil {
		return nil, fmt.Errorf("usenet is not configured")
	}
	sourcePath := entry.Magnet
	existingMeta, metaErr := m.usenet.GetNZBHeader(entry.InfoHash)
	if metaErr != nil && !errors.Is(metaErr, usenet.ErrNZBNotFound) {
		return nil, fmt.Errorf("load queued NZB metadata: %w", metaErr)
	}
	if entry.NZBGeneration == "" {
		if existingMeta != nil && existingMeta.Generation != "" {
			entry.NZBGeneration = existingMeta.Generation
		} else {
			entry.NZBGeneration = usenet.NewNZBGeneration()
		}
		if err := m.queue.Update(entry); err != nil {
			return nil, fmt.Errorf("persist restored NZB generation: %w", err)
		}
	}
	if existingMeta != nil {
		if existingMeta.Generation != "" && existingMeta.Generation != entry.NZBGeneration {
			return nil, fmt.Errorf("%w: queued generation %q, metadata generation %q", usenet.ErrStaleNZBGeneration, entry.NZBGeneration, existingMeta.Generation)
		}
		if existingMeta.Status == usenet.NZBStatusCompleted &&
			(existingMeta.Generation == entry.NZBGeneration || existingMeta.Generation == "") {
			if existingMeta.Generation == "" {
				// Pre-lifecycle-fence metadata (written before the generation
				// trailer existed). Adopt the queue's token with a guarded write
				// and resume. Falling through to the re-parse path here is the
				// 2026-07-19 data-loss mechanism: ParseWithGeneration's
				// quick-parse persist REPLACES a completed meta with an
				// empty-file parsing shape (parser.Parse builds
				// `Files: []storage.NZBFile{}`), destroying the parsed segment
				// map on disk before Process/markAsFailed ever run.
				if err := m.usenet.NZBStorage().AssertGeneration(entry.InfoHash, entry.NZBGeneration); err != nil {
					return nil, fmt.Errorf("adopt queue generation into completed NZB metadata: %w", err)
				}
				existingMeta.Generation = entry.NZBGeneration
			}
			if err := m.commitRestoredNZBMetadata(entry, existingMeta); err != nil {
				return nil, err
			}
			return &Job{
				ID:             entry.InfoHash,
				Type:           JobTypeNZB,
				Entry:          entry,
				NZBMeta:        existingMeta,
				ResumeExisting: true,
			}, nil
		}
		if existingMeta.Path != "" {
			sourcePath = existingMeta.Path
		}
	}
	if sourcePath == "" {
		return nil, fmt.Errorf("NZB source is unavailable for generation %s", entry.NZBGeneration)
	}
	content, err := os.ReadFile(sourcePath)
	if err != nil {
		return nil, err
	}

	name := entry.OriginalFilename
	if name == "" {
		name = entry.Name
	}
	meta, groups, err := m.usenet.ParseWithGeneration(context.Background(), entry.InfoHash, entry.NZBGeneration, name, content, entry.Category)
	if err != nil {
		return nil, fmt.Errorf("usenet parse failed: %w", err)
	}
	if meta.Generation != entry.NZBGeneration {
		return nil, fmt.Errorf("restored NZB generation %q does not match queue generation %q", meta.Generation, entry.NZBGeneration)
	}
	if err := m.commitRestoredNZBMetadata(entry, meta); err != nil {
		return nil, err
	}

	req := NewNZBRequest(
		meta.Name,
		downloadFolderForEntry(m.config.DownloadFolder, entry),
		content,
		m.arr.GetOrCreate(entry.Category),
		entry.Action,
		entry.CallbackURL,
		ImportTypeSABnzbd,
		entry.SkipMultiSeason,
	)
	req.Id = entry.InfoHash
	job := NewJob(JobTypeNZB, req)
	job.ID = entry.InfoHash
	job.Entry = entry
	job.NZBMeta = meta
	job.NZBGroups = groups
	return job, nil
}

func (m *Manager) commitRestoredNZBMetadata(entry *storage.Entry, meta *storage.NZB) error {
	stagedPath := entry.Magnet
	entry.Magnet = ""
	entry.Name = meta.Name
	entry.OriginalFilename = meta.Name
	entry.Size = meta.TotalSize
	entry.Bytes = meta.TotalSize
	entry.Status = debridTypes.TorrentStatusDownloading
	entry.ActiveProvider = "usenet"
	if entry.AddUsenetProvider(meta) == nil {
		entry.Magnet = stagedPath
		return fmt.Errorf("failed to add restored Usenet provider metadata")
	}

	// Persist the source-free state before unlinking. A crash after this commit
	// leaves an unreferenced managed .queued file, which startup reconciliation
	// safely removes; the reverse order leaves an unrecoverable live reference.
	if err := m.queue.Update(entry); err != nil {
		entry.Magnet = stagedPath
		return fmt.Errorf("persist restored NZB metadata: %w", err)
	}
	m.usenet.RemoveStagedNZB(stagedPath)
	return nil
}

func downloadFolderForEntry(fallback string, entry *storage.Entry) string {
	if entry != nil && entry.SavePath != "" {
		return filepath.Dir(entry.SavePath)
	}
	return fallback
}
