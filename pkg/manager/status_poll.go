package manager

import (
	"maps"
	"sync"
	"time"

	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const (
	// statusBackoffStart is the gap after the first poll that found no movement.
	// Each further one doubles it, up to statusBackoffMax.
	statusBackoffStart = time.Minute
	statusBackoffMax   = 5 * time.Minute
	// statusBackoffSlack absorbs scheduler jitter, so a poll due at a tick is not
	// put off to the next one.
	statusBackoffSlack = time.Second

	// statusCheckWorkers is how many single-torrent checks run at once per
	// provider. At 250 requests a minute the last of them waits about two seconds
	// for its token, far from the ten-second ceiling.
	statusCheckWorkers = 8
	// maxAbsentChecks is how many torrents missing from one listing are confirmed
	// one by one, so an empty or short listing cannot start a request storm.
	maxAbsentChecks = 25

	// statusClaimWait is how long the stall prune waits for a poll that is already
	// running. It outlasts one listing request that gives up on its token.
	statusClaimWait = 15 * time.Second
)

// statusBackoff spaces out the polls of torrents with no seeders and no
// progress. The zero value is ready to use.
//
// It decides only when to ask. Whether a torrent is dead is measured on the wall
// clock by the stall prune, which never counts polls.
type statusBackoff struct {
	mu   sync.Mutex
	seen map[string]statusBackoffState
}

type statusBackoffState struct {
	progress float64
	polledAt time.Time
	gap      time.Duration // zero while the torrent moves
}

// statusBackoffKey names one placement, so a torrent that was added again starts
// without the history of its predecessor.
func statusBackoffKey(entry *storage.Entry) string {
	return entry.InfoHash + "\x00" + placementIDOf(entry)
}

// due reports whether the torrent should be polled now.
func (b *statusBackoff) due(entry *storage.Entry, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	state := b.seen[statusBackoffKey(entry)]
	return now.Sub(state.polledAt) >= state.gap-statusBackoffSlack
}

// backedOff reports whether the torrent is polled less often than every tick.
func (b *statusBackoff) backedOff(entry *storage.Entry) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seen[statusBackoffKey(entry)].gap > 0
}

// observe records a poll whose answer is already in entry.
func (b *statusBackoff) observe(entry *storage.Entry, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := statusBackoffKey(entry)
	last, known := b.seen[key]
	if !known || entry.Seeders > 0 || entry.Speed > 0 || entry.Progress != last.progress || entry.Progress >= 1 {
		b.set(key, statusBackoffState{progress: entry.Progress, polledAt: now})
		return
	}
	b.widen(key, last, now)
}

// putOff widens the gap of a torrent that could only be asked about one by one.
func (b *statusBackoff) putOff(entry *storage.Entry, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := statusBackoffKey(entry)
	b.widen(key, b.seen[key], now)
}

func (b *statusBackoff) widen(key string, last statusBackoffState, now time.Time) {
	if now.Sub(last.polledAt) < last.gap-statusBackoffSlack {
		// A listing answered before this torrent was due. That is fresh evidence,
		// but not a reason to wait even longer.
		return
	}
	last.gap = min(max(last.gap*2, statusBackoffStart), statusBackoffMax)
	last.polledAt = now
	b.set(key, last)
}

func (b *statusBackoff) set(key string, state statusBackoffState) {
	if b.seen == nil {
		b.seen = make(map[string]statusBackoffState)
	}
	b.seen[key] = state
}

// retain drops every torrent that is no longer in the queue.
func (b *statusBackoff) retain(entries []*storage.Entry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.seen) == 0 {
		return
	}
	kept := make(map[string]statusBackoffState, len(b.seen))
	for _, entry := range entries {
		key := statusBackoffKey(entry)
		if state, ok := b.seen[key]; ok {
			kept[key] = state
		}
	}
	b.seen = kept
}

// statusLister returns the provider's client if one listing can answer for many
// torrents, or nil.
func (m *Manager) statusLister(provider string) debrid.StatusLister {
	lister, _ := m.ProviderClient(provider).(debrid.StatusLister)
	return lister
}

// pollListedStatuses updates queued torrents of one provider from a single
// listing. The caller has claimed every entry in processingEntries; each claim is
// released here.
//
// One request per torrent per tick is what locked production up: 300 torrents
// polled every 30 seconds ask for 600 requests a minute out of 250.
//
// With force it also asks about torrents whose next poll is not due yet. It
// returns the hashes the provider gave no answer for.
func (m *Manager) pollListedStatuses(provider string, lister debrid.StatusLister, entries []*storage.Entry, force bool) map[string]struct{} {
	unanswered := make(map[string]struct{}, len(entries))
	now := time.Now()
	due := make(map[string]bool, len(entries))
	anyDue := false
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		unanswered[entry.InfoHash] = struct{}{}
		due[entry.InfoHash] = force || m.statusBackoff.due(entry, now)
		anyDue = anyDue || due[entry.InfoHash]
		if id := placementIDOf(entry); id != "" {
			ids = append(ids, id)
		}
	}
	release := func(entry *storage.Entry) { m.processingEntries.Delete(entry.InfoHash) }
	if !anyDue {
		for _, entry := range entries {
			release(entry)
		}
		return unanswered
	}

	rows, err := lister.ListStatuses(ids)
	if err != nil {
		m.logger.Warn().Err(err).
			Str("debrid", provider).
			Int("torrents", len(entries)).
			Msg("Status listing failed; keeping the downloads and asking again on the next tick")
		for _, entry := range entries {
			release(entry)
		}
		return unanswered
	}

	var single []*storage.Entry
	absent := 0
	for _, entry := range entries {
		row := rows[placementIDOf(entry)]
		if row != nil && row.ProviderStatus != "waiting_files_selection" &&
			row.Status == debridTypes.TorrentStatusDownloading && entry.DownloadUncached {
			unchanged := row.Progress/100 == entry.Progress && row.Speed == entry.Speed && row.Seeders == entry.Seeders
			// Another torrent was due, not this one: nothing to write.
			if (unchanged && !due[entry.InfoHash]) || m.applyListedStatus(entry, row) {
				delete(unanswered, entry.InfoHash)
			}
			release(entry)
			continue
		}

		// The listing has no answer here. It carries no files and no links, a file
		// selection has to be posted, and a verdict that fails a download must
		// come from the torrent itself.
		if row == nil || row.Status == debridTypes.TorrentStatusDownloading {
			if !due[entry.InfoHash] || (row == nil && absent >= maxAbsentChecks) {
				release(entry)
				continue
			}
			if row == nil {
				absent++
			}
			m.statusBackoff.putOff(entry, now)
		}
		single = append(single, entry)
	}
	stillUnanswered := m.checkStatuses(provider, single)
	for _, entry := range single {
		if _, failed := stillUnanswered[entry.InfoHash]; !failed {
			delete(unanswered, entry.InfoHash)
		}
	}
	return unanswered
}

// checkStatuses asks about claimed entries one by one, a few at a time, and
// returns the hashes the provider gave no answer for.
func (m *Manager) checkStatuses(provider string, entries []*storage.Entry) map[string]struct{} {
	slots, _ := m.statusChecks.LoadOrStore(provider, make(chan struct{}, statusCheckWorkers))
	workers := slots.(chan struct{})
	unanswered := make(map[string]struct{})
	var mu sync.Mutex
	var checks sync.WaitGroup
	for _, entry := range entries {
		checks.Go(func() {
			workers <- struct{}{}
			defer func() { <-workers }()
			if !m.processQueuedTorrent(entry) {
				mu.Lock()
				defer mu.Unlock()
				unanswered[entry.InfoHash] = struct{}{}
			}
		})
	}
	checks.Wait()
	return unanswered
}

// refreshBackedOff polls the given entries now, whatever their backoff, and
// returns the hashes the provider gave no answer for.
func (m *Manager) refreshBackedOff(entries []*storage.Entry) map[string]struct{} {
	unanswered := make(map[string]struct{})
	byProvider := make(map[string][]*storage.Entry)
	// The queue tick may be polling some of them at this moment. Let it finish.
	deadline := time.Now().Add(statusClaimWait)
	for _, entry := range entries {
		if m.claimForPoll(entry.InfoHash, deadline) {
			byProvider[entry.ActiveProvider] = append(byProvider[entry.ActiveProvider], entry)
		} else {
			unanswered[entry.InfoHash] = struct{}{}
		}
	}
	for provider, claimed := range byProvider {
		var failed map[string]struct{}
		if lister := m.statusLister(provider); lister != nil {
			failed = m.pollListedStatuses(provider, lister, claimed, true)
		} else {
			failed = m.checkStatuses(provider, claimed)
		}
		maps.Copy(unanswered, failed)
	}
	return unanswered
}

func (m *Manager) claimForPoll(infohash string, deadline time.Time) bool {
	for {
		if _, taken := m.processingEntries.LoadOrStore(infohash, struct{}{}); !taken {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// applyListedStatus records a listing row and reports whether the entry was
// still current.
func (m *Manager) applyListedStatus(entry *storage.Entry, row *debridTypes.Torrent) bool {
	current, err := m.queue.RefreshSnapshot(entry)
	if err != nil {
		m.logger.Warn().Err(err).Str("name", entry.Name).Msg("Failed to refresh queued torrent generation")
		return false
	}
	if !current {
		return false
	}
	row.Size = entry.Size
	m.applyTorrentStatus(entry, row)
	return true
}
