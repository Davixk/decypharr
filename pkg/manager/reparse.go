package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sourcegraph/conc/iter"
)

// Repairing usenet entries in place, by explicit operator request.
//
// The file map of each listed entry is built again from its NZB and replaced
// (see usenet.Reparse for why and for what is refused). The entry, its folder
// and its placements stay, so every library link still resolves. Nothing here
// calls an arr or changes a provider placement.
//
// DRY RUN BY DEFAULT, at the API layer. A dry run parses, which reads articles,
// and writes nothing.
//
// EVERY REPAIR IS JOURNALED before it is written. RestoreReparsedNZBs undoes a run
// from its journal.

// MaxReparseBatch bounds one request.
const MaxReparseBatch = 2000

// reparseWorkers is how many NZBs are parsed at once. The parser also shares the
// process gate and the provider connections with running imports.
const reparseWorkers = 4

var (
	ErrReparseEmpty   = errors.New("an explicit, non-empty nzo_id list or upload is required")
	ErrReparseTooMany = fmt.Errorf("at most %d nzo_ids per request", MaxReparseBatch)
	// ErrReparseRunning refuses a second concurrent reparse or restore.
	ErrReparseRunning = errors.New("a reparse or a restore is already running")
)

// Outcomes besides those of usenet.Reparse and usenet.RestoreReparsed.
const (
	ReparseNotFound     = "not_found"
	ReparseError        = "error"
	RestoreWouldRestore = "would_restore"
	RestoreRestored     = "restored"
	RestoreUnchanged    = "unchanged"
	RestoreRefused      = "refused"
)

// ReparseOverride allows what a reparse of one entry refuses by default.
type ReparseOverride struct {
	// Force writes a result that renames, adds or removes files.
	Force bool `json:"force"`
	// AllowDifferentPost writes a result made of other articles.
	AllowDifferentPost bool `json:"allow_different_post"`
}

// ReparseRequest lists the entries to parse again.
type ReparseRequest struct {
	IDs []string
	// Uploads load the NZB of an entry. Entries without one use the source that
	// is still on disk.
	Uploads   map[string]func() ([]byte, error)
	Overrides map[string]ReparseOverride
	DryRun    bool
}

// ReparseResult is one entry's outcome.
type ReparseResult struct {
	NZOID  string `json:"nzo_id"`
	Name   string `json:"name,omitempty"`
	Folder string `json:"folder,omitempty"`
	usenet.ReparseResult
}

// ReparseReport summarises one request.
type ReparseReport struct {
	DryRun    bool           `json:"dry_run"`
	Requested int            `json:"requested"`
	Counts    map[string]int `json:"counts"`
	// Journal is what RestoreReparsedNZBs takes. Empty when nothing was written.
	Journal string          `json:"journal,omitempty"`
	Results []ReparseResult `json:"results"`
}

// reparseEntryState is what a repair changes on the entry besides the metadata.
type reparseEntryState struct {
	Main   *reparseRowState `json:"main,omitempty"`
	Queued *reparseRowState `json:"queued,omitempty"`
}

type reparseRowState struct {
	Files map[string]*storage.File `json:"files"`
	Size  int64                    `json:"size"`
	Bytes int64                    `json:"bytes"`
}

// ReparseNZBs parses exactly the listed NZBs again and repairs their file maps.
// When ctx ends, the entries not reached yet are reported as errors and the ones
// already repaired stay repaired.
func (m *Manager) ReparseNZBs(ctx context.Context, req ReparseRequest) (*ReparseReport, error) {
	if m.usenet == nil {
		return nil, fmt.Errorf("usenet not configured")
	}
	var ids []string
	seen := map[string]bool{"": true}
	for _, id := range req.IDs {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	switch {
	case len(ids) == 0:
		return nil, ErrReparseEmpty
	case len(ids) > MaxReparseBatch:
		return nil, ErrReparseTooMany
	}
	if !m.reparseMu.TryLock() {
		return nil, ErrReparseRunning
	}
	defer m.reparseMu.Unlock()

	journal := usenet.NewReparseJournal()
	mapper := iter.Mapper[string, ReparseResult]{MaxGoroutines: reparseWorkers}
	results := mapper.Map(ids, func(id *string) ReparseResult {
		result := m.reparseOne(ctx, *id, req, journal)
		m.logger.Info().Str("nzo_id", result.NZOID).Str("name", result.Name).Bool("dry_run", req.DryRun).
			Str("action", result.Action).Strs("reasons", result.Reasons).Str("error", result.Error).
			Msg("Parsed an NZB again by operator request")
		return result
	})

	report := &ReparseReport{DryRun: req.DryRun, Requested: len(ids), Counts: map[string]int{}, Results: results}
	for _, result := range results {
		report.Counts[result.Action]++
	}
	name, _, err := journal.Close()
	report.Journal = name
	return report, err
}

func (m *Manager) reparseOne(ctx context.Context, id string, req ReparseRequest, journal *usenet.ReparseJournal) (result ReparseResult) {
	result.NZOID = id
	fail := func(err error) ReparseResult {
		result.Action, result.Error = ReparseError, err.Error()
		return result
	}
	if m.processSem != nil {
		select {
		case m.processSem <- struct{}{}:
			defer func() { <-m.processSem }()
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		return fail(fmt.Errorf("the request ended before this entry was reached: %w", err))
	}

	entry, state, err := m.reparseEntry(id)
	if err != nil {
		return fail(err)
	}
	if entry == nil {
		result.Action = ReparseNotFound
		return result
	}
	result.Name, result.Folder = entry.Name, entry.GetFolder()
	if !entry.IsNZB() {
		return fail(errors.New("not a usenet entry"))
	}
	var upload []byte
	if load := req.Uploads[id]; load != nil {
		if upload, err = load(); err != nil {
			return fail(fmt.Errorf("read the uploaded NZB: %w", err))
		}
	}

	parseCtx := ctx
	if m.usenetTimeout > 0 {
		var cancel context.CancelFunc
		parseCtx, cancel = context.WithTimeout(ctx, m.usenetTimeout)
		defer cancel()
	}
	override := req.Overrides[id]
	reparsed, err := m.usenet.Reparse(parseCtx, id, upload, usenet.ReparseOptions{
		DryRun:             req.DryRun,
		Force:              override.Force,
		AllowDifferentPost: override.AllowDifferentPost,
		Commit: func(commit usenet.ReparseCommit) error {
			return journal.Append(id, commit, state)
		},
	})
	if errors.Is(err, usenet.ErrNZBNotFound) {
		result.Action, result.Error = ReparseNotFound, "the entry has no NZB metadata"
		return result
	}
	if err != nil {
		return fail(err)
	}
	result.ReparseResult = *reparsed
	if reparsed.Action != usenet.ReparseRepaired {
		return result
	}

	err = m.mutateReparsedEntry(id, func(entry *storage.Entry) { applyReparsedNZB(entry, reparsed) })
	m.finishReparsedEntry(result.Folder)
	if err != nil {
		// The new metadata is in place, and reads go by it.
		result.Error = fmt.Sprintf("repaired, but the entry still shows the old sizes: %v", err)
	}
	return result
}

// reparseEntry loads the entry of an NZB and what a repair may change on it. The
// entry is nil when there is none.
func (m *Manager) reparseEntry(id string) (*storage.Entry, *reparseEntryState, error) {
	var found *storage.Entry
	state := &reparseEntryState{}
	if exists, _ := m.storage.Exists(id); exists {
		entry, err := m.storage.Get(id)
		if err != nil {
			return nil, nil, fmt.Errorf("read main row: %w", err)
		}
		found, state.Main = entry, &reparseRowState{entry.Files, entry.Size, entry.Bytes}
	}
	if m.storage.QueueExists(id) {
		entry, err := m.storage.GetQueued(id)
		if err != nil {
			return nil, nil, fmt.Errorf("read queue row: %w", err)
		}
		state.Queued = &reparseRowState{entry.Files, entry.Size, entry.Bytes}
		if found == nil {
			found = entry
		}
	}
	return found, state, nil
}

// applyReparsedNZB gives an entry the sizes of its repaired files and withdraws
// its failure. Names, placements and everything else stay.
func applyReparsedNZB(entry *storage.Entry, result *usenet.ReparseResult) {
	if result.Renamed {
		rebuildNZBCompletionFiles(entry, result.NZB)
	}
	for key, file := range entry.Files {
		i := result.NZB.ResolveFile(key)
		if file == nil || i < 0 {
			continue
		}
		file.Size = result.NZB.Files[i].Size
		if result.Changed[i] {
			// This is the file's modification time, by which clients drop what they
			// cached of it. One second keeps its order among other entries' files.
			file.AddedOn = file.AddedOn.Add(time.Second)
		}
	}
	setNZBEntrySize(entry)
	unmarkBad(entry)
}

func setNZBEntrySize(entry *storage.Entry) {
	var total int64
	for _, file := range entry.Files {
		if file != nil {
			total += file.Size
		}
	}
	entry.Size, entry.Bytes = total, total
}

func (m *Manager) mutateReparsedEntry(id string, apply func(*storage.Entry)) error {
	mutate := func(entry *storage.Entry) (bool, error) {
		apply(entry)
		return true, nil
	}
	_, _, mainErr := m.storage.MutateEntryIfPresent(id, mutate)
	_, _, queueErr := m.storage.MutateQueuedIfPresent(id, mutate)
	return errors.Join(mainErr, queueErr)
}

// finishReparsedEntry drops everything that was concluded from, or cached of, the
// old contents of an entry.
func (m *Manager) finishReparsedEntry(folder string) {
	if folder != "" {
		if err := m.storage.DeleteEntryHealth(folder); err != nil {
			m.logger.Warn().Err(err).Str("folder", folder).
				Msg("Could not delete the repair health record of a repaired entry; it stands until the next sweep probes the entry")
		}
	}
	m.refreshEntryCache()
	m.refreshChangedEntry(folder)
}

// RestoreReparsedRequest selects what is undone from a journal.
type RestoreReparsedRequest struct {
	Journal string
	IDs     []string // empty means all
	DryRun  bool
	// Force restores metadata that was written again since the repair.
	Force bool
}

// RestoreReparsedResult is one entry's outcome.
type RestoreReparsedResult struct {
	NZOID  string `json:"nzo_id"`
	Action string `json:"action"`
	Error  string `json:"error,omitempty"`
}

// RestoreReparsedReport summarises one restore.
type RestoreReparsedReport struct {
	Journal string                  `json:"journal"`
	DryRun  bool                    `json:"dry_run"`
	Counts  map[string]int          `json:"counts"`
	Results []RestoreReparsedResult `json:"results"`
}

// RestoreReparsedNZBs undoes a reparse run: it puts the recorded metadata back
// byte for byte, and the recorded files on the entry.
func (m *Manager) RestoreReparsedNZBs(req RestoreReparsedRequest) (*RestoreReparsedReport, error) {
	if m.usenet == nil {
		return nil, fmt.Errorf("usenet not configured")
	}
	if !m.reparseMu.TryLock() {
		return nil, ErrReparseRunning
	}
	defer m.reparseMu.Unlock()

	wanted := map[string]bool{}
	for _, id := range req.IDs {
		wanted[id] = true
	}
	report := &RestoreReparsedReport{Journal: req.Journal, DryRun: req.DryRun, Counts: map[string]int{}}
	add := func(id, action string, err error) {
		result := RestoreReparsedResult{NZOID: id, Action: action}
		if err != nil {
			result.Error = err.Error()
		}
		report.Counts[action]++
		report.Results = append(report.Results, result)
	}
	err := usenet.ReadReparseJournal(req.Journal, func(record usenet.ReparseJournalRecord) error {
		if len(wanted) > 0 && !wanted[record.NZOID] {
			return nil
		}
		delete(wanted, record.NZOID)
		var state reparseEntryState
		if err := json.Unmarshal(record.Entry, &state); err != nil {
			add(record.NZOID, ReparseError, fmt.Errorf("recorded entry: %w", err))
			return nil
		}
		restored, err := m.usenet.RestoreReparsed(record, req.Force, req.DryRun)
		switch {
		case errors.Is(err, usenet.ErrReparseFenced):
			add(record.NZOID, RestoreRefused, err)
		case errors.Is(err, usenet.ErrNZBNotFound):
			add(record.NZOID, ReparseNotFound, nil)
		case err != nil:
			add(record.NZOID, ReparseError, err)
		case !restored:
			add(record.NZOID, RestoreUnchanged, nil)
		case req.DryRun:
			add(record.NZOID, RestoreWouldRestore, nil)
		default:
			add(record.NZOID, RestoreRestored, m.restoreReparsedEntry(record.NZOID, state))
		}
		// A list of IDs that is used up must not turn into "all".
		if len(req.IDs) > 0 && len(wanted) == 0 {
			return errRestoreDone
		}
		return nil
	})
	if errors.Is(err, errRestoreDone) {
		err = nil
	}
	for id := range wanted {
		add(id, ReparseNotFound, errors.New("not in this journal"))
	}
	return report, err
}

var errRestoreDone = errors.New("every requested entry was read")

func (m *Manager) restoreReparsedEntry(id string, state reparseEntryState) error {
	restore := func(row *reparseRowState) func(*storage.Entry) (bool, error) {
		return func(entry *storage.Entry) (bool, error) {
			if row == nil {
				return false, nil
			}
			files := make(map[string]*storage.File, len(row.Files))
			for key, recorded := range row.Files {
				if recorded == nil {
					continue
				}
				file := recorded
				if current := entry.Files[key]; current != nil {
					file = current
					file.Size = recorded.Size
				}
				// The contents changed once more, and so must the time.
				file.AddedOn = file.AddedOn.Add(time.Second)
				files[key] = file
			}
			entry.Files, entry.Size, entry.Bytes = files, row.Size, row.Bytes
			return true, nil
		}
	}
	main, _, mainErr := m.storage.MutateEntryIfPresent(id, restore(state.Main))
	queued, _, queueErr := m.storage.MutateQueuedIfPresent(id, restore(state.Queued))
	if main == nil {
		main = queued
	}
	if main != nil {
		m.finishReparsedEntry(main.GetFolder())
	}
	return errors.Join(mainErr, queueErr)
}
