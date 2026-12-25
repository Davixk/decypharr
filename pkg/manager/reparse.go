package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
//
// 🛑 THE ORDER IS: metadata, then modification times, then the mount. An rclone
// mount with a file cache keeps what it read of a file, for up to a year, as long
// as the file's size and time stay the same. A new time must therefore never be
// visible while the old bytes are still served, or a read in between is cached as
// the new contents. And a refresh that still shows the old time drops nothing.
//
// OPEN STREAMS DEFER A REPAIR. A reader that is under way would get a mix of old
// and new bytes, and rclone can hang one when the size changes. Only what reads
// through decypharr at that moment is known: a player that is paused, or that the
// mount serves from its own cache, does not count.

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
	ReparseDeferred     = "deferred_streaming"
	ReparseNotFound     = "not_found"
	ReparseError        = "error"
	RestoreWouldRestore = "would_restore"
	RestoreRestored     = "restored"
	RestoreUnchanged    = "unchanged"
	RestoreRefused      = "refused"
)

// ReparseOverride allows what a reparse of one entry refuses by default.
type ReparseOverride struct {
	// Force writes a result that renames, adds or removes files. It also writes
	// while the entry is being streamed, unless a file gets another size
	// or goes away.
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
	// ActiveStreams are the files that are being read.
	ActiveStreams []string `json:"active_streams,omitempty"`
	ReparseExposure
}

// ReparseExposure tells how the mounts learn of replaced contents.
type ReparseExposure struct {
	// WebDAVPaths are all paths that show a file of the entry, relative to the
	// WebDAV root. A mount caches each of them on its own.
	WebDAVPaths []string `json:"webdav_paths,omitempty"`
	// MountError says that the mount may not have re-read some of them.
	MountError string `json:"mount_error,omitempty"`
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

	entry, _, err := m.reparseEntry(id)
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
	var record usenet.ReparseJournalRecord
	reparsed, err := m.usenet.Reparse(parseCtx, id, upload, usenet.ReparseOptions{
		DryRun:             req.DryRun,
		Force:              override.Force,
		AllowDifferentPost: override.AllowDifferentPost,
		Commit: func(commit usenet.ReparseCommit) error {
			// Parsing took a while, so what counts is the entry as it is now.
			_, state, err := m.reparseEntry(id)
			if err != nil {
				return err
			}
			if err := m.deferForStreams(id, override.Force, state, func(name string) (int64, bool) {
				i := commit.NZB.ResolveFile(name)
				if i < 0 {
					return 0, false
				}
				return commit.NZB.Files[i].Size, true
			}); err != nil {
				return err
			}
			record, err = journal.Append(id, commit, state)
			return err
		},
	})
	result.ActiveStreams = m.activeStreamFiles(id)
	switch {
	case errors.Is(err, usenet.ErrNZBNotFound):
		result.Action, result.Error = ReparseNotFound, "the entry has no NZB metadata"
		return result
	case errors.Is(err, errReparseDeferred):
		result.ReparseResult = *reparsed
		result.Action, result.FailedMarks = ReparseDeferred, nil
		result.Reasons = append(result.Reasons, err.Error())
		return result
	case err != nil:
		return fail(err)
	}
	result.ReparseResult = *reparsed
	if reparsed.Action != usenet.ReparseRepaired {
		return result
	}

	at := time.Now()
	result.ReparseExposure, err = m.publishReparsedEntry(id, func(entry *storage.Entry, _ bool) { applyReparsedNZB(entry, reparsed, at) })
	if err != nil {
		// Without the new times a mount goes on with the old bytes, and a second run
		// would find nothing left to repair.
		_, undoErr := m.usenet.RestoreReparsed(record, false, false)
		if undoErr != nil {
			undoErr = fmt.Errorf("the new metadata stays in place: %w", undoErr)
		}
		return fail(errors.Join(fmt.Errorf("undone, the entry could not be updated: %w", err), undoErr))
	}
	return result
}

// errReparseDeferred refuses to replace the contents of an entry that is being
// read.
var errReparseDeferred = errors.New("the entry is being streamed")

// deferForStreams returns errReparseDeferred when contents of an entry must not
// be replaced now. newSize returns the size a file gets, or false if its name
// goes away.
func (m *Manager) deferForStreams(id string, force bool, state *reparseEntryState, newSize func(name string) (int64, bool)) error {
	streams := m.activeStreamFiles(id)
	if len(streams) == 0 {
		return nil
	}
	for _, row := range []*reparseRowState{state.Main, state.Queued} {
		if row == nil {
			continue
		}
		for name, file := range row.Files {
			if size, ok := newSize(name); file != nil && (!ok || size != file.Size) {
				return fmt.Errorf("%w (%q), and %q gets another size or goes away, which force does not override", errReparseDeferred, streams, name)
			}
		}
	}
	if force {
		return nil
	}
	return fmt.Errorf("%w (%q)", errReparseDeferred, streams)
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

// applyReparsedNZB gives an entry the sizes of its repaired files, dates the
// changed ones, and withdraws the failure of the entry. Names, placements and
// everything else stay.
func applyReparsedNZB(entry *storage.Entry, result *usenet.ReparseResult, at time.Time) {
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
			markContentsReplaced(file, at)
		}
	}
	setNZBEntrySize(entry)
	unmarkBad(entry)
}

// markContentsReplaced dates new contents. Times have whole seconds in the store
// and over HTTP, and a client must see another one than before.
func markContentsReplaced(file *storage.File, at time.Time) {
	at = at.Truncate(time.Second)
	if next := file.ModTime().Truncate(time.Second).Add(time.Second); at.Before(next) {
		at = next
	}
	file.ModifiedAt = at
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

// publishReparsedEntry stores the state that goes with replaced metadata, and
// then makes every view and the mount read the entry anew. It stores nothing for a
// row that is gone. The metadata must be in place.
func (m *Manager) publishReparsedEntry(id string, apply func(entry *storage.Entry, queued bool)) (ReparseExposure, error) {
	if m.reparseTestHook != nil {
		if err := m.reparseTestHook("metadata written"); err != nil {
			return ReparseExposure{}, err
		}
	}
	var folders, names []string
	note := func(entry *storage.Entry) {
		folders = append(folders, m.entryFolders(entry)...)
		for name := range entry.Files {
			names = append(names, name)
		}
	}
	mutate := func(queued bool) func(*storage.Entry) (bool, error) {
		return func(entry *storage.Entry) (bool, error) {
			if !queued {
				// It may leave a group, but what that showed is still cached.
				note(entry)
			}
			apply(entry, queued)
			return true, nil
		}
	}
	main, _, err := m.storage.MutateEntryInPlace(id, mutate(false))
	if err != nil {
		return ReparseExposure{}, err
	}
	if _, _, err := m.storage.MutateQueuedIfPresent(id, mutate(true)); err != nil {
		if main == nil {
			return ReparseExposure{}, err
		}
		// Clients see the main row. The queue row takes its sizes from the metadata.
		m.logger.Warn().Err(err).Str("nzo_id", id).Msg("Could not update the queue row of an entry whose metadata was replaced")
	}
	if main == nil {
		return ReparseExposure{}, nil
	}

	// Drop what was concluded from the old contents.
	if folder := main.GetFolder(); folder != "" {
		if err := m.storage.DeleteEntryHealth(folder); err != nil {
			m.logger.Warn().Err(err).Str("folder", folder).
				Msg("Could not delete the repair health record of a repaired entry; it stands until the next sweep probes the entry")
		}
	}
	m.refreshEntryCache()
	note(main)
	slices.Sort(folders)
	slices.Sort(names)
	folders, names = slices.Compact(folders), slices.Compact(names)
	var exposure ReparseExposure
	for _, folder := range folders {
		for _, name := range names {
			exposure.WebDAVPaths = append(exposure.WebDAVPaths, folder+"/"+name)
		}
	}
	if err := m.refreshChangedEntry(folders); err != nil {
		exposure.MountError = err.Error()
	}
	return exposure, nil
}

// RestoreReparsedRequest selects what is undone from a journal.
type RestoreReparsedRequest struct {
	Journal string
	IDs     []string // empty means all
	DryRun  bool
	// Force restores metadata that was written again since the repair. It also
	// restores while the entry is being streamed, unless a file gets another size
	// or goes away.
	Force bool
}

// RestoreReparsedResult is one entry's outcome.
type RestoreReparsedResult struct {
	NZOID  string `json:"nzo_id"`
	Action string `json:"action"`
	Error  string `json:"error,omitempty"`
	ReparseExposure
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
	add := func(id, action string, err error) *RestoreReparsedResult {
		result := RestoreReparsedResult{NZOID: id, Action: action}
		if err != nil {
			result.Error = err.Error()
		}
		report.Counts[action]++
		report.Results = append(report.Results, result)
		return &report.Results[len(report.Results)-1]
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
		if !req.DryRun {
			if err := m.deferRestoreForStreams(record.NZOID, req.Force, &state); err != nil {
				action := ReparseError
				if errors.Is(err, errReparseDeferred) {
					action = ReparseDeferred
				}
				add(record.NZOID, action, err)
				return nil
			}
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
			at := time.Now()
			exposure, err := m.publishReparsedEntry(record.NZOID, func(entry *storage.Entry, queued bool) {
				if queued {
					restoreReparsedRow(entry, state.Queued, at)
				} else {
					restoreReparsedRow(entry, state.Main, at)
				}
			})
			add(record.NZOID, RestoreRestored, err).ReparseExposure = exposure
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

func (m *Manager) deferRestoreForStreams(id string, force bool, recorded *reparseEntryState) error {
	_, current, err := m.reparseEntry(id)
	if err != nil {
		return err
	}
	return m.deferForStreams(id, force, current, func(name string) (int64, bool) {
		for _, row := range []*reparseRowState{recorded.Main, recorded.Queued} {
			if row != nil && row.Files[name] != nil {
				return row.Files[name].Size, true
			}
		}
		return 0, false
	})
}

func restoreReparsedRow(entry *storage.Entry, row *reparseRowState, at time.Time) {
	if row == nil {
		return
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
		markContentsReplaced(file, at)
		files[key] = file
	}
	entry.Files, entry.Size, entry.Bytes = files, row.Size, row.Bytes
}
