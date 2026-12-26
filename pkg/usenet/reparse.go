package usenet

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// Repairing an imported NZB in place.
//
// WHY THIS EXISTS. Older parsers stored wrong segment maps: volumes in the wrong
// order, offsets off by a few bytes, encryption that was never recorded. The
// articles are fine, but the file served from them is garbage. Reparse builds
// the map again from the NZB and replaces only that, so the library links and
// the arr's records stay as they are.
//
// 🛑 IT IS AN OPERATOR ACTION. Nothing in the daemon calls it on its own.
//
// TWO THINGS IT REFUSES, each with its own override, since neither implies the
// other:
//   - a result that renames, adds or removes a file, because library links point
//     at the names (Force);
//   - an NZB without some of the stored message IDs, because that is a different
//     post under the same release name. Writing it is a re-grab, not a repair
//     (AllowDifferentPost). IDs that only the new parse has are fine: older parsers
//     dropped volumes that they could not place, and the file ended early.
//
// WHAT IT DOES NOT CURE: a missing article. A permanent-failure mark whose
// recorded article is still in the new map stays, see carryFailedMarks.
//
// REVERSIBILITY. The caller gets the stored bytes before they are replaced and
// journals them, see ReparseJournal.

// Outcomes of a reparse, one per NZB.
const (
	ReparseUnchanged   = "unchanged"
	ReparseWouldRepair = "would_repair"
	ReparseRepaired    = "repaired"
	ReparseConflict    = "conflict"
	ReparseNoSource    = "no_source"
	ReparseParseError  = "parse_error"
)

const (
	reasonDifferentPost   = "different post (message-ids differ)"
	reasonRecoversVolumes = "recovers_dropped_volumes"
)

// What a reparse does with a permanent-failure mark.
const (
	ReparseMarkKept    = "kept"    // its article is still in the map, so the hole is too
	ReparseMarkDropped = "dropped" // the new map uses none of its articles
	// Dropped because the map changed. The mark is older than the record of its
	// articles, so nothing shows that the repair cured the file.
	ReparseMarkDroppedUnverified = "dropped_unverified"
)

// ReparseOptions selects what Reparse may do.
type ReparseOptions struct {
	DryRun             bool
	Force              bool
	AllowDifferentPost bool
	// Commit runs after every check has passed and before the metadata is
	// replaced. An error from it keeps the stored metadata. Reparse returns the
	// error along with the result.
	Commit func(ReparseCommit) error
}

// ReparseCommit is a replacement about to be written.
type ReparseCommit struct {
	OldMeta []byte       // the stored bytes
	NewMeta []byte       // the bytes that replace them
	NZB     *storage.NZB // what NewMeta holds
}

// ReparseResult says how the stored map of one NZB compares to a new parse.
type ReparseResult struct {
	Action  string   `json:"action"`
	Source  string   `json:"source,omitempty"`  // "upload", or the name of the file on disk
	Reasons []string `json:"reasons,omitempty"` // of a conflict, what was overridden, or what a repair recovers
	Error   string   `json:"error,omitempty"`
	// Retryable: the providers did not answer, so nothing is known yet.
	Retryable  bool               `json:"retryable,omitempty"`
	Files      []ReparseFile      `json:"files,omitempty"` // those that differ
	MessageIDs *ReparseMessageIDs `json:"message_ids,omitempty"`
	// FailedMarks are the files whose permanent-failure mark a repair clears.
	FailedMarks []string `json:"failed_marks,omitempty"`
	// Marks says for every file with a permanent-failure mark what becomes of it.
	Marks []ReparseMark `json:"marks,omitempty"`

	NZB     *storage.NZB `json:"-"` // what was written, or would be
	Renamed bool         `json:"-"` // the set of file names changed
	// Changed holds the index in NZB.Files of every file whose bytes changed.
	Changed map[int]bool `json:"-"`

	newIndex []int // per stored file, the index of the same file in the new map, or -1
}

// ReparseMark is the outcome of the permanent-failure mark of one stored file.
type ReparseMark struct {
	Name string `json:"name"`
	Mark string `json:"mark"` // one of the ReparseMark constants
	// CarriedBy lists the files of the new map that have a kept mark now. It is
	// empty while that is only the file itself, under the same name.
	CarriedBy []string `json:"carried_by,omitempty"`
}

// ReparseFile is a file that differs. A side is nil when it lacks the file.
type ReparseFile struct {
	Name    string            `json:"name"`
	Changes []string          `json:"changes"`
	Stored  *ReparseFileState `json:"stored,omitempty"`
	Parsed  *ReparseFileState `json:"parsed,omitempty"`
}

// ReparseFileState describes one version of a file.
type ReparseFileState struct {
	Path        string `json:"path,omitempty"`
	Size        int64  `json:"size"`
	Encrypted   bool   `json:"encrypted"`
	Segments    int    `json:"segments"`
	SegmentHash string `json:"segment_hash"`
}

// ReparseMessageIDs compares the articles behind all files of both versions.
type ReparseMessageIDs struct {
	Stored  int `json:"stored"`
	Parsed  int `json:"parsed"`
	Added   int `json:"added"`   // only in the new parse
	Missing int `json:"missing"` // only in the stored map
	// StoredInNZB counts the stored articles that the NZB lists at all. If that
	// is every one of them, the post is the same and the maps use different
	// parts of it.
	StoredInNZB int `json:"stored_in_nzb"`
}

// samePost reports whether the new parse uses every stored article. An ID is unique
// across all posts, so it is the same post then. Nothing stored proves nothing.
func (ids *ReparseMessageIDs) samePost() bool {
	return ids.Missing == 0 && (ids.Added == 0 || ids.Stored > 0 && ids.StoredInNZB == ids.Stored)
}

// Reparse parses the source of a stored NZB again and, unless opts.DryRun,
// replaces the stored file map with the result. upload is the NZB document; when
// it is empty, a source that is still on disk is used. It never touches the
// entry, a provider placement or an arr.
//
// It returns an error only when the stored metadata cannot be read or written, or
// when opts.Commit refused.
func (u *Usenet) Reparse(ctx context.Context, id string, upload []byte, opts ReparseOptions) (*ReparseResult, error) {
	stored, err := u.nzbStorage.GetNZB(id)
	if err != nil {
		return nil, err
	}
	switch stored.Status {
	case NZBStatusPending, NZBStatusParsing, NZBStatusDownloading:
		return &ReparseResult{Action: ReparseConflict, Reasons: []string{fmt.Sprintf("the import has not finished (status %q)", stored.Status)}}, nil
	}

	result := &ReparseResult{Source: "upload"}
	content := upload
	if len(content) == 0 {
		if content, result.Source = u.findNZBSource(stored); content == nil {
			return &ReparseResult{Action: ReparseNoSource}, nil
		}
	}
	parsed, err := u.parseAgain(ctx, stored, content)
	if err != nil {
		result.Action, result.Error = ReparseParseError, err.Error()
		result.Retryable = errors.Is(err, parser.ErrProbeInfrastructure) || ctx.Err() != nil
		return result, nil
	}

	unlock := u.lockNZBLifecycle(id)
	defer unlock()
	return result, u.replaceFilesWithLifecycleHeld(id, parsed, content, opts, result)
}

// parseAgain parses content under the identity of stored. It writes nothing.
func (u *Usenet) parseAgain(ctx context.Context, stored *storage.NZB, content []byte) (*storage.NZB, error) {
	if err := validateNZB(content); err != nil {
		return nil, err
	}
	parsed, groups, err := u.analyzer.Parse(ctx, stored.Name+".nzb", content)
	if err != nil {
		return nil, err
	}
	// A lone file is named after the NZB, and the password can have come with
	// the original import.
	parsed.ID, parsed.Name = stored.ID, stored.Name
	if parsed.Password == "" {
		parsed.Password = stored.Password
	}
	return u.analyzer.Process(ctx, parsed, groups)
}

func (u *Usenet) replaceFilesWithLifecycleHeld(id string, parsed *storage.NZB, content []byte, opts ReparseOptions, result *ReparseResult) error {
	s := u.nzbStorage
	// Parsing took a while, so what counts is what is stored now.
	s.mu.RLock()
	oldMeta, err := os.ReadFile(s.metaFilePath(id))
	s.mu.RUnlock()
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %s", ErrNZBNotFound, id)
	}
	if err != nil {
		return fmt.Errorf("failed to read NZB metadata: %w", err)
	}
	stored, err := decodeNZB(oldMeta)
	if err != nil {
		return err
	}

	nameConflicts := compareReparsed(stored, parsed, result)
	result.MessageIDs = compareMessageIDs(stored, parsed, content)
	differentPost := !result.MessageIDs.samePost()
	if len(result.Files) == 0 {
		result.Action = ReparseUnchanged
		for i := range stored.Files {
			if stored.Files[i].IsDeleted {
				result.Marks = append(result.Marks, ReparseMark{Name: stored.FileIDs()[i], Mark: ReparseMarkKept})
			}
		}
		return nil
	}
	result.Reasons = nameConflicts
	switch {
	case differentPost:
		result.Reasons = append([]string{reasonDifferentPost}, result.Reasons...)
	case result.MessageIDs.Added > 0:
		result.Reasons = append([]string{reasonRecoversVolumes}, result.Reasons...)
	}
	if len(nameConflicts) > 0 && !opts.Force || differentPost && !opts.AllowDifferentPost {
		result.Action = ReparseConflict
		return nil
	}
	result.Marks = carryFailedMarks(stored, parsed, result.newIndex)
	for _, mark := range result.Marks {
		if mark.Mark != ReparseMarkKept {
			result.FailedMarks = append(result.FailedMarks, mark.Name)
		}
	}
	stored.Files = parsed.Files
	stored.TotalSize = 0
	for _, file := range parsed.Files {
		stored.TotalSize += file.Size
	}
	stored.Password = parsed.Password
	stored.Status, stored.IsBad = NZBStatusCompleted, false
	switch dead, total := countDeadFiles(stored); dead {
	case 0:
		stored.FailMessage = ""
	case total:
		stored.Status, stored.IsBad = NZBStatusFailed, true
	}
	if opts.DryRun {
		result.Action, result.NZB = ReparseWouldRepair, stored
		return nil
	}
	newMeta, err := encodeNZBV2(stored)
	if err != nil {
		return fmt.Errorf("failed to encode NZB: %w", err)
	}
	// The lifecycle lock keeps out everything but the migration of old formats.
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, err := os.ReadFile(s.metaFilePath(id)); err != nil || !bytes.Equal(current, oldMeta) {
		return errors.Join(fmt.Errorf("the metadata of %s changed during the repair", id), err)
	}
	if opts.Commit != nil {
		if err := opts.Commit(ReparseCommit{OldMeta: oldMeta, NewMeta: newMeta, NZB: stored}); err != nil {
			return err
		}
	}
	if err := s.writeMetaLocked(id, newMeta); err != nil {
		return err
	}
	u.clearNZBHotCaches(id)
	result.Action, result.NZB = ReparseRepaired, stored
	return nil
}

// carryFailedMarks takes the permanent-failure marks of stored over to parsed, as
// far as the new map still needs an article that caused them. No provider had
// that article, and another map does not bring it back. The mark goes to the same
// file, or, if that no longer uses the article, to the files that do. newIndex is
// that of ReparseResult.
func carryFailedMarks(stored, parsed *storage.NZB, newIndex []int) []ReparseMark {
	var marks []ReparseMark
	oldIDs, newIDs := stored.FileIDs(), parsed.FileIDs()
	for i := range stored.Files {
		if !stored.Files[i].IsDeleted {
			continue
		}
		mark := ReparseMark{Name: oldIDs[i], Mark: ReparseMarkDropped}
		if len(stored.Files[i].FailedArticles) == 0 {
			mark.Mark = ReparseMarkDroppedUnverified
		}
		carry := func(at int, messageID string) bool {
			file := &parsed.Files[at]
			segment := slices.IndexFunc(file.Segments, func(s storage.NZBSegment) bool { return bareMessageID(s.MessageID) == messageID })
			if segment < 0 {
				return false
			}
			file.IsDeleted = true
			recordFailedArticle(file, file.Segments[segment].MessageID)
			mark.Mark = ReparseMarkKept
			if !slices.Contains(mark.CarriedBy, newIDs[at]) {
				mark.CarriedBy = append(mark.CarriedBy, newIDs[at])
			}
			return true
		}
		for _, article := range stored.Files[i].FailedArticles {
			messageID := bareMessageID(article.MessageID)
			if at := newIndex[i]; at >= 0 && carry(at, messageID) {
				continue
			}
			for at := range parsed.Files {
				carry(at, messageID)
			}
		}
		if slices.Equal(mark.CarriedBy, []string{mark.Name}) {
			mark.CarriedBy = nil
		}
		marks = append(marks, mark)
	}
	return marks
}

// compareReparsed fills in how the files of parsed differ and returns every
// change to the set of file names. It puts the parsed files in the stored order:
// files that share a name are told apart by their position (see NZB.FileIDs).
func compareReparsed(stored, parsed *storage.NZB, result *ReparseResult) (conflicts []string) {
	match := matchReparsed(stored, parsed)
	var ordered []storage.NZBFile
	taken := make([]bool, len(parsed.Files))
	for _, j := range match {
		if j >= 0 {
			ordered = append(ordered, parsed.Files[j])
			taken[j] = true
		}
	}
	kept := len(ordered)
	for j := range parsed.Files {
		if !taken[j] {
			ordered = append(ordered, parsed.Files[j])
		}
	}
	parsed.Files = ordered

	oldIDs, newIDs := stored.FileIDs(), parsed.FileIDs()
	result.Changed = map[int]bool{}
	result.newIndex = make([]int, len(match))
	next := 0
	for i, j := range match {
		before := &stored.Files[i]
		if j < 0 {
			result.newIndex[i] = -1
			result.Files = append(result.Files, ReparseFile{Name: oldIDs[i], Changes: []string{"removed"}, Stored: reparseFileState(before)})
			conflicts = append(conflicts, fmt.Sprintf("would remove %q", oldIDs[i]))
			continue
		}
		at := next
		next++
		result.newIndex[i] = at
		after := &parsed.Files[at]
		changes, served := reparseChanges(before, after)
		if oldIDs[i] != newIDs[at] {
			changes = append([]string{"name"}, changes...)
			conflicts = append(conflicts, fmt.Sprintf("would rename %q to %q", oldIDs[i], newIDs[at]))
		}
		if len(changes) > 0 {
			result.Files = append(result.Files, ReparseFile{Name: oldIDs[i], Changes: changes, Stored: reparseFileState(before), Parsed: reparseFileState(after)})
		}
		if served {
			result.Changed[at] = true
		}
	}
	for at := kept; at < len(ordered); at++ {
		result.Files = append(result.Files, ReparseFile{Name: newIDs[at], Changes: []string{"added"}, Parsed: reparseFileState(&ordered[at])})
		conflicts = append(conflicts, fmt.Sprintf("would add %q", newIDs[at]))
		result.Changed[at] = true
	}
	result.Renamed = len(conflicts) > 0
	return conflicts
}

// matchReparsed returns, for every stored file, the index of the same file in
// parsed, or -1. A name that is unique on both sides says which file it is.
// Files that share a name, or changed it, are recognized by their articles.
func matchReparsed(stored, parsed *storage.NZB) []int {
	count := func(nzb *storage.NZB) map[string]int {
		names := map[string]int{}
		for i := range nzb.Files {
			names[nzb.Files[i].Name]++
		}
		return names
	}
	storedNames, parsedNames := count(stored), count(parsed)
	match := make([]int, len(stored.Files))
	taken := make([]bool, len(parsed.Files))
	for i := range stored.Files {
		match[i] = -1
		if name := stored.Files[i].Name; storedNames[name] == 1 && parsedNames[name] == 1 {
			match[i] = slices.IndexFunc(parsed.Files, func(f storage.NZBFile) bool { return f.Name == name })
			taken[match[i]] = true
		}
	}
	for _, sameName := range []bool{true, false} {
		for i := range stored.Files {
			if match[i] >= 0 {
				continue
			}
			articles := map[string]bool{}
			for _, segment := range stored.Files[i].Segments {
				articles[bareMessageID(segment.MessageID)] = true
			}
			best := 0
			for j := range parsed.Files {
				if taken[j] || sameName && parsed.Files[j].Name != stored.Files[i].Name {
					continue
				}
				shared := 0
				for _, segment := range parsed.Files[j].Segments {
					if articles[bareMessageID(segment.MessageID)] {
						shared++
					}
				}
				if shared > best {
					best, match[i] = shared, j
				}
			}
			if match[i] >= 0 {
				taken[match[i]] = true
			}
		}
	}
	return match
}

// reparseChanges lists what differs. served reports whether that changes the
// bytes of the file. The newsgroup and the part number of a segment do not count:
// nothing reads them.
func reparseChanges(before, after *storage.NZBFile) (changes []string, served bool) {
	if before.InternalPath != after.InternalPath {
		changes = append(changes, "path")
	}
	paths := len(changes)
	if before.Size != after.Size {
		changes = append(changes, "size")
	}
	if before.IsEncrypted != after.IsEncrypted {
		changes = append(changes, "encrypted")
	} else if after.IsEncrypted && (!bytes.Equal(before.EncryptionKey, after.EncryptionKey) || !bytes.Equal(before.EncryptionIV, after.EncryptionIV)) {
		changes = append(changes, "key")
	}
	if segmentHash(before) != segmentHash(after) {
		changes = append(changes, "segments")
	}
	return changes, len(changes) > paths
}

func reparseFileState(file *storage.NZBFile) *ReparseFileState {
	return &ReparseFileState{
		Path:        file.InternalPath,
		Size:        file.Size,
		Encrypted:   file.IsEncrypted,
		Segments:    len(file.Segments),
		SegmentHash: segmentHash(file),
	}
}

// segmentHash identifies a segment map by everything that decides the bytes.
func segmentHash(file *storage.NZBFile) string {
	h := sha256.New()
	for i := range file.Segments {
		s := &file.Segments[i]
		h.Write(append([]byte(bareMessageID(s.MessageID)), 0))
		for _, n := range []int64{s.Bytes, s.StartOffset, s.EndOffset, s.SegmentDataStart} {
			h.Write(binary.LittleEndian.AppendUint64(nil, uint64(n)))
		}
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func bareMessageID(id string) string {
	return strings.TrimSuffix(strings.TrimPrefix(id, "<"), ">")
}

func compareMessageIDs(stored, parsed *storage.NZB, content []byte) *ReparseMessageIDs {
	set := func(nzb *storage.NZB) map[string]bool {
		ids := map[string]bool{}
		for i := range nzb.Files {
			for j := range nzb.Files[i].Segments {
				ids[bareMessageID(nzb.Files[i].Segments[j].MessageID)] = true
			}
		}
		return ids
	}
	before, after := set(stored), set(parsed)
	listed := map[string]bool{}
	if document, err := manifest.Decode(bytes.NewReader(content)); err == nil {
		for _, file := range document.Files {
			for _, segment := range file.Segments {
				listed[bareMessageID(segment.MessageID)] = true
			}
		}
	}
	out := &ReparseMessageIDs{Stored: len(before), Parsed: len(after)}
	for id := range before {
		if !after[id] {
			out.Missing++
		}
		if listed[id] {
			out.StoredInNZB++
		}
	}
	for id := range after {
		if !before[id] {
			out.Added++
		}
	}
	return out
}

// findNZBSource returns the raw NZB of a stored one if it is still on disk.
// Imports delete it when they complete, but older versions kept it under the
// release name.
func (u *Usenet) findNZBSource(nzb *storage.NZB) ([]byte, string) {
	var paths []string
	if nzb.Path != "" {
		paths = append(paths, nzb.Path, nzb.Path+".processed")
	}
	if nzb.Generation != "" {
		paths = append(paths, u.generationArtifactPath(nzb.ID, nzb.Generation, ".source"), u.generationArtifactPath(nzb.ID, nzb.Generation, ".queued"))
	}
	for _, name := range []string{nzb.ID, nzb.Name} {
		if name == "" || strings.ContainsAny(name, `/\`) {
			continue
		}
		path := filepath.Join(u.metadataDir, strings.TrimSuffix(name, ".nzb")+".nzb")
		paths = append(paths, path, path+".processed")
	}
	for _, path := range paths {
		// Some of these names were also used for empty marker files.
		if content, err := os.ReadFile(path); err == nil && validateNZB(content) == nil {
			return content, filepath.Base(path)
		}
	}
	return nil, ""
}
