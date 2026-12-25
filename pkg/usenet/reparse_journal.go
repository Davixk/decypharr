package usenet

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// reparseJournalPattern is the only shape of name a journal may have.
const reparseJournalPattern = "reparse-nzb-*.jsonl"

// ErrInvalidReparseJournal refuses a journal name that is not a bare
// reparse-nzb-*.jsonl file name of a regular file in the usenet directory.
var ErrInvalidReparseJournal = errors.New("invalid reparse journal name")

// ReparseJournalRecord is what one repair replaced: one JSON line, written and
// synced before the metadata is.
type ReparseJournalRecord struct {
	At    time.Time `json:"at"`
	NZOID string    `json:"nzo_id"`
	// Meta is the stored metadata file, byte for byte.
	Meta []byte `json:"meta"`
	// WrittenSHA256 identifies the metadata that replaced it. It FENCES a
	// restore: metadata that no longer has this hash was written since.
	WrittenSHA256 string `json:"written_sha256"`
	// Entry is the caller's own state that goes with Meta.
	Entry json.RawMessage `json:"entry,omitempty"`
}

// ReparseJournal records what a run of repairs replaces. Its file is only
// created with the first record.
type ReparseJournal struct {
	mu      sync.Mutex
	started time.Time
	file    *os.File
	name    string
	records int
}

// NewReparseJournal returns a journal for one run.
func NewReparseJournal() *ReparseJournal {
	return &ReparseJournal{started: time.Now()}
}

func reparseJournalDir() string {
	return filepath.Join(config.GetMainPath(), "usenet")
}

// Append writes and syncs one record and returns it. entry is stored as JSON.
func (j *ReparseJournal) Append(id string, commit ReparseCommit, entry any) (record ReparseJournalRecord, err error) {
	state, err := json.Marshal(entry)
	if err != nil {
		return record, fmt.Errorf("encode reparse journal record for %s: %w", id, err)
	}
	record = ReparseJournalRecord{
		At:            time.Now().UTC(),
		NZOID:         id,
		Meta:          commit.OldMeta,
		WrittenSHA256: metaSHA256(commit.NewMeta),
		Entry:         state,
	}
	line, err := json.Marshal(record)
	if err != nil {
		return record, fmt.Errorf("encode reparse journal record for %s: %w", id, err)
	}

	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file == nil {
		name := "reparse-nzb-" + j.started.UTC().Format("20060102T150405.000000000Z") + ".jsonl"
		// Metadata holds archive passwords and keys.
		file, err := os.OpenFile(filepath.Join(reparseJournalDir(), name), os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return record, fmt.Errorf("open reparse journal: %w", err)
		}
		j.file, j.name = file, name
	}
	if _, err := j.file.Write(append(line, '\n')); err != nil {
		return record, fmt.Errorf("write reparse journal record for %s: %w", id, err)
	}
	if err := j.file.Sync(); err != nil {
		return record, fmt.Errorf("sync reparse journal record for %s: %w", id, err)
	}
	j.records++
	return record, nil
}

// Close closes the journal and returns its name and number of records. The name
// is empty when nothing was recorded.
func (j *ReparseJournal) Close() (name string, records int, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.file != nil {
		err = j.file.Close()
	}
	return j.name, j.records, err
}

func metaSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ReadReparseJournal passes every record of the journal called name to read, in
// the order they were written.
func ReadReparseJournal(name string, read func(ReparseJournalRecord) error) error {
	if matched, _ := filepath.Match(reparseJournalPattern, name); !matched || filepath.Base(name) != name {
		return fmt.Errorf("%w %q: must be a bare file name matching %s", ErrInvalidReparseJournal, name, reparseJournalPattern)
	}
	path := filepath.Join(reparseJournalDir(), name)
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("reparse journal %q: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w %q: not a regular file", ErrInvalidReparseJournal, name)
	}
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("reparse journal %q: %w", name, err)
	}
	defer func() { _ = file.Close() }()
	decoder := json.NewDecoder(bufio.NewReader(file))
	for n := 1; ; n++ {
		var record ReparseJournalRecord
		if err := decoder.Decode(&record); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return fmt.Errorf("reparse journal %q, record %d: %w", name, n, err)
		}
		if err := read(record); err != nil {
			return err
		}
	}
}

// ErrReparseFenced refuses a restore over metadata that was written after the
// repair it undoes.
var ErrReparseFenced = errors.New("the metadata changed since the repair")

// RestoreReparsed puts the metadata of a journal record back byte for byte. It
// refuses when the metadata is no longer what the repair wrote, unless force is
// set, and always when the NZB was deleted. restored is false when the stored
// metadata already is the recorded one.
func (u *Usenet) RestoreReparsed(record ReparseJournalRecord, force, dryRun bool) (restored bool, err error) {
	unlock := u.lockNZBLifecycle(record.NZOID)
	defer unlock()
	s := u.nzbStorage
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := decodeNZB(record.Meta); err != nil {
		return false, fmt.Errorf("recorded metadata of %s: %w", record.NZOID, err)
	}
	current, err := os.ReadFile(s.metaFilePath(record.NZOID))
	if errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("%w: %s", ErrNZBNotFound, record.NZOID)
	}
	if err != nil {
		return false, fmt.Errorf("failed to read NZB metadata: %w", err)
	}
	if bytes.Equal(current, record.Meta) {
		return false, nil
	}
	if metaSHA256(current) != record.WrittenSHA256 && !force {
		return false, ErrReparseFenced
	}
	if dryRun {
		return true, nil
	}
	if err := s.writeMetaLocked(record.NZOID, record.Meta); err != nil {
		return false, err
	}
	u.clearNZBHotCaches(record.NZOID)
	return true, nil
}
