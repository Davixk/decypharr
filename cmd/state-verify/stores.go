package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/sirrobot01/appendstore"
	"google.golang.org/protobuf/proto"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// storeSpec is one store of pkg/storage and how to decode its values. A row of an entry
// store is returned as well.
type storeSpec struct {
	name   string
	decode func(key string, value []byte) (*storage.Entry, error)
}

var stores = []storeSpec{
	{"entries", decodeEntry},
	{"queue", decodeEntry},
	{"items", func(_ string, value []byte) (*storage.Entry, error) {
		return nil, proto.Unmarshal(value, &storage.EntryItemProto{})
	}},
	{"repair_state", func(_ string, value []byte) (*storage.Entry, error) {
		return nil, json.Unmarshal(value, &storage.EntryHealth{})
	}},
	{"repair_runs", func(_ string, value []byte) (*storage.Entry, error) {
		return nil, json.Unmarshal(value, &storage.RepairRun{})
	}},
}

func decodeEntry(key string, value []byte) (*storage.Entry, error) {
	if key == "__migration_status__" {
		return nil, proto.Unmarshal(value, &storage.SystemMigrationStatusProto{})
	}
	var pb storage.EntryProto
	if err := proto.Unmarshal(value, &pb); err != nil {
		return nil, err
	}
	if pb.InfoHash == "" { // an empty value decodes too
		return nil, errors.New("it has no infohash")
	}
	return storage.ProtoToEntry(&pb), nil
}

// entryRows are the rows of the entry stores.
type entryRows struct {
	complete     bool            // both stores could be read
	known        map[string]bool // every id, also of rows that cannot be decoded
	main, queued map[string]*storage.Entry
}

func newEntryRows() *entryRows {
	return &entryRows{complete: true, known: map[string]bool{}, main: map[string]*storage.Entry{}, queued: map[string]*storage.Entry{}}
}

func (rows *entryRows) add(store, key string, entry *storage.Entry) {
	rows.known[strings.ToLower(key)] = true
	if entry == nil {
		return
	}
	rows.known[strings.ToLower(entry.InfoHash)] = true
	if store == "entries" {
		rows.main[entry.InfoHash] = entry
	} else {
		rows.queued[entry.InfoHash] = entry
	}
}

type storeReport struct {
	Name        string  `json:"name"`
	Records     int     `json:"records"` // that can be decoded
	Undecodable []fault `json:"undecodable"`
	// TornTailBytes is what opening the store discards at its end. A write that a crash
	// or a snapshot cut short leaves one torn record, which is no fault.
	TornTailBytes int64 `json:"torn_tail_bytes"`
	// LostRecords counts intact records in the torn tail. It takes damage in the middle
	// of the store to have any: the store would silently open without them.
	LostRecords int `json:"lost_records"`
	// RecoveredFrom is the file that an interrupted compaction left in place of the store.
	RecoveredFrom string `json:"recovered_from,omitempty"`
	OldFormat     uint32 `json:"old_format,omitempty"`
	Error         string `json:"error,omitempty"` // the store cannot be opened
}

type fault struct {
	ID    string `json:"id"`
	Error string `json:"error"`
}

// checkStore copies a store to tmp and decodes every record. It returns an error only
// when it cannot make the copy.
func checkStore(dbDir, tmp string, spec storeSpec, rows *entryRows) (r storeReport, err error) {
	r = storeReport{Name: spec.name, Undecodable: []fault{}}
	isEntries := spec.name == "entries" || spec.name == "queue"
	defer func() {
		if r.Error != "" && isEntries {
			rows.complete = false
		}
	}()

	// If the log itself is missing, these take its place, in the order in which
	// appendstore looks for them.
	source := ""
	for _, suffix := range []string{"", ".compact.ready", ".compact.backup", ".compact"} {
		path := filepath.Join(dbDir, spec.name+".db"+suffix)
		if _, err := os.Stat(path); err == nil {
			source = path
			if suffix != "" {
				r.RecoveredFrom = filepath.Base(path)
			}
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return r, err
		}
	}
	if source == "" {
		r.Error = "missing"
		return r, nil
	}
	copied := filepath.Join(tmp, spec.name+".db")
	size, err := copyFile(copied, source)
	if err != nil {
		return r, err
	}
	if size == 0 {
		r.Error = "empty file" // opening it would make a new store
		return r, nil
	}

	// Migrating an old format rewrites the log, so its size counts before that.
	opened := int64(-1)
	measure := func() error {
		info, err := os.Stat(copied)
		if err == nil {
			opened = info.Size()
		}
		return err
	}
	store, err := appendstore.Open(copied, appendstore.Options{
		CacheSize:         1,
		SyncInterval:      -1,
		AutoCompact:       false,
		NoMigrationBackup: true,
		OnMigrate: func(info appendstore.MigrationInfo) error {
			r.OldFormat = info.FromVersion
			return measure()
		},
	})
	if err != nil {
		r.Error = err.Error()
		return r, nil
	}
	defer func() { _ = store.Close() }()
	if opened < 0 {
		if err := measure(); err != nil {
			return r, err
		}
	}
	if r.TornTailBytes = size - opened; r.TornTailBytes > 0 {
		if r.LostRecords, err = intactRecords(source, opened, size); err != nil {
			return r, err
		}
	}

	if err := store.ForEach(func(key string, value []byte) error {
		entry, err := spec.decode(key, value)
		if err != nil {
			r.Undecodable = append(r.Undecodable, fault{key, err.Error()})
		} else {
			r.Records++
		}
		if isEntries {
			rows.add(spec.name, key, entry)
		}
		return nil
	}); err != nil {
		r.Error = err.Error()
	}
	return r, nil
}

func copyFile(to, from string) (int64, error) {
	in, err := os.Open(from)
	if err != nil {
		return 0, err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	size, err := io.Copy(out, in)
	return size, errors.Join(err, out.Close())
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// intactRecords counts the complete records of the log at path between from and to.
// appendstore takes a record that is longer than the rest of the log for a torn one,
// also when only its length is damaged, and drops everything after it without a word.
//
// Since version 4 a record is its length, 4 bytes of flags, the lengths of key,
// attributes and value, these three, extensions, and a CRC32C of all but the length.
func intactRecords(path string, from, to int64) (count int, err error) {
	const fixed = 20 // without the length: flags, three lengths, checksum
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()
	tail := make([]byte, to-from)
	if _, err := file.ReadAt(tail, from); err != nil {
		return 0, fmt.Errorf("read the torn tail: %w", err)
	}
	u32 := func(at int) uint64 { return uint64(binary.LittleEndian.Uint32(tail[at:])) }
	for at := 0; at+4+fixed <= len(tail); at++ {
		length := u32(at)
		if length < fixed || length > uint64(len(tail)-at-4) || fixed+u32(at+8)+u32(at+12)+u32(at+16) > length {
			continue
		}
		end := at + 4 + int(length)
		if uint64(crc32.Checksum(tail[at+4:end-4], castagnoli)) == u32(end-4) {
			count++
			at = end - 1
		}
	}
	return count, nil
}
