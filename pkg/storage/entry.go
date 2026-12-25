package storage

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sirrobot01/appendstore"
	"google.golang.org/protobuf/proto"
)

var (
	ErrEntryNotFound        = errors.New("entry not found")
	ErrStaleEntryGeneration = errors.New("stale entry generation")
)

func advanceStoreVersion(expectedGeneration string, expectedRevision uint64, currentGeneration string, currentRevision uint64) (string, uint64, error) {
	if expectedGeneration != currentGeneration || expectedRevision != currentRevision {
		return "", 0, ErrStaleEntryGeneration
	}
	// Legacy rows did not carry a generation. Adopt one on their first
	// versioned write. On the practically unreachable revision overflow,
	// rotate the generation so no old snapshot can become valid again.
	if currentGeneration == "" || currentRevision == ^uint64(0) {
		return uuid.NewString(), 1, nil
	}
	return currentGeneration, currentRevision + 1, nil
}

// AddOrUpdate adds or updates an entry
func (s *Storage) AddOrUpdate(entry *Entry) error {
	unlock := s.lockEntryMutation(entry.InfoHash)
	defer unlock()
	return s.addOrUpdateLocked(entry)
}

// addOrUpdateLocked writes an entry while its mutation stripe is held.
func (s *Storage) addOrUpdateLocked(entry *Entry) error {
	return s.putEntryLocked(entry, entry.GetFolder())
}

// putEntryLocked writes an entry that listings show under listedName.
func (s *Storage) putEntryLocked(entry *Entry, listedName string) error {
	previousGeneration := entry.mainStoreGeneration
	previousRevision := entry.mainStoreRevision
	previousCreatedAt := entry.CreatedAt
	previousUpdatedAt := entry.UpdatedAt
	var previousEntry *Entry
	committed := false
	defer func() {
		if !committed {
			entry.mainStoreGeneration = previousGeneration
			entry.mainStoreRevision = previousRevision
			entry.CreatedAt = previousCreatedAt
			entry.UpdatedAt = previousUpdatedAt
		}
	}()

	now := time.Now()
	if s.entries.Exists(entry.InfoHash) {
		current, err := s.Get(entry.InfoHash)
		if err != nil {
			return err
		}
		nextGeneration, nextRevision, versionErr := advanceStoreVersion(
			entry.mainStoreGeneration,
			entry.mainStoreRevision,
			current.mainStoreGeneration,
			current.mainStoreRevision,
		)
		if versionErr != nil {
			return fmt.Errorf("%w for main entry %s", ErrStaleEntryGeneration, entry.InfoHash)
		}
		previousEntry = current
		entry.mainStoreGeneration = nextGeneration
		entry.mainStoreRevision = nextRevision
	} else {
		// A versioned value is an update snapshot whose row was deleted. Never
		// let it resurrect the old generation; explicit creation starts empty.
		if entry.mainStoreGeneration != "" || entry.mainStoreRevision != 0 {
			return fmt.Errorf("%w for deleted main entry %s", ErrStaleEntryGeneration, entry.InfoHash)
		}
		entry.mainStoreGeneration = uuid.NewString()
		entry.mainStoreRevision = 1
		if entry.CreatedAt.IsZero() {
			entry.CreatedAt = now
		}
	}
	entry.UpdatedAt = now

	// Serialize
	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return fmt.Errorf("failed to marshal entry: %w", err)
	}

	options := entryPutOptions(entry)
	options.Attributes[attributeName] = listedName
	if err := s.entries.Put(entry.InfoHash, data, options); err != nil {
		return err
	}
	committed = true
	// entryItems and repair state are rebuildable derivatives. Update them only
	// after the authoritative row commits, so a failed primary Put cannot create
	// phantom folder listings. A later repair pass can heal a derivative failure.
	if previousEntry != nil && previousEntry.GetFolder() != entry.GetFolder() {
		s.removeFromEntryItem(previousEntry)
	}
	if entryItemUpdateNeedsRebuild(previousEntry, entry) {
		if _, rebuildErr := s.rebuildEntryItem(entry.GetFolder(), entry.Protocol); rebuildErr != nil {
			s.markEntryItemFailure(entry, "rebuild", rebuildErr)
		}
	} else {
		s.updateEntryItem(entry)
	}
	return nil
}

// entryItemUpdateNeedsRebuild detects updates that can expose a file shadowed
// by this row. Additive and same-owner content changes are safe to merge, but
// removing a name or changing its ordering identity requires re-projecting all
// authoritative rows in the folder.
func entryItemUpdateNeedsRebuild(previous, current *Entry) bool {
	if previous == nil || current == nil || previous.GetFolder() != current.GetFolder() {
		return false
	}
	for name, previousFile := range previous.Files {
		currentFile, exists := current.Files[name]
		if !exists || currentFile == nil {
			return true
		}
		if previousFile == nil || previousFile.InfoHash != currentFile.InfoHash || !previousFile.AddedOn.Equal(currentFile.AddedOn) {
			return true
		}
	}
	return false
}

// MutateEntryIfPresent atomically reloads and updates an existing main entry.
// It never creates a record that was concurrently deleted.
func (s *Storage) MutateEntryIfPresent(infohash string, mutate func(*Entry) (bool, error)) (*Entry, bool, error) {
	return s.mutateEntryIfPresent(infohash, mutate, (*Entry).GetFolder)
}

// MutateEntryInPlace is MutateEntryIfPresent for a change that must not move the
// entry. The name an entry is listed under is computed when it is written, so an
// entry last written under another FolderNaming is listed under a name that still
// works, see EntryItemAliases, and that library links use. Any other write
// replaces that name in the listing. This one keeps it.
func (s *Storage) MutateEntryInPlace(infohash string, mutate func(*Entry) (bool, error)) (*Entry, bool, error) {
	return s.mutateEntryIfPresent(infohash, mutate, s.nameInPlace)
}

func (s *Storage) nameInPlace(entry *Entry) string {
	folder := entry.GetFolder()
	if meta, ok := s.EntryMeta(entry.InfoHash); ok && meta.Name != folder {
		if alias, ok := s.LegacyEntryItemName(meta.Name); ok && alias == folder {
			return meta.Name
		}
	}
	return folder
}

// EntryMetaInPlace returns what EntryMeta would after MutateEntryInPlace had stored
// entry.
func (s *Storage) EntryMetaInPlace(entry *Entry) *EntryMetaInfo {
	meta := entryMetaInfo(entry.InfoHash, &appendstore.Metadata{Attributes: entryPutOptions(entry).Attributes})
	meta.Name = s.nameInPlace(entry)
	return meta
}

func (s *Storage) mutateEntryIfPresent(infohash string, mutate func(*Entry) (bool, error), listedName func(*Entry) string) (*Entry, bool, error) {
	unlock := s.lockEntryMutation(infohash)
	defer unlock()

	if !s.entries.Exists(infohash) {
		return nil, false, nil
	}
	entry, err := s.Get(infohash)
	if err != nil {
		return nil, true, err
	}
	if mutate == nil {
		return entry, true, nil
	}
	storeGeneration := entry.mainStoreGeneration
	storeRevision := entry.mainStoreRevision
	storeInfoHash := entry.InfoHash
	changed, err := mutate(entry)
	if err != nil {
		return nil, true, err
	}
	entry.InfoHash = storeInfoHash
	if changed {
		// A callback can replace the entire exported Entry value. Internal store
		// identity always belongs to the row we loaded, never to a snapshot it
		// merged in.
		entry.mainStoreGeneration = storeGeneration
		entry.mainStoreRevision = storeRevision
		if err := s.putEntryLocked(entry, listedName(entry)); err != nil {
			return nil, true, err
		}
	}
	return entry, true, nil
}

// MutateEntrySnapshot atomically patches a main row only while it still
// belongs to the lifecycle captured by snapshot. Revision drift is allowed so
// provider refreshes can merge remote state with independent metadata edits;
// delete/re-add always creates a new generation and permanently fences the old
// remote response.
func (s *Storage) MutateEntrySnapshot(snapshot *Entry, mutate func(*Entry) (bool, error)) (*Entry, bool, error) {
	if snapshot == nil {
		return nil, false, fmt.Errorf("main snapshot is nil")
	}
	unlock := s.lockEntryMutation(snapshot.InfoHash)
	defer unlock()
	if !s.entries.Exists(snapshot.InfoHash) {
		return nil, false, nil
	}
	entry, err := s.Get(snapshot.InfoHash)
	if err != nil {
		return nil, true, err
	}
	if snapshot.mainStoreGeneration == "" || snapshot.mainStoreGeneration != entry.mainStoreGeneration {
		return entry, true, fmt.Errorf("%w for main entry %s", ErrStaleEntryGeneration, snapshot.InfoHash)
	}
	if mutate == nil {
		return entry, true, nil
	}
	storeGeneration := entry.mainStoreGeneration
	storeRevision := entry.mainStoreRevision
	storeInfoHash := entry.InfoHash
	changed, err := mutate(entry)
	if err != nil {
		return nil, true, err
	}
	entry.InfoHash = storeInfoHash
	if !changed {
		return entry, true, nil
	}
	entry.mainStoreGeneration = storeGeneration
	entry.mainStoreRevision = storeRevision
	if err := s.addOrUpdateLocked(entry); err != nil {
		return nil, true, err
	}
	return entry, true, nil
}

// SameMainGeneration compares opaque main-row lifecycle identities without
// exposing their persisted tokens to manager workflows.
func SameMainGeneration(first, second *Entry) bool {
	return first != nil && second != nil &&
		first.mainStoreGeneration != "" &&
		first.mainStoreGeneration == second.mainStoreGeneration
}

// EntryLifecycleIdentity returns an opaque identity suitable for in-process
// deduplication keys. Both main and queue versions are included because an
// Entry can simultaneously be a completed-row snapshot and an active job.
func EntryLifecycleIdentity(entry *Entry) string {
	if entry == nil {
		return ""
	}
	if entry.mainStoreGeneration == "" && entry.queueStoreGeneration == "" {
		return ""
	}
	return fmt.Sprintf("m:%s:%d:q:%s:%d", entry.mainStoreGeneration, entry.mainStoreRevision, entry.queueStoreGeneration, entry.queueStoreRevision)
}

// BatchAddOrUpdate adds or updates multiple entries
func (s *Storage) BatchAddOrUpdate(entries []*Entry) error {
	var errs []error
	for _, entry := range entries {
		if entry == nil {
			errs = append(errs, fmt.Errorf("entry is nil"))
			continue
		}
		if err := s.AddOrUpdate(entry); err != nil {
			errs = append(errs, fmt.Errorf("update main entry %s: %w", entry.InfoHash, err))
		}
	}
	return errors.Join(errs...)
}

// Exists checks if an entry exists
func (s *Storage) Exists(infohash string) (bool, error) {
	return s.entries.Exists(infohash), nil
}

// Get retrieves an entry by InfoHash
func (s *Storage) Get(infohash string) (*Entry, error) {
	data, err := s.entries.Get(infohash)
	if err != nil {
		return nil, err
	}

	var pb EntryProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}

	return ProtoToEntry(&pb), nil
}

// logCorruptRow records an undecodable row that a scan skipped. The row stays
// on disk (and keeps failing per-key reads) but must not black-hole whole
// listings or startup: one corrupt row in a large store should cost exactly
// that one row, never the rest.
func (s *Storage) logCorruptRow(store, key string, err error) {
	s.logger.Error().Err(err).Str("store", store).Str("key", key).Msg("Skipping corrupt storage row")
}

// List retrieves all cached entries with optional filtering.
// Rows that fail to decode are logged and skipped so a single corrupt record
// cannot hide every other entry from callers.
func (s *Storage) List(filter func(*Entry) bool) ([]*Entry, error) {
	var entries []*Entry

	err := s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			s.logCorruptRow("entries", key, err)
			return nil
		}
		entry := ProtoToEntry(&pb)
		if filter == nil || filter(entry) {
			entries = append(entries, entry)
		}
		return nil
	})

	return entries, err
}

// ForEach iterates over entries. Undecodable rows are logged and skipped.
func (s *Storage) ForEach(fn func(*Entry) error) error {
	return s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			s.logCorruptRow("entries", key, err)
			return nil
		}
		return fn(ProtoToEntry(&pb))
	})
}

// ForEachBatch iterates over entries in batches
func (s *Storage) ForEachBatch(batchSize int, fn func([]*Entry) error) error {
	batch := make([]*Entry, 0, batchSize)

	// Reuse a single proto message across the scan. proto.Reset zeroes it
	// between records, so Unmarshal reuses the message's backing storage
	// instead of allocating a fresh EntryProto (and its nested message/slice
	// fields) per entry. Safe because ProtoToEntry copies values out into a
	// fresh Entry (the one aliased field, Tags, is replaced by Reset->nil
	// before the next Unmarshal, leaving the prior entry's slice untouched).
	var pb EntryProto
	err := s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		proto.Reset(&pb)
		if err := proto.Unmarshal(value, &pb); err != nil {
			s.logCorruptRow("entries", key, err)
			return nil
		}
		batch = append(batch, ProtoToEntry(&pb))

		if len(batch) >= batchSize {
			if err := fn(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
		return nil
	})

	if err == nil && len(batch) > 0 {
		err = fn(batch)
	}
	return err
}

// EntryMetaInfo is a lightweight struct for folder listings (no disk reads)
type EntryMetaInfo struct {
	InfoHash string
	Name     string
	Size     int64
	AddedOn  time.Time
	Provider string
	Protocol string
	Bad      bool
}

// ForEachMeta iterates over entry metadata without reading full entries from disk.
// This is O(n) in-memory only - no disk reads, no protobuf deserialization.
func (s *Storage) ForEachMeta(fn func(*EntryMetaInfo) error) error {
	return s.entries.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		return fn(entryMetaInfo(key, meta))
	})
}

// EntryMeta returns what ForEachMeta yields for one entry.
func (s *Storage) EntryMeta(infohash string) (*EntryMetaInfo, bool) {
	meta, err := s.entries.GetMetadata(infohash)
	if err != nil || meta == nil {
		return nil, false
	}
	return entryMetaInfo(infohash, meta), true
}

func entryMetaInfo(infohash string, meta *appendstore.Metadata) *EntryMetaInfo {
	return &EntryMetaInfo{
		InfoHash: infohash,
		Name:     meta.Attribute(attributeName),
		Size:     metadataInt64(meta, attributeTotalSize),
		AddedOn:  time.Unix(metadataInt64(meta, attributeAddedOn), 0),
		Provider: meta.Attribute(attributeProvider),
		Protocol: meta.Attribute(attributeProtocol),
		Bad:      metadataBool(meta, attributeBad),
	}
}

// MigrateMetadata re-saves all entries to populate the new metadata fields
// (Protocol, Bad, AddedOn, computed folder Name) in the index.
// This is a one-time migration for existing data.
// Returns the number of entries migrated, the number of corrupt rows skipped,
// and any store-level error. A row that fails to decode is logged and skipped
// so one bad record in real-world legacy state cannot abort startup; I/O
// failures against the underlying store still abort.
func (s *Storage) MigrateMetadata() (int, int, error) {
	var mainKeys []string
	if err := s.entries.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		// Skip special keys
		if strings.HasPrefix(key, "__") {
			return nil
		}
		// Check if metadata needs migration (Protocol empty = old format)
		if meta.Attribute(attributeProtocol) == "" {
			mainKeys = append(mainKeys, key)
		}
		return nil
	}); err != nil {
		return 0, 0, fmt.Errorf("scan main entry metadata: %w", err)
	}
	var queueKeys []string
	if err := s.queue.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		if meta.Attribute(attributeProtocol) == "" {
			queueKeys = append(queueKeys, key)
		}
		return nil
	}); err != nil {
		return 0, 0, fmt.Errorf("scan queue entry metadata: %w", err)
	}

	migrated := 0
	skipped := 0
	for _, key := range mainKeys {
		unlock := s.lockEntryMutation(key)
		entry, decodeErr, err := s.loadEntryClassified(s.entries, key)
		if err == nil && decodeErr == nil && entry != nil {
			pb := EntryToProto(entry)
			var data []byte
			data, err = proto.Marshal(pb)
			if err == nil {
				err = s.entries.Put(key, data, entryPutOptions(entry))
			}
			if err == nil {
				s.updateEntryItem(entry)
			}
		}
		unlock()
		if err != nil {
			return migrated, skipped, fmt.Errorf("migrate main metadata %s: %w", key, err)
		}
		if decodeErr != nil {
			s.logCorruptRow("entries", key, decodeErr)
			skipped++
			continue
		}
		if entry == nil {
			continue // deleted concurrently
		}
		migrated++
	}
	for _, key := range queueKeys {
		unlock := s.lockQueueMutation(key)
		entry, decodeErr, err := s.loadEntryClassified(s.queue, strings.ToLower(key))
		if err == nil && decodeErr == nil && entry != nil {
			pb := EntryToProto(entry)
			var data []byte
			data, err = proto.Marshal(pb)
			if err == nil {
				err = s.queue.Put(strings.ToLower(key), data, entryPutOptions(entry))
			}
		}
		unlock()
		if err != nil {
			return migrated, skipped, fmt.Errorf("migrate queue metadata %s: %w", key, err)
		}
		if decodeErr != nil {
			s.logCorruptRow("queue", key, decodeErr)
			skipped++
			continue
		}
		if entry == nil {
			continue
		}
		migrated++
	}

	return migrated, skipped, nil
}

// loadEntryClassified separates row-level corruption from store-level I/O
// failures. It returns (nil, nil, nil) when the key no longer exists.
func (s *Storage) loadEntryClassified(store *appendstore.Store, key string) (*Entry, error, error) {
	data, err := store.Get(key)
	if err != nil {
		if !store.Exists(key) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	var pb EntryProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err, nil
	}
	return ProtoToEntry(&pb), nil, nil
}

// Delete removes an entry
func (s *Storage) Delete(infohash string) error {
	_, err := s.deleteEntryIfCurrent(infohash, nil, nil)
	return err
}

// DeleteIfCurrent removes a row only if the supplied snapshot is still the
// exact main-store revision. It fences scan-to-delete ABA races without
// exposing internal version tokens outside the storage package.
func (s *Storage) DeleteIfCurrent(expected *Entry) (bool, error) {
	if expected == nil {
		return false, fmt.Errorf("expected entry is nil")
	}
	return s.deleteEntryIfCurrent(expected.InfoHash, expected, nil)
}

// DeleteIfCurrentWithCleanup keeps the main-row lifecycle lock through
// synchronous external cleanup so a same-hash replacement cannot adopt a
// provider/NZB resource that the old generation is still deleting. Cleanup
// runs before the row is removed: if it fails, the row is retained and the
// deletion is reported as (false, err), so the operation stays retryable and
// external metadata is never orphaned by a half-finished delete.
func (s *Storage) DeleteIfCurrentWithCleanup(expected *Entry, cleanup func(*Entry) error) (bool, error) {
	if expected == nil {
		return false, fmt.Errorf("expected entry is nil")
	}
	return s.deleteEntryIfCurrent(expected.InfoHash, expected, cleanup)
}

// CleanupUnownedProviderPlacement runs external cleanup only if no durable
// main row owns the same provider/id pair. Callers serialize placement
// adoption and cleanup at the manager layer; the full-store reference check
// makes provider-backed folder aliases last-reference-wins.
func (s *Storage) CleanupUnownedProviderPlacement(infohash, provider, id string, cleanup func() error) (bool, error) {
	if infohash == "" || provider == "" || id == "" {
		return false, fmt.Errorf("provider cleanup identity is incomplete")
	}
	if cleanup == nil {
		return false, fmt.Errorf("provider cleanup callback is nil")
	}
	unlock := s.lockEntryMutation(infohash)
	defer unlock()
	owned := false
	if err := s.ForEach(func(entry *Entry) error {
		for _, placement := range entry.Providers {
			if placement != nil && placement.Provider == provider && placement.ID == id {
				owned = true
				return nil
			}
		}
		return nil
	}); err != nil {
		return false, fmt.Errorf("scan references for %s placement %s: %w", provider, id, err)
	}
	if owned {
		return false, nil
	}
	if err := cleanup(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Storage) deleteEntryIfCurrent(infohash string, expected *Entry, cleanup func(*Entry) error) (bool, error) {
	unlock := s.lockEntryMutation(infohash)
	defer unlock()

	entry, err := s.Get(infohash)
	if err != nil {
		if !s.entries.Exists(infohash) {
			return false, nil
		}
		return false, err
	}
	if expected != nil && (expected.mainStoreGeneration != entry.mainStoreGeneration || expected.mainStoreRevision != entry.mainStoreRevision) {
		return false, nil
	}
	// Run failure-prone external cleanup while the authoritative row still
	// exists. If cleanup fails, the row is retained and the delete can simply
	// be retried; the old order (delete row, then cleanup) left the entry gone
	// with its external metadata orphaned and unrecoverable. The per-key
	// mutation lock still spans cleanup and delete, so a same-hash replacement
	// cannot adopt the resource mid-delete.
	if cleanup != nil {
		if err := cleanup(entry); err != nil {
			return false, fmt.Errorf("cleanup before deleting main entry %s failed: %w", infohash, err)
		}
	}
	if err := s.entries.Delete(infohash); err != nil {
		return false, err
	}
	s.removeFromEntryItem(entry)
	return true, nil
}

// Count returns the number of entries
func (s *Storage) Count() (int, error) {
	return s.entries.Len(), nil
}

// updateEntryItem updates the name index
func (s *Storage) updateEntryItem(entry *Entry) {
	name := entry.GetFolder()
	if name == "" {
		return
	}
	unlock := s.lockItemMutation(name)
	defer unlock()

	var item *EntryItem
	if data, err := s.entryItems.Get(name); err == nil {
		var pb EntryItemProto
		if err := proto.Unmarshal(data, &pb); err != nil {
			if _, rebuildErr := s.rebuildEntryItemLocked(name, entry.Protocol); rebuildErr != nil {
				s.markEntryItemFailure(entry, "rebuild", rebuildErr)
			}
			return
		}
		item = ProtoToEntryItem(&pb)
	} else if s.entryItems.Exists(name) {
		if _, rebuildErr := s.rebuildEntryItemLocked(name, entry.Protocol); rebuildErr != nil {
			s.markEntryItemFailure(entry, "rebuild", rebuildErr)
		}
		return
	}
	oldFingerprint := EntryItemRepairFingerprint(item)

	created := item == nil
	if item == nil {
		item = &EntryItem{Name: name, Files: make(map[string]*File)}
	}

	mergeEntryIntoItem(item, entry)
	newFingerprint := EntryItemRepairFingerprint(item)
	pb := EntryItemToProto(item)
	data, err := proto.Marshal(pb)
	if err != nil {
		s.markEntryItemFailure(entry, "marshal", err)
		return
	}
	if err := s.entryItems.Put(name, data, nil); err != nil {
		s.markEntryItemFailure(entry, "write", err)
		return
	}
	if created {
		// Only a NEW key can change an alias. The far more common in-place
		// rewrite of an existing folder row leaves the reverse index valid, and
		// invalidating on those would rebuild it on every progress update.
		s.invalidateEntryItemAliases()
	}
	if oldFingerprint != newFingerprint {
		s.MarkEntryDirty(name, entry.Protocol, "entry_item_changed")
	}
}

func (s *Storage) markEntryItemFailure(entry *Entry, operation string, err error) {
	name := entry.GetFolder()
	s.MarkEntryDirty(name, entry.Protocol, "entry_item_"+operation+"_failed")
	s.logger.Error().Err(err).
		Str("entry", name).
		Str("infohash", entry.InfoHash).
		Str("operation", operation).
		Msg("Failed to update derived entry item; scheduled repair")
}

// removeFromEntryItem removes an entry from the name index
func (s *Storage) removeFromEntryItem(entry *Entry) {
	name := entry.GetFolder()
	if name == "" {
		return
	}
	unlock := s.lockItemMutation(name)
	defer unlock()
	if _, err := s.rebuildEntryItemLocked(name, entry.Protocol); err != nil {
		s.markEntryItemFailure(entry, "rebuild", err)
	}
}

// Queue operations

// AddQueue adds an entry to the queue
func (s *Storage) AddQueue(entry *Entry) error {
	key := strings.ToLower(entry.InfoHash)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	previousGeneration := entry.queueStoreGeneration
	previousRevision := entry.queueStoreRevision
	previousCreatedAt := entry.CreatedAt
	previousUpdatedAt := entry.UpdatedAt
	entry.queueStoreGeneration, entry.queueStoreRevision = uuid.NewString(), 1
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	if err := s.putQueueLocked(entry); err != nil {
		entry.queueStoreGeneration = previousGeneration
		entry.queueStoreRevision = previousRevision
		entry.CreatedAt = previousCreatedAt
		entry.UpdatedAt = previousUpdatedAt
		return err
	}
	return nil
}

// UpdateQueue updates a queued entry
func (s *Storage) UpdateQueue(entry *Entry) error {
	key := strings.ToLower(entry.InfoHash)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	if !s.queue.Exists(key) {
		return fmt.Errorf("%w for queue entry %s", ErrEntryNotFound, key)
	}
	current, err := s.GetQueued(key)
	if err != nil {
		return err
	}
	previousGeneration := entry.queueStoreGeneration
	previousRevision := entry.queueStoreRevision
	previousUpdatedAt := entry.UpdatedAt
	nextGeneration, nextRevision, versionErr := advanceStoreVersion(
		entry.queueStoreGeneration,
		entry.queueStoreRevision,
		current.queueStoreGeneration,
		current.queueStoreRevision,
	)
	if versionErr != nil {
		return fmt.Errorf("%w for queue entry %s", ErrStaleEntryGeneration, key)
	}
	entry.queueStoreGeneration = nextGeneration
	entry.queueStoreRevision = nextRevision
	if err := s.putQueueLocked(entry); err != nil {
		entry.queueStoreGeneration = previousGeneration
		entry.queueStoreRevision = previousRevision
		entry.UpdatedAt = previousUpdatedAt
		return err
	}
	return nil
}

func (s *Storage) putQueueLocked(entry *Entry) error {
	entry.UpdatedAt = time.Now()

	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return err
	}

	return s.queue.Put(strings.ToLower(entry.InfoHash), data, entryPutOptions(entry))
}

// GetQueued retrieves a queued entry.
//
// An absent entry is reported as ErrEntryNotFound so callers can distinguish it
// from a genuine failure with errors.Is. The underlying store reports absence
// with its own sentinel, and translating it here means "does this entry exist"
// has one answer across the package instead of depending on which layer the
// caller happened to reach.
func (s *Storage) GetQueued(infohash string) (*Entry, error) {
	key := strings.ToLower(infohash)
	data, err := s.queue.Get(key)
	if err != nil {
		if errors.Is(err, appendstore.ErrKeyNotFound) {
			return nil, fmt.Errorf("%w for queue entry %s", ErrEntryNotFound, key)
		}
		return nil, err
	}

	var pb EntryProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}
	return ProtoToEntry(&pb), nil
}

// QueueExists reports whether a queue mirror exists for an entry.
func (s *Storage) QueueExists(infohash string) bool {
	return s.queue.Exists(strings.ToLower(infohash))
}

// MutateQueuedIfPresent atomically reloads and updates an existing queue row.
// It never recreates a row that queue cleanup deleted concurrently.
func (s *Storage) MutateQueuedIfPresent(infohash string, mutate func(*Entry) (bool, error)) (*Entry, bool, error) {
	key := strings.ToLower(infohash)
	unlock := s.lockQueueMutation(key)
	defer unlock()

	if !s.queue.Exists(key) {
		return nil, false, nil
	}
	entry, err := s.GetQueued(key)
	if err != nil {
		return nil, true, err
	}
	if mutate == nil {
		return entry, true, nil
	}
	storeGeneration := entry.queueStoreGeneration
	storeRevision := entry.queueStoreRevision
	storeInfoHash := entry.InfoHash
	changed, err := mutate(entry)
	if err != nil {
		return nil, true, err
	}
	entry.InfoHash = storeInfoHash
	if changed {
		// Preserve the loaded row identity even if the callback copied a whole
		// Entry snapshot from the main store or a long-lived workflow pointer.
		entry.queueStoreGeneration = storeGeneration
		entry.queueStoreRevision = storeRevision
		previousGeneration := storeGeneration
		previousRevision := storeRevision
		nextGeneration, nextRevision, versionErr := advanceStoreVersion(
			entry.queueStoreGeneration,
			entry.queueStoreRevision,
			entry.queueStoreGeneration,
			entry.queueStoreRevision,
		)
		if versionErr != nil {
			return nil, true, versionErr
		}
		entry.queueStoreGeneration = nextGeneration
		entry.queueStoreRevision = nextRevision
		if err := s.putQueueLocked(entry); err != nil {
			entry.queueStoreGeneration = previousGeneration
			entry.queueStoreRevision = previousRevision
			return nil, true, err
		}
	}
	return entry, true, nil
}

// MutateQueuedSnapshot atomically patches the current revision only when the
// caller's snapshot still belongs to the same queue generation. Revision
// drift is allowed so long-lived jobs can merge with independent mirror/user
// updates, while delete/re-add makes the old job permanently stale.
func (s *Storage) MutateQueuedSnapshot(snapshot *Entry, mutate func(*Entry) (bool, error)) (*Entry, bool, error) {
	if snapshot == nil {
		return nil, false, fmt.Errorf("queue snapshot is nil")
	}
	key := strings.ToLower(snapshot.InfoHash)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	if !s.queue.Exists(key) {
		return nil, false, nil
	}
	entry, err := s.GetQueued(key)
	if err != nil {
		return nil, true, err
	}
	if snapshot.queueStoreGeneration == "" || snapshot.queueStoreGeneration != entry.queueStoreGeneration {
		return entry, true, fmt.Errorf("%w for queue entry %s", ErrStaleEntryGeneration, key)
	}
	if mutate == nil {
		return entry, true, nil
	}
	storeGeneration := entry.queueStoreGeneration
	storeRevision := entry.queueStoreRevision
	storeInfoHash := entry.InfoHash
	changed, err := mutate(entry)
	if err != nil {
		return nil, true, err
	}
	entry.InfoHash = storeInfoHash
	if !changed {
		return entry, true, nil
	}
	entry.queueStoreGeneration = storeGeneration
	entry.queueStoreRevision = storeRevision
	nextGeneration, nextRevision, versionErr := advanceStoreVersion(storeGeneration, storeRevision, storeGeneration, storeRevision)
	if versionErr != nil {
		return nil, true, versionErr
	}
	entry.queueStoreGeneration = nextGeneration
	entry.queueStoreRevision = nextRevision
	if err := s.putQueueLocked(entry); err != nil {
		return nil, true, err
	}
	return entry, true, nil
}

// IsCurrentQueuedSnapshot reports whether work retained by a queue job still
// belongs to the live generation. It intentionally ignores revision drift.
func (s *Storage) IsCurrentQueuedSnapshot(snapshot *Entry) (bool, error) {
	entry, present, err := s.MutateQueuedSnapshot(snapshot, nil)
	if err != nil {
		if errors.Is(err, ErrStaleEntryGeneration) {
			return false, nil
		}
		return false, err
	}
	return present && entry != nil, nil
}

// SameQueueGeneration compares the opaque lifecycle identities carried by two
// queue snapshots. Callers can coordinate in-memory work without exposing or
// persisting the token outside the storage model.
func SameQueueGeneration(first, second *Entry) bool {
	return first != nil && second != nil &&
		first.queueStoreGeneration != "" &&
		first.queueStoreGeneration == second.queueStoreGeneration
}

// MigrateStoreVersions eagerly assigns exact, persisted versions to legacy
// rows before NewStorage exposes any snapshots. Lazy adoption alone is not
// sufficient: an unversioned snapshot taken before delete/re-add could
// otherwise be mistaken for a brand-new row and resurrect stale data.
// Returns the number of rows migrated and the number of corrupt rows skipped.
// Per-row decode failures are logged and skipped so legacy state with one bad
// record still boots; store-level I/O failures abort.
func (s *Storage) MigrateStoreVersions() (int, int, error) {
	skipped := 0
	var mainKeys []string
	if err := s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			s.logCorruptRow("entries", key, err)
			skipped++
			return nil
		}
		if pb.MainStoreGeneration == "" || pb.MainStoreRevision == 0 {
			mainKeys = append(mainKeys, key)
		}
		return nil
	}); err != nil {
		return 0, skipped, fmt.Errorf("scan main entry versions: %w", err)
	}

	var queueKeys []string
	if err := s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			s.logCorruptRow("queue", key, err)
			skipped++
			return nil
		}
		if pb.QueueStoreGeneration == "" || pb.QueueStoreRevision == 0 {
			queueKeys = append(queueKeys, key)
		}
		return nil
	}); err != nil {
		return 0, skipped, fmt.Errorf("scan queue entry versions: %w", err)
	}

	migrated := 0
	for _, key := range mainKeys {
		changed, err := s.migrateMainStoreVersion(key)
		if err != nil {
			return migrated, skipped, err
		}
		if changed {
			migrated++
		}
	}
	for _, key := range queueKeys {
		changed, err := s.migrateQueueStoreVersion(key)
		if err != nil {
			return migrated, skipped, err
		}
		if changed {
			migrated++
		}
	}
	return migrated, skipped, nil
}

func (s *Storage) migrateMainStoreVersion(key string) (bool, error) {
	unlock := s.lockEntryMutation(key)
	defer unlock()
	entry, err := s.Get(key)
	if err != nil {
		return false, fmt.Errorf("load legacy main entry %s: %w", key, err)
	}
	if entry.mainStoreGeneration != "" && entry.mainStoreRevision != 0 {
		return false, nil
	}
	entry.mainStoreGeneration = uuid.NewString()
	entry.mainStoreRevision = 1
	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return false, fmt.Errorf("marshal versioned main entry %s: %w", key, err)
	}
	indexed, metaErr := s.entries.GetMetadata(key)
	if metaErr != nil {
		return false, fmt.Errorf("load legacy main metadata %s: %w", key, metaErr)
	}
	if err := s.entries.Put(key, data, indexedPutOptions(indexed)); err != nil {
		return false, fmt.Errorf("persist versioned main entry %s: %w", key, err)
	}
	return true, nil
}

func (s *Storage) migrateQueueStoreVersion(key string) (bool, error) {
	key = strings.ToLower(key)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	entry, err := s.GetQueued(key)
	if err != nil {
		return false, fmt.Errorf("load legacy queue entry %s: %w", key, err)
	}
	if entry.queueStoreGeneration != "" && entry.queueStoreRevision != 0 {
		return false, nil
	}
	entry.queueStoreGeneration = uuid.NewString()
	entry.queueStoreRevision = 1
	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return false, fmt.Errorf("marshal versioned queue entry %s: %w", key, err)
	}
	indexed, metaErr := s.queue.GetMetadata(key)
	if metaErr != nil {
		return false, fmt.Errorf("load legacy queue metadata %s: %w", key, metaErr)
	}
	if err := s.queue.Put(key, data, indexedPutOptions(indexed)); err != nil {
		return false, fmt.Errorf("persist versioned queue entry %s: %w", key, err)
	}
	return true, nil
}

// DeleteQueued removes a queued entry
func (s *Storage) DeleteQueued(infohash string, cleanup func(*Entry) error) error {
	deleted, err := s.deleteQueuedIfPresent(infohash, nil, nil, cleanup)
	if err != nil {
		return err
	}
	if !deleted {
		return fmt.Errorf("%w for queue entry %s", ErrEntryNotFound, strings.ToLower(infohash))
	}
	return nil
}

// DeleteQueuedSnapshot removes a queue row only while it still belongs to the
// supplied workflow generation. Revision drift is intentionally ignored: user
// edits and mirror updates do not transfer ownership to a different job, while
// delete/re-add always creates a generation that an old job cannot remove.
func (s *Storage) DeleteQueuedSnapshot(snapshot *Entry, cleanup func(*Entry) error) (bool, error) {
	return s.DeleteQueuedSnapshotWhere(snapshot, nil, cleanup)
}

// DeleteQueuedSnapshotWhere also rechecks a scan predicate while the queue
// mutation lock is held. It prevents a same-generation row that recovered or
// changed category after a bulk scan from being deleted by the stale result.
func (s *Storage) DeleteQueuedSnapshotWhere(snapshot *Entry, predicate func(*Entry) bool, cleanup func(*Entry) error) (bool, error) {
	if snapshot == nil {
		return false, fmt.Errorf("queue snapshot is nil")
	}
	if snapshot.queueStoreGeneration == "" {
		return false, fmt.Errorf("%w for unversioned queue entry %s", ErrStaleEntryGeneration, strings.ToLower(snapshot.InfoHash))
	}
	expectedGeneration := snapshot.queueStoreGeneration
	return s.deleteQueuedIfPresent(snapshot.InfoHash, &expectedGeneration, predicate, cleanup)
}

// TakeQueued atomically removes and returns the current queue row without
// running cleanup. A higher-level lifecycle owner can then cancel workers and
// clean external resources without holding the storage mutation lock.
func (s *Storage) TakeQueued(infohash string) (*Entry, bool, error) {
	return s.takeQueuedIfPresent(infohash, nil, nil)
}

// logQueueRemoval names the caller that removed a queue row.
//
// WHY THIS EXISTS. Queue rows are removed through roughly a dozen call sites
// and not one of them logged on success. An investigation traced 130 in-flight
// downloads and found 95 that vanished — the store answering `key not found`
// for their infohash — while the provider went on downloading them for days.
// Four separate root-cause theories were proposed and eliminated, three of them
// by measurement, and the reason it took that many is that a deletion left no
// evidence of itself. The row was gone and nothing said who took it.
//
// Both queue-store delete chokepoints funnel through here, so the caller is
// recovered from the stack rather than threaded through every signature. That
// keeps it honest — a new deletion path cannot forget to identify itself.
//
// The cost is bounded: this fires only on an actual removal, and it carries the
// entry's state at the moment it died, which is the thing that turns "it
// vanished" into "it vanished FROM downloading, via this function".
func (s *Storage) logQueueRemoval(entry *Entry, op string) {
	if entry == nil {
		return
	}
	event := s.logger.Info().
		Str("infohash", strings.ToLower(entry.InfoHash)).
		Str("op", op).
		Str("state", string(entry.State)).
		Str("status", string(entry.Status)).
		Str("origin", queueRemovalOrigin()).
		Str("caller", queueRemovalCaller())
	if entry.ActiveProvider != "" {
		event = event.Str("provider", entry.ActiveProvider)
		if placement := entry.GetActiveProvider(); placement != nil && placement.ID != "" {
			// The provider ID is what makes an orphan identifiable from the
			// provider's side afterwards. Without it, a removed row and a
			// stranded transfer cannot be tied together at all.
			event = event.Str("placement_id", placement.ID)
		}
	}
	event.Msg("Queue row removed")
}

// Queue-row removal origins. These name the ROUTE a removal came in by, which
// is the thing an operator actually needs to know, and which the raw caller
// cannot tell them.
//
// ⚠️ WHY THE RAW CALLER IS NOT ENOUGH. Every removal funnels through
// deleteCurrentWhere, so `caller` reads `deleteCurrentWhere:NNN` for all of
// them and identifies nothing. In the field this showed up immediately: seven
// takes at state=downloading in the first minutes after deploy looked like
// defects under a "state alone" rule, when every one was an *arr deleting
// through the shim — the exact lifecycle the design blesses. State cannot
// discriminate; only the route can.
const (
	// originShimQBit / originShimSAB — the *arr removed it through the download
	// client API. THE NORMAL ROUTE, and the only one that should be common.
	originShimQBit = "shim-delete-qbit"
	originShimSAB  = "shim-delete-sab"
	// originAPI — decypharr's own REST API, i.e. an operator or the UI.
	originAPI = "api-delete"
	// originCompletion — the download succeeded and migrated to the main store.
	originCompletion = "completion"
	// originAddRefusal — a synchronous refusal at add time. The row existed for
	// milliseconds and the *arr was answered with a 4xx; it never had a queue
	// item, so nothing is owed.
	originAddRefusal = "add-refusal"
	// originRepair / originMigration — sweeps that legitimately move entries.
	originRepair    = "repair"
	originMigration = "migration"

	// 🔴 THESE MUST NEVER APPEAR AFTER fork.53. A reaper deleting a row is the
	// defect that silently lost 15,004 rows in 24h. They are named rather than
	// folded into "unknown" so that if one ever fires, the log says exactly
	// which reaper regressed instead of leaving it to be inferred.
	originStalledSweep = "DEFECT-stalled-sweep"
	originPrune        = "DEFECT-prune"

	// originUnknown is the default, and it is deliberately a SIGNAL rather than
	// a shrug: a removal route nobody has classified is either new or
	// unexpected, and both are worth a grep. Keeping the default useless-looking
	// preserves the property that a new deletion path cannot quietly blend in.
	originUnknown = "unknown"
)

// queueRemovalOrigin classifies a removal by walking the stack for a known entry
// point, rather than trusting any caller to declare itself honestly.
//
// Stack-derived on purpose, exactly like queueRemovalCaller: a route threaded
// through function arguments can be forgotten by whoever adds the next deletion
// path, and the whole reason this instrumentation exists is that a previous
// generation of deletion paths left no evidence at all.
func queueRemovalOrigin() string {
	pcs := make([]uintptr, 32)
	n := runtime.Callers(3, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if frame.Function == "" {
			break
		}
		fn := frame.Function
		switch {
		case strings.Contains(fn, "/pkg/server/qbit."):
			return originShimQBit
		case strings.Contains(fn, "/pkg/server/sabnzbd."):
			return originShimSAB
		case strings.Contains(fn, ").deleteActionNone"),
			strings.Contains(fn, ").persistCompletedEntry"),
			strings.Contains(fn, ").completeEntry"):
			return originCompletion
		case strings.Contains(fn, ").AddNewTorrent"), strings.Contains(fn, ").AddNewNZB"):
			return originAddRefusal
		case strings.Contains(fn, ").MarkStalledFailed"):
			return originStalledSweep
		case strings.Contains(fn, ").PruneEntry"), strings.Contains(fn, ").pruneStalled"),
			strings.Contains(fn, ").pruneProviderStalled"):
			return originPrune
		case strings.Contains(fn, "/pkg/manager.(*Repair)"):
			return originRepair
		case strings.Contains(fn, ").MoveTorrent"), strings.Contains(fn, "Switcher"):
			return originMigration
		// Checked LAST of the server packages: pkg/server is the parent of the
		// shim packages, so testing it first would swallow every shim delete.
		case strings.Contains(fn, "/pkg/server."):
			return originAPI
		}
		if !more {
			break
		}
	}
	return originUnknown
}

// queueRemovalCaller walks past this package's own frames to name the code that
// actually asked for the removal.
func queueRemovalCaller() string {
	pcs := make([]uintptr, 12)
	n := runtime.Callers(3, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if frame.Function == "" {
			break
		}
		// Skip the storage layer itself — every removal passes through it, so
		// naming it would identify nothing.
		if !strings.Contains(frame.Function, "/pkg/storage.") {
			return fmt.Sprintf("%s:%d", frame.Function, frame.Line)
		}
		if !more {
			break
		}
	}
	return "unknown"
}

// TakeQueuedSnapshotWhere atomically takes only the matching generation and
// predicate result. This is the scan-to-delete commit point.
func (s *Storage) TakeQueuedSnapshotWhere(snapshot *Entry, predicate func(*Entry) bool) (*Entry, bool, error) {
	if snapshot == nil {
		return nil, false, fmt.Errorf("queue snapshot is nil")
	}
	if snapshot.queueStoreGeneration == "" {
		return nil, false, fmt.Errorf("%w for unversioned queue entry %s", ErrStaleEntryGeneration, strings.ToLower(snapshot.InfoHash))
	}
	expectedGeneration := snapshot.queueStoreGeneration
	return s.takeQueuedIfPresent(snapshot.InfoHash, &expectedGeneration, predicate)
}

func (s *Storage) takeQueuedIfPresent(infohash string, expectedGeneration *string, predicate func(*Entry) bool) (*Entry, bool, error) {
	key := strings.ToLower(infohash)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	if !s.queue.Exists(key) {
		return nil, false, nil
	}
	entry, err := s.GetQueued(key)
	if err != nil {
		return nil, false, err
	}
	if expectedGeneration != nil && entry.queueStoreGeneration != *expectedGeneration {
		return entry, false, nil
	}
	if predicate != nil && !predicate(entry) {
		return entry, false, nil
	}
	if err := s.queue.Delete(key); err != nil {
		return nil, false, err
	}
	s.logQueueRemoval(entry, "take")
	return entry, true, nil
}

func (s *Storage) deleteQueuedIfPresent(
	infohash string,
	expectedGeneration *string,
	predicate func(*Entry) bool,
	cleanup func(*Entry) error,
) (bool, error) {
	key := strings.ToLower(infohash)
	unlock := s.lockQueueMutation(key)
	defer unlock()
	if !s.queue.Exists(key) {
		return false, nil
	}
	entry, err := s.GetQueued(key)
	if err != nil {
		return false, err
	}
	if expectedGeneration != nil && entry.queueStoreGeneration != *expectedGeneration {
		return false, nil
	}
	if predicate != nil && !predicate(entry) {
		return false, nil
	}
	if err := s.queue.Delete(key); err != nil {
		return false, err
	}
	s.logQueueRemoval(entry, "delete")
	// Keep the per-key lifecycle lock through cleanup. A same-hash AddQueue
	// cannot start a new generation while old-generation files/providers are
	// still being removed.
	if cleanup != nil {
		if err := cleanup(entry); err != nil {
			return true, fmt.Errorf("queue entry %s deleted but cleanup failed: %w", key, err)
		}
	}
	return true, nil
}

// FilterQueued returns entries matching a filter
func (s *Storage) FilterQueued(filter func(*Entry) bool) ([]*Entry, error) {
	var entries []*Entry
	if err := s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			// Do not drop this silently. QueueExists resolves straight off the
			// index, so a row that the index knows but this scan cannot decode
			// is simultaneously "already exists" for Queue.Add and absent from
			// every listing — the entry can neither be surfaced to an arr nor
			// re-added, permanently, with no operator-visible trace.
			//
			// The index carries category/protocol/name as hot fields written at
			// Put time, so they survive exactly the failure that makes the
			// payload unreadable. That is what makes the affected population
			// bounded from the logs alone, with no store census.
			event := s.logger.Error().Err(err).
				Str("infohash", key).
				Int("record_bytes", len(value))
			if meta, metaErr := s.queue.GetMetadata(key); metaErr == nil && meta != nil {
				event = event.
					Str("category", meta.Attribute(attributeCategory)).
					Str("protocol", meta.Attribute(attributeProtocol)).
					Str("name", meta.Attribute(attributeName)).
					Str("status", meta.Attribute(attributeStatus)).
					Int64("added_on", metadataInt64(meta, attributeAddedOn))
			}
			event.Msg("Undecodable queue record skipped by scan; entry is invisible to listings but still blocks re-add")
			return nil
		}
		entry := ProtoToEntry(&pb)
		// The scan trusts the index to say where a key's record lives. If the
		// record found there belongs to a different entry, the decode succeeds
		// and nothing looks wrong: the listing silently shows that other entry
		// (twice) and never shows this key, while QueueExists — which only
		// consults the index — keeps reporting the key as present. That is
		// indistinguishable from the outside from an entry that simply vanished,
		// and it persists until the index is rebuilt at startup.
		if !strings.EqualFold(entry.InfoHash, key) {
			s.logger.Error().
				Str("index_key", key).
				Str("record_infohash", entry.InfoHash).
				Str("record_name", entry.Name).
				Msg("Queue index points at a record for a different entry; the indexed key is invisible to listings but still blocks re-add")
		}
		if filter == nil || filter(entry) {
			entries = append(entries, entry)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan queued entries: %w", err)
	}
	return entries, nil
}

// DeleteWhereQueued deletes matching queued entries
func (s *Storage) DeleteWhereQueued(predicate func(*Entry) bool, cleanup func(*Entry) error) error {
	type candidate struct {
		key        string
		generation string
	}
	var candidates []candidate
	if err := s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if proto.Unmarshal(value, &pb) == nil {
			entry := ProtoToEntry(&pb)
			if predicate == nil || predicate(entry) {
				candidates = append(candidates, candidate{key: key, generation: entry.queueStoreGeneration})
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("scan queued entries for deletion: %w", err)
	}

	var deleteErrors []error
	for _, candidate := range candidates {
		if _, err := s.deleteQueuedIfPresent(candidate.key, &candidate.generation, predicate, cleanup); err != nil {
			deleteErrors = append(deleteErrors, err)
		}
	}
	return errors.Join(deleteErrors...)
}

// UpdateWhereQueued updates matching queued entries
func (s *Storage) UpdateWhereQueued(filter func(*Entry) bool, updateFunc func(*Entry) bool) error {
	var keys []string

	if err := s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if proto.Unmarshal(value, &pb) == nil {
			entry := ProtoToEntry(&pb)
			if filter == nil || filter(entry) {
				keys = append(keys, key)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("scan queued entries for update: %w", err)
	}

	var updateErrors []error
	for _, key := range keys {
		_, _, err := s.MutateQueuedIfPresent(key, func(entry *Entry) (bool, error) {
			if filter != nil && !filter(entry) {
				return false, nil
			}
			if updateFunc == nil {
				return false, nil
			}
			return updateFunc(entry), nil
		})
		if err != nil {
			updateErrors = append(updateErrors, fmt.Errorf("update queued entry %s: %w", key, err))
		}
	}
	return errors.Join(updateErrors...)
}
