package usenet

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The NZB archive keeps the original NZB of every import, compressed, for as long
// as its entry exists.
//
// WHY. The segment map of an entry is all that it is served from, and a parser bug
// can have written a wrong one. Repairing it takes the NZB, and indexers drop old
// NZBs. An import deletes its source from the nzbs directory, so this is the only
// copy.
//
// 🛑 ONLY delete REMOVES AN ARCHIVED NZB, together with the metadata of its entry.
// The archive has its own directory because everything in nzbs is swept: sources,
// markers and orphaned queue files.
const (
	NZBArchiveDir       = "nzb-archive" // under the usenet directory
	NZBArchiveExtension = ".nzb.zst"
)

// What a reparse left in the archive for one NZB.
const (
	NZBArchivedNew  = "new"  // it archived the NZB it was given
	NZBArchivedKept = "kept" // the one archived before is still there
	NZBArchivedNone = "none"
)

type nzbArchive struct {
	dir  string
	keep bool // usenet.keep_nzbs. Without it nothing is added, but what is there stays in use
}

func (a nzbArchive) path(id string) string {
	return filepath.Join(a.dir, id+NZBArchiveExtension)
}

// save stores document as the NZB of id. The caller holds the lifecycle lock of id.
// The copy that it replaces stays whole until the new one is on disk.
func (a nzbArchive) save(id string, document []byte) error {
	if err := os.MkdirAll(a.dir, 0755); err != nil {
		return err
	}
	path := a.path(id)
	tmpPath := path + ".tmp"
	if err := writeSynced(tmpPath, zstdEnc.EncodeAll(document, nil)); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return syncDirectory(a.dir)
}

func (a nzbArchive) has(id string) bool {
	_, err := os.Stat(a.path(id))
	return err == nil
}

func (a nzbArchive) remove(id string) error {
	if a.dir == "" {
		return nil
	}
	var errs []error
	// A crash during save can leave the temporary file.
	for _, path := range []string{a.path(id), a.path(id) + ".tmp"} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (a nzbArchive) size() (count int, bytes int64, err error) {
	entries, err := os.ReadDir(a.dir)
	if os.IsNotExist(err) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), NZBArchiveExtension) {
			continue
		}
		info, err := entry.Info()
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return 0, 0, err
		}
		count++
		bytes += info.Size()
	}
	return count, bytes, nil
}

func writeSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

// syncDirectory makes a rename in dir durable. Windows cannot sync a directory.
func syncDirectory(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

// logNZBArchiveSize tells operators how much the archive takes.
func (u *Usenet) logNZBArchiveSize() {
	count, bytes, err := u.archive.size()
	if err != nil {
		u.logger.Warn().Err(err).Str("path", u.archive.dir).Msg("Failed to read the NZB archive")
		return
	}
	u.logger.Info().Bool("keep_nzbs", u.archive.keep).Int("count", count).Int64("bytes", bytes).Msg("NZB archive")
}

// archiveImported keeps the source of an NZB that completes. The import is good
// without it, so a failure is only logged. The caller holds the lifecycle lock.
func (u *Usenet) archiveImported(nzb *storage.NZB) {
	if !u.archive.keep {
		return
	}
	document, err := os.ReadFile(nzb.Path)
	if err == nil {
		err = u.archive.save(nzb.ID, document)
	}
	if err != nil {
		u.logger.Warn().Err(err).Str("nzb_id", nzb.ID).Str("name", nzb.Name).Msg("Failed to archive the NZB of a completed import")
	}
}

// ArchiveReparsed keeps the NZB that a repair was made from, in place of the one
// archived before. Call it once the repair is final: one that is undone must leave
// the older copy alone. A failure is only logged, as the repair is good without it.
// It sets result.Archived if it archived the NZB.
//
// A repair from the stored map had no NZB, so it archives nothing.
func (u *Usenet) ArchiveReparsed(id string, result *ReparseResult) {
	if !u.archive.keep || result.Action != ReparseRepaired || result.Source == id+NZBArchiveExtension {
		return
	}
	if result.Source == ReparseSourceStored {
		return
	}
	unlock := u.lockNZBLifecycle(id)
	defer unlock()
	// The entry may have been deleted or replaced since.
	current, err := u.nzbStorage.GetNZBHeader(id)
	if errors.Is(err, ErrNZBNotFound) {
		return
	}
	if err == nil {
		err = requireNZBGeneration(id, result.NZB.Generation, current.Generation)
	}
	if err == nil {
		err = u.archive.save(id, result.Document)
	}
	if err != nil {
		u.logger.Warn().Err(err).Str("nzb_id", id).Msg("Failed to archive the NZB of a repair")
		return
	}
	result.Archived = NZBArchivedNew
}

// archiveUnchanged keeps an uploaded NZB that parses to exactly what is stored, if
// none is archived yet. That is how entries from before the archive get theirs. It
// never replaces one: the upload is no better. The caller holds the lifecycle lock.
func (u *Usenet) archiveUnchanged(id string, result *ReparseResult) {
	if !u.archive.keep || result.Source != reparseSourceUpload || !result.MessageIDs.identical() || u.archive.has(id) {
		return
	}
	if err := u.archive.save(id, result.Document); err != nil {
		u.logger.Warn().Err(err).Str("nzb_id", id).Msg("Failed to archive the NZB of an unchanged entry")
		return
	}
	result.Archived = NZBArchivedNew
}

// ArchivedNZB returns NZBArchivedKept if an NZB is archived for id, else NZBArchivedNone.
func (u *Usenet) ArchivedNZB(id string) string {
	if u.archive.has(id) {
		return NZBArchivedKept
	}
	return NZBArchivedNone
}

func (u *Usenet) removeArchived(id string) {
	if err := u.archive.remove(id); err != nil {
		u.logger.Warn().Err(err).Str("nzb_id", id).Msg("Failed to delete an archived NZB")
	}
}

// ReadNZBFile reads an NZB document from disk, archived or not. Some names that an
// NZB can have were also used for empty marker files, which it refuses.
func ReadNZBFile(path string) ([]byte, error) {
	document, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(path, NZBArchiveExtension) {
		if document, err = zstdDec.DecodeAll(document, nil); err != nil {
			return nil, fmt.Errorf("decompress: %w", err)
		}
	}
	return document, validateNZB(document)
}

// NZBFilePaths returns every path under usenetDir where the NZB of a stored one can
// be, best first. An unfinished import has it in nzbs, a completed one in the
// archive, and older versions kept it in nzbs under the release name.
func NZBFilePaths(usenetDir string, nzb *storage.NZB) []string {
	return nzbFilePaths(filepath.Join(usenetDir, nzbSourceDirName), nzbArchive{dir: filepath.Join(usenetDir, NZBArchiveDir)}, nzb)
}

func nzbFilePaths(sourceDir string, archive nzbArchive, nzb *storage.NZB) []string {
	var paths []string
	if nzb.Generation != "" {
		paths = append(paths, generationArtifactPath(sourceDir, nzb.ID, nzb.Generation, ".source"), generationArtifactPath(sourceDir, nzb.ID, nzb.Generation, ".queued"))
	}
	if nzb.ID != "" {
		paths = append(paths, archive.path(nzb.ID))
	}
	for _, name := range []string{nzb.ID, nzb.Name} {
		if name == "" || strings.ContainsAny(name, `/\`) {
			continue
		}
		path := filepath.Join(sourceDir, strings.TrimSuffix(name, ".nzb")+".nzb")
		paths = append(paths, path, path+".processed")
	}
	return paths
}
