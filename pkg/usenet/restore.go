package usenet

import (
	"fmt"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// RestoreCompleted flips a durably failed NZB's metadata back to
// Status=completed and clears its FailMessage. Nothing else is touched: Files,
// segment maps, sizes, Path, and Generation (unless adopted, see below) are
// preserved exactly as stored.
//
// It exists solely for OFFLINE RECOVERY tooling (cmd/revive-entries). The
// daemon's markAsFailed only flips Status and FailMessage on the durable meta
// — it never clears Files — so an NZB that completed in an earlier lifecycle
// and was later stamped failed by a false verdict still carries its full
// parsed segment map inside the failed meta. Un-flipping the status restores
// it with zero network access. The daemon itself never calls this; its forward
// path is markAsCompleted.
//
// Refusal semantics mirror markAsCompleted's, inverted for the restore
// direction. It refuses when:
//   - the meta does not exist (ErrNZBNotFound) or is not currently failed,
//   - the meta is durably bad (IsBad) or any file was permanently failed
//     (IsDeleted) — those are genuine content verdicts, never un-flipped,
//   - there is no streamable content: empty Files, a file without segments,
//     or no positive size (TotalSize and the sum of file sizes both <= 0).
//
// generation, when non-empty, must match the stored lifecycle token exactly
// like the daemon's guarded writes (a pre-lifecycle meta with a blank token
// adopts it). Pass "" to skip the ownership check; the write then keeps the
// stored token unchanged.
//
// The whole load -> validate -> flip -> save sequence runs under the per-NZB
// lifecycle lock and the storage mutex, so it cannot interleave with any other
// guarded metadata write.
func (s *NZBStorage) RestoreCompleted(id, generation string) error {
	if id == "" {
		return fmt.Errorf("NZB ID is required")
	}
	unlock := s.lockNZBLifecycle(id)
	defer unlock()

	s.mu.Lock()
	defer s.mu.Unlock()

	nzb, exists, err := s.readNZBIfPresentLocked(id)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: %s", ErrNZBNotFound, id)
	}
	if generation != "" {
		// Adoption (blank stored token) is persisted by the final write below.
		if _, err := adoptOrRequireNZBGeneration(nzb, generation); err != nil {
			return err
		}
	}
	if nzb.Status != NZBStatusFailed {
		return fmt.Errorf("refusing to restore NZB %s: status is %q, not %q", id, nzb.Status, NZBStatusFailed)
	}
	if nzb.IsBad {
		return fmt.Errorf("refusing to restore durably bad NZB %s: %s", id, nzb.FailMessage)
	}
	for i := range nzb.Files {
		if nzb.Files[i].IsDeleted {
			return fmt.Errorf("refusing to restore NZB %s: file %q permanently failed", id, nzb.Files[i].Name)
		}
	}
	if err := requireStreamableContent(nzb); err != nil {
		return err
	}

	nzb.Status = NZBStatusCompleted
	nzb.FailMessage = ""
	return s.writeNZBLocked(nzb)
}

// requireStreamableContent refuses to call an NZB completed when its metadata
// has nothing to stream.
func requireStreamableContent(nzb *storage.NZB) error {
	if len(nzb.Files) == 0 {
		return fmt.Errorf("refusing to restore NZB %s: no parsed files in metadata", nzb.ID)
	}
	var summedSize int64
	for i := range nzb.Files {
		if len(nzb.Files[i].Segments) == 0 {
			return fmt.Errorf("refusing to restore NZB %s: file %q has no segments", nzb.ID, nzb.Files[i].Name)
		}
		summedSize += nzb.Files[i].Size
	}
	if nzb.TotalSize <= 0 && summedSize <= 0 {
		return fmt.Errorf("refusing to restore NZB %s: no positive size in metadata", nzb.ID)
	}
	return nil
}

// ClearedFile names one file whose permanent-failure mark an operator clear
// removes. InternalPath tells apart files that share a name.
type ClearedFile struct {
	Name         string `json:"name"`
	InternalPath string `json:"internal_path,omitempty"`
}

// ClearedFailure is the durable failure state an operator clear removes from
// an NZB, or would remove on a dry run.
type ClearedFailure struct {
	Files       []ClearedFile `json:"files,omitempty"`
	Failed      bool          `json:"failed"` // the NZB itself was bad or failed
	FailMessage string        `json:"fail_message,omitempty"`
}

// ClearFailure withdraws every durable content verdict on one NZB: each file's
// permanent-failure mark, IsBad, the failed status and its message, plus the
// failures and readers cached in memory. RestoreCompleted refuses all of those
// on purpose. This is the explicit operator override, for a verdict shown to
// be wrong, and it must never be called automatically.
//
// It returns nil when the NZB carries no failure. With dryRun it only reads.
func (u *Usenet) ClearFailure(nzoID, generation string, dryRun bool) (*ClearedFailure, error) {
	if nzoID == "" {
		return nil, fmt.Errorf("NZB ID is required")
	}
	unlock := u.lockNZBLifecycle(nzoID)
	defer unlock()

	cleared, err := u.nzbStorage.clearFailureWithLifecycleHeld(nzoID, generation, dryRun)
	if err != nil {
		return nil, err
	}
	if !dryRun {
		// Even with nothing durable to clear: an in-memory failure whose durable
		// write was lost still refuses every read.
		u.clearNZBHotCaches(nzoID)
	}
	return cleared, nil
}

func (s *NZBStorage) clearFailureWithLifecycleHeld(id, generation string, dryRun bool) (*ClearedFailure, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	nzb, exists, err := s.readNZBIfPresentLocked(id)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: %s", ErrNZBNotFound, id)
	}
	if generation != "" {
		if _, err := adoptOrRequireNZBGeneration(nzb, generation); err != nil {
			return nil, err
		}
	}

	failure := &ClearedFailure{
		Failed:      nzb.IsBad || nzb.Status == NZBStatusFailed,
		FailMessage: nzb.FailMessage,
	}
	for i := range nzb.Files {
		if nzb.Files[i].IsDeleted {
			failure.Files = append(failure.Files, ClearedFile{Name: nzb.Files[i].Name, InternalPath: nzb.Files[i].InternalPath})
			nzb.Files[i].IsDeleted = false
			nzb.Files[i].FailedArticles = nil
		}
	}
	if !failure.Failed && len(failure.Files) == 0 {
		return nil, nil
	}
	if err := requireStreamableContent(nzb); err != nil {
		return nil, err
	}
	if dryRun {
		return failure, nil
	}

	nzb.IsBad = false
	nzb.FailMessage = ""
	if nzb.Status == NZBStatusFailed {
		nzb.Status = NZBStatusCompleted
	}
	return failure, s.writeNZBLocked(nzb)
}
