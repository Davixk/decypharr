package manager

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// nzbAddSyncWindow is how long an add waits for the verdict on the payload of the
// NZB. The archives have to be listed first, which takes several round trips per
// volume, hence more than addSyncWindow. The arrs give up after a minute or more.
var nzbAddSyncWindow = 10 * time.Second

// nzbVerdict hands the outcome of a job to the request that added the NZB, for the
// same reason and with the same rule as AddNewTorrent: a refusal costs the arr
// nothing while it still waits, and whoever swaps settled first decides whether it
// does.
type nzbVerdict struct {
	settled atomic.Bool
	refusal chan error
}

func newNZBVerdict() *nzbVerdict { return &nzbVerdict{refusal: make(chan error, 1)} }

// awaitNZBVerdict returns the refusal of a submitted NZB, or nil once it is
// accepted.
func (m *Manager) awaitNZBVerdict(v *nzbVerdict) error {
	window := nzbAddSyncWindow
	if m.processSem != nil && len(m.processSem) == cap(m.processSem) {
		// The job has to queue for a processing slot. Waiting that out would turn
		// a backlog into slow adds.
		window = addSyncWindow
	}
	select {
	case err := <-v.refusal:
		return err
	case <-time.After(window):
		if v.settled.CompareAndSwap(false, true) {
			return nil
		}
		return <-v.refusal
	}
}

// settleNZBAdd answers the add request that may still wait for this job. It
// reports whether the NZB was refused on that request, which leaves nothing
// behind. Otherwise the request accepts the NZB and the job records its own
// outcome.
func (m *Manager) settleNZBAdd(job *Job, err error) bool {
	v := job.verdict
	job.verdict = nil
	if v == nil || !v.settled.CompareAndSwap(false, true) {
		return false
	}
	if !errors.Is(err, usenet.ErrInvalidPayload) {
		v.refusal <- nil
		return false
	}
	generation := job.Entry.NZBGeneration
	deleted, deleteErr := m.queue.DeleteCurrent(job.Entry, func(*storage.Entry) error {
		return m.usenet.DeleteForGeneration(job.ID, generation)
	})
	if !deleted {
		// The row is still there, so the arr has to learn about the failure from
		// it.
		m.logger.Error().
			Err(deleteErr).
			Str("nzo_id", job.ID).
			Msg("Could not release the reservation for a refused NZB; accepting and recording it as failed instead")
		v.refusal <- nil
		return false
	}
	if deleteErr != nil {
		m.logger.Warn().Err(deleteErr).Str("nzo_id", job.ID).Msg("Refused NZB left files behind")
	}
	event := m.logger.Info().
		Err(err).
		Str("nzo_id", job.ID).
		Str("name", job.Entry.Name)
	var invalid *usenet.InvalidPayloadError
	if errors.As(err, &invalid) {
		event = event.Str("payload_class", string(invalid.Class)).Str("head", invalid.HeadHex())
	}
	event.Msg("Refused NZB at add time: its payload did not pass the content check")
	v.refusal <- err
	return true
}
