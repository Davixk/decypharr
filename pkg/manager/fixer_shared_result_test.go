package manager

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Every caller that joins a repair gets its result. One of them used to take it
// from a one-slot channel while the rest waited out a five-minute timeout.
func TestConcurrentRepairsShareOneResult(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		m := newProviderLifecycleManager(t)
		hash := strings.Repeat("b", 39) + "4"
		persistLifecycleEntry(t, m, lifecycleEntry(hash, "target", "target-old"))

		release := make(chan struct{})
		client := &lifecycleDebridClient{name: "target"}
		client.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			<-release
			return completedRemote(hash, "target", "target-new"), nil
		}
		client.check = func(remote *debridTypes.Torrent) (*debridTypes.Torrent, error) { return remote, nil }
		m.clients.Store("target", client)
		m.fixer.providerOrder = []string{"target"}

		type outcome struct {
			result *FixResult
			err    error
		}
		const callers = 6
		outcomes := make(chan outcome, callers)
		for range callers {
			snapshot, err := m.storage.Get(hash)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				result, err := m.fixer.FixTorrent(context.Background(), snapshot)
				outcomes <- outcome{result, err}
			}()
		}
		time.Sleep(time.Second) // bubble time: every caller has joined by now
		released := time.Now()
		close(release)

		for i := range callers {
			got := <-outcomes
			if got.err != nil || got.result == nil || !got.result.Success || got.result.NewDebrid != "target" {
				t.Errorf("caller %d = (%+v, %v), want the shared success", i, got.result, got.err)
			}
		}
		if waited := time.Since(released); waited > time.Minute {
			t.Errorf("the last caller waited %s after the repair finished", waited)
		}
	})
}

// A repair that panics leaves no result. Its waiters must get an error: a nil
// result with a nil error would crash the caller that reads it.
func TestRepairThatPanicsReturnsAnErrorToItsWaiters(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		m := newProviderLifecycleManager(t)
		hash := strings.Repeat("b", 39) + "5"
		snapshot := persistLifecycleEntry(t, m, lifecycleEntry(hash, "target", "target-old"))

		release := make(chan struct{})
		client := &lifecycleDebridClient{name: "target"}
		client.submit = func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
			<-release
			panic("provider client bug")
		}
		m.clients.Store("target", client)
		m.fixer.providerOrder = []string{"target"}

		go func() {
			defer func() { _ = recover() }()
			_, _ = m.fixer.FixTorrent(context.Background(), snapshot)
		}()
		synctest.Wait()

		waiter := make(chan error, 1)
		go func() {
			result, err := m.fixer.FixTorrent(context.Background(), snapshot)
			if result != nil {
				t.Errorf("result = %+v, want none", result)
			}
			waiter <- err
		}()
		synctest.Wait()
		close(release)
		if err := <-waiter; err == nil {
			t.Error("the waiter got no result and no error")
		}
	})
}

// Looking for an in-flight repair and registering a new one must be one step.
// Callers arriving together used to all miss it and each start a repair. Owners
// are counted at their first log line, before the re-insertion mutex would hide
// a second one, and many rounds are raced because the window is short.
func TestConcurrentRepairsHaveOneOwner(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		m := newProviderLifecycleManager(t)
		m.fixer.providerOrder = []string{"target"}
		var owners atomic.Int32
		var release chan struct{}
		m.logger = zerolog.New(io.Discard).Hook(zerolog.HookFunc(func(_ *zerolog.Event, _ zerolog.Level, msg string) {
			if msg == "Attempting re-insertion" {
				owners.Add(1)
				<-release
			}
		}))

		for round := range 1000 {
			hash := fmt.Sprintf("%040x", round+1)
			owners.Store(0)
			release = make(chan struct{})
			start := make(chan struct{})
			for range 8 {
				entry := lifecycleEntry(hash, "target", "target-old")
				go func() {
					<-start
					_, _ = m.fixer.FixTorrent(context.Background(), entry)
				}()
			}
			synctest.Wait()
			close(start)
			synctest.Wait()
			got := owners.Load()
			close(release)
			synctest.Wait()
			if got != 1 {
				t.Fatalf("round %d: %d repairs started for one hash, want 1", round, got)
			}
		}
	})
}

// A repair its owner cancelled says nothing about the entry. The waiters retake
// it, one of them as the new owner, and none inherits the cancellation.
func TestCancelledRepairIsRetakenByOneWaiter(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		f := newCancelledRepairFixture(t)
		snapshot := func() *storage.Entry {
			entry, err := f.m.storage.Get(f.hash)
			if err != nil {
				t.Fatal(err)
			}
			return entry
		}

		owner, cancelOwner := context.WithCancel(context.Background())
		ownerErr := make(chan error, 1)
		entry := snapshot()
		go func() { ownerErr <- f.m.ReinsertEntry(owner, entry) }()
		synctest.Wait()

		const waiters = 6
		errs := make(chan error, waiters)
		for range waiters {
			entry := snapshot()
			go func() { errs <- f.m.ReinsertEntry(context.Background(), entry) }()
		}
		quitter, quit := context.WithCancel(context.Background())
		quitterErr := make(chan error, 1)
		entry = snapshot()
		go func() { quitterErr <- f.m.ReinsertEntry(quitter, entry) }()
		synctest.Wait()

		quit()
		if err := <-quitterErr; !errors.Is(err, context.Canceled) {
			t.Errorf("the waiter that gave up got %v, want its own cancellation", err)
		}
		cancelOwner()
		close(f.release)
		if err := <-ownerErr; !errors.Is(err, context.Canceled) {
			t.Errorf("the cancelled owner got %v, want its own cancellation", err)
		}
		for range waiters {
			if err := <-errs; err != nil {
				t.Errorf("a waiter with a live context got %v, want the repair it retook", err)
			}
		}
		if got := f.submits.Load(); got != 2 {
			t.Errorf("%d magnets submitted, want 2: the cancelled repair and one retake", got)
		}
	})
}

// A stream starts a repair and hangs up while a sweep waits on it. The sweep
// must try its own repair, not count a failure and let PRUNE delete the entry.
func TestSweepRepairsAfterAStreamRepairIsCancelled(t *testing.T) {
	inBubble(t, func(t *testing.T) {
		f := newCancelledRepairFixture(t)
		entry, err := f.m.storage.Get(f.hash)
		if err != nil {
			t.Fatal(err)
		}
		stream, hangUp := context.WithCancel(context.Background())
		go func() { _ = f.m.ReinsertEntry(stream, entry) }()
		synctest.Wait()

		swept := make(chan *storage.RepairRun, 1)
		go func() { swept <- f.sweep(t, context.Background()) }()
		synctest.Wait()
		if got := f.submits.Load(); got != 1 {
			t.Fatalf("%d magnets submitted, want 1: the sweep must be waiting on the stream's repair", got)
		}

		hangUp()
		close(f.release)
		run := <-swept

		f.requireNotFailed(t, run)
		if run.Stats.Reacquired != 1 || f.submits.Load() != 2 {
			t.Errorf("reacquired = %d after %d submits, want the sweep's own repair to succeed", run.Stats.Reacquired, f.submits.Load())
		}
	})
}

// repairPasses are the three ways REPAIR and the destructive steps run together.
var repairPasses = map[string]func(*cancelledRepairFixture, *testing.T, context.Context) *storage.RepairRun{
	"sweep":   (*cancelledRepairFixture).sweep,
	"batch":   (*cancelledRepairFixture).batch,
	"recheck": (*cancelledRepairFixture).recheck,
}

// A pass whose own context ends during REPAIR never got an answer, so it neither
// records a failed repair nor goes on to delete the entry.
func TestPassCancelledDuringRepairDeletesNothing(t *testing.T) {
	for name, pass := range repairPasses {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				f := newCancelledRepairFixture(t)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan *storage.RepairRun, 1)
				go func() { done <- pass(f, t, ctx) }()
				synctest.Wait()
				if got := f.submits.Load(); got != 1 {
					t.Fatalf("%d magnets submitted, want the repair to be in flight", got)
				}
				cancel()
				close(f.release)
				run := <-done

				f.requireNotFailed(t, run)
				f.requireNotAttempted(t, reasonRepairCancelled)
			})
		})
	}
}

// The destructive step itself refuses a cancelled run, whatever REPAIR said.
func TestCancelledRunDoesNotReachDeletion(t *testing.T) {
	f := newCancelledRepairFixture(t)
	h, err := f.m.storage.GetEntryHealth(f.name)
	if err != nil {
		t.Fatal(err)
	}
	run := newRun(t, f.m)
	act := func(ctx context.Context) {
		f.r.actOnDeadEntry(ctx, run, new(sync.Mutex), f.name, h, repairActions{prune: true}, f.r.newDeletionBudget(run.ID))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	act(ctx)
	if run.Stats.Pruned != 0 || !entryExists(t, f.m, f.hash) {
		t.Fatal("a cancelled run deleted the entry")
	}
	act(context.Background())
	if run.Stats.Pruned != 1 {
		t.Fatal("a live run did not delete the same entry, so this test proves nothing")
	}
}

// A pass that stops waiting for someone else's repair does not know how it ends.
// The entry is left alone for this run, and the running repair decides.
func TestPassThatStopsWaitingDeletesNothing(t *testing.T) {
	for name, pass := range repairPasses {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				f := newCancelledRepairFixture(t)
				entry, err := f.m.storage.Get(f.hash)
				if err != nil {
					t.Fatal(err)
				}
				owner := make(chan error, 1)
				go func() { owner <- f.m.ReinsertEntry(context.Background(), entry) }()
				synctest.Wait()

				start := time.Now()
				run := pass(f, t, context.Background())
				if waited := time.Since(start); waited != repairWaitLimit {
					t.Errorf("the pass waited %s, want %s", waited, repairWaitLimit)
				}
				close(f.release)
				<-owner

				f.requireNotFailed(t, run)
				f.requireNotAttempted(t, reasonRepairInProgress)
			})
		})
	}
}

// A repair that skipped a provider answers only for the providers it asked. A
// caller that would ask others waits for it to end and then runs its own.
func TestRepairWithAnotherScopeIsNotInherited(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		ownerSkips, waitSkips []string
		ownerSucceeds         bool
		want                  string // provider the waiter ends up on
		wantAsked             string // every submission, in order
	}{
		{"broad caller, narrow repair failed", []string{"prov"}, nil, false, "prov", "prov2 prov"},
		{"narrow caller, broad repair landed on the skipped provider", nil, []string{"prov"}, true, "prov2", "prov prov2"},
		{"broad caller, narrow repair already fixed the entry", []string{"prov"}, nil, true, "prov2", "prov2"},
		{"same scope", []string{"prov"}, []string{"prov"}, true, "prov2", "prov2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T) {
				f := newCancelledRepairFixture(t)
				var asked []string // MoveTorrent serializes submissions
				for _, name := range []string{"prov", "prov2"} {
					f.m.clients.Store(name, &lifecycleDebridClient{name: name, submit: func(*debridTypes.Torrent) (*debridTypes.Torrent, error) {
						asked = append(asked, name)
						if len(asked) == 1 {
							<-f.release
							if !tc.ownerSucceeds {
								return nil, errors.New("503 from the provider")
							}
						}
						return completedRemote(f.hash, name, name+"-new"), nil
					}})
				}
				snapshot := func() *storage.Entry {
					entry, err := f.m.storage.Get(f.hash)
					if err != nil {
						t.Fatal(err)
					}
					return entry
				}
				ownerEntry, waiterEntry := snapshot(), snapshot()
				owner := make(chan struct{})
				go func() {
					defer close(owner)
					_, _ = f.m.fixer.fixTorrent(context.Background(), ownerEntry, len(tc.ownerSkips) > 0, tc.ownerSkips)
				}()
				synctest.Wait()
				type outcome struct {
					result *FixResult
					err    error
				}
				waiter := make(chan outcome, 1)
				go func() {
					result, err := f.m.fixer.fixTorrent(context.Background(), waiterEntry, len(tc.waitSkips) > 0, tc.waitSkips)
					waiter <- outcome{result, err}
				}()
				synctest.Wait()
				close(f.release)
				<-owner
				got := <-waiter
				if got.err != nil || got.result == nil || !got.result.Success || got.result.NewDebrid != tc.want {
					t.Errorf("the waiter got (%+v, %v), want a repair on %s", got.result, got.err, tc.want)
				}
				if order := strings.Join(asked, " "); order != tc.wantAsked {
					t.Errorf("providers asked: %q, want %q", order, tc.wantAsked)
				}
			})
		})
	}
}

// cancelledRepairFixture is an entry its provider answers dead, seen dead before
// too, so PRUNE deletes it unless REPAIR saves it. The first re-insertion holds
// until release closes and then fails; every later one succeeds.
type cancelledRepairFixture struct {
	m          *Manager
	r          *Repair
	name, hash string
	release    chan struct{}
	submits    atomic.Int32
}

func newCancelledRepairFixture(t *testing.T) *cancelledRepairFixture {
	t.Helper()
	f := &cancelledRepairFixture{m: newActionLifecycleFixture(t, 2), name: "CancelledRepair", hash: "cancelled-repair", release: make(chan struct{})}
	config.Get().Debrids = []config.Debrid{{Name: "prov"}, {Name: "prov2"}}
	f.m.clients = xsync.NewMap[string, debrid.Client]()
	f.m.clients.Store("prov", &fakeDebridClient{
		cfg:      config.Debrid{Name: "prov"},
		recorder: &fallbackCallRecorder{},
		linkErr:  errProviderSaysGone,
		submitFn: func(torrent *debridTypes.Torrent) (*debridTypes.Torrent, error) {
			if f.submits.Add(1) == 1 {
				<-f.release
				return nil, errors.New("503 from the provider")
			}
			time.Sleep(time.Second) // bubble time: every waiter can rejoin before it ends
			torrent.Id, torrent.Debrid = "prov-new", "prov"
			return torrent, nil
		},
		checkFn: func(torrent *debridTypes.Torrent) (*debridTypes.Torrent, error) {
			torrent.Status = debridTypes.TorrentStatusDownloaded
			torrent.Files = map[string]debridTypes.File{
				"file.mkv": {Name: "file.mkv", Id: "f1", Link: "http://dl/file.mkv", Size: 100},
			}
			return torrent, nil
		},
	})
	// Never asked: the first repair is cancelled before its turn comes.
	f.m.clients.Store("prov2", &fakeDebridClient{cfg: config.Debrid{Name: "prov2"}, recorder: &fallbackCallRecorder{}})
	f.m.fixer = NewFixer(f.m)
	f.r = &Repair{manager: f.m, logger: zerolog.Nop(), parentCtx: context.Background()}
	seedBrokenEntry(t, f.m, f.hash, f.name)
	return f
}

// sweep is the scheduled path: probe, then act on what is dead.
func (f *cancelledRepairFixture) sweep(t *testing.T, ctx context.Context) *storage.RepairRun {
	run := newRun(t, f.m)
	candidates := map[string]*candidate{f.name: {name: f.name}}
	if err := f.r.probeAndHealCandidates(ctx, run, candidates, []string{f.name}, newHealCache(), RepairRunOptions{},
		repairActions{repair: true, prune: true}, f.r.newDeletionBudget(run.ID)); err != nil {
		t.Errorf("probeAndHealCandidates: %v", err)
	}
	return run
}

// batch is the FixBroken path: act on stored verdicts without probing.
func (f *cancelledRepairFixture) batch(t *testing.T, ctx context.Context) *storage.RepairRun {
	run := newRun(t, f.m)
	healths, _ := f.r.collectBrokenHealths([]string{f.name}, false)
	f.r.repairBroken(ctx, run, healths, repairActions{repair: true, prune: true}, f.r.newDeletionBudget(run.ID))
	return run
}

// recheck is the single-entry path an operator starts by name.
func (f *cancelledRepairFixture) recheck(t *testing.T, ctx context.Context) *storage.RepairRun {
	if _, err := f.r.RecheckEntry(ctx, f.name, &ManualActions{Repair: true, Prune: true}, false); err != nil {
		t.Errorf("RecheckEntry: %v", err)
	}
	f.r.runWG.Wait()
	return &storage.RepairRun{} // it keeps no run record
}

func (f *cancelledRepairFixture) requireNotAttempted(t *testing.T, reason string) {
	t.Helper()
	h, err := f.m.storage.GetEntryHealth(f.name)
	if err != nil {
		t.Fatal(err)
	}
	if !h.LastRepairAt.IsZero() || h.ActionSkips[componentRepair] != reason {
		t.Errorf("last repair = %v, skip = %q; want no attempt and %q", h.LastRepairAt, h.ActionSkips[componentRepair], reason)
	}
	if got := h.ActionSkips[componentPrune]; got != reason {
		t.Errorf("prune skip = %q, want %q", got, reason)
	}
}

func (f *cancelledRepairFixture) requireNotFailed(t *testing.T, run *storage.RepairRun) {
	t.Helper()
	if run.Stats.RepairFailed != 0 {
		t.Errorf("repair_failed = %d, want 0: nothing failed, the repair was cancelled", run.Stats.RepairFailed)
	}
	if run.Stats.Pruned != 0 || !entryExists(t, f.m, f.hash) {
		t.Errorf("pruned = %d; the entry was deleted on the word of a cancelled repair", run.Stats.Pruned)
	}
	h, err := f.m.storage.GetEntryHealth(f.name)
	if err != nil {
		t.Fatal(err)
	}
	if h.LastRepairError != "" {
		t.Errorf("last_repair_error = %q, want none", h.LastRepairError)
	}
}
