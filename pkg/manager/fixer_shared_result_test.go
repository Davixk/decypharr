package manager

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// Every caller that joins a repair gets its result. One of them used to take it
// from a one-slot channel while the rest waited out a five-minute timeout.
func TestConcurrentRepairsShareOneResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
				result, err := m.fixer.FixTorrent(context.Background(), snapshot, false)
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
	synctest.Test(t, func(t *testing.T) {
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
			_, _ = m.fixer.FixTorrent(context.Background(), snapshot, false)
		}()
		synctest.Wait()

		waiter := make(chan error, 1)
		go func() {
			result, err := m.fixer.FixTorrent(context.Background(), snapshot, false)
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
	synctest.Test(t, func(t *testing.T) {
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
					_, _ = m.fixer.FixTorrent(context.Background(), entry, false)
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
