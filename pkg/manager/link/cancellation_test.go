package link

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// twoAccountClient mints through a real account manager with two accounts, so a
// failed first mint has somewhere to fall back to.
type twoAccountClient struct {
	countingClient
	accounts *account.Manager
	onMint   func()
	mints    atomic.Int32
}

func (c *twoAccountClient) GetDownloadLink(ctx context.Context, id string, file *debridTypes.File) (debridTypes.DownloadLink, error) {
	return c.accounts.GetDownloadLink(ctx, id, file, func(context.Context, *account.Account, string, *debridTypes.File) (debridTypes.DownloadLink, error) {
		c.mints.Add(1)
		c.onMint()
		return debridTypes.DownloadLink{}, customerror.HosterUnavailableError
	})
}

// With the ceiling off, the reader's own context governs the work. A reader that
// leaves during the mint must not cost a second account, a provider refresh or a
// re-insertion.
func TestCancelledReadStartsNoFurtherProviderWork(t *testing.T) {
	var repairs atomic.Int32
	client := &twoAccountClient{}
	svc := newLinkService(t, &client.countingClient, func(context.Context, *storage.Entry) error {
		repairs.Add(1)
		return errors.New("must not run")
	}, nil)
	client.accounts = account.NewManager(
		config.Debrid{Name: "provider", DownloadAPIKeys: []string{"one", "two"}}, nil, zerolog.Nop())
	svc.clients.Store("provider", client)
	svc.resolveCeiling = func() time.Duration { return 0 }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client.onMint = cancel

	_, err := svc.GetLink(ctx, linkLifecycleEntry(strings.Repeat("9", 40), "provider", "id-1"), "Movie.mkv")
	if err == nil {
		t.Fatal("GetLink() error = nil")
	}
	if got := client.mints.Load(); got != 1 {
		t.Errorf("mints = %d, want 1; a second account was asked for a link nobody wants", got)
	}
	if got := client.torrentCalls.Load(); got != 0 {
		t.Errorf("provider refreshes = %d, want 0", got)
	}
	if got := repairs.Load(); got != 0 {
		t.Errorf("re-insertions = %d, want 0", got)
	}
}
