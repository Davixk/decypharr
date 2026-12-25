package account

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sourcegraph/conc/pool"
	"go.uber.org/ratelimit"
)

type LinkFetcher func(ctx context.Context, account *Account, id string, file *types.File) (types.DownloadLink, error)
type LinkDeleter func(account *Account, dl types.DownloadLink) error
type LinksFetcher func(account *Account) ([]types.DownloadLink, error)
type SyncFunc func(account *Account) error

type Manager struct {
	debrid              string
	current             atomic.Pointer[Account]
	accounts            *xsync.Map[string, *Account]
	throttles           *xsync.Map[string, *request.Throttle]
	logger              zerolog.Logger
	lastNoActiveWarning atomic.Int64
}

const noActiveWarningInterval = time.Minute

func NewManager(debridConf config.Debrid, downloadRL ratelimit.Limiter, logger zerolog.Logger) *Manager {
	m := &Manager{
		debrid:    debridConf.Name,
		accounts:  xsync.NewMap[string, *Account](),
		throttles: xsync.NewMap[string, *request.Throttle](),
		logger:    logger,
	}
	cfg := config.Get()

	retryableStatus := []int{http.StatusTooManyRequests, http.StatusBadGateway, 447}
	if debridConf.Provider == "alldebrid" {
		// AllDebrid answers a rate limit with 503 as well as 429. Only for
		// AllDebrid: RealDebrid sends real link verdicts (hoster unavailable,
		// traffic exceeded) as 503, and retrying those to exhaustion would
		// replace the typed error with an untyped give-up.
		retryableStatus = append(retryableStatus, http.StatusServiceUnavailable)
	}

	var firstAccount *Account
	for idx, token := range debridConf.DownloadAPIKeys {
		if token == "" {
			continue
		}
		headers := map[string]string{
			"Authorization": fmt.Sprintf("Bearer %s", token),
		}

		// Create request client with equivalent options
		opts := []request.ClientOption{
			request.WithRateLimiter(downloadRL),
			request.WithThrottle(m.Throttle(token)),
			request.WithHeaders(headers),
			request.WithMaxRetries(cfg.Retries),
			request.WithRetryableStatus(retryableStatus...),
		}
		if debridConf.Proxy != "" {
			opts = append(opts, request.WithProxy(debridConf.Proxy))
		}

		account := &Account{
			Debrid:     debridConf.Name,
			Token:      token,
			Index:      idx,
			links:      xsync.NewMap[string, types.DownloadLink](),
			httpClient: request.New(opts...),
		}
		m.accounts.Store(token, account)
		if firstAccount == nil {
			firstAccount = account
		}
	}
	m.current.Store(firstAccount)
	return m
}

// Throttle returns the cooldowns of token. Providers count limits per key, so
// every client that uses the same token must share it.
func (m *Manager) Throttle(token string) *request.Throttle {
	throttle, _ := m.throttles.LoadOrStore(token, new(request.Throttle))
	return throttle
}

func (m *Manager) Active() []*Account {
	activeAccounts := make([]*Account, 0)
	m.accounts.Range(func(key string, acc *Account) bool {
		if !acc.Disabled.Load() {
			activeAccounts = append(activeAccounts, acc)
		}
		return true
	})

	slices.SortFunc(activeAccounts, func(i, j *Account) int {
		return i.Index - j.Index
	})
	return activeAccounts
}

func (m *Manager) All() []*Account {
	allAccounts := make([]*Account, 0)
	m.accounts.Range(func(key string, acc *Account) bool {
		allAccounts = append(allAccounts, acc)
		return true
	})

	slices.SortFunc(allAccounts, func(i, j *Account) int {
		return i.Index - j.Index
	})
	return allAccounts
}

func (m *Manager) Current() *Account {
	// Fast path - most common case
	current := m.current.Load()
	if current != nil && !current.Disabled.Load() {
		return current
	}

	// Slow path - find new current account
	activeAccounts := m.Active()
	if len(activeAccounts) == 0 {
		// No active accounts left, try to use disabled ones
		m.warnNoActiveAccounts("No active accounts available, all accounts are disabled, falling back to disabled accounts")
		allAccounts := m.All()
		if len(allAccounts) == 0 {
			m.logger.Error().Str("debrid", m.debrid).Msg("Cannot set current account, no accounts available")
			m.current.Store(nil)
			return nil
		}
		m.current.Store(allAccounts[0])
		return allAccounts[0]
	}

	newCurrent := activeAccounts[0]
	m.current.Store(newCurrent)
	return newCurrent
}

func (m *Manager) Disable(account *Account) {
	if account == nil {
		return
	}

	account.MarkDisabled()

	// If the disabled account is currently in use, refresh the current account to switch to a new active one
	activeAccounts := m.Active()
	if len(activeAccounts) == 0 {
		m.warnNoActiveAccounts("No active accounts available after disabling, all accounts are disabled, falling back to disabled accounts")
		allAccounts := m.All()
		if len(allAccounts) == 0 {
			m.logger.Error().Str("debrid", m.debrid).Msg("Cannot set current account, no accounts available")
			m.current.Store(nil)
			return
		}
		m.current.Store(allAccounts[0])
		return
	}
	// Set current to first active account
	m.current.Store(activeAccounts[0])
}

func (m *Manager) Reset() {
	m.accounts.Range(func(key string, acc *Account) bool {
		acc.Reset()
		return true
	})

	// Set current to first active account
	activeAccounts := m.Active()
	if len(activeAccounts) > 0 {
		m.current.Store(activeAccounts[0])
		m.lastNoActiveWarning.Store(0)
	} else {
		m.current.Store(nil)
	}
}

func (m *Manager) warnNoActiveAccounts(message string) {
	now := utils.Now().UnixNano()
	lastWarning := m.lastNoActiveWarning.Load()
	if lastWarning != 0 && time.Duration(now-lastWarning) < noActiveWarningInterval {
		return
	}
	if !m.lastNoActiveWarning.CompareAndSwap(lastWarning, now) {
		return
	}
	m.logger.Warn().Str("debrid", m.debrid).Msg(message)
}

func (m *Manager) GetAccount(token string) (*Account, error) {
	if token == "" {
		return nil, fmt.Errorf("token cannot be empty")
	}
	acc, ok := m.accounts.Load(token)
	if !ok {
		return nil, fmt.Errorf("account not found for token")
	}
	return acc, nil
}

// GetDownloadLink resolves a download link for file, falling back to the other
// active accounts when the current one fails.
//
// When every account fails the error from the CURRENT account is returned
// unwrapped, so its type survives the account-manager layer and callers can
// still route on it (errors.Is(err, customerror.HosterUnavailableError),
// customerror.TrafficExceededError, types.EmptyDownloadLinkError, ...).
// Failures from the fallback accounts are logged, not returned: reporting a
// secondary account's incidental error instead of the primary verdict would
// make the failure class unpredictable for callers.
//
// This function previously swallowed the error and returned (dl, nil)
// unconditionally, which collapsed every distinct failure mode — hoster gone,
// rate limited, auth failure, traffic exhausted — into the single
// indistinguishable symptom "empty download link".
//
// Once ctx is done no further account mints (Account.GetDownloadLink refuses):
// nobody is waiting for the link, and each attempt spends that account's budget.
func (m *Manager) GetDownloadLink(ctx context.Context, id string, file *types.File, fetcher LinkFetcher) (types.DownloadLink, error) {
	current := m.Current()
	if current == nil {
		return types.DownloadLink{}, fmt.Errorf("no active account for debrid %s", m.debrid)
	}
	dl, err := current.GetDownloadLink(ctx, id, file, fetcher)
	if err == nil {
		return dl, nil
	}

	// Current account failed; try the remaining active accounts before giving up.
	for _, acc := range m.Active() {
		if acc.Token == current.Token {
			continue
		}
		fallbackLink, fallbackErr := acc.GetDownloadLink(ctx, id, file, fetcher)
		if fallbackErr == nil {
			// Successfully got link from another account. Just return it, no need to switch current account
			return fallbackLink, nil
		}
		m.logger.Debug().
			Err(fallbackErr).
			Str("debrid", m.debrid).
			Str("account_token", utils.Mask(acc.Token)).
			Msg("Fallback account failed to resolve download link")
	}

	// Fallback exhausted. Surface the primary failure with its type intact.
	return dl, err
}

func (m *Manager) StoreDownloadLink(downloadLink types.DownloadLink) {
	if downloadLink.Link == "" || downloadLink.Token == "" {
		return
	}
	account, err := m.GetAccount(downloadLink.Token)
	if err != nil || account == nil {
		return
	}
	account.storeLink(downloadLink)
}

// DeleteDownloadLink forgets a minted download link locally and asks the
// provider to delete it.
//
// The LOCAL forget does not depend on the link's Token. Several providers stamp
// minted links with the main API key rather than the download key of the
// account that minted them, and a fallback account may hold the cached copy, so
// a token lookup alone could leave a URL the CDN already refused in the cache,
// served again on the next read. Every account drops its copy if it holds that
// exact URL. The provider-side delete still needs the owning account, and is
// skipped (with an error) when the token names none.
func (m *Manager) DeleteDownloadLink(downloadLink types.DownloadLink, deleter LinkDeleter) error {
	if downloadLink.Link == "" {
		return fmt.Errorf("invalid download link")
	}
	m.accounts.Range(func(_ string, acc *Account) bool {
		acc.forgetLink(downloadLink)
		return true
	})
	if downloadLink.Token == "" {
		return fmt.Errorf("download link has no account token; provider-side delete skipped")
	}
	account, err := m.GetAccount(downloadLink.Token)
	if err != nil || account == nil {
		return fmt.Errorf("account not found for download link; provider-side delete skipped")
	}
	if deleter != nil {
		return deleter(account, downloadLink)
	}
	return nil
}

func (m *Manager) Stats() []map[string]any {
	stats := make([]map[string]any, 0)

	for _, acc := range m.All() {
		maskedToken := utils.Mask(acc.Token)
		accountDetail := map[string]any{
			"in_use":       acc.Equals(m.Current()),
			"order":        acc.Index,
			"disabled":     acc.Disabled.Load(),
			"token_masked": maskedToken,
			"username":     acc.Username,
			"traffic_used": acc.TrafficUsed.Load(),
			"expiration":   acc.Expiration,
			"links_count":  acc.DownloadLinksCount(),
			"debrid":       acc.Debrid,
		}
		stats = append(stats, accountDetail)
	}
	return stats
}

func (m *Manager) RefreshLinks(fetcher LinksFetcher) error {
	wgPool := pool.New().WithMaxGoroutines(max(1, m.accounts.Size())).WithErrors()
	m.accounts.Range(func(key string, acc *Account) bool {
		wgPool.Go(func() error {
			links, err := fetcher(acc)
			if err != nil {
				m.logger.Error().Err(err).Str("debrid", m.debrid).Str("account_token", utils.Mask(acc.Token)).Msg("Failed to fetch download links for account")
				return err
			}
			for _, dl := range links {
				acc.storeLink(dl)
			}
			return nil
		})
		return true
	})
	return wgPool.Wait()
}

func (m *Manager) Sync(syncer SyncFunc) {
	workers := m.accounts.Size()
	if workers == 0 {
		return
	}
	wgPool := pool.New().WithMaxGoroutines(workers)
	m.accounts.Range(func(key string, acc *Account) bool {
		wgPool.Go(func() {
			if err := syncer(acc); err != nil {
				m.logger.Error().Err(err).Str("debrid", m.debrid).Str("account_token", utils.Mask(acc.Token)).Msg("Failed to sync account")
				return
			}
			// Check if account has expired
			if !acc.Expiration.IsZero() && utils.Now().After(acc.Expiration) {
				m.logger.Warn().Str("debrid", m.debrid).Str("account_token", utils.Mask(acc.Token)).Msg("Account has expired, disabling")
				m.Disable(acc)
				m.UpdateAccount(acc)
				return
			}
			if acc.Disabled.Load() {
				acc.Reset()
				m.lastNoActiveWarning.Store(0)
				m.logger.Info().Str("debrid", m.debrid).Str("account_token", utils.Mask(acc.Token)).Msg("Re-enabled account after successful sync")
			}
			m.UpdateAccount(acc)
		})
		return true
	})
	wgPool.Wait()
}

func (m *Manager) UpdateAccount(updatedAccount *Account) {
	if updatedAccount == nil {
		return
	}
	if updatedAccount.Token == "" {
		return
	}
	m.accounts.Store(updatedAccount.Token, updatedAccount)
}
