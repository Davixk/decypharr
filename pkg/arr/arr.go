package arr

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	json "github.com/bytedance/sonic"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"golang.org/x/sync/singleflight"
)

// Type is a type of arr
type Type string

type Source string

const (
	SourceAuto   Source = "auto"
	SourceManual Source = "manual"
)

var (
	sharedOnce   sync.Once
	sharedClient *request.Client
)

func getSharedClient() *request.Client {
	sharedOnce.Do(func() {
		sharedClient = request.New(
			request.WithTimeout(0),
			request.WithMaxRetries(5),
		)
	})
	return sharedClient
}

const (
	Sonarr  Type = "sonarr"
	Radarr  Type = "radarr"
	Lidarr  Type = "lidarr"
	Readarr Type = "readarr"
	Others  Type = "others"
)

type Arr struct {
	Name  string `json:"name"`
	Host  string `json:"host"`
	Token string `json:"token"`

	Type              Type   `json:"type"`
	Cleanup           bool   `json:"cleanup"`
	SkipRepair        bool   `json:"skip_repair"`
	DownloadUncached  *bool  `json:"download_uncached"`
	SelectedDebrid    string `json:"selected_debrid,omitempty"` // The debrid service selected for this arr
	FallbackOnFailure bool   `json:"fallback_on_failure,omitempty"`
	Source            Source `json:"source,omitempty"` // The source of the arr, e.g. "auto", "manual". Auto means it was automatically detected from the arr

	cleanupMu           sync.Mutex
	cleanupObservations map[int]cleanupObservation
}

// Options contains behavior flags for an Arr. Keeping policy flags out of the
// positional constructor prevents cleanup and provider fallback from being
// accidentally interchanged as more Arr-scoped policies are added.
type Options struct {
	Cleanup           bool
	SkipRepair        bool
	DownloadUncached  *bool
	SelectedDebrid    string
	FallbackOnFailure bool
	Source            Source
}

// New preserves the original constructor contract for callers that do not
// need the newer Arr-scoped policies.
func New(name, host, token string, skipRepair bool, downloadUncached *bool, selectedDebrid, source string) *Arr {
	return NewWithOptions(name, host, token, Options{
		SkipRepair:       skipRepair,
		DownloadUncached: downloadUncached,
		SelectedDebrid:   selectedDebrid,
		Source:           Source(source),
	})
}

func NewWithOptions(name, host, token string, options Options) *Arr {
	return &Arr{
		Name:                name,
		Host:                host,
		Token:               strings.TrimSpace(token),
		Type:                inferType(host, name),
		Cleanup:             options.Cleanup,
		SkipRepair:          options.SkipRepair,
		DownloadUncached:    options.DownloadUncached,
		SelectedDebrid:      options.SelectedDebrid,
		FallbackOnFailure:   options.FallbackOnFailure,
		Source:              options.Source,
		cleanupObservations: make(map[int]cleanupObservation),
	}
}

// RequestCtx issues an HTTP request bound to ctx. Cancellation of ctx
// cancels the in-flight HTTP call — this is what lets the repair pipeline
// abort long Sonarr enumerations when a user presses Stop.
func (a *Arr) RequestCtx(ctx context.Context, method, endpoint string, payload any, res any) (*http.Response, error) {
	var decode responseDecoder
	if res != nil {
		decode = func(resp *http.Response) error { return request.DecodeJSON(resp, res) }
	}
	return a.requestDecoded(ctx, method, endpoint, payload, decode)
}

// responseDecoder consumes the body of a successful response.
type responseDecoder func(*http.Response) error

// getArray streams a top-level JSON array, visiting one item at a time. Use it
// for library listings, which run to many megabytes.
func getArray[T any](ctx context.Context, a *Arr, endpoint string, visit func(T)) (*http.Response, error) {
	return a.requestDecoded(ctx, http.MethodGet, endpoint, nil, func(resp *http.Response) error {
		return request.DecodeJSONArray(resp, func(item T) error {
			visit(item)
			return nil
		})
	})
}

func (a *Arr) requestDecoded(ctx context.Context, method, endpoint string, payload any, decode responseDecoder) (*http.Response, error) {
	if a.Token == "" || a.Host == "" {
		return nil, fmt.Errorf("arr not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	url, err := utils.JoinURL(a.Host, endpoint)
	if err != nil {
		return nil, err
	}

	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal payload: %w", err)
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", a.Token)

	resp, err := getSharedClient().Do(req)
	if err != nil {
		return nil, err
	}

	// An empty body is accepted and leaves the result untouched.
	if decode != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		defer resp.Body.Close()
		if err := decode(resp); err != nil && !errors.Is(err, io.EOF) {
			return resp, fmt.Errorf("failed to decode response: %w", err)
		}
	}

	return resp, nil
}

// Request is the no-context shim for legacy callers. Prefer RequestCtx for
// any code path that should be cancellable (repair, etc.).
func (a *Arr) Request(method, endpoint string, payload any, res any) (*http.Response, error) {
	return a.RequestCtx(context.Background(), method, endpoint, payload, res)
}

func (a *Arr) Validate() error {
	if a.Token == "" || a.Host == "" {
		return fmt.Errorf("arr not configured")
	}

	if utils.ValidateURL(a.Host) != nil {
		return fmt.Errorf("invalid arr host URL")
	}
	resp, err := a.Request("GET", "/api/v3/health", nil, nil)
	if err != nil {
		return err
	}
	if resp.Body != nil {
		defer resp.Body.Close()
	}
	// If response is not 200 or 404(this is the case for Lidarr, etc), return an error
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("failed to validate arr %s: %s", a.Name, resp.Status)
	}
	return nil
}

type Storage struct {
	arrs   *xsync.Map[string, *Arr]
	logger zerolog.Logger
	sg     singleflight.Group
}

func (s *Storage) Cleanup() {
	s.arrs.Clear()
}

func NewStorage() *Storage {
	s := &Storage{
		logger: logger.New("arr"),
		arrs:   xsync.NewMap[string, *Arr](),
	}
	for _, a := range config.Get().Arrs {
		if a.Host == "" || a.Token == "" || a.Name == "" {
			continue // Skip if host or token is not set
		}
		name := a.Name
		as := NewWithOptions(name, a.Host, a.Token, Options{
			Cleanup:           a.Cleanup,
			SkipRepair:        a.SkipRepair,
			DownloadUncached:  a.DownloadUncached,
			SelectedDebrid:    a.SelectedDebrid,
			FallbackOnFailure: a.FallbackOnFailure,
			Source:            Source(a.Source),
		})
		if utils.ValidateURL(as.Host) != nil {
			continue
		}
		s.arrs.Store(name, as)
	}
	return s
}

func (s *Storage) AddOrUpdate(arr *Arr) {
	if arr.Host == "" || arr.Token == "" || arr.Name == "" {
		return
	}

	// Check the host URL
	if utils.ValidateURL(arr.Host) != nil {
		return
	}
	s.arrs.Store(arr.Name, arr)
}

func (s *Storage) GetOrCreate(name string) *Arr {
	if name == "" {
		name = "uncategorized"
	}
	arr, exists := s.arrs.Load(name)
	if !exists {
		return New(name, "", "", false, nil, "", "manual")
	}
	return arr
}

func (s *Storage) Get(name string) *Arr {
	a, ok := s.arrs.Load(name)
	if !ok {
		return nil
	}
	return a
}

// CredentialCheck names the outcome of MatchCredentials. A refusal is logged
// by this name, so a locked-out arr can be diagnosed without logging secrets.
type CredentialCheck string

const (
	CredentialsMatched       CredentialCheck = "matched"
	CredentialsMissing       CredentialCheck = "no_credentials"
	CredentialsNoSavedArr    CredentialCheck = "no_saved_arr"
	CredentialsHostMismatch  CredentialCheck = "host_mismatch"
	CredentialsTokenMismatch CredentialCheck = "token_mismatch"
	CredentialsNotInConfig   CredentialCheck = "saved_arr_not_in_config"
)

// credentialCheckRank orders refusals from least to most specific, so the most
// telling reason is reported when several arrs are tried.
var credentialCheckRank = map[CredentialCheck]int{
	CredentialsNoSavedArr:    0,
	CredentialsHostMismatch:  1,
	CredentialsTokenMismatch: 2,
	CredentialsNotInConfig:   3,
}

// CredentialMatch is the result of MatchCredentials. Arr is set only when
// Check is CredentialsMatched. HostMatches and TokenMatches describe the
// closest candidate, for logging.
type CredentialMatch struct {
	Arr          *Arr
	Check        CredentialCheck
	HostMatches  bool
	TokenMatches bool
}

// OK reports whether the credentials matched a saved arr.
func (m CredentialMatch) OK() bool {
	return m.Check == CredentialsMatched && m.Arr != nil
}

// MatchCredentials checks host/token (the download client's username and
// password) against SAVED arr credentials, with no network request. It is what
// lets an arr authenticate to the qBittorrent and SABnzbd shims when auth is
// on; reachability of the claimed host proves nothing, since an attacker can
// point it at any server.
//
// With a category, only the arr of that name is considered; an empty category
// (qBittorrent login, and requests that carry none) accepts any saved arr. An
// arr learned through the shim (source "auto") counts only if config.json also
// holds it with the same name, host and token. The host compare ignores
// surrounding whitespace and trailing slashes; the token compare is constant
// time.
func (s *Storage) MatchCredentials(category, host, token string) CredentialMatch {
	if host == "" || token == "" {
		return CredentialMatch{Check: CredentialsMissing}
	}
	var candidates []*Arr
	if category != "" {
		if a := s.Get(category); a != nil {
			candidates = []*Arr{a}
		}
	} else {
		candidates = s.GetAll()
	}

	best := CredentialMatch{Check: CredentialsNoSavedArr}
	for _, a := range candidates {
		hostOK := sameArrHost(host, a.Host)
		tokenOK := tokensEqual(token, a.Token)
		check := CredentialsMatched
		switch {
		case !hostOK:
			check = CredentialsHostMismatch
		case !tokenOK:
			check = CredentialsTokenMismatch
		case a.Source == SourceAuto && !savedInConfig(a.Name, host, token):
			check = CredentialsNotInConfig
		}
		if check == CredentialsMatched {
			return CredentialMatch{Arr: a, Check: check, HostMatches: true, TokenMatches: true}
		}
		if credentialCheckRank[check] > credentialCheckRank[best.Check] {
			best = CredentialMatch{Check: check, HostMatches: hostOK, TokenMatches: tokenOK}
		}
	}
	return best
}

// savedInConfig reports whether config.json holds an arr with this name, host
// and token.
func savedInConfig(name, host, token string) bool {
	for _, configured := range config.Get().Arrs {
		if configured.Name == name && sameArrHost(configured.Host, host) &&
			tokensEqual(token, strings.TrimSpace(configured.Token)) {
			return true
		}
	}
	return false
}

func sameArrHost(a, b string) bool {
	return strings.TrimRight(strings.TrimSpace(a), "/") == strings.TrimRight(strings.TrimSpace(b), "/")
}

func tokensEqual(supplied, saved string) bool {
	return saved != "" && subtle.ConstantTimeCompare([]byte(supplied), []byte(saved)) == 1
}

// WithCredentials returns a copy of a with host and token replaced, keeping
// every arr-scoped policy. The stored arr is never mutated in place: other
// goroutines read it, and a request must not rewrite it before it is trusted.
func (a *Arr) WithCredentials(host, token string) *Arr {
	return NewWithOptions(a.Name, host, token, Options{
		Cleanup:           a.Cleanup,
		SkipRepair:        a.SkipRepair,
		DownloadUncached:  a.DownloadUncached,
		SelectedDebrid:    a.SelectedDebrid,
		FallbackOnFailure: a.FallbackOnFailure,
		Source:            a.Source,
	})
}

// ResolveCategory returns the stored arr for category or, when none is stored,
// an unsaved placeholder (source "auto", no credentials) that inherits every
// arr-scoped policy from a config entry of the same name.
func (s *Storage) ResolveCategory(category string) *Arr {
	if a := s.Get(category); a != nil {
		return a
	}
	options := Options{Source: SourceAuto}
	for _, cfgArr := range config.Get().Arrs {
		if cfgArr.Name == category {
			options.Cleanup = cfgArr.Cleanup
			options.SkipRepair = cfgArr.SkipRepair
			options.DownloadUncached = cfgArr.DownloadUncached
			options.SelectedDebrid = cfgArr.SelectedDebrid
			options.FallbackOnFailure = cfgArr.FallbackOnFailure
			break
		}
	}
	return NewWithOptions(category, "", "", options)
}

// AuthenticateClient decides whether a qBittorrent or SABnzbd shim request may
// proceed, and returns the arr it acts for. shim and remote only label the
// refusal log line.
//
// With auth on, the request passes on the decypharr username and password, the
// decypharr API token as the password, or a saved arr's host and token as the
// username and password (MatchCredentials). Nothing is probed over the network
// and no stored arr is rewritten.
//
// With auth off, an arr learned through the shim (source "auto") still picks up
// a new host and token from the request once that host answers its health
// probe; an empty-credential poll never touches it, and one with credentials
// that fail the probe acts for the stored arr unchanged.
func AuthenticateClient(s *Storage, refusals *logger.RateLimitedLogger, shim, remote, category, username, password string) (*Arr, error) {
	resolved := s.ResolveCategory(category)
	if !config.Get().UseAuth {
		return s.discover(resolved, username, password), nil
	}
	if config.VerifyAuth(username, password) || config.VerifyToken(password) {
		return resolved, nil
	}
	match := s.MatchCredentials(category, username, password)
	if match.OK() {
		if category == "" {
			// Nothing to resolve: act for the client under its own credentials,
			// as the shims always have for category-less requests.
			return NewWithOptions("", username, password, Options{Source: SourceAuto}), nil
		}
		return match.Arr, nil
	}
	if refusals != nil {
		// One line per refusal, rate-limited per shim and category. Secrets are
		// never logged, only whether each part matched.
		refusals.Rate(shim+"|auth_refused|"+category).Warn().
			Str("shim", shim).
			Str("category", category).
			Str("check", string(match.Check)).
			Bool("decypharr_credentials_match", false).
			Bool("username_present", username != "").
			Bool("password_present", password != "").
			Bool("host_matches", match.HostMatches).
			Bool("token_matches", match.TokenMatches).
			Str("remote", remote).
			Msg("shim authentication refused")
	}
	return nil, fmt.Errorf("unauthorized: invalid credentials")
}

// discover is the auth-off path of AuthenticateClient.
func (s *Storage) discover(resolved *Arr, host, token string) *Arr {
	token = strings.TrimSpace(token)
	if host == "" || token == "" || resolved.Source != SourceAuto {
		return resolved
	}
	if resolved.Host == host && resolved.Token == token {
		return resolved
	}
	candidate := resolved.WithCredentials(host, token)
	if candidate.Validate() == nil {
		s.AddOrUpdate(candidate)
		return candidate
	}
	if resolved.Host != "" && resolved.Token != "" {
		// The request named credentials no arr answers to: act for the arr we
		// already know, not for the one it claimed to be.
		return resolved
	}
	return candidate
}

func (s *Storage) GetAll() []*Arr {
	arrs := make([]*Arr, 0, s.arrs.Size())
	s.arrs.Range(func(key string, value *Arr) bool {
		arrs = append(arrs, value)
		return true
	})
	return arrs
}

func (s *Storage) SyncToConfig() []config.Arr {
	cfg := config.Get()
	arrConfigs := make(map[string]config.Arr)
	for _, a := range cfg.Arrs {
		if a.Host == "" || a.Token == "" {
			continue // Skip empty arrs
		}
		arrConfigs[a.Name] = a
	}

	s.arrs.Range(func(name string, arr *Arr) bool {
		exists, ok := arrConfigs[name]
		if ok {
			// Update existing arr config
			// Check if the host URL is valid
			if utils.ValidateURL(arr.Host) == nil {
				exists.Host = arr.Host
			}
			exists.Token = cmp.Or(exists.Token, arr.Token)
			exists.Cleanup = arr.Cleanup
			exists.SkipRepair = arr.SkipRepair
			exists.DownloadUncached = arr.DownloadUncached
			exists.SelectedDebrid = arr.SelectedDebrid
			exists.FallbackOnFailure = arr.FallbackOnFailure
			arrConfigs[name] = exists
		} else {
			// AddOrUpdate new arr config
			arrConfigs[name] = config.Arr{
				Name:              arr.Name,
				Host:              arr.Host,
				Token:             arr.Token,
				Cleanup:           arr.Cleanup,
				SkipRepair:        arr.SkipRepair,
				DownloadUncached:  arr.DownloadUncached,
				SelectedDebrid:    arr.SelectedDebrid,
				FallbackOnFailure: arr.FallbackOnFailure,
				Source:            string(arr.Source),
			}
		}
		return true
	})
	// Convert map to slice
	arrs := make([]config.Arr, 0, len(arrConfigs))
	for _, a := range arrConfigs {
		arrs = append(arrs, a)
	}
	return arrs
}

func (s *Storage) SyncFromConfig(arrs []config.Arr) {
	desired := xsync.NewMap[string, *Arr]()
	for _, a := range arrs {
		desired.Store(a.Name, NewWithOptions(a.Name, a.Host, a.Token, Options{
			Cleanup:           a.Cleanup,
			SkipRepair:        a.SkipRepair,
			DownloadUncached:  a.DownloadUncached,
			SelectedDebrid:    a.SelectedDebrid,
			FallbackOnFailure: a.FallbackOnFailure,
			Source:            Source(a.Source),
		}))
	}

	// Preserve auto-detected Arrs that are not represented in config. A
	// removed manual/configured Arr must disappear immediately, especially
	// when it had destructive queue cleanup enabled.
	s.arrs.Range(func(name string, arr *Arr) bool {
		if ac, ok := desired.Load(name); ok {
			// Update existing arr with new config values.
			// Only preserve the resolved host from memory if the new host is invalid.
			if utils.ValidateURL(ac.Host) != nil {
				ac.Host = arr.Host
			}
			ac.Token = cmp.Or(ac.Token, arr.Token)
			desired.Store(name, ac)
		} else if arr.Source == SourceAuto {
			desired.Store(name, arr)
		}
		return true
	})

	// Mutate the concurrent map in place instead of replacing its pointer
	// while Monitor/Get may be using it.
	s.arrs.Range(func(name string, _ *Arr) bool {
		if _, ok := desired.Load(name); !ok {
			s.arrs.Delete(name)
		}
		return true
	})
	desired.Range(func(name string, arr *Arr) bool {
		s.arrs.Store(name, arr)
		return true
	})
}

func (s *Storage) Monitor() {
	wg := sync.WaitGroup{}
	s.arrs.Range(func(name string, arr *Arr) bool {
		if !arr.Cleanup {
			return true
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err, _ := s.sg.Do(fmt.Sprintf("cleanup_%s", arr.Name), func() (any, error) {
				return nil, arr.CleanupQueue()
			})
			if err != nil {
				s.logger.Error().Err(err).Msgf("Failed to cleanup arr %s", arr.Name)
			}
		}()
		return true
	})
	wg.Wait()
}

func (a *Arr) Refresh() error {
	payload := struct {
		Name string `json:"name"`
	}{
		Name: "RefreshMonitoredDownloads",
	}

	resp, err := a.Request(http.MethodPost, "api/v3/command", payload, nil)
	if err != nil {
		return err
	}
	if resp.Body != nil {
		defer resp.Body.Close()
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("failed to refresh monitored downloads: %s", resp.Status)
	}
	return nil
}

func inferType(host, name string) Type {
	switch {
	case strings.Contains(host, "sonarr") || strings.Contains(name, "sonarr"):
		return Sonarr
	case strings.Contains(host, "radarr") || strings.Contains(name, "radarr"):
		return Radarr
	case strings.Contains(host, "lidarr") || strings.Contains(name, "lidarr"):
		return Lidarr
	case strings.Contains(host, "readarr") || strings.Contains(name, "readarr"):
		return Readarr
	default:
		return Others
	}
}
