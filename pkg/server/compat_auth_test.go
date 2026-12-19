package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/server/qbit"
	"github.com/sirrobot01/decypharr/pkg/server/sabnzbd"
)

// healthServer answers the arr health probe with 200 and counts every request,
// so a test can prove authentication never contacted it.
func healthServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"appName":"Sonarr"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

type compatFixture struct {
	mgr          *manager.Manager
	sonarrHost   string
	attackerHost string
	sonarrHits   *atomic.Int64
	attackerHits *atomic.Int64
}

// newCompatFixture mirrors production: use_auth on, and the arrs saved in
// config.json with category == arr name. "sonarr" has source "auto" (how an
// arr learned through the shim is persisted), "radarr" is manual, and
// "lidarr" is saved with policy but no token, so it never enters the runtime
// registry.
func newCompatFixture(t *testing.T) *compatFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	if err := cfg.SetCredentials("admin", "admin-password"); err != nil {
		t.Fatal(err)
	}
	auth := cfg.GetAuth()
	auth.APIToken = "server-token"
	if err := cfg.SaveAuth(auth); err != nil {
		t.Fatal(err)
	}

	sonarr, sonarrHits := healthServer(t)
	attacker, attackerHits := healthServer(t)
	yes := true
	cfg.Arrs = []config.Arr{
		{Name: "sonarr", Host: sonarr.URL, Token: "sonarr-token", Source: "auto",
			SelectedDebrid: "realdebrid", FallbackOnFailure: true, DownloadUncached: &yes, SkipRepair: true, Cleanup: true},
		{Name: "radarr", Host: "http://radarr.invalid:7878", Token: "radarr-token", Source: "manual"},
		{Name: "lidarr", SelectedDebrid: "alldebrid", FallbackOnFailure: true, DownloadUncached: &yes, SkipRepair: true, Cleanup: true},
	}
	mgr := manager.New()
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	return &compatFixture{mgr: mgr, sonarrHost: sonarr.URL, attackerHost: attacker.URL,
		sonarrHits: sonarrHits, attackerHits: attackerHits}
}

func (f *compatFixture) assertSonarrIntact(t *testing.T) {
	t.Helper()
	stored := f.mgr.Arr().Get("sonarr")
	if stored == nil {
		t.Fatal("stored sonarr arr disappeared")
	}
	if stored.Host != f.sonarrHost || stored.Token != "sonarr-token" {
		t.Fatalf("stored sonarr rewritten: host=%q token=%q", stored.Host, stored.Token)
	}
}

type shimCall struct {
	name, category, username, password string
	want                               int
}

func shimRequest(protocol, category, username, password string) *http.Request {
	query := url.Values{}
	if category != "" {
		query.Set("category", category)
	}
	if protocol == "sabnzbd" {
		query.Set("mode", "version")
		query.Set("apikey", "sab-placeholder-key")
		query.Set("ma_username", username)
		query.Set("ma_password", password)
		return httptest.NewRequest(http.MethodGet, "/api/?"+query.Encode(), nil)
	}
	req := httptest.NewRequest(http.MethodGet, "/torrents/categories?"+query.Encode(), nil)
	if username != "" || password != "" {
		req.SetBasicAuth(username, password)
	}
	return req
}

// TestShimRefusesAttackerHost is the guard for the shim takeover: with auth
// on, a username pointing at any server that answers /api/v3/health used to
// authenticate, and the stored arr was then rewritten to that host and token.
func TestShimRefusesAttackerHost(t *testing.T) {
	for _, protocol := range []string{"qbit", "sabnzbd"} {
		t.Run(protocol, func(t *testing.T) {
			f := newCompatFixture(t)
			handler := qbit.New(f.mgr).Routes()
			if protocol == "sabnzbd" {
				handler = sabnzbd.New(f.mgr).Routes()
			}
			for _, tc := range []shimCall{
				{"attacker host for a saved arr", "sonarr", f.attackerHost, "attacker-token", http.StatusUnauthorized},
				{"attacker host with the saved token", "sonarr", f.attackerHost, "sonarr-token", http.StatusUnauthorized},
				{"attacker host, unsaved category", "newcat", f.attackerHost, "attacker-token", http.StatusUnauthorized},
				{"attacker host, no category", "", f.attackerHost, "attacker-token", http.StatusUnauthorized},
				{"saved host, wrong token", "sonarr", f.sonarrHost, "wrong", http.StatusUnauthorized},
				{"saved credentials, other category", "radarr", f.sonarrHost, "sonarr-token", http.StatusUnauthorized},
				{"no credentials", "sonarr", "", "", http.StatusUnauthorized},
				{"decypharr password as arr token", "sonarr", f.sonarrHost, "admin-password", http.StatusUnauthorized},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, shimRequest(protocol, tc.category, tc.username, tc.password))
					if rec.Code != tc.want {
						t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
					}
				})
			}
			if got := f.attackerHits.Load(); got != 0 {
				t.Fatalf("authentication sent %d requests to the attacker host", got)
			}
			if got := f.sonarrHits.Load(); got != 0 {
				t.Fatalf("authentication probed the saved arr %d times", got)
			}
			f.assertSonarrIntact(t)
			if a := f.mgr.Arr().Get("newcat"); a != nil {
				t.Fatalf("a refused request registered an arr: %+v", a)
			}
		})
	}
}

// TestShimAcceptsSavedArrsAndDecypharrCredentials pins the ways in that must
// keep working: a configured arr with its saved host and token (production),
// the decypharr login, and the decypharr API token.
func TestShimAcceptsSavedArrsAndDecypharrCredentials(t *testing.T) {
	for _, protocol := range []string{"qbit", "sabnzbd"} {
		t.Run(protocol, func(t *testing.T) {
			f := newCompatFixture(t)
			handler := qbit.New(f.mgr).Routes()
			if protocol == "sabnzbd" {
				handler = sabnzbd.New(f.mgr).Routes()
			}
			for _, tc := range []shimCall{
				{"saved auto arr", "sonarr", f.sonarrHost, "sonarr-token", http.StatusOK},
				{"saved auto arr, trailing slash", "sonarr", f.sonarrHost + "/", "sonarr-token", http.StatusOK},
				{"saved auto arr, no category", "", f.sonarrHost, "sonarr-token", http.StatusOK},
				{"saved manual arr", "radarr", "http://radarr.invalid:7878", "radarr-token", http.StatusOK},
				{"decypharr login", "sonarr", "admin", "admin-password", http.StatusOK},
				{"decypharr API token", "newcat", "anything", "server-token", http.StatusOK},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, shimRequest(protocol, tc.category, tc.username, tc.password))
					if rec.Code != tc.want {
						t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
					}
				})
			}
			if got := f.sonarrHits.Load(); got != 0 {
				t.Fatalf("authentication probed the arr %d times", got)
			}
			f.assertSonarrIntact(t)
		})
	}
}

// An arr learned through the shim while auth was off lives only in memory.
// It must not authenticate until it is saved in config.json.
func TestShimRefusesUnsavedDiscoveredArr(t *testing.T) {
	f := newCompatFixture(t)
	f.mgr.Arr().AddOrUpdate(arr.NewWithOptions("readarr", "http://readarr.invalid", "readarr-token",
		arr.Options{Source: arr.SourceAuto}))
	handler := qbit.New(f.mgr).Routes()
	for _, category := range []string{"readarr", ""} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, shimRequest("qbit", category, "http://readarr.invalid", "readarr-token"))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("category %q: unsaved discovered arr status = %d, want 401", category, rec.Code)
		}
	}
	match := f.mgr.Arr().MatchCredentials("readarr", "http://readarr.invalid", "readarr-token")
	if match.Check != arr.CredentialsNotInConfig {
		t.Fatalf("check = %q, want %q", match.Check, arr.CredentialsNotInConfig)
	}
}

// The resolved arr must carry the arr-scoped policy saved in config.json,
// whichever credential authenticated the request.
func TestShimInheritsArrPolicy(t *testing.T) {
	f := newCompatFixture(t)
	check := func(t *testing.T, a *arr.Arr, debrid string) {
		t.Helper()
		if a == nil {
			t.Fatal("no arr resolved")
		}
		if a.SelectedDebrid != debrid || !a.FallbackOnFailure || a.DownloadUncached == nil ||
			!*a.DownloadUncached || !a.SkipRepair || !a.Cleanup {
			t.Fatalf("policy not inherited: selected_debrid=%q fallback=%v uncached=%v skip_repair=%v cleanup=%v",
				a.SelectedDebrid, a.FallbackOnFailure, a.DownloadUncached, a.SkipRepair, a.Cleanup)
		}
	}
	t.Run("saved arr credentials", func(t *testing.T) {
		a, err := arr.AuthenticateClient(f.mgr.Arr(), nil, "qbit", "test", "sonarr", f.sonarrHost, "sonarr-token")
		if err != nil {
			t.Fatal(err)
		}
		check(t, a, "realdebrid")
		if a.Host != f.sonarrHost || a.Token != "sonarr-token" {
			t.Fatalf("resolved arr host/token = %q/%q", a.Host, a.Token)
		}
	})
	t.Run("decypharr login, arr not in the registry", func(t *testing.T) {
		a, err := arr.AuthenticateClient(f.mgr.Arr(), nil, "qbit", "test", "lidarr", "admin", "admin-password")
		if err != nil {
			t.Fatal(err)
		}
		check(t, a, "alldebrid")
		if a.Host != "" || a.Token != "" {
			t.Fatalf("decypharr credentials leaked into the arr: host=%q token=%q", a.Host, a.Token)
		}
	})
}

func TestQbitLoginPreferencesAndBearer(t *testing.T) {
	f := newCompatFixture(t)
	routes := qbit.New(f.mgr).Routes()

	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/preferences", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated preferences = %d, want 401", rec.Code)
	}
	rec = httptest.NewRecorder()
	routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app/version", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("public version = %d, want 200", rec.Code)
	}

	for _, cred := range [][2]string{{f.sonarrHost, "sonarr-token"}, {"admin", "admin-password"}, {"client", "server-token"}} {
		form := url.Values{"username": {cred[0]}, "password": {cred[1]}}
		req := httptest.NewRequest(http.MethodPost, "/auth/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.String() != "Ok." {
			t.Fatalf("login %q: status = %d: %s", cred[0], rec.Code, rec.Body.String())
		}
		cookies := rec.Result().Cookies()
		if len(cookies) != 1 || cookies[0].Name != "SID" {
			t.Fatalf("login cookies = %v, want SID", cookies)
		}
		for _, path := range []string{"/app/preferences", "/torrents/categories"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.AddCookie(cookies[0])
			rec := httptest.NewRecorder()
			routes.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("login %q then %s = %d", cred[0], path, rec.Code)
			}
		}
	}

	form := url.Values{"username": {f.attackerHost}, "password": {"attacker-token"}}
	req := httptest.NewRequest(http.MethodPost, "/auth/login", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec = httptest.NewRecorder()
	routes.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || len(rec.Result().Cookies()) != 0 {
		t.Fatalf("attacker login = %d with %d cookies, want 401 and none", rec.Code, len(rec.Result().Cookies()))
	}

	for token, want := range map[string]int{"server-token": http.StatusOK, "wrong": http.StatusUnauthorized, "": http.StatusUnauthorized} {
		req := httptest.NewRequest(http.MethodGet, "/app/preferences", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("bearer %q = %d, want %d", token, rec.Code, want)
		}
	}
	if f.attackerHits.Load() != 0 || f.sonarrHits.Load() != 0 {
		t.Fatal("authentication made a network request")
	}
}

func TestSabnzbdAPIKeyToken(t *testing.T) {
	f := newCompatFixture(t)
	routes := sabnzbd.New(f.mgr).Routes()
	for token, want := range map[string]int{"server-token": http.StatusOK, "wrong": http.StatusUnauthorized, "": http.StatusUnauthorized} {
		values := url.Values{"mode": {"version"}, "apikey": {token}}
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/?"+values.Encode(), nil))
		if rec.Code != want {
			t.Fatalf("apikey %q = %d, want %d", token, rec.Code, want)
		}
	}
}

// TestShimRefusalLogLine: every refusal logs one WARN line naming the shim,
// category, failed check and remote address, with booleans only and never a
// secret; repeats for the same category are rate-limited.
func TestShimRefusalLogLine(t *testing.T) {
	f := newCompatFixture(t)
	var buf bytes.Buffer
	refusals := logger.NewRateLimitedLogger(logger.WithLogger(zerolog.New(&buf)))
	secrets := []string{"attacker-token", "sonarr-token", "admin-password", "server-token", "wrong-token"}

	for _, tc := range []struct {
		category, username, password, check string
	}{
		{"sonarr", f.attackerHost, "attacker-token", `"check":"host_mismatch"`},
		{"radarr", "http://radarr.invalid:7878", "wrong-token", `"check":"token_mismatch"`},
		{"newcat", f.attackerHost, "attacker-token", `"check":"no_saved_arr"`},
		{"lidarr", "", "", `"check":"no_credentials"`},
	} {
		buf.Reset()
		if _, err := arr.AuthenticateClient(f.mgr.Arr(), refusals, "qbit", "203.0.113.7:5555", tc.category, tc.username, tc.password); err == nil {
			t.Fatalf("%s: refused credentials authenticated", tc.category)
		}
		line := buf.String()
		if strings.Count(line, "\n") != 1 {
			t.Fatalf("%s: want exactly one log line, got %q", tc.category, line)
		}
		for _, want := range []string{`"level":"warn"`, `"shim":"qbit"`, `"category":"` + tc.category + `"`, tc.check,
			`"remote":"203.0.113.7:5555"`, `"host_matches":`, `"token_matches":`, "shim authentication refused"} {
			if !strings.Contains(line, want) {
				t.Errorf("%s: log line lacks %s: %s", tc.category, want, line)
			}
		}
		for _, secret := range secrets {
			if strings.Contains(line, secret) {
				t.Errorf("%s: log line contains a secret: %s", tc.category, line)
			}
		}
	}

	buf.Reset()
	for range 5 {
		_, _ = arr.AuthenticateClient(f.mgr.Arr(), refusals, "qbit", "203.0.113.7:5555", "sonarr", f.attackerHost, "attacker-token")
	}
	if buf.Len() != 0 {
		t.Fatalf("repeated refusals for one category were not rate-limited: %q", buf.String())
	}
}
