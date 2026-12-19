package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	json "github.com/bytedance/sonic"
	"github.com/gorilla/sessions"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// legacySessionKey is the constant SecretKey() used to fall back to when
// DECYPHARR_SECRET_KEY was unset. It is public, so every cookie signed with it
// was forgeable.
const legacySessionKey = "\"wqj(v%lj*!-+kf@4&i95rhh_!5_px5qnuwqbr%cjrvrozz_r*(\""

func newSessionTestServer(t *testing.T) (*Server, *config.Config, http.Handler) {
	t.Helper()
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	if err := cfg.SetCredentials("admin", "old-password"); err != nil {
		t.Fatal(err)
	}
	s := &Server{cookie: newCookieStore(cfg.SecretKey())}
	protected := s.authMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	return s, cfg, protected
}

func login(t *testing.T, s *Server, username, password string) *http.Cookie {
	t.Helper()
	body := `{"username":"` + username + `","password":"` + password + `"}`
	rec := httptest.NewRecorder()
	s.LoginHandler(rec, httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(body)))
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("login status = %d: %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("login set %d cookies, want 1", len(cookies))
	}
	return cookies[0]
}

func statusWithCookie(handler http.Handler, cookie *http.Cookie) int {
	req := httptest.NewRequest(http.MethodGet, "/api/arrs", nil)
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code
}

// forgeSession signs an "authenticated" session with key, the way an attacker
// who knows the key would.
func forgeSession(t *testing.T, key string, values map[any]any) *http.Cookie {
	t.Helper()
	store := sessions.NewCookieStore([]byte(key))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	session, _ := store.Get(req, "auth-session")
	for k, v := range values {
		session.Values[k] = v
	}
	rec := httptest.NewRecorder()
	if err := session.Save(req, rec); err != nil {
		t.Fatal(err)
	}
	return rec.Result().Cookies()[0]
}

func TestForgedSessionCookieRejected(t *testing.T) {
	s, cfg, protected := newSessionTestServer(t)
	version := cfg.GetAuth().SessionVersion
	if version == "" {
		t.Fatal("fixture: SetCredentials left no session version")
	}

	// A genuine login is accepted, so the rejections below are not vacuous.
	if got := statusWithCookie(protected, login(t, s, "admin", "old-password")); got != http.StatusNoContent {
		t.Fatalf("genuine session status = %d, want 204", got)
	}

	// Signed with the old public constant, even carrying the current version.
	forged := forgeSession(t, legacySessionKey, map[any]any{
		"authenticated": true, "username": "admin", "auth_version": version,
	})
	if got := statusWithCookie(protected, forged); got != http.StatusUnauthorized {
		t.Fatalf("cookie forged with the legacy key: status = %d, want 401", got)
	}

	// Signed with the real key but in the pre-fix shape (no auth version).
	unversioned := forgeSession(t, cfg.SecretKey(), map[any]any{"authenticated": true, "username": "admin"})
	if got := statusWithCookie(protected, unversioned); got != http.StatusUnauthorized {
		t.Fatalf("unversioned session: status = %d, want 401", got)
	}

	if got := statusWithCookie(protected, nil); got != http.StatusUnauthorized {
		t.Fatalf("no cookie: status = %d, want 401", got)
	}
}

func TestSessionCookieFlags(t *testing.T) {
	s, _, _ := newSessionTestServer(t)
	cookie := login(t, s, "admin", "old-password")
	if !cookie.HttpOnly {
		t.Error("session cookie is readable by page scripts (HttpOnly not set)")
	}
	if cookie.SameSite != http.SameSiteLaxMode {
		t.Errorf("session cookie SameSite = %v, want Lax", cookie.SameSite)
	}
}

func TestCredentialChangesInvalidateBrowserSessions(t *testing.T) {
	for _, change := range []string{"password", "token"} {
		t.Run(change, func(t *testing.T) {
			s, cfg, protected := newSessionTestServer(t)
			cookie := login(t, s, "admin", "old-password")
			if got := statusWithCookie(protected, cookie); got != http.StatusNoContent {
				t.Fatalf("fresh session status = %d, want 204", got)
			}
			switch change {
			case "password":
				if err := cfg.SetCredentials("admin", "new-password"); err != nil {
					t.Fatal(err)
				}
			case "token":
				if _, err := s.refreshAPIToken(); err != nil {
					t.Fatal(err)
				}
			}
			if got := statusWithCookie(protected, cookie); got != http.StatusUnauthorized {
				t.Fatalf("old session after %s change: status = %d, want 401", change, got)
			}
		})
	}
}

// The signing key must never reach the browser, and a config update must never
// be able to set it.
func TestConfigAPINeverExposesOrAcceptsSessionSecret(t *testing.T) {
	cfgFile := setupConfigAPITest(t)
	cfg := config.Get()
	secret := cfg.SessionSecret
	if secret == "" {
		t.Fatal("fixture: no session secret generated")
	}

	mgr := manager.New()
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	rec := httptest.NewRecorder()
	(&Server{manager: mgr}).handleGetConfig(rec, httptest.NewRequest(http.MethodGet, "/api/config", nil))
	var public map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &public); err != nil {
		t.Fatal(err)
	}
	if _, exposed := public["session_secret"]; exposed {
		t.Fatal("GET /api/config exposed session_secret")
	}
	if strings.Contains(rec.Body.String(), secret) {
		t.Fatal("GET /api/config body contains the session secret")
	}

	for name, update := range map[string]func(*testing.T, string) *httptest.ResponseRecorder{
		"patch": patchConfigUpdate, "put": putConfigUpdate,
	} {
		if got := update(t, `{"session_secret":"attacker-chosen-key","log_level":"debug"}`); got.Code != http.StatusOK {
			t.Fatalf("%s status = %d: %s", name, got.Code, got.Body.String())
		}
		if got := readSavedConfig(t, cfgFile).SessionSecret; got != secret {
			t.Fatalf("%s changed the saved session secret to %q", name, got)
		}
		if got := config.Get().SessionSecret; got != secret {
			t.Fatalf("%s changed the live session secret to %q", name, got)
		}
	}
	if got := putConfigUpdate(t, `{"log_level":"info"}`); got.Code != http.StatusOK {
		t.Fatalf("put without secret: status = %d", got.Code)
	}
	if got := readSavedConfig(t, cfgFile).SessionSecret; got != secret {
		t.Fatal("a PUT without session_secret rotated the saved secret")
	}
}
