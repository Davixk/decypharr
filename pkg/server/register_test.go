package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/sessions"
	"github.com/sirrobot01/decypharr/internal/config"
)

func newRegisterTestServer(t *testing.T) (*Server, *config.Config) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	return &Server{cookie: sessions.NewCookieStore([]byte("register-test-key-0123456789abcdef"))}, cfg
}

func postRegister(s *Server, username, password string) *httptest.ResponseRecorder {
	form := url.Values{"username": {username}, "password": {password}, "confirmPassword": {password}}
	req := httptest.NewRequest(http.MethodPost, "/register", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	s.RegisterHandler(rec, req)
	return rec
}

// TestRegisterRefusedOnceCredentialsExist is the guard for the public
// /register takeover: the route sits outside the auth group, and a POST used to
// overwrite the stored username and password unconditionally.
func TestRegisterRefusedOnceCredentialsExist(t *testing.T) {
	s, cfg := newRegisterTestServer(t)
	if err := cfg.SetCredentials("admin", "original-password"); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(cfg.AuthFile())
	if err != nil {
		t.Fatal(err)
	}

	rec := postRegister(s, "attacker", "attacker-password")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST /register with credentials set = %d, want 403", rec.Code)
	}
	if len(rec.Result().Cookies()) != 0 {
		t.Fatal("a refused registration still issued a session cookie")
	}

	after, err := os.ReadFile(cfg.AuthFile())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("auth.json changed after a refused registration")
	}
	if !config.VerifyAuth("admin", "original-password") {
		t.Fatal("the original credentials no longer verify")
	}
	if config.VerifyAuth("attacker", "attacker-password") {
		t.Fatal("the attacker's credentials were stored")
	}

	// GET only redirects away; it must not render the form.
	get := httptest.NewRecorder()
	s.RegisterHandler(get, httptest.NewRequest(http.MethodGet, "/register", nil))
	if get.Code != http.StatusSeeOther {
		t.Fatalf("GET /register with credentials set = %d, want 303", get.Code)
	}
}

// With auth disabled there is no credential to register; the handler used to
// dereference a nil auth config here.
func TestRegisterRefusedWhenAuthDisabled(t *testing.T) {
	s, cfg := newRegisterTestServer(t)
	cfg.UseAuth = false
	if rec := postRegister(s, "attacker", "attacker-password"); rec.Code != http.StatusForbidden {
		t.Fatalf("POST /register with auth disabled = %d, want 403", rec.Code)
	}
	if cfg.UseAuth {
		t.Fatal("a refused registration enabled auth")
	}
}

// The first registration, before any credential exists, still works.
func TestRegisterSetsFirstCredential(t *testing.T) {
	s, cfg := newRegisterTestServer(t)
	cfg.UseAuth = true
	if !cfg.NeedsAuth() {
		t.Fatal("fixture: NeedsAuth() = false on a fresh install")
	}
	if rec := postRegister(s, "admin", "first-password"); rec.Code != http.StatusSeeOther {
		t.Fatalf("first POST /register = %d, want 303: %s", rec.Code, rec.Body.String())
	}
	if !config.VerifyAuth("admin", "first-password") {
		t.Fatal("first registration did not store the credentials")
	}
	if cfg.NeedsAuth() {
		t.Fatal("registration is still open after the first credential")
	}
}
