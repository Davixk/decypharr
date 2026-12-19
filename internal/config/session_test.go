package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestSessionSecretPersistsAcrossLoads(t *testing.T) {
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	Reset()
	directory := t.TempDir()
	SetConfigPath(directory)
	t.Cleanup(Reset)
	// An existing install from before the session secret, written 0644.
	configFile := filepath.Join(directory, "config.json")
	if err := os.WriteFile(configFile, []byte(`{"log_level":"info"}`), 0644); err != nil {
		t.Fatal(err)
	}

	first := Get().SecretKey()
	if len(first) < 32 {
		t.Fatalf("session key length = %d, want at least 32", len(first))
	}
	if first == "\"wqj(v%lj*!-+kf@4&i95rhh_!5_px5qnuwqbr%cjrvrozz_r*(\"" {
		t.Fatal("session key is the public legacy constant")
	}
	info, err := os.Stat(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("config permissions = %o, want 600", info.Mode().Perm())
	}

	Reset()
	if Get().SecretKey() != first {
		t.Fatal("session key changed after loading the same installation")
	}

	Reset()
	SetConfigPath(t.TempDir())
	if Get().SecretKey() == first {
		t.Fatal("independent installations share a session key")
	}
}

func TestSessionSecretEnvironmentOverride(t *testing.T) {
	t.Setenv("DECYPHARR_SECRET_KEY", "explicit-session-key")
	cfg := &Config{SessionSecret: "persisted-session-key"}
	if got := cfg.SecretKey(); got != "explicit-session-key" {
		t.Fatalf("SecretKey() = %q, want the environment override", got)
	}
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	if got := cfg.SecretKey(); got != cfg.SessionSecret {
		t.Fatal("removing the override did not restore the persisted key")
	}
}

func TestSaveAuthRotatesSessionVersionAndRestrictsFile(t *testing.T) {
	c := newAuthTestConfig(t)
	if err := os.WriteFile(c.AuthFile(), []byte(`{"username":"admin"}`), 0644); err != nil {
		t.Fatal(err)
	}
	auth := &Auth{Username: "admin", Password: "hash", APIToken: "tok"}
	if err := c.SaveAuth(auth); err != nil {
		t.Fatal(err)
	}
	first := c.GetAuth().SessionVersion
	if first == "" {
		t.Fatal("SaveAuth left no session version")
	}
	if auth.SessionVersion != "" {
		t.Fatal("SaveAuth mutated the caller's Auth")
	}
	info, err := os.Stat(c.AuthFile())
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("auth.json permissions = %o, want 600", info.Mode().Perm())
	}
	if err := c.SaveAuth(c.GetAuth()); err != nil {
		t.Fatal(err)
	}
	if c.GetAuth().SessionVersion == first {
		t.Fatal("SaveAuth did not rotate the session version")
	}
}
