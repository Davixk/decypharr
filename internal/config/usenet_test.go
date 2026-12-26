package config

import "testing"

func TestUsenetReadTimeoutDefaultAndEnvironmentOverride(t *testing.T) {
	cfg := &Config{}
	cfg.updateUsenetConfig()
	if got, want := cfg.Usenet.ReadTimeout, "30s"; got != want {
		t.Fatalf("default read timeout = %q, want %q", got, want)
	}

	t.Setenv("DECYPHARR_USENET__READ_TIMEOUT", "17s")
	cfg.applyUsenetEnvVars()
	if got, want := cfg.Usenet.ReadTimeout, "17s"; got != want {
		t.Fatalf("environment read timeout = %q, want %q", got, want)
	}
}

func TestUsenetDownloadTimeoutDefaultAndEnvironmentOverride(t *testing.T) {
	cfg := &Config{}
	cfg.updateUsenetConfig()
	if got, want := cfg.Usenet.DownloadTimeout, "60s"; got != want {
		t.Fatalf("default download timeout = %q, want %q", got, want)
	}

	t.Setenv("DECYPHARR_USENET__DOWNLOAD_TIMEOUT", "90s")
	cfg.applyUsenetEnvVars()
	if got, want := cfg.Usenet.DownloadTimeout, "90s"; got != want {
		t.Fatalf("environment download timeout = %q, want %q", got, want)
	}
}

func TestUsenetTimeoutDisableSpellingsSurviveDefaulting(t *testing.T) {
	// Explicit disable values must not be replaced by the defaults.
	cfg := &Config{}
	cfg.Usenet.ReadTimeout = "off"
	cfg.Usenet.DownloadTimeout = "0"
	cfg.updateUsenetConfig()
	if got, want := cfg.Usenet.ReadTimeout, "off"; got != want {
		t.Fatalf("read timeout = %q, want %q", got, want)
	}
	if got, want := cfg.Usenet.DownloadTimeout, "0"; got != want {
		t.Fatalf("download timeout = %q, want %q", got, want)
	}
}

func TestUsenetKeepNZBs(t *testing.T) {
	cfg := &Config{}
	cfg.updateUsenetConfig()
	if !cfg.Usenet.KeepsNZBs() {
		t.Error("keep_nzbs is off by default")
	}
	off, on := false, true
	if (Usenet{KeepNZBs: &off}).KeepsNZBs() || !(Usenet{KeepNZBs: &on}).KeepsNZBs() {
		t.Error("an explicit keep_nzbs is ignored")
	}
	if (Usenet{KeepNZBs: &off}).IsZero() {
		t.Error("saving the config drops a lone keep_nzbs")
	}

	t.Setenv("DECYPHARR_USENET__KEEP_NZBS", "false")
	cfg.applyUsenetEnvVars()
	if cfg.Usenet.KeepsNZBs() {
		t.Error("the environment does not switch keep_nzbs off")
	}

	// The settings page does not know the setting, and must not reset it.
	posted := &Config{}
	if err := posted.PreserveMissingSections(cfg, []byte(`{"usenet":{"max_connections":5}}`)); err != nil {
		t.Fatal(err)
	}
	if posted.Usenet.KeepsNZBs() {
		t.Error("a save without keep_nzbs switches it back on")
	}
}

func TestUsenetParseMemory(t *testing.T) {
	for setting, want := range map[string]int64{
		"":        256 << 20,
		"garbage": 256 << 20,
		"1GB":     1 << 30,
		"64MB":    64 << 20,
		// The cap must neither starve an import nor be switched off.
		"1MB": 64 << 20,
		"0":   64 << 20,
		"-1":  64 << 20,
	} {
		if got := (Usenet{ParseMemory: setting}).ParseMemoryBytes(); got != want {
			t.Errorf("parse_memory %q = %d bytes, want %d", setting, got, want)
		}
	}

	cfg := &Config{}
	t.Setenv("DECYPHARR_USENET__PARSE_MEMORY", "128MB")
	cfg.applyUsenetEnvVars()
	if got := cfg.Usenet.ParseMemoryBytes(); got != 128<<20 {
		t.Errorf("environment parse memory = %d bytes, want %d", got, 128<<20)
	}
}
