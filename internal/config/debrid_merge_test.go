package config

import (
	"testing"

	json "github.com/bytedance/sonic"
)

func patchConfig(t *testing.T, current *Config, body string) *Config {
	t.Helper()
	var updated Config
	if err := json.Unmarshal([]byte(body), &updated); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if err := updated.PreserveMissingSections(current, []byte(body)); err != nil {
		t.Fatalf("PreserveMissingSections: %v", err)
	}
	return &updated
}

func liveDebrids() *Config {
	return &Config{Debrids: []Debrid{
		{Name: "AllDebrid", Provider: "alldebrid", APIKey: "ad-key", RateLimit: "600/minute", Workers: 400, AddRateLimit: "20/minute", Limit: 4998},
		{Name: "RealDebrid", Provider: "realdebrid", APIKey: "rd-key", RateLimit: "250/minute", Workers: 400},
	}}
}

// 🔴 The web settings page posts the whole debrids list but never collects
// `workers`, `add_rate_limit` or `limit`. Every UI save deleted them from every
// provider (production carries workers: 400 on both) and restarted the process.
func TestPatchKeepsDebridFieldsTheClientNeverSent(t *testing.T) {
	current := liveDebrids()
	// The UI's shape: the fields it knows, in the order it lists the providers.
	body := `{"debrids":[
		{"name":"AllDebrid","provider":"alldebrid","api_key":"ad-key","rate_limit":"600/minute"},
		{"name":"RealDebrid","provider":"realdebrid","api_key":"rd-key","rate_limit":"250/minute"}]}`
	got := patchConfig(t, current, body)

	ad, rd := got.Debrids[0], got.Debrids[1]
	if ad.Workers != 400 || ad.AddRateLimit != "20/minute" || ad.Limit != 4998 {
		t.Fatalf("AllDebrid lost fields the client never sent: workers=%d add_rate_limit=%q limit=%d", ad.Workers, ad.AddRateLimit, ad.Limit)
	}
	if rd.Workers != 400 {
		t.Fatalf("RealDebrid lost workers the client never sent: %d", rd.Workers)
	}
	// Nothing actually changed, so the save must not restart production.
	if current.RequiresRestart(got) {
		t.Fatal("a UI save that changed nothing still reports RequiresRestart")
	}
}

func TestPatchDebridMergeIsByNameNeverByPosition(t *testing.T) {
	current := liveDebrids()
	// Reordered: RealDebrid first. A positional merge would graft AllDebrid's
	// workers/limit onto RealDebrid.
	body := `{"debrids":[
		{"name":"RealDebrid","provider":"realdebrid","api_key":"rd-key"},
		{"name":"AllDebrid","provider":"alldebrid","api_key":"ad-key"}]}`
	got := patchConfig(t, current, body)
	if got.Debrids[0].Name != "RealDebrid" || got.Debrids[0].Limit != 0 || got.Debrids[0].AddRateLimit != "" {
		t.Fatalf("RealDebrid inherited another provider's fields: %+v", got.Debrids[0])
	}
	if got.Debrids[1].Limit != 4998 || got.Debrids[1].APIKey != "ad-key" {
		t.Fatalf("AllDebrid did not inherit its own fields: %+v", got.Debrids[1])
	}
}

func TestPatchDebridListSemanticsStillHold(t *testing.T) {
	current := liveDebrids()

	// Explicitly sent values, zero included, still overwrite.
	got := patchConfig(t, current, `{"debrids":[{"name":"AllDebrid","provider":"alldebrid","api_key":"ad-key","workers":0}]}`)
	if got.Debrids[0].Workers != 0 {
		t.Fatalf("an explicitly posted workers=0 was overridden: %d", got.Debrids[0].Workers)
	}
	// An omitted provider is removed: the posted list is still the complete list.
	if len(got.Debrids) != 1 {
		t.Fatalf("omitting RealDebrid from the list must remove it; got %d providers", len(got.Debrids))
	}

	// A provider with no live namesake (new or renamed) inherits nothing.
	got = patchConfig(t, current, `{"debrids":[{"name":"Torbox","provider":"torbox","api_key":"tb"}]}`)
	if got.Debrids[0].Workers != 0 || got.Debrids[0].Limit != 0 {
		t.Fatalf("a new provider inherited fields from nowhere: %+v", got.Debrids[0])
	}

	// An absent debrids key keeps the whole list, as before.
	got = patchConfig(t, current, `{"log_level":"debug"}`)
	if len(got.Debrids) != 2 || got.Debrids[0].Workers != 400 {
		t.Fatalf("absent debrids section not preserved: %+v", got.Debrids)
	}
}
