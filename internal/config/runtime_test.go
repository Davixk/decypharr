package config

import (
	"reflect"
	"sync"
	"testing"
)

func closedProviderConfig() *Config {
	c := &Config{Debrids: []Debrid{
		{Name: "alldebrid", Provider: "alldebrid", APIKey: "a"},
		{Name: "realdebrid", Provider: "realdebrid", APIKey: "r"},
	}}
	c.setDefaults()
	return c
}

func withDebrids(c *Config, mutate func([]Debrid)) Config {
	updated := *c
	updated.Debrids = append([]Debrid(nil), c.Debrids...)
	mutate(updated.Debrids)
	return updated
}

// TestAcceptNewPlacementsIsHot: closing a provider is what an operator does
// mid-migration, and restarting production to do it would interrupt every
// stream that provider is still serving. Every direction of the toggle must
// apply live.
func TestAcceptNewPlacementsIsHot(t *testing.T) {
	closed, open := false, true
	for name, transition := range map[string][2]*bool{
		"absent -> closed":        {nil, &closed},
		"closed -> explicit open": {&closed, &open},
		"closed -> absent":        {&closed, nil},
	} {
		current := closedProviderConfig()
		current.Debrids[0].AcceptNewPlacements = transition[0]
		updated := withDebrids(current, func(d []Debrid) { d[0].AcceptNewPlacements = transition[1] })
		if current.RequiresRestart(&updated) {
			t.Fatalf("%s: toggling accept_new_placements was classified restart-required; it must apply live", name)
		}
	}
}

// TestRequiresRestartDoesNotReopenLiveProviders: RequiresRestart compares
// shallow struct copies, so the Debrids slice it clears shares its backing
// array with the live singleton unless it is copied. Clearing in place would
// silently reopen every closed provider on the next config save.
func TestRequiresRestartDoesNotReopenLiveProviders(t *testing.T) {
	current := closedProviderConfig()
	closed := false
	current.Debrids[0].AcceptNewPlacements = &closed
	updated := withDebrids(current, func([]Debrid) {})

	_ = current.RequiresRestart(&updated)

	if current.AcceptsNewPlacements("alldebrid") || updated.AcceptsNewPlacements("alldebrid") {
		t.Fatal("RequiresRestart cleared accept_new_placements on a live config; a closed provider was reopened by a comparison")
	}
}

// TestOtherDebridFieldsStayCold: only accept_new_placements is read live.
// Every other Debrid field is captured by its client at construction, so
// changing one MUST still restart — otherwise the change would be saved,
// reported as applied, and silently ignored by the running client.
//
// Reflection, so a field added later is covered without anyone remembering to
// list it here.
func TestOtherDebridFieldsStayCold(t *testing.T) {
	fields := reflect.TypeOf(Debrid{})
	checked := 0
	for i := 0; i < fields.NumField(); i++ {
		field := fields.Field(i)
		if field.Name == "AcceptNewPlacements" {
			continue
		}
		current := closedProviderConfig()
		updated := withDebrids(current, func(d []Debrid) {
			setNonZeroDistinct(t, reflect.ValueOf(&d[0]).Elem().Field(i), field)
		})
		if !current.RequiresRestart(&updated) {
			t.Errorf("Debrid.%s change was not flagged restart-needed; only accept_new_placements may be hot", field.Name)
		}
		checked++
	}
	if checked < 20 {
		t.Fatalf("only %d Debrid fields were exercised; the reflection walk is not covering the struct", checked)
	}
}

// setNonZeroDistinct writes a value guaranteed to differ from the defaulted
// one already in v.
func setNonZeroDistinct(t *testing.T, v reflect.Value, field reflect.StructField) {
	t.Helper()
	switch v.Kind() {
	case reflect.String:
		v.SetString(v.String() + "-changed")
	case reflect.Int:
		v.SetInt(v.Int() + 7)
	case reflect.Bool:
		v.SetBool(!v.Bool())
	case reflect.Pointer:
		switch field.Type.Elem().Kind() {
		case reflect.Bool:
			value := true
			if !v.IsNil() {
				value = !v.Elem().Bool()
			}
			v.Set(reflect.ValueOf(&value))
		case reflect.Int:
			value := 12345
			if !v.IsNil() {
				value = int(v.Elem().Int()) + 1
			}
			v.Set(reflect.ValueOf(&value))
		default:
			t.Fatalf("unhandled pointer field %s", field.Name)
		}
	case reflect.Slice:
		v.Set(reflect.Append(reflect.MakeSlice(field.Type, 0, v.Len()+1), reflect.Zero(field.Type.Elem())))
		if v.Len() == 0 {
			t.Fatalf("slice field %s did not change", field.Name)
		}
	case reflect.Map:
		m := reflect.MakeMap(field.Type)
		m.SetMapIndex(reflect.ValueOf("changed"), reflect.Zero(field.Type.Elem()))
		v.Set(m)
	default:
		t.Fatalf("unhandled field kind %s for %s", v.Kind(), field.Name)
	}
}

// TestAcceptsNewPlacementsReadsLive: the decision helper must see a runtime
// apply immediately, because nothing rebuilds the clients for a hot field.
func TestAcceptsNewPlacementsReadsLive(t *testing.T) {
	current := closedProviderConfig()
	if !current.AcceptsNewPlacements("alldebrid") {
		t.Fatal("an absent accept_new_placements must be open")
	}
	if !current.AcceptsNewPlacements("not-configured") {
		t.Fatal("a provider absent from config must be open; closing is an explicit act")
	}
	var nilConfig *Config
	if !nilConfig.AcceptsNewPlacements("alldebrid") {
		t.Fatal("a nil config must be open")
	}

	closed := false
	updated := withDebrids(current, func(d []Debrid) { d[0].AcceptNewPlacements = &closed })
	current.ApplyRuntime(&updated)

	if current.AcceptsNewPlacements("alldebrid") {
		t.Fatal("a runtime-applied close was not seen by the next decision")
	}
	if !current.AcceptsNewPlacements("realdebrid") {
		t.Fatal("closing one provider closed another")
	}
}

// TestRequiresRestartMaxActiveDownloads pins the restart classification of
// max_active_downloads: the manager sizes its worker pool and action gate
// from it once at construction, so a change must route config saves through
// the restart branch (applyConfigUpdate) instead of the silent live-apply.
func TestRequiresRestartMaxActiveDownloads(t *testing.T) {
	current := &Config{}
	current.setDefaults()

	unchanged := *current
	if current.RequiresRestart(&unchanged) {
		t.Fatal("identical configs flagged restart-needed")
	}

	updated := *current
	updated.MaxActiveDownloads = current.MaxActiveDownloads + 3
	if !current.RequiresRestart(&updated) {
		t.Fatal("MaxActiveDownloads change was not flagged restart-needed")
	}

	// A hot field alone must still apply live.
	hotOnly := *current
	hotOnly.RefreshInterval = "42m"
	if current.RequiresRestart(&hotOnly) {
		t.Fatal("hot-only change (RefreshInterval) was flagged restart-needed")
	}
}

func TestSnapshotQueueCleanupCopiesRules(t *testing.T) {
	c := &Config{QueueCleanup: QueueCleanup{
		Rules: []QueueCleanupRule{{ID: "failed_download", Action: "blacklist"}},
	}}

	snapshot := c.SnapshotQueueCleanup()
	c.QueueCleanup.Rules[0].Action = "import"

	if got := snapshot.Rules[0].Action; got != "blacklist" {
		t.Fatalf("snapshot shared the live rules backing array: action=%q", got)
	}
}

func TestSnapshotQueueCleanupConcurrentApplyRuntime(t *testing.T) {
	first := &Config{QueueCleanup: QueueCleanup{
		Rules: []QueueCleanupRule{{ID: "first", Action: "blacklist"}},
	}}
	second := &Config{QueueCleanup: QueueCleanup{
		Rules: []QueueCleanupRule{{ID: "second", Action: "import"}},
	}}
	current := &Config{}
	current.ApplyRuntime(first)

	failures := make(chan string, 1)
	report := func(message string) {
		select {
		case failures <- message:
		default:
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			if i%2 == 0 {
				current.ApplyRuntime(first)
			} else {
				current.ApplyRuntime(second)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			snapshot := current.SnapshotQueueCleanup()
			if len(snapshot.Rules) != 1 {
				report("snapshot observed an incomplete rules slice")
				return
			}
			rule := snapshot.Rules[0]
			if (rule.ID != "first" || rule.Action != "blacklist") &&
				(rule.ID != "second" || rule.Action != "import") {
				report("snapshot combined fields from different runtime policies")
				return
			}
		}
	}()
	wg.Wait()

	select {
	case failure := <-failures:
		t.Fatal(failure)
	default:
	}
}
