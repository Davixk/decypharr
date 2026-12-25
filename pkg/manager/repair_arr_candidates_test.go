package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// addLibraryArr registers an arr answering library listings with handler.
func addLibraryArr(t *testing.T, m *Manager, name string, handler http.HandlerFunc) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	m.arr.AddOrUpdate(arr.NewWithOptions(name, server.URL, "token", arr.Options{}))
}

func radarrWith(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `[{"id":555,"title":"Movie","movieFile":{"id":777,"path":%q,"size":100}}]`, path)
	}
}

func refuse(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

// linkedLibraryFile is a library symlink pointing into the entry's folder.
func linkedLibraryFile(t *testing.T, entry string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "renamed.mkv")
	if err := os.Symlink(filepath.Join("/mnt/decypharr/__all__", entry, "file.mkv"), path); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestArrEnumerationReportsFailureInsteadOfEmpty(t *testing.T) {
	const entry = "Mapped.Movie.2024"
	for _, tc := range []struct {
		name      string
		arrs      func(t *testing.T, m *Manager)
		wantError string
		wantCands int
	}{
		{"every arr refuses", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "radarr", refuse)
			addLibraryArr(t, m, "sonarr", refuse)
		}, "401", 0},
		{"radarr alone refuses", func(t *testing.T, m *Manager) { addLibraryArr(t, m, "radarr", refuse) }, "401", 0},
		{"sonarr lists series but refuses their files", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "sonarr", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v3/series" {
					refuse(w, r)
					return
				}
				_, _ = w.Write([]byte(`[{"id":1,"title":"One"},{"id":2,"title":"Two"}]`))
			})
		}, "2 of 2 series", 0},
		{"library not mounted", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "radarr", radarrWith("/not/mounted/Movie.mkv"))
		}, "none mapped", 0},
		{"links to entries we do not have", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "radarr", radarrWith(linkedLibraryFile(t, "Someone.Elses.Movie")))
		}, "1 readable as symlinks", 0},
		{"one arr refuses, another maps", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "sonarr", refuse)
			addLibraryArr(t, m, "radarr", radarrWith(linkedLibraryFile(t, entry)))
		}, "", 1},
		{"library is empty", func(t *testing.T, m *Manager) {
			addLibraryArr(t, m, "radarr", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`[]`)) })
		}, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, r, _, _ := newRepairCapFixture(t, 0)
			m.arr.Cleanup()
			seedManagedEntry(t, m, strings.Repeat("a", 40), entry)
			tc.arrs(t, m)

			cands, err := r.enumerateArrCandidates(context.Background(), r.cfg())
			if tc.wantError == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantError)
			}
			if len(cands) != tc.wantCands {
				t.Fatalf("candidates = %d, want %d", len(cands), tc.wantCands)
			}
		})
	}
}

// The failure has to reach the run history, while the sweep itself, which
// checks the managed library without any arr, still completes.
func TestSweepRecordsArrTargetingFailureOnTheRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		arrDelete bool
		want      string
	}{
		{"arr-delete on", true, "none mapped"},
		{"arr-delete off never asks the arrs", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, r, _, _ := newRepairCapFixture(t, 0)
			m.arr.Cleanup()
			addLibraryArr(t, m, "radarr", radarrWith("/not/mounted/Movie.mkv"))
			config.Get().Repair.ArrDelete = &tc.arrDelete

			run := newRun(t, m)
			r.executeSweep(context.Background(), run, RepairRunOptions{}, nil)

			saved, err := m.storage.GetRepairRun(run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if saved.Status != storage.RepairRunCompleted {
				t.Fatalf("status = %q, want completed", saved.Status)
			}
			if (tc.want == "") != (saved.Error == "") || !strings.Contains(saved.Error, tc.want) {
				t.Fatalf("run error = %q, want it to contain %q", saved.Error, tc.want)
			}
		})
	}
}
