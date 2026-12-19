package rar

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The fixtures in testdata are real archives written by RAR 6.23 (Debian
// bullseye non-free `rar`) from movie.avi and movie.fra.ac3:
//
//	stored_rar4.rar          rar a -ma4 -m0
//	compressed_rar4.rar      rar a -ma4 -m5
//	solid_rar4.rar           rar a -ma4 -m5 -s
//	datacrypt_rar4.rar       rar a -ma4 -m0 -p<pw>      (data encrypted, method still store)
//	multivol_rar4.partN.rar  rar a -ma4 -m0 -v8k        (first two volumes)
//	stored_rar5.rar          rar a -ma5 -m0

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "decypharr-rar-test-")
	if err != nil {
		panic(err)
	}
	config.SetConfigPath(dir)
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func listFixture(t *testing.T, name string) []*File {
	t.Helper()
	reader, err := NewReaderAt(bytes.NewReader(fixture(t, name)))
	if err != nil {
		t.Fatalf("NewReaderAt(%s): %v", name, err)
	}
	files, err := reader.GetFiles()
	if err != nil {
		t.Fatalf("GetFiles(%s): %v", name, err)
	}
	if len(files) == 0 {
		t.Fatalf("GetFiles(%s) listed no entries", name)
	}
	return files
}

// A stored entry's ByteRange must be exactly the file's bytes. This is the one
// case the reader is allowed to map, so prove the bytes, not just the sizes.
func TestStoredRar4ByteRangeServesExactContent(t *testing.T) {
	archive := fixture(t, "stored_rar4.rar")
	files := listFixture(t, "stored_rar4.rar")
	if len(files) != 2 {
		t.Fatalf("entries = %d, want 2", len(files))
	}
	for _, f := range files {
		if err := f.Streamable(); err != nil {
			t.Fatalf("%s: Streamable() = %v, want nil for a stored entry", f.Name(), err)
		}
		want := fixture(t, f.Name())
		br := f.ByteRange()
		got := archive[br[0] : br[1]+1]
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: ByteRange %v does not hold the original file bytes", f.Name(), *br)
		}
	}
}

// 🔴 Every one of these mapped "successfully" before the refusal and would
// have served garbage, ciphertext or a truncated file as if it were valid.
func TestNonStreamableEntriesAreRefused(t *testing.T) {
	cases := []struct {
		fixture string
		want    error
	}{
		{"compressed_rar4.rar", ErrCompressionNotSupported},
		{"solid_rar4.rar", ErrCompressionNotSupported},
		{"datacrypt_rar4.rar", ErrEncryptedNotSupported},
		{"multivol_rar4.part1.rar", ErrSplitNotSupported},
		{"multivol_rar4.part2.rar", ErrSplitNotSupported},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			for _, f := range listFixture(t, tc.fixture) {
				err := f.Streamable()
				if !errors.Is(err, tc.want) {
					t.Fatalf("%s: Streamable() = %v, want %v", f.Name(), err, tc.want)
				}
				if _, err := (&Reader{File: bytes.NewReader(nil)}).ExtractFile(f); err == nil {
					t.Fatalf("%s: ExtractFile() succeeded on a non-streamable entry", f.Name())
				}
			}
		})
	}
}

// RAR5 is not understood by this reader. It must fail loudly at open, never
// half-parse into ranges.
func TestRar5IsNotRecognised(t *testing.T) {
	_, err := NewReaderAt(bytes.NewReader(fixture(t, "stored_rar5.rar")))
	if !errors.Is(err, ErrMarkerNotFound) {
		t.Fatalf("NewReaderAt(rar5) error = %v, want ErrMarkerNotFound", err)
	}
}

// The production path reads over HTTP ranges; prove it lists the same entries.
func TestNewReaderOverHTTPRanges(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := os.ReadFile(filepath.Join("testdata", filepath.Base(r.URL.Path)))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "archive.rar", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	reader, err := NewReader(srv.URL + "/stored_rar4.rar")
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	files, err := reader.GetFiles()
	if err != nil {
		t.Fatalf("GetFiles: %v", err)
	}
	if len(files) != 2 || files[0].Name() != "movie.avi" || files[1].Name() != "movie.fra.ac3" {
		t.Fatalf("entries = %v, want movie.avi and movie.fra.ac3", files)
	}
}
