package usenet

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// These tests import a post over NNTP, read the stored metadata back and serve
// the file with the real reader. The parser tests check the segment map alone;
// here the served bytes are the proof.
func TestImportedArchivesServeTheirContent(t *testing.T) {
	for _, tc := range []struct {
		dir, password string
		encrypted     bool
	}{
		{dir: "rar5-multi"},
		{dir: "rar4-multi"},
		{dir: "7z-firstsmall"},
		{dir: "zip-split"},
		{dir: "rar5-aes", password: "secret", encrypted: true},
		// RAR4 keys have 16 bytes, all others 32.
		{dir: "rar4-hp", password: "secret", encrypted: true},
		{dir: "7z-aes", password: "secret", encrypted: true},
	} {
		for _, obfuscate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/obfuscated=%v", tc.dir, obfuscate), func(t *testing.T) {
				const articleSize = 10000 // not a multiple of the AES block or of a volume
				server, err := nntpd.New(nntpd.Config{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(server.Close)
				document := postDirectory(t, server, filepath.Join("archive", "testdata", tc.dir), tc.password, articleSize, obfuscate)

				config.Reset()
				config.SetConfigPath(t.TempDir())
				t.Cleanup(config.Reset)
				host, port := server.Addr()
				cfg := config.Get()
				cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
				cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}
				u, err := New()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = u.Close() })

				nzb, groups, err := u.Parse(t.Context(), "Release.nzb", document, "")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := u.Process(t.Context(), nzb, groups); err != nil {
					t.Fatal(err)
				}
				stored, err := u.GetNZB(nzb.ID)
				if err != nil {
					t.Fatal(err)
				}
				var name string
				var size int64
				for _, file := range stored.Files {
					if file.InternalPath == "movie.mkv" {
						name, size = file.Name, file.Size
						if file.IsEncrypted != tc.encrypted {
							t.Fatalf("encrypted = %v, want %v", file.IsEncrypted, tc.encrypted)
						}
					}
				}
				if size != 512<<10 {
					t.Fatalf("stored movie.mkv has %d bytes, want %d", size, 512<<10)
				}

				var whole bytes.Buffer
				if err := u.Stream(t.Context(), nzb.ID, name, 0, size-1, &whole); err != nil {
					t.Fatal(err)
				}
				sum := sha256.Sum256(whole.Bytes())
				if got, want := hex.EncodeToString(sum[:]), goldenHash(t, "rar5-multi", "movie.mkv"); got != want {
					t.Fatalf("served %d bytes with hash %s, want %s", whole.Len(), got, want)
				}
				for _, at := range [][2]int64{{1, 1}, {9999, 10016}, {65535, 131073}, {262145, 300000}, {size - 17, size - 1}} {
					var part bytes.Buffer
					if err := u.Stream(t.Context(), nzb.ID, name, at[0], at[1], &part); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(part.Bytes(), whole.Bytes()[at[0]:at[1]+1]) {
						t.Errorf("range %d-%d differs from the whole file", at[0], at[1])
					}
				}
			})
		}
	}
}

// The length of this file is 14 bytes more than a multiple of the AES block
// size. Plain entries must end exactly with the file, although the archive goes
// on after them. Encrypted ones must keep the two bytes that fill the last block.
func TestImportedTailIsExact(t *testing.T) {
	const size = 30014
	archive, err := os.ReadFile(filepath.Join("archive", "testdata", "7z-tail", "movie.7z"))
	if err != nil {
		t.Fatal(err)
	}
	want := archive[32 : 32+size] // the entry starts after the signature header

	for _, tc := range []struct {
		dir, password string
		end           int64
	}{
		{"7z-tail", "", size - 1},
		{"zip-tail", "", size - 1},
		{"7z-aes-tail", "secret", size + 1},
		{"rar5-aes-tail", "secret", size + 1},
		{"rar4-aes-tail", "secret", size + 1},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			server, err := nntpd.New(nntpd.Config{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(server.Close)
			document := postDirectory(t, server, filepath.Join("archive", "testdata", tc.dir), tc.password, 10000, false)

			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			host, port := server.Addr()
			cfg := config.Get()
			cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
			cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}
			u, err := New()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = u.Close() })

			nzb, groups, err := u.Parse(t.Context(), "Release.nzb", document, "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := u.Process(t.Context(), nzb, groups); err != nil {
				t.Fatal(err)
			}
			stored, err := u.GetNZB(nzb.ID)
			if err != nil {
				t.Fatal(err)
			}
			file := stored.Files[0]
			if end := file.Segments[len(file.Segments)-1].EndOffset; file.Size != size || end != tc.end {
				t.Errorf("file has %d bytes and its last segment ends at %d, want %d and %d", file.Size, end, size, tc.end)
			}
			for _, from := range []int64{0, size - 20, size - 1} {
				var got bytes.Buffer
				if err := u.Stream(t.Context(), nzb.ID, file.Name, from, size-1, &got); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Bytes(), want[from:]) {
					t.Errorf("the bytes from %d to the end are wrong", from)
				}
			}
		})
	}
}

// All imports must share one article cache: its budget is only a limit on the
// memory of the process if nothing parses outside it.
func TestImportsShareOneArticleBudget(t *testing.T) {
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	// Parse only downloads articles when the names in the post say nothing.
	document := postDirectory(t, server, filepath.Join("archive", "testdata", "rar5-multi"), "", 10000, true)

	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	host, port := server.Addr()
	cfg := config.Get()
	cfg.Usenet.DiskBufferPath = filepath.Join(t.TempDir(), "streams")
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 8}}
	cfg.Usenet.ParseMemory = "96MB"
	u, err := New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })

	if _, _, err := u.Parse(t.Context(), "First.nzb", document, ""); err != nil {
		t.Fatal(err)
	}
	first := u.Stats()["analyzer"].(parser.ArticleMetrics)
	if first.BudgetBytes != 96<<20 {
		t.Errorf("budget = %d bytes, want the configured 96 MB", first.BudgetBytes)
	}
	if first.NetworkBodies == 0 {
		t.Fatal("Parse downloaded its articles outside the shared cache")
	}

	nzb, groups, err := u.Parse(t.Context(), "Second.nzb", document, "")
	if err != nil {
		t.Fatal(err)
	}
	second := u.Stats()["analyzer"].(parser.ArticleMetrics)
	if second.NetworkBodies != first.NetworkBodies || second.CacheHits == first.CacheHits {
		t.Errorf("the second Parse did not use the articles of the first: %+v, then %+v", first, second)
	}

	if _, err := u.Process(t.Context(), nzb, groups); err != nil {
		t.Fatal(err)
	}
	if processed := u.Stats()["analyzer"].(parser.ArticleMetrics); processed.BodyRequests == second.BodyRequests {
		t.Error("Process read its articles outside the shared cache")
	}
}

// postDirectory uploads the files of dir in name order and returns their NZB.
// Old RAR sets (movie.rar, movie.r00, ...) then have their first volume last.
func postDirectory(t *testing.T, server *nntpd.Server, dir, password string, articleSize int, obfuscate bool) []byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var nzb strings.Builder
	fmt.Fprintf(&nzb, `<?xml version="1.0" encoding="UTF-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"><head><meta type="password">%s</meta></head>`, password)
	for i, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		name := entry.Name()
		if obfuscate {
			sum := sha256.Sum256([]byte(name))
			name = hex.EncodeToString(sum[:10])
		}
		parts := (len(data) + articleSize - 1) / articleSize
		fmt.Fprintf(&nzb, `<file poster="p" date="1700000000" subject="%s"><groups><group>alt.test</group></groups><segments>`,
			html.EscapeString(fmt.Sprintf(`[%d/%d] - "%s" yEnc (1/%d)`, i+1, len(entries), name, parts)))
		for part := range parts {
			offset := part * articleSize
			body := data[offset:min(offset+articleSize, len(data))]
			encoded := nntpd.Encode(body, name, part+1, int64(len(data)), int64(offset))
			id := fmt.Sprintf("f%d-p%d@serve", i, part+1)
			server.AddArticle("<"+id+">", encoded)
			fmt.Fprintf(&nzb, `<segment bytes="%d" number="%d">%s</segment>`, len(encoded), part+1, id)
		}
		nzb.WriteString(`</segments></file>`)
	}
	nzb.WriteString(`</nzb>`)
	return []byte(nzb.String())
}

// goldenHash returns the content hash that the parser's golden file records.
func goldenHash(t *testing.T, golden, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("parser", "testdata", "golden", golden+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var files []struct {
		Path string `json:"internal_path"`
		Hash string `json:"sha256"`
	}
	if err := json.Unmarshal(data, &files); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if file.Path == name {
			return file.Hash
		}
	}
	t.Fatalf("%s is not in the %s golden file", name, golden)
	return ""
}
