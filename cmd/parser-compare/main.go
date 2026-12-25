// Command parser-compare parses NZB files with THIS build's usenet parser and
// prints one canonical JSON fingerprint per NZB on stdout, optionally next to
// the fingerprint of the entry's stored meta. Build it from two commits (the
// live parser and a candidate) and diff the outputs: any difference on an
// entry that streams correctly today is a stop sign.
//
// It is READ-ONLY for decypharr: it never writes config, metas or any store.
// It reads article headers over NNTP the same way an import does, with a hard
// cap on connections across all providers.
//
//	parser-compare -config /tmp/cfgcopy -meta-dir /path/usenet/meta -max-conns 8 a.nzb b.nzb ... > out.jsonl
//
// Each NZB's id is its filename stem (<nzo_id>.nzb), matched to <nzo_id>.meta.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

type fileFingerprint struct {
	Name         string `json:"name"`
	InternalPath string `json:"internal_path,omitempty"`
	Size         int64  `json:"size"`
	Stored       bool   `json:"stored"`
	Encrypted    bool   `json:"encrypted,omitempty"`
	Segments     int    `json:"segments"`
	FirstOffset  int64  `json:"first_offset"`
	LastEnd      int64  `json:"last_end"`
	SegmentHash  string `json:"segment_hash"`
}

type nzbFingerprint struct {
	Error     string            `json:"error,omitempty"`
	TotalSize int64             `json:"total_size"`
	Files     []fileFingerprint `json:"files"`
}

type result struct {
	ID       string          `json:"id"`
	Parser   *nzbFingerprint `json:"parser"`
	Stored   *nzbFingerprint `json:"stored,omitempty"`
	TookMS   int64           `json:"took_ms"`
	Identity string          `json:"parser_matches_stored"`
}

func fingerprint(nzb *storage.NZB) *nzbFingerprint {
	fp := &nzbFingerprint{TotalSize: nzb.TotalSize}
	for _, f := range nzb.Files {
		if f.IsDeleted {
			continue
		}
		h := sha256.New()
		for _, s := range f.Segments {
			fmt.Fprintf(h, "%s|%d|%d|%d|%d\n", s.MessageID, s.Bytes, s.StartOffset, s.EndOffset, s.SegmentDataStart)
		}
		ff := fileFingerprint{
			Name:         f.Name,
			InternalPath: f.InternalPath,
			Size:         f.Size,
			Stored:       f.IsStored,
			Encrypted:    f.IsEncrypted,
			Segments:     len(f.Segments),
			SegmentHash:  hex.EncodeToString(h.Sum(nil))[:16],
		}
		if n := len(f.Segments); n > 0 {
			ff.FirstOffset = f.Segments[0].StartOffset
			ff.LastEnd = f.Segments[n-1].EndOffset
		}
		fp.Files = append(fp.Files, ff)
	}
	sort.Slice(fp.Files, func(i, j int) bool {
		if fp.Files[i].Name != fp.Files[j].Name {
			return fp.Files[i].Name < fp.Files[j].Name
		}
		return fp.Files[i].InternalPath < fp.Files[j].InternalPath
	})
	return fp
}

func sameFiles(a, b *nzbFingerprint) bool {
	if a == nil || b == nil || a.Error != "" || b.Error != "" || len(a.Files) != len(b.Files) {
		return false
	}
	for i := range a.Files {
		x, y := a.Files[i], b.Files[i]
		if x.Name != y.Name || x.Size != y.Size || x.Segments != y.Segments || x.SegmentHash != y.SegmentHash {
			return false
		}
	}
	return true
}

func main() {
	configDir := flag.String("config", "", "directory holding a COPY of decypharr's config.json (required)")
	metaDir := flag.String("meta-dir", "", "decypharr's usenet/meta directory, read-only (optional)")
	maxConns := flag.Int("max-conns", 8, "hard cap on NNTP connections across ALL providers")
	timeout := flag.Duration("timeout", 5*time.Minute, "per-NZB parse+process timeout")
	dumpDir := flag.String("dump", "", "directory to write a full per-segment table for each NZB (parser + stored), for diffing a mismatch")
	flag.Parse()
	if *configDir == "" || flag.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "usage: parser-compare -config <dir-with-config-copy> [-meta-dir <usenet/meta>] [-max-conns 8] <nzb>...")
		os.Exit(2)
	}
	if *maxConns < 1 {
		*maxConns = 1
	}

	logger := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339}).Level(zerolog.WarnLevel).With().Timestamp().Logger()

	config.SetConfigPath(*configDir)
	cfg := config.Get()
	providers := len(cfg.Usenet.Providers)
	if providers == 0 {
		fmt.Fprintln(os.Stderr, "no usenet providers in the config copy")
		os.Exit(1)
	}
	// Split the budget across providers so the TOTAL never exceeds maxConns.
	perProvider := *maxConns / providers
	if perProvider < 1 {
		perProvider = 1
	}
	for i := range cfg.Usenet.Providers {
		cfg.Usenet.Providers[i].MaxConnections = perProvider
	}
	cfg.Usenet.MaxConnections = perProvider
	cfg.Usenet.ProcessingMaxConnections = perProvider
	fmt.Fprintf(os.Stderr, "parser-compare: %d providers × %d connections = %d total\n", providers, perProvider, providers*perProvider)

	client, err := nntp.NewClient(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "nntp client: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()
	p := parser.NewParser(client, perProvider, logger)

	enc := json.NewEncoder(os.Stdout)
	for _, path := range flag.Args() {
		id := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
		res := result{ID: id}

		start := time.Now()
		content, readErr := os.ReadFile(path)
		if readErr != nil {
			res.Parser = &nzbFingerprint{Error: "read: " + readErr.Error()}
		} else {
			ctx, cancel := context.WithTimeout(context.Background(), *timeout)
			nzb, groups, parseErr := p.Parse(ctx, filepath.Base(path), content)
			if parseErr == nil {
				nzb, parseErr = p.Process(ctx, nzb, groups)
			}
			cancel()
			if parseErr != nil {
				res.Parser = &nzbFingerprint{Error: parseErr.Error()}
			} else {
				res.Parser = fingerprint(nzb)
				dumpSegments(*dumpDir, id+".parser.tsv", nzb)
			}
		}
		res.TookMS = time.Since(start).Milliseconds()

		if *metaDir != "" {
			f, openErr := os.Open(filepath.Join(*metaDir, id+".meta"))
			if openErr != nil {
				res.Stored = &nzbFingerprint{Error: "meta: " + openErr.Error()}
			} else {
				data, _ := io.ReadAll(f)
				_ = f.Close()
				stored, decErr := usenet.DecodeMeta(data)
				if decErr != nil {
					res.Stored = &nzbFingerprint{Error: "decode: " + decErr.Error()}
				} else {
					res.Stored = fingerprint(stored)
					dumpSegments(*dumpDir, id+".stored.tsv", stored)
				}
			}
			if sameFiles(res.Parser, res.Stored) {
				res.Identity = "yes"
			} else {
				res.Identity = "NO"
			}
		}
		if err := enc.Encode(res); err != nil {
			fmt.Fprintf(os.Stderr, "encode: %v\n", err)
		}
	}
}

// dumpSegments writes one line per segment (file, index, bytes, start, end,
// data-start, message-id) so two maps can be diffed field by field.
func dumpSegments(dir, name string, nzb *storage.NZB) {
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "dump: %v\n", err)
		return
	}
	f, err := os.Create(filepath.Join(dir, name))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dump: %v\n", err)
		return
	}
	defer f.Close()
	fmt.Fprintln(f, "file\tinternal\tidx\tbytes\tstart\tend\tdata_start\tmessage_id")
	for _, file := range nzb.Files {
		if file.IsDeleted {
			continue
		}
		for i, s := range file.Segments {
			fmt.Fprintf(f, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n", file.Name, file.InternalPath, i, s.Bytes, s.StartOffset, s.EndOffset, s.SegmentDataStart, s.MessageID)
		}
	}
}
