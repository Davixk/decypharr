package main

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sourcegraph/conc/iter"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

const (
	metaExtension = ".meta"
	workers       = 4 // each holds the segment map of one NZB
)

type metasReport struct {
	Error string       `json:"error,omitempty"` // the directory cannot be read
	Metas []metaReport `json:"metas"`
}

type metaReport struct {
	NZOID string `json:"nzo_id"`
	Error string `json:"error,omitempty"` // it cannot be decoded
	Files int    `json:"files"`
	// MapFaults are files whose segments do not add up to the file. The parser refuses
	// such an NZB today, but older versions stored them. A repair rebuilds the map.
	MapFaults []fault `json:"map_faults,omitempty"`

	nzb *storage.NZB // without its segments
}

// checkMetas decodes every metadata file and returns them by id. One that cannot be
// decoded has a nil value.
func checkMetas(dir string, r *metasReport) map[string]*storage.NZB {
	names, err := filesWith(dir, metaExtension)
	if err != nil {
		r.Error = err.Error()
	}
	mapper := iter.Mapper[string, metaReport]{MaxGoroutines: workers}
	r.Metas = mapper.Map(names, func(name *string) metaReport { return checkMeta(dir, *name) })
	metas := make(map[string]*storage.NZB, len(names))
	for _, meta := range r.Metas {
		metas[meta.NZOID] = meta.nzb
	}
	return metas
}

func checkMeta(dir, name string) (r metaReport) {
	r.NZOID = strings.TrimSuffix(name, metaExtension)
	// The decoder trusts the lengths in the file.
	defer func() {
		if cause := recover(); cause != nil {
			r = metaReport{NZOID: r.NZOID, Error: fmt.Sprintf("the decoder failed: %v", cause)}
		}
	}()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		r.Error = err.Error()
		return r
	}
	nzb, err := usenet.DecodeMeta(data)
	if err != nil {
		r.Error = err.Error()
		return r
	}
	if nzb.ID != r.NZOID { // the old format takes an empty file for an empty NZB
		r.Error = fmt.Sprintf("it describes the NZB %q", nzb.ID)
		return r
	}
	r.Files, r.nzb = len(nzb.Files), nzb
	ids := nzb.FileIDs()
	for i := range nzb.Files {
		if err := parser.CheckSegmentMap(&nzb.Files[i]); err != nil {
			r.MapFaults = append(r.MapFaults, fault{ids[i], err.Error()})
		}
		nzb.Files[i].Segments = nil
	}
	return r
}

type archiveReport struct {
	Error      string  `json:"error,omitempty"` // the directory cannot be read
	NZBs       int     `json:"nzbs"`
	Bytes      int64   `json:"bytes"`
	Unreadable []fault `json:"unreadable"`
}

// checkArchive reads every archived NZB and returns the ids.
func checkArchive(usenetDir string, r *archiveReport) []string {
	r.Unreadable = []fault{}
	dir := filepath.Join(usenetDir, usenet.NZBArchiveDir)
	names, err := filesWith(dir, usenet.NZBArchiveExtension)
	if err != nil {
		r.Error = err.Error()
	}
	type result struct {
		size int64
		err  error
	}
	mapper := iter.Mapper[string, result]{MaxGoroutines: workers}
	results := mapper.Map(names, func(name *string) (r result) {
		path := filepath.Join(dir, *name)
		if info, err := os.Stat(path); err == nil {
			r.size = info.Size()
		}
		_, r.err = usenet.ReadNZBFile(path)
		return r
	})
	ids := make([]string, len(names))
	for i, result := range results {
		ids[i] = strings.TrimSuffix(names[i], usenet.NZBArchiveExtension)
		r.NZBs++
		r.Bytes += result.size
		if result.err != nil {
			r.Unreadable = append(r.Unreadable, fault{ids[i], result.err.Error()})
		}
	}
	return ids
}

// filesWith lists the files in dir with an extension. A missing dir has none: a state
// without usenet is complete, and entries that need it are reported on their own.
func filesWith(dir, extension string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), extension) {
			names = append(names, entry.Name())
		}
	}
	return names, err
}

type crossReport struct {
	Skipped string `json:"skipped,omitempty"` // why nothing below was checked

	UsenetEntries int `json:"usenet_entries"`
	// MissingMeta are entries that cannot be served, as their segment map is gone.
	MissingMeta []entryRef `json:"missing_meta"`
	// QueuedMissingMeta are rows of the queue alone. They hold no library content.
	QueuedMissingMeta []entryRef `json:"queued_missing_meta"`
	OrphanMetas       []string   `json:"orphan_metas"`
	// MissingFiles are entries that list files which their metadata does not have.
	MissingFiles []entryRef `json:"missing_files"`
	// NZBs are the readable NZB files on disk, by entry. WithoutNZB counts the entries
	// that have none.
	NZBs           map[string][]string `json:"nzbs"`
	WithoutNZB     int                 `json:"without_nzb"`
	OrphanArchives []string            `json:"orphan_archives"`
}

type entryRef struct {
	NZOID string   `json:"nzo_id"`
	Name  string   `json:"name"`
	Files []string `json:"files,omitempty"`
}

func (r *report) crossReference(usenetDir string, rows *entryRows, metas map[string]*storage.NZB, archived []string) {
	c := &r.Cross
	*c = crossReport{MissingMeta: []entryRef{}, QueuedMissingMeta: []entryRef{}, OrphanMetas: []string{}, MissingFiles: []entryRef{}, NZBs: map[string][]string{}, OrphanArchives: []string{}}
	if !rows.complete {
		// Everything would look like an orphan.
		c.Skipped = "an entry store cannot be read"
		return
	}
	entries := maps.Clone(rows.queued)
	maps.Copy(entries, rows.main)
	for _, id := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[id]
		if !entry.IsNZB() {
			continue
		}
		c.UsenetEntries++
		nzb, exists := metas[id]
		if !exists {
			switch ref := (entryRef{NZOID: id, Name: entry.Name}); {
			case rows.main[id] != nil:
				c.MissingMeta = append(c.MissingMeta, ref)
			case entry.Magnet == "": // else it still waits to be parsed
				c.QueuedMissingMeta = append(c.QueuedMissingMeta, ref)
			}
		}
		if missing := missingFiles(entry, metas); len(missing) > 0 {
			c.MissingFiles = append(c.MissingFiles, entryRef{id, entry.Name, missing})
		}
		if nzb == nil {
			nzb = &storage.NZB{ID: id, Name: entry.Name, Generation: entry.NZBGeneration}
		}
		if found := nzbsOnDisk(usenetDir, nzb); len(found) > 0 {
			c.NZBs[id] = found
		} else {
			c.WithoutNZB++
		}
	}
	for _, id := range slices.Sorted(maps.Keys(metas)) {
		if !rows.known[strings.ToLower(id)] {
			c.OrphanMetas = append(c.OrphanMetas, id)
		}
	}
	for _, id := range archived {
		if !rows.known[strings.ToLower(id)] {
			c.OrphanArchives = append(c.OrphanArchives, id)
		}
	}
}

// missingFiles returns the files of an entry that its metadata does not have. Without
// readable metadata there is nothing to say about them.
func missingFiles(entry *storage.Entry, metas map[string]*storage.NZB) (missing []string) {
	for name, file := range entry.Files {
		if file == nil || file.Deleted {
			continue
		}
		id := file.InfoHash
		if id == "" {
			id = entry.InfoHash
		}
		if nzb := metas[id]; nzb != nil && nzb.ResolveFile(name) < 0 {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	return missing
}

// nzbsOnDisk returns the readable NZB files of an entry, relative to usenetDir.
func nzbsOnDisk(usenetDir string, nzb *storage.NZB) (found []string) {
	paths := usenet.NZBFilePaths(usenetDir, nzb)
	if nzb.Path != "" { // an absolute path on the machine of the instance
		paths = append(paths, filepath.Join(usenetDir, "nzbs", filepath.Base(nzb.Path)))
	}
	for _, path := range paths {
		if _, err := usenet.ReadNZBFile(path); err != nil {
			continue
		}
		if rel, err := filepath.Rel(usenetDir, path); err == nil && !slices.Contains(found, rel) {
			found = append(found, rel)
		}
	}
	return found
}
