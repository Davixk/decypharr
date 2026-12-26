package main

import (
	"bytes"
	"fmt"
	"io"
	"strings"
)

type report struct {
	OK bool `json:"ok"`
	// Problems are the faults that make OK false, in short.
	Problems []string      `json:"problems"`
	StateDir string        `json:"state_dir"`
	Config   string        `json:"config_error,omitempty"`
	Stores   []storeReport `json:"stores"`
	Metas    metasReport   `json:"usenet_meta"`
	Archive  archiveReport `json:"nzb_archive"`
	Cross    crossReport   `json:"cross_references"`
}

// conclude collects what a restore would lose. The rest is only worth knowing: a torn
// last record, wrong segment maps, orphans, and files that the metadata does not have.
func (r *report) conclude() {
	r.Problems = []string{}
	problem := func(format string, args ...any) { r.Problems = append(r.Problems, fmt.Sprintf(format, args...)) }
	if r.Config != "" {
		problem("config.json: %s", r.Config)
	}
	for _, store := range r.Stores {
		if store.Error != "" {
			problem("store %s cannot be opened: %s", store.Name, store.Error)
		}
		if n := len(store.Undecodable); n > 0 {
			problem("store %s has %d undecodable records", store.Name, n)
		}
		if store.LostRecords > 0 {
			problem("store %s is damaged in the middle and would open without its last %d intact records", store.Name, store.LostRecords)
		}
	}
	if r.Metas.Error != "" {
		problem("usenet metadata: %s", r.Metas.Error)
	}
	if n := r.undecodableMetas(); n > 0 {
		problem("%d usenet metadata files cannot be decoded", n)
	}
	if n := len(r.Cross.MissingMeta); n > 0 {
		problem("%d usenet entries have no metadata", n)
	}
	if r.Archive.Error != "" {
		problem("NZB archive: %s", r.Archive.Error)
	}
	if n := len(r.Archive.Unreadable); n > 0 {
		problem("%d archived NZBs cannot be read", n)
	}
	r.OK = len(r.Problems) == 0
}

func (r *report) undecodableMetas() (n int) {
	for _, meta := range r.Metas.Metas {
		if meta.Error != "" {
			n++
		}
	}
	return n
}

// maxListed bounds each list of the text report. The JSON has all of it.
const maxListed = 20

func (r *report) print(w io.Writer) error {
	var out bytes.Buffer
	line := func(format string, args ...any) { _, _ = fmt.Fprintf(&out, format+"\n", args...) }
	list := func(title string, items []string) {
		if len(items) == 0 {
			return
		}
		line("  %s: %d", title, len(items))
		for _, item := range items[:min(len(items), maxListed)] {
			line("    %s", item)
		}
		if more := len(items) - maxListed; more > 0 {
			line("    ... and %d more, see -json", more)
		}
	}
	faults := func(faults []fault) (items []string) {
		for _, f := range faults {
			items = append(items, f.ID+": "+f.Error)
		}
		return items
	}
	refs := func(refs []entryRef) (items []string) {
		for _, ref := range refs {
			item := ref.NZOID + " " + ref.Name
			if len(ref.Files) > 0 {
				item += ": " + strings.Join(ref.Files, ", ")
			}
			items = append(items, item)
		}
		return items
	}

	line("State %s", r.StateDir)
	line("\nStores")
	for _, store := range r.Stores {
		if store.Error != "" {
			line("  %-13s %s", store.Name, store.Error)
			continue
		}
		line("  %-13s %d records, %d undecodable", store.Name, store.Records, len(store.Undecodable))
		list("undecodable", faults(store.Undecodable))
		if store.TornTailBytes > 0 {
			line("    torn tail: %d bytes discarded, %d intact records in them", store.TornTailBytes, store.LostRecords)
		}
		if store.RecoveredFrom != "" {
			line("    read from %s, left by an interrupted compaction", store.RecoveredFrom)
		}
		if store.OldFormat != 0 {
			line("    in the old format %d", store.OldFormat)
		}
	}

	files := 0
	var undecodable, wrong []string
	for _, meta := range r.Metas.Metas {
		files += meta.Files
		if meta.Error != "" {
			undecodable = append(undecodable, meta.NZOID+": "+meta.Error)
		}
		for _, f := range meta.MapFaults {
			wrong = append(wrong, meta.NZOID+": "+f.Error)
		}
	}
	line("\nUsenet metadata")
	line("  %d, with %d files", len(r.Metas.Metas), files)
	list("undecodable", undecodable)
	list("files with a wrong segment map", wrong)

	line("\nNZB archive")
	line("  %d NZBs, %d bytes", r.Archive.NZBs, r.Archive.Bytes)
	list("unreadable", faults(r.Archive.Unreadable))

	line("\nCross-references")
	if c := r.Cross; c.Skipped != "" {
		line("  not checked: %s", c.Skipped)
	} else {
		line("  usenet entries: %d, of which %d have an NZB on disk and %d do not", c.UsenetEntries, len(c.NZBs), c.WithoutNZB)
		list("entries without metadata", refs(c.MissingMeta))
		list("queue rows without metadata", refs(c.QueuedMissingMeta))
		list("entries with files that their metadata does not have", refs(c.MissingFiles))
		list("metadata without an entry", c.OrphanMetas)
		list("archived NZBs without an entry", c.OrphanArchives)
	}

	if r.OK {
		line("\nOK")
	} else {
		line("\nFAULTY")
		for _, problem := range r.Problems {
			line("  %s", problem)
		}
	}
	_, err := out.WriteTo(w)
	return err
}
