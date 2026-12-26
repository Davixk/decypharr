// Command state-verify checks a copy of decypharr's state offline: can every record
// and every usenet metadata file be decoded, and do they belong together? It is the
// restore check of a backup.
//
// IT NEVER WRITES TO ITS INPUT. appendstore has no read-only mode: Open creates a lock
// file, opens the log for writing, cuts off a torn record, finishes an interrupted
// compaction and upgrades old formats. (Store.ReadOnly only tells that a log has a
// feature unknown to the build.) So every store is copied to a private temporary
// directory first and opened there. Everything else is only read.
//
// It uses no network. It refuses the state of a running instance, as a copy taken from
// that is not consistent.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/sirrobot01/decypharr/internal/config"
)

// Exit codes. A backup job must alarm on both 1 and 2.
const (
	exitOK      = 0
	exitFaulty  = 1 // the state has a fault that a restore would inherit
	exitNoCheck = 2 // nothing was checked
)

type options struct {
	stateDir string
	tmpDir   string
	liveDirs []string
	force    bool
	json     bool
}

func main() {
	fs := flag.NewFlagSet("state-verify", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintf(fs.Output(), "Usage: state-verify [flags] <copy of the state directory>\n\n"+
			"Checks a copy of decypharr's state (config.json, db, usenet) without writing to it.\n"+
			"Exits with 1 if something cannot be decoded or an entry has no metadata, with 2 if it could not check.\n\n")
		fs.PrintDefaults()
	}
	opts := options{liveDirs: defaultLiveDirs()}
	fs.BoolVar(&opts.json, "json", false, "print the full report as JSON")
	fs.BoolVar(&opts.force, "force", false, "check even the state of a running instance; what is written meanwhile can look like a fault")
	fs.StringVar(&opts.tmpDir, "tmp", os.TempDir(), "directory for the private copy of the stores")
	fs.Func("live", "state directory of the running instance, which is refused (default "+strings.Join(opts.liveDirs, ", ")+")", func(dir string) error {
		opts.liveDirs = append(opts.liveDirs, dir)
		return nil
	})
	if err := fs.Parse(os.Args[1:]); errors.Is(err, flag.ErrHelp) {
		os.Exit(exitOK)
	} else if err != nil {
		os.Exit(exitNoCheck)
	}
	if fs.NArg() != 1 {
		fs.Usage()
		os.Exit(exitNoCheck)
	}
	opts.stateDir = fs.Arg(0)
	os.Exit(run(opts, os.Stdout, os.Stderr))
}

// defaultLiveDirs are where an instance keeps its state: the image, and main without
// the -config flag.
func defaultLiveDirs() []string {
	dirs := []string{"/app"}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, ".decypharr"))
	}
	return dirs
}

func run(opts options, stdout, stderr io.Writer) int {
	report, err := verify(opts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "state-verify: nothing was checked: %v\n", err)
		return exitNoCheck
	}
	if opts.json {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		err = encoder.Encode(report)
	} else {
		err = report.print(stdout)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "state-verify: write the report: %v\n", err)
		return exitNoCheck
	}
	if !report.OK {
		return exitFaulty
	}
	return exitOK
}

func verify(opts options) (*report, error) {
	if info, err := os.Stat(filepath.Join(opts.stateDir, "db")); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%s is not a state directory, it has no db directory", opts.stateDir)
	}
	if !opts.force {
		if err := refuseLive(opts.stateDir, opts.liveDirs); err != nil {
			return nil, err
		}
	}
	inside, err := isInside(opts.tmpDir, opts.stateDir)
	if err != nil {
		return nil, err
	}
	if inside {
		return nil, fmt.Errorf("the temporary directory %s is inside the state directory, choose another with -tmp", opts.tmpDir)
	}
	tmp, err := os.MkdirTemp(opts.tmpDir, "state-verify-") // only the owner has access
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	// Nothing here should load the config. If a package does, it must not create
	// one in the state directory.
	config.SetConfigPath(tmp)

	r := &report{StateDir: opts.stateDir, Config: checkConfig(opts.stateDir)}
	rows := newEntryRows()
	for _, spec := range stores {
		store, err := checkStore(filepath.Join(opts.stateDir, "db"), tmp, spec, rows)
		if err != nil {
			return nil, fmt.Errorf("copy the %s store: %w", spec.name, err)
		}
		r.Stores = append(r.Stores, store)
	}
	usenetDir := filepath.Join(opts.stateDir, "usenet")
	metas := checkMetas(filepath.Join(usenetDir, "meta"), &r.Metas)
	archived := checkArchive(usenetDir, &r.Archive)
	r.crossReference(usenetDir, rows, metas, archived)
	r.conclude()
	return r, nil
}

func checkConfig(stateDir string) string {
	data, err := os.ReadFile(filepath.Join(stateDir, "config.json"))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return "missing"
	case err != nil:
		return err.Error()
	case !json.Valid(data): // it holds secrets, so do not say where
		return "not valid JSON"
	}
	return ""
}

// refuseLive returns an error if an instance may be using stateDir.
func refuseLive(stateDir string, liveDirs []string) error {
	state, err := os.Stat(stateDir)
	if err != nil {
		return err
	}
	for _, dir := range liveDirs {
		if live, err := os.Stat(dir); err == nil && os.SameFile(state, live) {
			return fmt.Errorf("%s is where the instance itself keeps its state; check a copy, or use -force", stateDir)
		}
	}
	for _, spec := range stores {
		path := filepath.Join(stateDir, "db", spec.name+".db.lock")
		held, err := lockHeld(path)
		if err != nil {
			return fmt.Errorf("cannot tell if %s is in use: %w; check a copy, or use -force", path, err)
		}
		if held {
			return fmt.Errorf("a running instance holds %s; check a copy, or use -force", path)
		}
	}
	return nil
}

// isInside reports whether path is dir or below it.
func isInside(path, dir string) (bool, error) {
	resolve := func(path string) (string, error) {
		path, err := filepath.Abs(path)
		if err != nil {
			return "", err
		}
		return filepath.EvalSymlinks(path)
	}
	path, err := resolve(path)
	if err != nil {
		return false, err
	}
	if dir, err = resolve(dir); err != nil {
		return false, err
	}
	rel, err := filepath.Rel(dir, path)
	return err == nil && filepath.IsLocal(rel), nil
}
