// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3 converts an AWS S3 Inventory report (its manifest.json
// and CSV, Parquet or ORC files) into a Swath dataset: the current objects
// (swath/s3-objects/v1) or every version (swath/s3-versions/v1), with the
// inventory's own fields as extra columns, written as a listing writes
// its dataset (the same part writer, manifest, publication and cut file),
// locally or to a bucket.
//
// An inventory promises no order. The stream path (Mode "stream") reads
// each file in parallel and encodes it as it comes, checking every row's
// order, and repairs locally what is out of order; the range path sorts
// with the duckdb command line. Mode "auto" streams, and sorts by range
// when streaming cannot finish (importer.FallbackError).
package s3

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// The modes (Options.Mode).
const (
	ModeAuto   = "auto"
	ModeStream = "stream"
	ModeRange  = "range"
	ModeDirect = "direct"
)

// Modes are the modes Options.Mode takes.
var Modes = []string{ModeAuto, ModeStream, ModeRange, ModeDirect}

// Options configure an import.
type Options struct {
	Source      string // a manifest.json, its directory, or s3://BUCKET/PATH[/manifest.json]
	Out         string // a local dataset directory, or a bucket URI (Remote)
	Overwrite   bool   // replace a dataset of the same schema in a local Out
	AllVersions bool
	Mode        string // ModeAuto when ""
	SeedFrom    string // a prior dataset of the bucket: the range path's splitters
	Workers     int    // files read, runs encoded and duckdb threads at once (default: CPUs)
	PartSize    int64  // encoded bytes a part (default parquetout.DefaultPartSize)
	Buckets     int    // range buckets (0: by input size)
	DuckDB      string // the duckdb command (default "duckdb" on PATH)
	Scratch     string // where staged and temporary files go (default: in the output's workspace, or the system's temporary directory)
	// Prefix is the inventory configuration's prefix filter, which the
	// manifest does not record: the dataset's scope, every key checked
	// against it. "" is the whole bucket.
	Prefix string
	Read   SourceOptions
	// Remote, set when Out is a bucket: the destination, with its own
	// credentials and endpoint (its Location is Out).
	Remote *inventory.RemoteOutput
	// Log, if set, receives progress lines.
	Log func(string)
}

// Report is an import's account, the --report file. Source and Output
// are as given, any credentials in them redacted (registry.RedactPlace).
type Report struct {
	Source         string               `json:"source"`
	Manifest       string               `json:"manifest"`
	Format         string               `json:"format"`
	Bucket         string               `json:"bucket"`
	InventoryTaken string               `json:"inventory_created,omitempty"`
	Files          int                  `json:"files"`
	InputBytes     int64                `json:"input_bytes"`
	SchemaID       string               `json:"schema_id"`
	ExtraColumns   []string             `json:"extra_columns"`
	Dropped        []string             `json:"dropped_columns"`
	ModeRequested  string               `json:"mode_requested"`
	ModeUsed       string               `json:"mode_used"`
	Fallback       string               `json:"fallback_reason,omitempty"`
	Stream         *StreamStats         `json:"stream,omitempty"`
	Range          *RangeStats          `json:"range,omitempty"`
	DuckDB         *importer.DuckDBInfo `json:"duckdb,omitempty"`
	Output         string               `json:"output"`
	Replaced       bool                 `json:"replaced,omitempty"`
	Rows           int64                `json:"rows"`
	Parts          int                  `json:"parts"`
	ParquetBytes   int64                `json:"parquet_bytes"`
	ObjectBytes    *int64               `json:"committed_object_bytes,omitempty"`
	Cuts           string               `json:"cuts_file"` // written, or why not
	Timings        importer.Timings     `json:"timings"`
}

// job is one import's state.
type job struct {
	opt      Options
	inv      *Inventory
	rules    rules
	schema   *schema.Schema[Object]
	work     string // where runs are encoded
	scratch  string // staged, spooled and temporary files
	workers  int
	partSize int64
	duck     *importer.Duck
	duckMu   sync.Mutex
	memory   chan struct{} // one in-memory sort at a time
	seq      atomic.Int64
	rep      *Report
	logMu    sync.Mutex
}

func (im *job) logf(format string, a ...any) {
	if im.opt.Log == nil {
		return
	}
	im.logMu.Lock()
	defer im.logMu.Unlock()
	im.opt.Log(fmt.Sprintf(format, a...))
}

// Run imports opt.Source into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	if opt.Mode == "" {
		opt.Mode = ModeAuto
	}
	rep := &Report{Source: registry.RedactPlace(opt.Source), ModeRequested: opt.Mode, Output: registry.RedactPlace(opt.Out),
		Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	switch {
	case !isMode(opt.Mode):
		return rep, fmt.Errorf("--mode %q: want one of %s", opt.Mode, strings.Join(Modes, ", "))
	case opt.Workers < 0, opt.PartSize < 0, opt.Buckets < 0:
		return rep, errors.New("--workers, --part-size and --buckets cannot be negative")
	case opt.SeedFrom != "" && opt.Mode != ModeRange && opt.Mode != ModeAuto:
		return rep, fmt.Errorf("--seed-from: --mode %s does not route by range", opt.Mode)
	case opt.Remote != nil && opt.Overwrite:
		return rep, errors.New("--overwrite: replacing a dataset in a bucket is not supported; write to another prefix")
	}
	im := &job{opt: opt, rep: rep, workers: opt.Workers, partSize: opt.PartSize, memory: make(chan struct{}, 1)}
	if im.workers == 0 {
		im.workers = runtime.GOMAXPROCS(0)
	}
	if im.partSize == 0 {
		im.partSize = parquetout.DefaultPartSize
	}
	inv, rs, err := Load(ctx, opt.Source, opt.Read)
	if err != nil {
		return rep, err
	}
	im.inv = inv
	rep.Manifest, rep.Format, rep.Bucket, rep.Files, rep.InputBytes = inv.Manifest, inv.Format, inv.Bucket, len(inv.Files), inv.Bytes()
	if !inv.Created.IsZero() {
		rep.InventoryTaken = inv.Created.Format(time.RFC3339Nano)
	}
	rep.Dropped = inv.Dropped()
	if opt.AllVersions && !inv.HasVersions() {
		return rep, errNoVersions
	}
	im.rules = rules{bucket: inv.Bucket, prefix: opt.Prefix, versions: opt.AllVersions}
	im.schema = newSchema(opt.AllVersions, inv.present)
	rep.SchemaID = im.schema.ID
	rep.ExtraColumns = []string{}
	for _, c := range im.schema.Columns[len(im.schema.Columns)-extras(im.schema):] {
		rep.ExtraColumns = append(rep.ExtraColumns, c.Name)
	}
	if opt.Remote != nil {
		return rep, im.toBucket(ctx, rs)
	}
	return rep, im.toDir(ctx, rs)
}

func isMode(m string) bool {
	for _, x := range Modes {
		if m == x {
			return true
		}
	}
	return false
}

// extras is how many of s's columns are extras.
func extras(s *schema.Schema[Object]) int {
	base := len(objectsSchema.Columns)
	if s.Groups {
		base = len(versionsSchema.Columns)
	}
	return len(s.Columns) - base
}

// scratchDir makes the import's scratch directory: under opt.Scratch when
// given, else under def.
func (im *job) scratchDir(def string) (string, error) {
	parent := im.opt.Scratch
	if parent == "" {
		parent = def
	}
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	return os.MkdirTemp(parent, "swath-import-")
}

// convert runs the mode asked for: auto streams and, when streaming cannot
// finish, sorts by range.
func (im *job) convert(ctx context.Context) ([]*run, error) {
	t := time.Now()
	defer func() { im.rep.Timings.ConvertMs = time.Since(t).Milliseconds() }()
	mode := im.opt.Mode
	if len(im.inv.Files) == 0 { // an empty bucket's report: no runs, an empty dataset
		if mode == ModeAuto {
			im.rep.ModeUsed = ModeStream
		} else {
			im.rep.ModeUsed = mode
		}
		return nil, nil
	}
	if mode == ModeAuto || mode == ModeStream {
		im.rep.ModeUsed = ModeStream
		runs, st, err := im.stream(ctx)
		im.rep.Stream = st
		var fb *importer.FallbackError
		if err == nil || !errors.As(err, &fb) || mode == ModeStream {
			return runs, err
		}
		im.rep.Fallback = fb.Reason
		im.logf("stream: %s; sorting by range", fb.Reason)
		mode = ModeRange
	}
	im.rep.ModeUsed = mode
	runs, st, err := im.sortByRange(ctx, mode == ModeDirect)
	im.rep.Range = st
	return runs, err
}

// place lays the runs (sorted by first key) end to end as the dataset's
// parts: each run must end before the next begins (PART-4: no key, and so
// no key's versions, in two parts).
func place(runs []*run) ([]dataset.Part, error) {
	var parts []dataset.Part
	for i, r := range runs {
		if i > 0 && !(runs[i-1].max < r.min) {
			return nil, &dataset.InvariantError{Reason: fmt.Sprintf("runs overlap: %.64q !< %.64q", runs[i-1].max, r.min)}
		}
		parts = append(parts, r.parts...)
	}
	if len(parts) > dataset.MaxParts {
		return nil, fmt.Errorf("%w: %d parts; raise --part-size", dataset.ErrPartLimit, len(parts))
	}
	for i := 1; i < len(parts); i++ {
		if !(parts[i-1].MaxKey < parts[i].MinKey) {
			return nil, &dataset.InvariantError{Reason: fmt.Sprintf("parts %d and %d overlap", i-1, i)}
		}
	}
	return parts, nil
}

// cutsFile is the dataset's cut file, from its parts' key page indexes,
// read while they are still local; nil with the reason when there is none.
func cutsFile(parts []dataset.Part) ([]byte, error) {
	c := dataset.NewCuts(0)
	for _, p := range parts {
		pages, err := parquetout.KeyPages(p.Path)
		if err != nil {
			return nil, err
		}
		ends, err := parquetout.PageEnds(pages, p.Rows)
		if err != nil {
			return nil, err
		}
		c.Part(ends)
	}
	return c.File()
}

// meta is the manifest's description of the dataset: the bucket (or the
// declared prefix) as the source, complete for its scope, without listing
// times (no listing made it), and its origin.
func (im *job) meta(parts []dataset.Part) (dataset.Meta, error) {
	origin, err := json.Marshal(struct {
		Kind     string `json:"kind"`
		Format   string `json:"format"`
		Manifest string `json:"manifest"`
		Created  string `json:"creation_timestamp,omitempty"`
		Files    int    `json:"source_files"`
	}{"s3_inventory", im.inv.Format, im.inv.Manifest, im.rep.InventoryTaken, len(im.inv.Files)})
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: im.schema.ID, Groups: im.schema.Groups,
		Source:               dataset.Source{Kind: "s3", URI: "s3://" + im.inv.Bucket, Container: im.inv.Bucket},
		Scope:                dataset.Scope{Kind: "whole"},
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: dataset.ObjectBytes(parts, true),
		Origin:               origin,
	}
	if p := im.opt.Prefix; p != "" {
		m.Source.URI += "/" + p
		m.Scope = dataset.Scope{Kind: "prefix", Prefix: p}
	}
	return m, nil
}

// account fills the report from the parts committed.
func (im *job) account(parts []dataset.Part, objects *int64) {
	im.rep.Parts = len(parts)
	for _, p := range parts {
		im.rep.Rows += p.Rows
		im.rep.ParquetBytes += p.Bytes
	}
	im.rep.ObjectBytes = objects
}

// stage copies a remote inventory's files into the scratch directory.
func (im *job) stage(ctx context.Context, rs *remoteSource) error {
	if rs == nil {
		return nil
	}
	t := time.Now()
	defer func() { im.rep.Timings.StageMs = time.Since(t).Milliseconds() }()
	dir := filepath.Join(im.scratch, "staged")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	im.logf("staging %d files (%d bytes) from s3://%s", len(im.inv.Files), im.inv.Bytes(), rs.bucket)
	return rs.Stage(ctx, im.inv, dir, min(16, max(4, im.workers)))
}

// toDir imports into a local dataset directory: owned as a listing owns
// its output (its lock, Prepare's refusals); a replacement is built in
// the directory's next dataset (dataset.NextDir) and installed by its
// commit, so the dataset it replaces stays readable until then.
func (im *job) toDir(ctx context.Context, rs *remoteSource) error {
	out := im.opt.Out
	if _, err := dataset.Usable(out, "", im.schema.ID, im.opt.Overwrite); err != nil {
		return fmt.Errorf("-o: %w", err)
	}
	lock, err := journal.TakeLock(out)
	if err != nil {
		return err
	}
	defer lock.Release()
	if err := lock.Verify(); err != nil {
		return err
	}
	target, replacing := out, false
	if im.opt.Overwrite {
		if err := dataset.InstallNext(out); err != nil {
			return err
		}
		if err := dataset.RemoveNext(out); err != nil {
			return err
		}
		if dataset.Committed(out) {
			target, replacing = dataset.NextDir(out), true
		}
	}
	// Not replacing a dataset, --overwrite still replaces what an
	// interrupted run left in out.
	if err := dataset.Prepare(target, "", im.schema.ID, im.opt.Overwrite && !replacing); err != nil {
		return fmt.Errorf("-o: %w", err)
	}
	defer func() {
		dataset.Cleanup(target)
		if replacing {
			_ = dataset.RemoveNext(out)
		}
	}()
	im.work = filepath.Join(target, dataset.Workspace, dataset.PartsDir, "import")
	if im.scratch, err = im.scratchDir(filepath.Join(target, dataset.Workspace)); err != nil {
		return err
	}
	defer os.RemoveAll(im.scratch)
	if err := im.stage(ctx, rs); err != nil {
		return err
	}
	runs, err := im.convert(ctx)
	if err != nil {
		return err
	}
	parts, err := place(runs)
	if err != nil {
		return err
	}
	t := time.Now()
	cuts, cutsErr := cutsFile(parts)
	meta, err := im.meta(parts)
	if err != nil {
		return err
	}
	commit := func(install func() error) error {
		if err := lock.Verify(); err != nil {
			return err
		}
		if err := install(); err != nil {
			return err
		}
		if replacing {
			return dataset.InstallNext(out)
		}
		return nil
	}
	if err := dataset.Publish(target, meta, parts, commit); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	im.rep.Replaced = replacing
	im.account(parts, meta.CommittedObjectBytes)
	im.rep.Cuts = im.writeCuts(cuts, cutsErr, func(b []byte) error {
		return dataset.Replace(filepath.Join(out, dataset.CutsName), b, dataset.Durable)
	})
	im.rep.Timings.PublishMs = time.Since(t).Milliseconds()
	return nil
}

// writeCuts writes the cut file with put: advisory, its failure is the
// report's, not the import's.
func (im *job) writeCuts(b []byte, err error, put func([]byte) error) string {
	switch {
	case err != nil:
		return "not written: " + err.Error()
	case b == nil:
		return "not written: no rows"
	}
	if err := put(b); err != nil {
		return "not written: " + err.Error()
	}
	return "written"
}

// toBucket imports into a bucket: parts encoded locally, uploaded each
// under a name no other run uses, and the manifest created only if absent
// (dataset.PublishRemote); what this run uploaded is deleted when it does
// not commit: after a lost race, all but what the winner's manifest names;
// after a commit that may stand (dataset.ErrCommitUnresolved), nothing.
func (im *job) toBucket(ctx context.Context, rs *remoteSource) error {
	d, stats, closeFn, err := inventory.OpenRemote(ctx, im.opt.Remote)
	if err != nil {
		return fmt.Errorf("-o %s: %w", im.rep.Output, err)
	}
	defer closeFn()
	switch state, _, _, err := dataset.ResolveManifest(ctx, d, nil); {
	case err != nil:
		return fmt.Errorf("destination: %w", err)
	case state != dataset.ManifestAbsent:
		return fmt.Errorf("-o %s: the destination already holds a dataset (manifest.json); write to another prefix", d.URI())
	}
	if im.scratch, err = im.scratchDir(os.TempDir()); err != nil {
		return err
	}
	defer os.RemoveAll(im.scratch)
	im.work = filepath.Join(im.scratch, "runs")
	// The remote commit's workspace (its allocations, its candidate
	// manifest): private to this run, in its scratch directory.
	ws := filepath.Join(im.scratch, "remote")
	if err := os.MkdirAll(filepath.Join(ws, dataset.Workspace), 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(ws)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := dataset.PrepareWorkspaceIn(root); err != nil {
		return err
	}
	alloc, err := dataset.OpenAllocations(root)
	if err != nil {
		return err
	}
	defer alloc.Close()
	if err := im.stage(ctx, rs); err != nil {
		return err
	}
	runs, err := im.convert(ctx)
	if err != nil {
		return err
	}
	parts, err := place(runs)
	if err != nil {
		return err
	}
	t := time.Now()
	cuts, cutsErr := cutsFile(parts)
	meta, err := im.meta(parts)
	if err != nil {
		return err
	}
	committed := false
	var keep map[string]bool // what cleanup leaves: the parts of a race's winner
	defer func() {
		if committed {
			return
		}
		// Not committed, never to be: the parts this run created go,
		// within the destination's FinalizeTimeout, as a listing's do.
		if l, err := dataset.ReadAllocations(root); err == nil {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(im.opt.Remote.FinalizeTimeout, inventory.DefaultFinalizeTimeout))
			defer cancel()
			dataset.DeleteOwned(cctx, d, l, keep)
		}
	}()
	rp := &dataset.RemoteParts{Remote: d, Run: randomID(), Attempt: randomID()[:8], Alloc: alloc, Stats: stats}
	uploaded, err := upload(ctx, rp, parts, min(8, im.workers))
	if err != nil {
		return err
	}
	if _, err := dataset.PublishRemote(ctx, root, d, meta, uploaded, nil, nil); err != nil {
		var lost *dataset.LostRaceError
		switch {
		case errors.As(err, &lost):
			keep = dataset.ManifestParts(lost.Winner)
		case errors.Is(err, dataset.ErrCommitUnresolved):
			committed = true // nothing of a commit that may stand is touched
		}
		return fmt.Errorf("publish: %w", err)
	}
	committed = true
	im.account(uploaded, meta.CommittedObjectBytes)
	im.rep.Cuts = im.writeCuts(cuts, cutsErr, func(b []byte) error {
		_, err := d.Writer.PutIfAbsent(ctx, dataset.CutsName, b)
		return err
	})
	im.rep.Timings.PublishMs = time.Since(t).Milliseconds()
	return nil
}

// upload uploads the local parts as the dataset's parts (part i under its
// run's name for ordinal i), parallel at once, with rp.Ctx the uploads'
// context: the first to fail cancels the others, and its error is
// upload's.
func upload(ctx context.Context, rp *dataset.RemoteParts, parts []dataset.Part, parallel int) ([]dataset.Part, error) {
	out := make([]dataset.Part, len(parts))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, parallel))
	rp.Ctx = gctx
	for i, p := range parts {
		g.Go(func() error {
			if gctx.Err() != nil {
				return context.Cause(gctx)
			}
			var err error
			out[i], err = uploadPart(rp, i, p)
			return err
		})
	}
	return out, g.Wait()
}

func uploadPart(rp *dataset.RemoteParts, i int, p dataset.Part) (dataset.Part, error) {
	f, err := os.Open(p.Path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	a, err := rp.Create(i)
	if err != nil {
		return p, err
	}
	if _, err := io.Copy(writerOnly{a}, f); err != nil {
		_ = a.Close()
		return p, fmt.Errorf("upload part %d: %w", i, err)
	}
	if err := a.Sync(); err != nil {
		_ = a.Close()
		return p, err
	}
	p.Path, p.Identity = a.Name(), a.Identity()
	return p, nil
}

// writerOnly hides an artifact's other methods from io.Copy.
type writerOnly struct{ w io.Writer }

func (w writerOnly) Write(p []byte) (int, error) { return w.w.Write(p) }

func randomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
