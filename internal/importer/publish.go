// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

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
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// Destination is where an import publishes its dataset.
type Destination struct {
	Out       string                  // a local dataset directory, or a bucket URI (Remote)
	Overwrite bool                    // replace a dataset of the same schema in a local Out
	Remote    *inventory.RemoteOutput // set when Out is a bucket: its credentials and endpoint (its Location is Out)
	Scratch   string                  // where the scratch directory goes (default: in the output's workspace, or the system's temporary directory)
	Uploads   int                     // parts uploaded to a bucket at once
}

// Produce writes a dataset's parts into work, in key order, using scratch
// for anything else, and returns them with the manifest's description.
type Produce func(ctx context.Context, work, scratch string) ([]dataset.Part, dataset.Meta, error)

// Published accounts for a committed dataset, in every kind's report.
type Published struct {
	Replaced     bool   `json:"replaced,omitempty"`
	Rows         int64  `json:"rows"`
	Parts        int    `json:"parts"`
	ParquetBytes int64  `json:"parquet_bytes"`
	ObjectBytes  *int64 `json:"committed_object_bytes,omitempty"`
	Cuts         string `json:"cuts_file"` // written, or why not
	PublishMs    int64  `json:"-"`         // the kind's Timings have it
}

// Meta is the manifest's description of a dataset made from a store's own
// record of a bucket: src the bucket (or the prefix of it the dataset
// holds), complete for its scope, without listing times (no listing made
// it), and origin what it was made from, encoded as JSON.
func Meta(src dataset.Source, prefix string, s schema.Info, parts []dataset.Part, origin any) (dataset.Meta, error) {
	b, err := json.Marshal(origin)
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: s.ID, Groups: s.Groups,
		Source:               src,
		Scope:                dataset.Scope{Kind: "whole"},
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: dataset.ObjectBytes(parts, true),
		Origin:               b,
	}
	if prefix != "" {
		m.Source.URI += "/" + prefix
		m.Scope = dataset.Scope{Kind: "prefix", Prefix: prefix}
	}
	return m, nil
}

// Publish runs produce and commits what it writes as a listing commits
// its dataset: into a local directory owned as a listing owns its output
// (its lock, Prepare's refusals; a replacement built in the directory's
// next dataset and installed by the commit, so the dataset it replaces
// stays readable until then), or into a bucket, the manifest created only
// if absent. What the import wrote is removed when it does not commit.
func Publish(ctx context.Context, d Destination, schemaID string, produce Produce) (Published, error) {
	if err := d.Check(); err != nil {
		return Published{}, err
	}
	if d.Remote != nil {
		return toBucket(ctx, d, produce)
	}
	return toDir(ctx, d, schemaID, produce)
}

// Check refuses a destination no import can publish to, before the import
// reads its source.
func (d Destination) Check() error {
	if d.Remote != nil && d.Overwrite {
		return errors.New("--overwrite: replacing a dataset in a bucket is not supported; write to another prefix")
	}
	return nil
}

// Preflight makes Publish's refusals of what is already at the destination
// (Check's too) without changing it, for an import to ask before it opens
// its source: Publish makes them again. An installation --overwrite finishes
// first is not judged until it has.
func (d Destination) Preflight(ctx context.Context, schemaID string) error {
	if err := d.Check(); err != nil {
		return err
	}
	if d.Remote != nil {
		_, _, closeFn, err := openEmpty(ctx, d)
		if err != nil {
			return err
		}
		_ = closeFn()
		return nil
	}
	if d.Overwrite && dataset.InstallPending(d.Out) {
		return nil
	}
	return usable(d, schemaID)
}

// usable refuses a local Out that holds anything but what d may replace.
func usable(d Destination, schemaID string) error {
	if _, err := dataset.Usable(d.Out, "", schemaID, d.Overwrite); err != nil {
		return fmt.Errorf("-o: %w", err)
	}
	return nil
}

// openEmpty opens d.Remote, refused when it already holds a dataset.
func openEmpty(ctx context.Context, d Destination) (*dataset.Remote, *dataset.UploadStats, func() error, error) {
	rem, stats, closeFn, err := inventory.OpenRemote(ctx, d.Remote)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("-o %s: %w", registry.RedactPlace(d.Out), err)
	}
	switch state, _, _, rerr := dataset.ResolveManifest(ctx, rem, nil); {
	case rerr != nil:
		err = fmt.Errorf("destination: %w", rerr)
	case state != dataset.ManifestAbsent:
		err = fmt.Errorf("-o %s: the destination already holds a dataset (manifest.json); write to another prefix", rem.URI())
	default:
		return rem, stats, closeFn, nil
	}
	_ = closeFn()
	return nil, nil, nil, err
}

// checkParts refuses parts that are not a dataset's: in key order, no key
// in two (PART-4), at most dataset.MaxParts.
func checkParts(parts []dataset.Part) error {
	if len(parts) > dataset.MaxParts {
		return fmt.Errorf("%w: %d parts; raise --part-size", dataset.ErrPartLimit, len(parts))
	}
	for i := 1; i < len(parts); i++ {
		if parts[i-1].MaxKey >= parts[i].MinKey {
			return &dataset.InvariantError{Reason: fmt.Sprintf("parts %d and %d overlap", i-1, i)}
		}
	}
	return nil
}

// scratchDir makes the import's scratch directory: under d.Scratch when
// given, else under def.
func scratchDir(d Destination, def string) (string, error) {
	parent := cmp.Or(d.Scratch, def)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	return os.MkdirTemp(parent, "swath-import-")
}

func toDir(ctx context.Context, d Destination, schemaID string, produce Produce) (Published, error) {
	var pub Published
	out := d.Out
	if d.Overwrite && dataset.InstallPending(out) {
		// An installation a crash cut short is finished first, as a
		// listing's --overwrite finishes it: out may hold no dataset till
		// then.
		if err := inventory.InstallReplacement(out); err != nil {
			return pub, err
		}
	}
	if err := usable(d, schemaID); err != nil {
		return pub, err
	}
	lock, err := journal.TakeLock(out)
	if err != nil {
		return pub, err
	}
	defer lock.Release()
	if err := lock.Verify(); err != nil {
		return pub, err
	}
	target, replacing := out, false
	if d.Overwrite {
		if err := dataset.InstallNext(out); err != nil {
			return pub, err
		}
		if err := dataset.RemoveNext(out); err != nil {
			return pub, err
		}
		if dataset.Committed(out) {
			target, replacing = dataset.NextDir(out), true
		}
	}
	// Not replacing a dataset, --overwrite still replaces what an
	// interrupted run left in out.
	if err := dataset.Prepare(target, "", schemaID, d.Overwrite && !replacing); err != nil {
		return pub, fmt.Errorf("-o: %w", err)
	}
	defer func() {
		if lock.Verify() != nil {
			return // out was replaced: what is there now is not this run's
		}
		dataset.Cleanup(target)
		if replacing {
			_ = dataset.RemoveNext(out)
		}
	}()
	scratch, err := scratchDir(d, filepath.Join(target, dataset.Workspace))
	if err != nil {
		return pub, err
	}
	defer os.RemoveAll(scratch)
	parts, meta, err := produce(ctx, filepath.Join(target, dataset.Workspace, dataset.PartsDir, "import"), scratch)
	if err != nil {
		return pub, err
	}
	if err := context.Cause(ctx); err != nil { // cancelled: nothing commits
		return pub, err
	}
	if err := checkParts(parts); err != nil {
		return pub, err
	}
	t := time.Now()
	cuts, cutsErr := cutsFile(parts)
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
		return pub, fmt.Errorf("publish: %w", err)
	}
	pub.Replaced = replacing
	pub.account(parts, meta.CommittedObjectBytes)
	pub.Cuts = writeCuts(cuts, cutsErr, func(b []byte) error {
		return dataset.Replace(filepath.Join(out, dataset.CutsName), b, dataset.Durable)
	})
	pub.PublishMs = time.Since(t).Milliseconds()
	return pub, nil
}

// toBucket encodes the parts locally, uploads each under a name no other
// run uses, and creates the manifest only if absent
// (dataset.PublishRemote); what this run uploaded is deleted when it does
// not commit: after a lost race, all but what the winner's manifest names;
// after a commit that may stand (dataset.ErrCommitUnresolved), nothing.
func toBucket(ctx context.Context, d Destination, produce Produce) (Published, error) {
	var pub Published
	rem, stats, closeFn, err := openEmpty(ctx, d)
	if err != nil {
		return pub, err
	}
	defer closeFn()
	scratch, err := scratchDir(d, os.TempDir())
	if err != nil {
		return pub, err
	}
	defer os.RemoveAll(scratch)
	// The remote commit's workspace (its allocations, its candidate
	// manifest): private to this run, in its scratch directory.
	ws := filepath.Join(scratch, "remote")
	if err := os.MkdirAll(filepath.Join(ws, dataset.Workspace), 0o755); err != nil {
		return pub, err
	}
	root, err := os.OpenRoot(ws)
	if err != nil {
		return pub, err
	}
	defer root.Close()
	if err := dataset.PrepareWorkspaceIn(root); err != nil {
		return pub, err
	}
	alloc, err := dataset.OpenAllocations(root)
	if err != nil {
		return pub, err
	}
	defer alloc.Close()
	parts, meta, err := produce(ctx, filepath.Join(scratch, "runs"), scratch)
	if err != nil {
		return pub, err
	}
	if err := checkParts(parts); err != nil {
		return pub, err
	}
	t := time.Now()
	cuts, cutsErr := cutsFile(parts)
	committed := false
	var keep map[string]bool // what cleanup leaves: the parts of a race's winner
	defer func() {
		if committed {
			return
		}
		// Not committed, never to be: the parts this run created go,
		// within the destination's FinalizeTimeout, as a listing's do.
		if l, err := dataset.ReadAllocations(root); err == nil {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(d.Remote.FinalizeTimeout, inventory.DefaultFinalizeTimeout))
			defer cancel()
			dataset.DeleteOwned(cctx, rem, l, keep)
		}
	}()
	rp := dataset.RemoteParts{Remote: rem, Run: randomID(), Attempt: randomID()[:8], Alloc: alloc, Stats: stats}
	uploaded, err := upload(ctx, rp, parts, d.Uploads)
	if err != nil {
		return pub, err
	}
	if err := context.Cause(ctx); err != nil { // cancelled: nothing commits
		return pub, err
	}
	// The commit, once begun, is bounded by the destination's
	// CommitTimeout, not cut short by a cancellation, as a listing's is.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(d.Remote.CommitTimeout, inventory.DefaultCommitTimeout))
	defer cancel()
	if _, err := dataset.PublishRemote(cctx, root, rem, meta, uploaded, nil, nil); err != nil {
		var lost *dataset.LostRaceError
		switch {
		case errors.As(err, &lost):
			keep = dataset.ManifestParts(lost.Winner)
		case errors.Is(err, dataset.ErrCommitUnresolved):
			committed = true // nothing of a commit that may stand is touched
		}
		return pub, fmt.Errorf("publish: %w", err)
	}
	committed = true
	pub.account(uploaded, meta.CommittedObjectBytes)
	pub.Cuts = writeCuts(cuts, cutsErr, func(b []byte) error {
		_, err := rem.Writer.PutIfAbsent(ctx, dataset.CutsName, b)
		return err
	})
	pub.PublishMs = time.Since(t).Milliseconds()
	return pub, nil
}

// account fills p from the parts committed.
func (p *Published) account(parts []dataset.Part, objects *int64) {
	p.Parts = len(parts)
	for _, part := range parts {
		p.Rows += part.Rows
		p.ParquetBytes += part.Bytes
	}
	p.ObjectBytes = objects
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

// writeCuts writes the cut file with put: advisory, its failure is the
// report's, not the import's.
func writeCuts(b []byte, err error, put func([]byte) error) string {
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

// upload uploads the local parts as the dataset's parts (part i under its
// run's name for ordinal i), parallel at once. The first failure stops
// the rest: the uploads in flight are aborted (rp.Ctx), and no other
// starts.
func upload(ctx context.Context, rp dataset.RemoteParts, parts []dataset.Part, parallel int) ([]dataset.Part, error) {
	out := make([]dataset.Part, len(parts))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, parallel))
	rp.Ctx = ctx
	for i, p := range parts {
		g.Go(func() (err error) {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			out[i], err = uploadPart(&rp, i, p)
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
	// Only Write: neither the file's WriteTo nor a ReadFrom of the
	// artifact may bypass the artifact's write path.
	if _, err := io.Copy(struct{ io.Writer }{a}, f); err != nil {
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

func randomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
