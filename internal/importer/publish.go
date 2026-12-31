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
	"os"
	"path/filepath"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// Destination is where an import publishes its dataset.
type Destination struct {
	Out       string                  // a local dataset directory, or a bucket URI (Remote)
	Overwrite bool                    // replace a dataset of the same schema in a local Out
	Remote    *inventory.RemoteOutput // set when Out is a bucket: its credentials and endpoint (its Location is Out)
	WorkDir   string                  // where the scratch directory goes (default: in the output's workspace, or the system's temporary directory)
}

// Output is where an import encodes its parts, in runs it names.
type Output struct {
	Dir string // a run's parts go to a directory of its own here
	// Create, if set, starts the upload of a run's part instead, until ctx is
	// done. Publish deletes those that do not end up in the dataset.
	Create func(ctx context.Context, run string, ordinal int) (dataset.Artifact, error)
}

// Produce encodes a dataset's parts into out, using scratch for anything
// else, and returns them in key order with the manifest's description.
type Produce func(ctx context.Context, out Output, scratch string) ([]dataset.Part, dataset.Meta, error)

// Published accounts for a committed dataset, in every kind's report.
type Published struct {
	Replaced     bool   `json:"replaced,omitempty"`
	Rows         int64  `json:"rows"`
	Parts        int    `json:"parts"`
	ParquetBytes int64  `json:"parquet_bytes"`
	ObjectBytes  *int64 `json:"committed_object_bytes,omitempty"`
	Cuts         string `json:"cuts_file"` // written, or why not
	// OrphansLeft is the uploads not in the dataset that could not be deleted.
	// Both counts are -1 when the record of the uploads could not be read:
	// none was deleted, and how many are left is not known.
	OrphansLeft int64 `json:"orphans_left,omitempty"`
	// OrphansUnproven is the uploads started with no creation recorded, left alone.
	OrphansUnproven int64 `json:"orphans_unproven,omitempty"`
	PublishMs       int64 `json:"-"` // the kind's Timings have it

	meta dataset.Meta // as committed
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
	objects, err := dataset.ObjectBytes(parts, true)
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: s.ID, Groups: s.Groups,
		Source:               src,
		Scope:                dataset.Scope{Kind: "whole"},
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: objects,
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
	_, err := dataset.Usable(d.Out, "", schemaID, d.Overwrite)
	if errors.Is(err, dataset.ErrNotEmpty) && dataset.InterruptedImport(d.Out) {
		err = fmt.Errorf("%w: it holds an interrupted import", err)
	}
	return err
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
		err = fmt.Errorf("%s: %w", rem.URI(), inventory.ErrDestinationExists)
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

// scratchDir makes the import's scratch directory: under d.WorkDir when
// given, else under def.
func scratchDir(d Destination, def string) (string, error) {
	parent := cmp.Or(d.WorkDir, def)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	return os.MkdirTemp(parent, "swath-import-")
}

func toDir(ctx context.Context, d Destination, schemaID string, produce Produce) (pub Published, err error) {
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
		return pub, err
	}
	moved := 0 // the parts that may be in target's data/
	defer func() {
		switch {
		case lock.Verify() != nil: // out was replaced: what is there now is not this run's
		case replacing:
			dataset.Cleanup(target)
			_ = dataset.RemoveNext(out)
		case err != nil:
			dataset.Discard(out, moved)
		default:
			dataset.Cleanup(out)
		}
	}()
	work := dataset.ImportParts(target)
	if err := os.MkdirAll(work, 0o755); err != nil {
		return pub, err
	}
	scratch, err := scratchDir(d, filepath.Join(target, dataset.Workspace))
	if err != nil {
		return pub, err
	}
	defer os.RemoveAll(scratch)
	parts, meta, err := produce(ctx, Output{Dir: work}, scratch)
	if err != nil {
		return pub, err
	}
	if err := checkParts(parts); err != nil {
		return pub, err
	}
	t := time.Now()
	cuts, cutsErr := inventory.CutsFile(ctx, nil, parts) // while the parts are where they say
	if err := context.Cause(ctx); err != nil {           // cancelled: no part is moved
		return pub, err
	}
	commit := func(install func() error) error {
		if err := lock.Verify(); err != nil {
			return err
		}
		if err := context.Cause(ctx); err != nil { // cancelled: nothing commits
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
	moved = len(parts)
	if err := dataset.Publish(target, meta, parts, commit); err != nil {
		return pub, fmt.Errorf("publish: %w", err)
	}
	pub.Replaced = replacing
	pub.account(parts, meta)
	pub.Cuts = writeCuts(cuts, cutsErr, func(b []byte) error {
		return dataset.Replace(filepath.Join(out, dataset.CutsName), b, dataset.Durable)
	})
	pub.PublishMs = time.Since(t).Milliseconds()
	return pub, nil
}

// toBucket uploads each part as it is encoded, under a name no other run
// uses, and creates the manifest only if absent (dataset.PublishRemote). What
// this run uploaded is deleted but for what the manifest names, this run's or
// a lost race's winner's; after a commit that may stand
// (dataset.ErrCommitUnresolved), nothing is.
func toBucket(ctx context.Context, d Destination, produce Produce) (pub Published, err error) {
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
	unresolved := false
	var keep map[string]bool // what the manifest names
	finalize := cmp.Or(d.Remote.FinalizeTimeout, inventory.DefaultFinalizeTimeout)
	defer func() {
		if unresolved {
			return // nothing of a commit that may stand is touched
		}
		l, err := dataset.ReadAllocations(root)
		if err != nil {
			pub.OrphansLeft, pub.OrphansUnproven = -1, -1
			return
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalize)
		defer cancel()
		st := dataset.DeleteOwned(cctx, rem, l, keep)
		pub.OrphansLeft, pub.OrphansUnproven = st.Failed, st.Unproven
	}()
	id := RandomID()
	parts, meta, err := produce(ctx, Output{Create: func(ctx context.Context, run string, ordinal int) (dataset.Artifact, error) {
		rp := dataset.RemoteParts{Ctx: ctx, Remote: rem, Run: id, Attempt: run, Alloc: alloc, Stats: stats}
		return rp.Create(ordinal)
	}}, scratch)
	if err != nil {
		return pub, err
	}
	if err := checkParts(parts); err != nil {
		return pub, err
	}
	if err := context.Cause(ctx); err != nil { // cancelled: nothing commits
		return pub, err
	}
	t := time.Now()
	// The commit, once begun, is bounded by the destination's
	// CommitTimeout, not cut short by a cancellation, as a listing's is.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(d.Remote.CommitTimeout, inventory.DefaultCommitTimeout))
	defer cancel()
	if _, err := dataset.PublishRemote(cctx, root, rem, meta, parts, nil, nil); err != nil {
		var lost *dataset.LostRaceError
		switch {
		case errors.As(err, &lost):
			keep = dataset.ManifestParts(lost.Winner)
		case errors.Is(err, dataset.ErrCommitUnresolved):
			unresolved = true
		}
		return pub, fmt.Errorf("publish: %w", err)
	}
	keep = make(map[string]bool, len(parts))
	for _, p := range parts {
		keep[p.Path] = true
	}
	pub.account(parts, meta)
	cctx, cancel = context.WithTimeout(ctx, finalize)
	defer cancel()
	cuts, err := inventory.CutsFile(cctx, rem, parts)
	pub.Cuts = writeCuts(cuts, err, func(b []byte) error {
		_, err := rem.Writer.PutIfAbsent(cctx, dataset.CutsName, b)
		return err
	})
	pub.PublishMs = time.Since(t).Milliseconds()
	return pub, nil
}

// account fills p from the parts committed.
func (p *Published) account(parts []dataset.Part, meta dataset.Meta) {
	p.Parts = len(parts)
	for _, part := range parts {
		p.Rows += part.Rows
		p.ParquetBytes += part.Bytes
	}
	p.ObjectBytes, p.meta = meta.CommittedObjectBytes, meta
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

// RandomID is 16 random bytes in hex.
func RandomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
