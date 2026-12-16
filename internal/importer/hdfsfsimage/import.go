// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
)

// Report is an import's account, the --report file. Source and Output
// are as given, any credentials in Output redacted.
type Report struct {
	Source       string           `json:"source"`
	Output       string           `json:"output"`
	Replaced     bool             `json:"replaced,omitempty"`
	SchemaID     string           `json:"schema_id"`
	Origin       *Origin          `json:"origin,omitempty"` // absent when the image could not be read
	Rows         int64            `json:"rows"`
	Parts        int              `json:"parts"`
	ParquetBytes int64            `json:"parquet_bytes"`
	ObjectBytes  *int64           `json:"committed_object_bytes,omitempty"`
	Cuts         string           `json:"cuts_file"` // written, or why not
	HDFS         *Stats           `json:"hdfs,omitempty"`
	Timings      importer.Timings `json:"timings"` // convert_ms: decoding, walking and encoding
}

// Summary is the closing line's account.
func (r *Report) Summary() importer.Summary {
	return importer.Summary{Rows: r.Rows, Parts: r.Parts, ParquetBytes: r.ParquetBytes, WallMs: r.Timings.WallMs}
}

// Walk describes the ordered walk of the index into parts.
type Walk struct {
	Ms             int64 `json:"ms"`
	MaxBuffered    int64 `json:"max_buffered_bytes"` // rows read but not yet encoded, at most
	FrontierWaitMs int64 `json:"frontier_wait_ms"`   // the drain waiting for the next directory
	BudgetWaitMs   int64 `json:"budget_wait_ms"`     // walkers waiting on a full buffer
	EncoderWaitMs  int64 `json:"encoder_wait_ms"`    // the drain waiting on the encoders
}

// Run imports opt.Image into opt.Out. The report accounts as far as the
// import got, also when it fails.
func Run(ctx context.Context, opt Options) (*Report, error) {
	start := time.Now()
	rep := &Report{Source: registry.RedactPlace(opt.Image), Output: registry.RedactPlace(opt.Out), SchemaID: hdfs.Schema.ID,
		Timings: importer.Timings{StartedAt: jsontime.Of(start)}}
	defer func() { rep.Timings.WallMs = time.Since(start).Milliseconds() }()
	if opt.Workers <= 0 {
		opt.Workers = runtime.GOMAXPROCS(0)
	}
	if opt.PartSize <= 0 {
		opt.PartSize = parquetout.DefaultPartSize
	}
	if err := opt.check(); err != nil {
		return rep, importer.UsageError{Err: source.Unsupported(err)}
	}
	if err := opt.Destination.Check(); err != nil {
		return rep, err
	}
	// A local -o is refused before the image, which can take minutes to
	// decode. Publish checks it again, before taking its lock.
	if opt.Remote == nil {
		if _, err := dataset.Usable(opt.Out, "", hdfs.Schema.ID, opt.Overwrite); err != nil {
			return rep, fmt.Errorf("-o: %w", err)
		}
	}
	if _, err := os.Stat(opt.Image); err != nil {
		return rep, fmt.Errorf("IMAGE: %w", err)
	}
	ns, err := load(ctx, opt, defaults)
	if err != nil {
		return rep, err
	}
	rep.Origin = &ns.origin
	if opt.Uploads <= 0 {
		opt.Uploads = min(8, opt.Workers)
	}
	var walk Walk
	pub, err := importer.Publish(ctx, opt.Destination, hdfs.Schema.ID, func(ctx context.Context, work, _ string) ([]dataset.Part, dataset.Meta, error) {
		parts, err := ns.encode(ctx, work, opt.Workers, opt.PartSize, &walk)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		meta, err := ns.meta(opt, parts)
		return parts, meta, err
	})
	st := ns.report()
	st.Walk = &walk
	rep.HDFS = &st
	rep.Timings.ConvertMs = st.OpenMs + walk.Ms
	if err != nil {
		return rep, err
	}
	rep.Replaced, rep.Rows, rep.Parts, rep.ParquetBytes, rep.ObjectBytes = pub.Replaced, pub.Rows, pub.Parts, pub.ParquetBytes, pub.ObjectBytes
	rep.Cuts, rep.Timings.PublishMs = pub.Cuts, pub.PublishMs
	return rep, nil
}

// encode walks the index in key order (the order stage) into parts of
// partSize encoded bytes in dir (one router).
func (ns *namespace) encode(ctx context.Context, dir string, workers int, partSize int64, w *Walk) ([]dataset.Part, error) {
	start := time.Now()
	defer func() { w.Ms = time.Since(start).Milliseconds() }()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	r, err := parquetout.NewRouter(parquetout.Options{PartSize: partSize, Encoders: workers,
		Open: func(p string) (*os.File, error) {
			return os.OpenFile(filepath.Join(dir, filepath.Base(p)), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		},
	}, &hdfs.Schema)
	if err != nil {
		return nil, err
	}
	defer func() { w.EncoderWaitMs = r.EncoderWait().Milliseconds() }() // the last part's cut included
	st, err := order.Run(ctx, ns.walk, r, &hdfs.Schema, order.Options{Workers: workers, Budget: order.DefaultBudget})
	w.MaxBuffered, w.FrontierWaitMs, w.BudgetWaitMs = st.MaxBuffered, st.FrontierWait.Milliseconds(), st.BudgetWait.Milliseconds()
	if err != nil {
		r.Abort()
		return nil, err
	}
	return r.Close()
}

// meta is the manifest's description of the dataset: the nameservice (and
// the imported directory) as the source, complete, without listing times
// (no listing made it), and its origin. Parts that do not hold every row
// of the selected subtree are refused.
func (ns *namespace) meta(opt Options, parts []dataset.Part) (dataset.Meta, error) {
	var rows int64
	for _, p := range parts {
		rows += p.Rows
	}
	if want := ns.stats.Selected.Entries(); rows != want {
		return dataset.Meta{}, &dataset.InvariantError{Reason: fmt.Sprintf("%d rows written of the %d the imported subtree holds", rows, want)}
	}
	origin, err := json.Marshal(ns.origin)
	if err != nil {
		return dataset.Meta{}, err
	}
	m := dataset.Meta{SchemaID: hdfs.Schema.ID,
		Source:               dataset.Source{Kind: hdfs.SourceKind, URI: hdfs.Root(opt.Nameservice, opt.Prefix), Container: opt.Nameservice},
		Scope:                dataset.Scope{Kind: "whole"},
		Collected:            dataset.Collected{Columns: []string{}},
		CommittedObjectBytes: dataset.ObjectBytes(parts, true),
		Coverage:             dataset.Coverage{Complete: true, StopReason: source.StopEndOfScope},
		Origin:               origin,
	}
	if p := opt.Prefix; p != "" {
		m.Scope = dataset.Scope{Kind: "prefix", Prefix: p}
	}
	return m, nil
}
