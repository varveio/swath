// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
)

func init() {
	registry.Register(registry.Factory{
		Scheme: "hdfs", Title: "HDFS", Example: "hdfs://analytics", Usage: "hdfs://nameservice[/dir/]",
		EncoderBytes: parquetout.EncoderBytes(&hdfs.Schema), Schemas: []schema.Info{hdfs.Schema.Info},
		KeyPrefix: hdfs.KeyPrefix, WithPrefix: hdfs.WithPrefix, Flags: hdfsFlags,
		Defaults: func() any { return &hdfsFlagged{} }, Workers: hdfs.DefaultWorkers, Open: openHDFS, CheckFilter: checkHDFSFilter,
	})
}

// hdfsFlagged is the provider's flags as parsed.
type hdfsFlagged struct {
	image, version, checkpoint string
}

func hdfsFlags(fs *pflag.FlagSet, _ bool, _ registry.SharedValues) any {
	o := &hdfsFlagged{}
	Define(fs, Flag{Name: "hdfs-fsimage", Value: Text(&o.image), Metavar: "FILE", Usage: "the NameNode checkpoint (fsimage file) to list; required",
		Long: "An operator saves one with hdfs dfsadmin -fetchImage DIR. Swath reads the file and contacts no cluster."})
	Define(fs, Flag{Name: "hdfs-version-file", Value: Text(&o.version), Metavar: "FILE", Usage: "the VERSION file of the image's storage directory",
		Long: "Its namespace, cluster and block pool IDs are recorded in the report; a namespace ID other than the image's refuses the run."})
	Define(fs, Flag{Name: "hdfs-checkpoint-time", Value: Text(&o.checkpoint), Metavar: "TIME", Usage: "when the image was saved, as you assert it (RFC 3339)",
		Long: "Recorded in the report as asserted, never checked. Swath cannot read the time from an image: neither the listing's time nor the newest entry dates it."})
	return o
}

func (o *hdfsFlagged) options() (hdfs.Options, error) {
	opt := hdfs.Options{Image: o.image, VersionFile: o.version}
	if o.image == "" {
		return opt, source.Unsupported(errors.New("--hdfs-fsimage FILE is required: Swath lists an HDFS namespace from a NameNode checkpoint and contacts no cluster; an operator saves one with hdfs dfsadmin -fetchImage DIR"))
	}
	if o.checkpoint != "" {
		t, err := time.Parse(time.RFC3339Nano, o.checkpoint)
		if err != nil {
			return opt, source.Unsupported(errors.New("--hdfs-checkpoint-time: want an RFC 3339 time with its zone, such as 2026-12-12T11:17:20Z"))
		}
		opt.CheckpointTime = t
	}
	return opt, nil
}

func checkHDFSFilter(_ any, f *filter.Spec) error {
	if _, _, class := f.Reads(); class {
		return errors.New("--storage-class: an HDFS listing has no storage classes")
	}
	return nil
}

func openHDFS(ctx context.Context, req registry.Request) (registry.Source, error) {
	if _, _, err := hdfs.ParseURL(req.Root); err != nil {
		return nil, err
	}
	var opt hdfs.Options
	switch o := req.Options.(type) {
	case *hdfsFlagged:
		var err error
		if opt, err = o.options(); err != nil {
			return nil, err
		}
	case *hdfs.Options:
		opt = *o
	default:
		return nil, fmt.Errorf("HDFS: options are %T, not *hdfs.Options", req.Options)
	}
	opt.Workers = req.Workers
	view, err := hdfs.Open(ctx, req.Root, opt)
	if err != nil {
		return nil, err
	}
	return &hdfsSource{registry.From(view.Bound()), view}, nil
}

// hdfsSource is the offline listing as a run takes it.
type hdfsSource struct {
	registry.Bound[hdfs.Entry]
	*hdfs.Opened
}

var (
	_ registry.Source   = (*hdfsSource)(nil)
	_ source.Identified = (*hdfsSource)(nil)
	_ source.Capable    = (*hdfsSource)(nil)
	_ source.Reporter   = (*hdfsSource)(nil)
)
