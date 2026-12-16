// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/pflag"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
)

const hdfsNameNodeFlag = "hdfs-namenode"

func init() {
	registry.Register(registry.Factory{
		Scheme: "hdfs", Title: "HDFS", Example: "hdfs://NAMESERVICE/data/", Usage: "hdfs://NAMESERVICE[/path]",
		EncoderBytes: parquetout.EncoderBytes(&hdfs.Schema), Schemas: []schema.Info{hdfs.Schema.Info},
		Classify: objhttp.Label, KeyPrefix: hdfs.KeyPrefix, WithPrefix: hdfs.WithPrefix,
		Shared: []*registry.FlagGroup{StoreGroup, EngineGroup}, Flags: hdfsFlags,
		Operational: []string{hdfsNameNodeFlag, "hdfs-user"},
		Defaults:    func() any { return &hdfsFlagged{} }, Workers: hdfs.DefaultWorkers, Open: openHDFS, CheckFilter: checkHDFSFilter,
	})
}

type hdfsFlagged struct {
	nameNodes []string
	user      string
	store     *source.Store
	common    *keyrange.Common
	flags     *pflag.FlagSet
}

func hdfsFlags(fs *pflag.FlagSet, _ bool, shared registry.SharedValues) any {
	o := &hdfsFlagged{store: registry.Shared[source.Store](shared, StoreGroup),
		common: registry.Shared[keyrange.Common](shared, EngineGroup), flags: fs}
	Define(fs, Flag{Name: hdfsNameNodeFlag, Metavar: "URL", Shown: ShownURL, Value: Func(func(v string) error { o.nameNodes = append(o.nameNodes, v); return nil }),
		Usage: "a NameNode's HTTP address, http(s)://HOST:PORT (repeatable)",
		Long:  "Give every NameNode of an HA nameservice, in any role: Swath asks each its role and reads from the active one, moving to the next when it answers that it is a standby. To read from an observer, give its address alone. The nameservice in the source is a label for the dataset; Swath never resolves it."})
	Define(fs, Flag{Name: "hdfs-user", Metavar: "NAME", Value: Text(&o.user),
		Usage: "the user to list as (simple authentication)",
		Long:  "Default: " + hdfs.UserEnv + ", else the user running Swath, as the hadoop command does. Kerberos (SPNEGO) is not supported yet."})
	return o
}

func (o *hdfsFlagged) options() (hdfs.Options, error) {
	opt := hdfs.Options{NameNodes: o.nameNodes, User: o.user, HTTPClient: hdfs.CommandHTTPClient}
	if len(o.nameNodes) == 0 {
		return opt, source.Unsupported(fmt.Errorf("HDFS: give the HTTP address of each NameNode of the nameservice with --%s URL", hdfsNameNodeFlag))
	}
	if o.store != nil {
		opt.Timeout, opt.Trust = o.store.Timeout, o.store.Trust
		switch {
		case o.store.Anonymous:
			return opt, source.Unsupported(errors.New("HDFS lists as a user (--hdfs-user); --anonymous is unsupported"))
		case o.store.Endpoint != "":
			return opt, source.Unsupported(fmt.Errorf("HDFS is reached through its NameNodes (--%s); --endpoint-url is unsupported", hdfsNameNodeFlag))
		}
	}
	if o.common != nil {
		opt.Admission = o.common.Admission
	}
	if o.flags != nil {
		for _, name := range []string{AllVersionsFlag, "no-seed", "structure", "slow-split", "sequential", "max-keys", TraceFlag, "seed-from", "seed-from-tile-pages", "seed-from-window-rows"} {
			if f := o.flags.Lookup(name); f != nil && f.Changed {
				return opt, source.Unsupported(fmt.Errorf("--%s is unsupported for HDFS's directory walk", name))
			}
		}
	}
	return opt, nil
}

func checkHDFSFilter(_ any, f *filter.Spec) error {
	if _, _, class := f.Reads(); class {
		return errors.New("--storage-class: HDFS rows have no storage class")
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
	opt.Workers, opt.Warn = req.Workers, req.Warn
	view, err := hdfs.Open(ctx, req.Root, opt)
	if err != nil {
		return nil, err
	}
	if opt.HTTPClient == nil && opt.Trust.NoVerify {
		req.Warn(source.WarnTLSUnverified, source.NoVerifyWarning)
	}
	return &hdfsSource{registry.From(view.Bound()), view}, nil
}

// hdfsSource is the directory walk as a run takes it.
type hdfsSource struct {
	registry.Bound[hdfs.Entry]
	*hdfs.Opened
}

func (o *hdfsSource) Run(ctx context.Context, env registry.Env) (order.Stats, parquetout.Encoder, error) {
	if env.Empty {
		o.Ended()
	}
	return o.Bound.Run(ctx, env)
}

var (
	_ registry.Source   = (*hdfsSource)(nil)
	_ source.Identified = (*hdfsSource)(nil)
	_ source.Capable    = (*hdfsSource)(nil)
	_ source.Reporter   = (*hdfsSource)(nil)
	_ source.Live       = (*hdfsSource)(nil)
	_ source.Advancing  = (*hdfsSource)(nil)
	_ source.Requested  = (*hdfsSource)(nil)
	_ source.Faulted    = (*hdfsSource)(nil)
	_ source.Resumable  = (*hdfsSource)(nil)
)
