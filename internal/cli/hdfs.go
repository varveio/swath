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

const nameNodeFlag = "hdfs-namenode"

func init() {
	registry.Register(registry.Factory{
		Scheme: "hdfs", Title: "HDFS", Example: "hdfs://analytics/warehouse/", Usage: "hdfs://NAMESERVICE[/path]",
		EncoderBytes: parquetout.EncoderBytes(&hdfs.Schema), Schemas: []schema.Info{hdfs.Schema.Info},
		Classify: objhttp.Label, KeyPrefix: hdfs.KeyPrefix,
		Shared: []*registry.FlagGroup{StoreGroup, EngineGroup}, Flags: hdfsFlags, URLs: []string{nameNodeFlag},
		Defaults: func() any { return &hdfsFlagged{} }, Workers: hdfs.DefaultWorkers, Open: openHDFS, CheckFilter: checkHDFSFilter,
	})
}

type hdfsFlagged struct {
	nameNodes []string
	store     *source.Store
	common    *keyrange.Common
	flags     *pflag.FlagSet
}

func hdfsFlags(fs *pflag.FlagSet, _ bool, shared registry.SharedValues) any {
	o := &hdfsFlagged{store: registry.Shared[source.Store](shared, StoreGroup), common: registry.Shared[keyrange.Common](shared, EngineGroup), flags: fs}
	Define(fs, Flag{Name: nameNodeFlag, Metavar: "URL", Repeatable: true, Shown: ShownURL,
		Value: Func(func(v string) error { o.nameNodes = append(o.nameNodes, v); return nil }),
		Usage: "a NameNode's web address, http(s)://HOST:PORT (required; repeatable)",
		Long: "Give each NameNode of a high-availability nameservice: Swath asks the next when one is a standby or does not answer. An HttpFS gateway's address serves too. " +
			"The nameservice in the source is a label for the dataset, which Swath never resolves. Experimental. " +
			"HDFS is listed as the user " + hdfs.UserEnv + " names (default: yours), or with the delegation token in " + hdfs.TokenEnv + ", and by 4 --workers unless you ask for more: every request takes the NameNode's time."})
	return o
}

func (o *hdfsFlagged) options() (hdfs.Options, error) {
	opt := hdfs.Options{NameNodes: o.nameNodes}
	if len(o.nameNodes) == 0 {
		return opt, source.Unsupported(fmt.Errorf("HDFS: give the web address of each NameNode with --%s http(s)://HOST:PORT", nameNodeFlag))
	}
	if o.store != nil {
		opt.Timeout, opt.Trust = o.store.Timeout, o.store.Trust
		switch {
		case o.store.Anonymous:
			return opt, source.Unsupported(fmt.Errorf("HDFS is listed as a user (%s); --anonymous is unsupported", hdfs.UserEnv))
		case o.store.Endpoint != "":
			return opt, source.Unsupported(fmt.Errorf("HDFS is reached through its NameNodes (--%s); --endpoint-url is unsupported", nameNodeFlag))
		}
	}
	if o.common != nil {
		opt.Admission = o.common.Admission
	}
	return opt, refuseEngineFlags(o.flags, "HDFS's directory walk", "page-size") // the NameNode sets a page's size
}

func checkHDFSFilter(_ any, f *filter.Spec) error {
	if _, _, class := f.Reads(); class {
		return errors.New("--storage-class: HDFS has no storage classes")
	}
	return nil
}

func openHDFS(ctx context.Context, req registry.Request) (registry.Source, error) {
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
	if opt.Trust.NoVerify && req.Warn != nil {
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
	if err := o.PruneDirectories(env.Filter); err != nil {
		return order.Stats{}, nil, err
	}
	o.ObserveUnreadable(env.Unreadable)
	if env.Empty {
		o.Ended()
	}
	return o.Bound.Run(ctx, env)
}

var (
	_ registry.Source   = (*hdfsSource)(nil)
	_ source.Identified = (*hdfsSource)(nil)
	_ source.Capable    = (*hdfsSource)(nil)
	_ source.Resumable  = (*hdfsSource)(nil)
	_ source.Reporter   = (*hdfsSource)(nil)
	_ source.Live       = (*hdfsSource)(nil)
	_ source.Advancing  = (*hdfsSource)(nil)
	_ source.Requested  = (*hdfsSource)(nil)
	_ source.Faulted    = (*hdfsSource)(nil)
)
