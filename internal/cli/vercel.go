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
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/vercel"
)

func init() {
	registry.Register(registry.Factory{
		Scheme: "vercel", Title: "Vercel Blob", Example: "vercel://store_ID", Usage: "vercel://store_ID[/prefix]",
		EncoderBytes: parquetout.EncoderBytes(&vercel.Schema), Schemas: []schema.Info{vercel.Schema.Info},
		Classify: objhttp.Label, KeyPrefix: vercel.KeyPrefix, WithPrefix: vercel.WithPrefix,
		Shared: []*registry.FlagGroup{StoreGroup, EngineGroup}, Flags: vercelFlags, Operational: []string{"vercel-token-env"},
		Defaults: func() any { return &vercelFlagged{} }, Workers: vercel.DefaultWorkers, Open: openVercel, CheckFilter: checkVercelFilter,
	})
}

type vercelFlagged struct {
	tokenEnv string
	store    *source.Store
	common   *keyrange.Common
	flags    *pflag.FlagSet
}

func vercelFlags(fs *pflag.FlagSet, _ bool, shared registry.SharedValues) any {
	o := &vercelFlagged{tokenEnv: vercel.TokenEnv, store: registry.Shared[source.Store](shared, StoreGroup),
		common: registry.Shared[keyrange.Common](shared, EngineGroup), flags: fs}
	Define(fs, Flag{Name: "vercel-token-env", Shown: ShownAccepted, Metavar: "NAME", Default: vercel.TokenEnv, Usage: "variable that holds the store's token",
		Long: "An environment variable named PREFIX_READ_WRITE_TOKEN, as Vercel names one for each store of a project. No variable of another form is read.",
		Value: Func(func(v string) error {
			if err := vercel.CheckTokenEnv(v); err != nil {
				return err
			}
			o.tokenEnv = v
			return nil
		})})
	return o
}

func (o *vercelFlagged) options() (vercel.Options, error) {
	opt := vercel.Options{TokenEnv: o.tokenEnv, HTTPClient: vercel.CommandHTTPClient}
	if o.store != nil {
		opt.Timeout, opt.Trust = o.store.Timeout, o.store.Trust
		switch {
		case o.store.Anonymous:
			return opt, source.Unsupported(fmt.Errorf("Vercel Blob inventory requires %s; --anonymous is unsupported", o.tokenEnv))
		case o.store.Endpoint != "":
			return opt, source.Unsupported(errors.New("Vercel Blob uses its fixed service endpoint; --endpoint-url is unsupported"))
		}
	}
	if o.common != nil {
		opt.Admission, opt.PageSize = o.common.Admission, o.common.Policy.PageSize
	}
	if o.flags != nil {
		for _, name := range []string{AllVersionsFlag, "no-seed", "structure", "slow-split", "sequential", "max-keys", TraceFlag, "seed-from", "seed-from-tile-pages", "seed-from-window-rows"} {
			if f := o.flags.Lookup(name); f != nil && f.Changed {
				return opt, source.Unsupported(fmt.Errorf("--%s is unsupported for Vercel Blob's current-object folder walk", name))
			}
		}
	}
	return opt, nil
}

func checkVercelFilter(_ any, f *filter.Spec) error {
	_, _, class := f.Reads()
	if class {
		return errors.New("--storage-class: Vercel Blob has no storage classes")
	}
	return nil
}

func openVercel(ctx context.Context, req registry.Request) (registry.Source, error) {
	if _, _, err := vercel.ParseURL(req.Root); err != nil {
		return nil, err
	}
	var opt vercel.Options
	switch o := req.Options.(type) {
	case *vercelFlagged:
		var err error
		opt, err = o.options()
		if err != nil {
			return nil, err
		}
	case *vercel.Options:
		opt = *o
	default:
		return nil, fmt.Errorf("Vercel Blob: options are %T, not *vercel.Options", req.Options)
	}
	opt.Workers = req.Workers
	view, err := vercel.Open(ctx, req.Root, opt)
	if err != nil {
		return nil, err
	}
	if opt.HTTPClient == nil && opt.Trust.NoVerify && req.Warn != nil {
		req.Warn(source.WarnTLSUnverified, source.NoVerifyWarning)
	}
	return &vercelSource{registry.From(view.Bound()), view}, nil
}

// vercelSource is the folder walk as a run takes it.
type vercelSource struct {
	registry.Bound[vercel.Object]
	*vercel.Opened
}

func (o *vercelSource) Run(ctx context.Context, env registry.Env) (order.Stats, parquetout.Encoder, error) {
	if env.Empty {
		o.Ended()
	}
	return o.Bound.Run(ctx, env)
}

var (
	_ registry.Source   = (*vercelSource)(nil)
	_ source.Identified = (*vercelSource)(nil)
	_ source.Capable    = (*vercelSource)(nil)
	_ source.Reporter   = (*vercelSource)(nil)
	_ source.Live       = (*vercelSource)(nil)
	_ source.Advancing  = (*vercelSource)(nil)
	_ source.Requested  = (*vercelSource)(nil)
	_ source.Faulted    = (*vercelSource)(nil)
	_ source.Resumable  = (*vercelSource)(nil)
)
