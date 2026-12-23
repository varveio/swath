// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/tokensource"
	"github.com/varveio/swath/internal/source/tree"
)

func init() {
	registry.Register(registry.Factory{
		EncoderBytes: parquetout.EncoderBytes(&s3.Schema), Schemas: []schema.Info{s3.Schema.Info, s3.VersionsSchema.Info}, Classify: objhttp.Label,
		Scheme: "s3", KeyPrefix: s3.KeyPrefix, WithPrefix: s3.WithPrefix, Suggest: s3Suggest, Shorthand: s3Shorthand, ShorthandFlags: s3ShorthandFlags, Schemes: slices.Sorted(maps.Keys(s3Shorthands)),
		Flags: s3Flags, Shared: []*registry.FlagGroup{StoreGroup, EngineGroup}, Defaults: s3Defaults, Open: openS3,
		Secrets:     []registry.Secret{{Flag: "s3-bearer-token-command"}},
		Operational: []string{"s3-profile", "s3-bearer-token-refresh-interval"},
		Title:       "S3", Example: "s3://bucket/logs/", ExampleRank: 1, Usage: "s3://bucket[/prefix] (or b2://, r2:// or t3://bucket[/prefix], on Backblaze B2, Cloudflare R2 or Tigris)"})
}

// s3Shorthands are the stores named by a scheme of their own, by scheme.
var s3Shorthands = map[string]func(context.Context, *s3Flagged) ([]registry.FlagValue, error){
	"t3": tigrisFlags, "tigris": tigrisFlags, // as Tigris's own command line takes them
	"b2": b2Flags, // as Backblaze's does
	"r2": r2Flags, // as DuckDB does; Cloudflare's names no bucket by URL
}

// s3Shorthand is the s3:// root of a bucket given by its store's scheme
// (registry.Factory.Shorthand).
func s3Shorthand(root string) (string, bool) {
	scheme, rest, _ := strings.Cut(root, "://")
	if s3Shorthands[scheme] == nil {
		return "", false
	}
	return "s3://" + rest, true
}

// s3ShorthandFlags are the flags that reach the store root's scheme names,
// beside those options holds (registry.Factory.ShorthandFlags). The scheme
// names the store, so an --endpoint-url of another is refused, and so is a
// root that names no bucket, before anything is asked.
func s3ShorthandFlags(ctx context.Context, root string, options any) ([]registry.FlagValue, error) {
	o, ok := options.(*s3Flagged)
	if !ok {
		return nil, fmt.Errorf("S3: options are %T, not the command line's", options)
	}
	scheme, _, _ := strings.Cut(root, "://")
	r, _ := s3Shorthand(root)
	if _, _, err := s3.ParseURL(r); err != nil {
		return nil, source.Unsupported(err)
	}
	flags, err := s3Shorthands[scheme](ctx, o)
	if errors.Is(err, errOtherStore) {
		return nil, source.Unsupported(fmt.Errorf("%s:// names its own store, and --endpoint-url another: with it, give %s", scheme, source.RedactRoot(r)))
	}
	return flags, err
}

// errOtherStore: --endpoint-url is not of the store the scheme names.
var errOtherStore = errors.New("another store's endpoint")

// configured is the endpoint --endpoint-url gives (another store's is
// errOtherStore), else the one the environment or the profile does
// (client.ConfiguredEndpoint), where that is of the store is tells; else "".
func (o *s3Flagged) configured(is func(string) bool) (string, error) {
	if e := o.store.Endpoint; e != "" {
		if !is(e) {
			return "", errOtherStore
		}
		return e, nil
	}
	e, _, err := client.ConfiguredEndpoint(o.Profile)
	if err != nil || !is(e) {
		return "", err
	}
	return e, nil
}

// tigrisFlags: the one endpoint Tigris has, its region, and the virtual-host
// addressing it asks for.
func tigrisFlags(_ context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	if o.store.Endpoint != "" {
		return nil, errOtherStore
	}
	return []registry.FlagValue{{Name: endpointFlag, Value: source.TigrisEndpoint},
		{Name: "s3-region", Value: "auto"}, {Name: "no-s3-path-style", Value: "true"}}, nil
}

// b2Flags: the endpoint of the bucket's region at Backblaze B2, which is
// --s3-region, else that of a B2 endpoint already configured, else what
// Backblaze says the key's account is in (client.B2Endpoint).
func b2Flags(ctx context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	endpoint, err := o.configured(source.Backblaze)
	if err != nil {
		return nil, err
	}
	switch {
	case o.store.Endpoint != "": // given: kept, whatever --s3-region says
	case o.Region != "":
		if endpoint = source.BackblazeEndpoint(o.Region); endpoint == "" {
			return nil, source.Unsupported(fmt.Errorf("--s3-region %q is not a Backblaze B2 region, such as us-east-005", o.Region))
		}
	case endpoint == "":
		if endpoint, err = client.B2Endpoint(ctx, client.Config{Profile: o.Profile, Anonymous: o.store.Anonymous || o.BearerCommand != "",
			RequestTimeout: o.store.Timeout, Trust: o.store.Trust}); err != nil {
			return nil, err
		}
	}
	flags := []registry.FlagValue{{Name: endpointFlag, Value: endpoint}}
	if r := source.BackblazeRegion(endpoint); r != "" {
		flags = append(flags, registry.FlagValue{Name: "s3-region", Value: r})
	}
	return flags, nil
}

// r2Account is the variable Cloudflare's own tools read the account from.
const r2Account = "CLOUDFLARE_ACCOUNT_ID"

// r2Flags: the endpoint of the account's buckets on Cloudflare R2, one
// already configured (a jurisdiction's has a name of its own), else that of
// the account CLOUDFLARE_ACCOUNT_ID names. Nothing about a bucket or its keys
// tells the account.
func r2Flags(_ context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	endpoint, err := o.configured(source.CloudflareR2)
	if err != nil {
		return nil, err
	}
	if account := os.Getenv(r2Account); endpoint == "" {
		const form = "https://ACCOUNT_ID.r2.cloudflarestorage.com"
		if account == "" {
			return nil, source.Unsupported(fmt.Errorf("r2:// needs the Cloudflare account: set %s, or give --endpoint-url %s", r2Account, form))
		}
		if endpoint = source.CloudflareR2Endpoint(account); endpoint == "" {
			return nil, source.Unsupported(fmt.Errorf("%s is not an account ID, 32 hexadecimal digits", r2Account))
		}
	}
	return []registry.FlagValue{{Name: endpointFlag, Value: endpoint}, {Name: "s3-region", Value: "auto"}}, nil
}

// s3Suggest is the s3:// root of a source given as another tool's S3
// scheme (s3a://, s3n://) or as an S3 https URL, virtual-hosted
// (BUCKET.s3[.REGION].amazonaws.com/KEY) or path-style
// (s3[.REGION].amazonaws.com/BUCKET/KEY) (registry.Factory.Suggest).
func s3Suggest(root string) (string, bool) {
	u, err := url.Parse(root)
	if err != nil {
		return "", false
	}
	bucket, key := u.Host, u.Path
	switch scheme, host := strings.ToLower(u.Scheme), strings.ToLower(u.Hostname()); {
	case scheme == "s3a" || scheme == "s3n":
	case scheme != "https" && scheme != "http" || !strings.HasSuffix(host, ".amazonaws.com"):
		return "", false
	case strings.HasPrefix(host, "s3.") || strings.HasPrefix(host, "s3-"):
		bucket, key, _ = strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	default:
		i := strings.Index(host, ".s3.")
		if i < 0 {
			i = strings.Index(host, ".s3-")
		}
		if i <= 0 {
			return "", false
		}
		bucket = host[:i]
	}
	if bucket == "" {
		return "", false
	}
	if key = strings.TrimPrefix(key, "/"); key != "" {
		bucket += "/" + key
	}
	return "s3://" + bucket, true
}

// s3Flagged is the S3 flag group's value: the S3 options, the store
// group's values and the range engine's policy and HTTP admission, whose
// flags every engine provider shares.
type s3Flagged struct {
	s3.Options
	store        *source.Store
	common       *keyrange.Common
	pathStyleSet bool // --s3-path-style given (else on with a custom endpoint, as Java's)
	refreshSet   bool // --s3-bearer-token-refresh-interval given
	fipsSet      bool // --s3-fips given (else AWS_USE_FIPS_ENDPOINT)
	dualStackSet bool // --s3-dualstack given (else AWS_USE_DUALSTACK_ENDPOINT)
}

// tracked is a switch's value that sets *p to whether the value given is
// on, and records in *set that it was given.
func tracked(p *bool, on bool, set *bool) pflag.Value {
	return Func(func(s string) error {
		v, err := strconv.ParseBool(s)
		if err != nil {
			return errors.New("want true or false")
		}
		*p, *set = v == on, true
		return nil
	})
}

func s3Defaults() any { return &s3Flagged{} }

// What --s3-region and --s3-profile say, here and where swath import
// s3-inventory reads an s3:// SOURCE with them.
const (
	S3RegionLong   = "Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1."
	S3ProfileUsage = "the shared config profile: its credentials, region and endpoint"
	S3ProfileLong  = "Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS)."
)

// s3Flags registers the S3 flag group beside the shared groups' values;
// the returned value is filled when the flag set is parsed.
func s3Flags(f *pflag.FlagSet, diag bool, shared registry.SharedValues) any {
	o := &s3Flagged{store: registry.Shared[source.Store](shared, StoreGroup), common: registry.Shared[keyrange.Common](shared, EngineGroup)}
	Define(f, Flag{Name: "s3-region", Familiar: []string{"region"}, Value: Text(&o.Region), Metavar: "NAME", Usage: "the bucket's region", Long: S3RegionLong})
	Define(f, Flag{Name: "s3-profile", Familiar: []string{"profile"}, Value: Text(&o.Profile), Metavar: "NAME", Usage: S3ProfileUsage, Long: S3ProfileLong})
	Define(f, Flag{Name: "s3-requester-pays", Familiar: []string{"requester-pays", "request-payer"}, Value: Switch(&o.RequestPayer), Usage: "accept the request charges of a requester-pays bucket"})
	Define(f, Flag{Name: "s3-path-style", Familiar: []string{"path-style", "force-path-style"}, Value: tracked(&o.PathStyle, true, &o.pathStyleSet), Usage: "address the bucket in the path (default with --endpoint-url)"})
	Define(f, Flag{Name: "no-s3-path-style", Familiar: []string{"no-force-path-style"}, Value: tracked(&o.PathStyle, false, &o.pathStyleSet), Usage: "address the bucket in the host name, also with --endpoint-url"})
	Define(f, Flag{Name: "s3-bearer-token-command", Shown: ShownNever, Familiar: []string{"bearer-token-command"}, Value: Text(&o.BearerCommand), Metavar: "COMMAND",
		Usage: "a shell command printing a bearer token, sent instead of SigV4",
		Long:  "For GCS's XML API: 'gcloud auth print-access-token'. Never recorded: swath resume needs it again."})
	Define(f, Flag{Name: "s3-bearer-token-refresh-interval", Familiar: []string{"bearer-token-refresh-interval"}, Metavar: "DURATION", Default: source.FormatDuration(tokensource.DefaultRefresh),
		Usage: "run --s3-bearer-token-command again after this long",
		Value: Func(func(v string) error {
			d, err := source.ParseDuration(v)
			if err != nil || d <= 0 {
				return fmt.Errorf("want a positive duration such as 90s, 1h30m")
			}
			o.BearerRefresh, o.refreshSet = d, true
			return nil
		})})
	Define(f, Flag{Name: "s3-fips", Familiar: []string{"fips"}, Value: tracked(&o.FIPS, true, &o.fipsSet), Usage: "use the FIPS endpoint (s3-fips.REGION.amazonaws.com)",
		Long: "Default: AWS_USE_FIPS_ENDPOINT. Refused with --endpoint-url, where it would select nothing."})
	Define(f, Flag{Name: "s3-dualstack", Familiar: []string{"dualstack"}, Value: tracked(&o.DualStack, true, &o.dualStackSet), Usage: "use the dual-stack (IPv6) endpoint",
		Long: "Default: AWS_USE_DUALSTACK_ENDPOINT. Refused with --endpoint-url, where it would select nothing."})
	Define(f, Flag{Name: "s3-compat", Metavar: "auto|s3|r2|b2", Default: string(s3.CompatAuto), Usage: "the S3-compatible store the bucket is on",
		Long: "auto: by the endpoint's host name: Cloudflare R2 (*.r2.cloudflarestorage.com) is r2, Backblaze B2 (*.backblazeb2.com) is b2, any other s3. r2 does not list keys in byte order, so --s3-listing auto lists it folder by folder; b2 has its versions pages repaired and its 1,024-byte keys listed past. Give r2 or b2 for that store behind another host name, s3 to allow for no difference; on an R2 host, s3 or b2 lists by key ranges, which only swath diag does.",
		Value: Func(func(v string) error {
			c, err := s3.ParseCompat(v)
			if err != nil {
				return err
			}
			o.Compat = c
			return nil
		})})
	Define(f, Flag{Name: "s3-listing", Metavar: "auto|range|tree", Default: string(s3.ListingAuto),
		Usage: "list by key ranges (range) or folder by folder (tree)",
		Long:  "auto: key ranges, except on Cloudflare R2 (--s3-compat), which does not list keys in byte order: folder by folder there, and range only with swath diag. tree lists each folder by continuation tokens, read whole and sorted in memory; no --all-versions. Part of the resume identity.",
		Value: Func(func(v string) error {
			l, err := s3.ParseListing(v)
			o.Listing = l
			return err
		})})
	Define(f, Flag{Name: "s3-fetch-owner", Familiar: []string{"fetch-owner"}, Value: Switch(&o.FetchOwner), Usage: "fill owner_id and owner_display_name"})
	return o
}

// openS3 opens an S3 root with the command line's options (s3Flagged) or
// a library caller's (*s3.Options).
func openS3(ctx context.Context, req registry.Request) (registry.Source, error) {
	if _, _, err := s3.ParseURL(req.Root); err != nil {
		return nil, err
	}
	var opt s3.Options
	switch o := req.Options.(type) {
	case *s3Flagged: // the command line
		var err error
		if opt, err = o.options(ctx); err != nil {
			return nil, err
		}
	case *s3.Options: // a library caller
		opt = *o
	default:
		return nil, fmt.Errorf("S3: options are %T, not *s3.Options", req.Options)
	}
	opt.Workers, opt.Warn = req.Workers, req.Warn
	if req.Diag {
		opt.RangeOnR2 = true // swath diag lists Cloudflare R2 by key ranges, for an experiment
	}
	if req.Resume && req.Recorded != nil && (opt.Listing == s3.ListingAuto || opt.Listing == "") {
		// A run whose recorded command names no listing continues as its
		// journal says it listed: folder by folder when its identity
		// records the folder walk (s3.OpenedTree.Identity), else by key
		// ranges, also on an endpoint where auto now walks folders (a
		// run started before --s3-listing existed, whose journal is a
		// range listing's). A resume with no journal to read (its header
		// never became durable) continues nothing: it lists as a fresh
		// run would, by the endpoint's default.
		opt.Listing = s3.ListingRange
		if s3.RecordedTree(req.Recorded) {
			opt.Listing = s3.ListingTree
		}
	}

	if opt.AllVersions {
		o, err := s3.OpenVersions(ctx, req.Root, opt)
		if err != nil {
			return nil, err
		}
		return &s3Source[s3.Version]{registry.From(o.Bound()), o}, nil
	}
	o, err := s3.Open(ctx, req.Root, opt)
	if err != nil {
		return nil, err
	}
	switch o := o.(type) {
	case *s3.Opened[s3.Object]:
		return &s3Source[s3.Object]{registry.From(o.Bound()), o}, nil
	case *s3.OpenedTree:
		return &s3TreeSource{registry.From(o.Bound()), o}, nil
	default:
		return nil, fmt.Errorf("S3: unexpected inventory type %T", o)
	}
}

// s3TreeSource is the folder walk as a run takes it.
type s3TreeSource struct {
	registry.Bound[s3.Object]
	*s3.OpenedTree
}

func (o *s3TreeSource) Run(ctx context.Context, env registry.Env) (order.Stats, parquetout.Encoder, error) {
	if env.Empty {
		o.Ended()
	}
	st, enc, err := o.Bound.Run(ctx, env)
	if le := (*tree.FolderLimitError)(nil); errors.As(err, &le) {
		err = fmt.Errorf("%w; --s3-listing range lists by key ranges and holds no folder (on Cloudflare R2 only %s does, and it can miss keys there without an error)", err, s3.DiagRangeCommand)
	}
	return st, enc, err
}

// NoPrior is why the folder walk takes no --seed-from prior.
func (o *s3TreeSource) NoPrior() string {
	return "a folder-by-folder listing (--s3-listing tree, the default on Cloudflare R2) takes no prior: --s3-listing range lists by key ranges, which a prior seeds"
}

var (
	_ registry.Source   = (*s3TreeSource)(nil)
	_ source.Identified = (*s3TreeSource)(nil)
	_ source.Capable    = (*s3TreeSource)(nil)
	_ source.Reporter   = (*s3TreeSource)(nil)
	_ source.Priced     = (*s3TreeSource)(nil)
	_ source.Live       = (*s3TreeSource)(nil)
	_ source.Faulted    = (*s3TreeSource)(nil)
	_ source.Advancing  = (*s3TreeSource)(nil)
	_ source.Requested  = (*s3TreeSource)(nil)
	_ source.Resumable  = (*s3TreeSource)(nil)
)

// options are the S3 options the command line gives: the S3 flags, the
// shared groups' values, the AWS CLI's endpoint variables and the profile's
// endpoint where no flag was given (environment), and path-style addressing for a custom
// endpoint unless a flag says otherwise. Credentials that exclude each
// other are refused.
func (o *s3Flagged) options(ctx context.Context) (s3.Options, error) {
	opt := o.Options
	if o.store != nil {
		opt.Endpoint, opt.Timeout, opt.Anonymous, opt.Trust = o.store.Endpoint, o.store.Timeout, o.store.Anonymous, o.store.Trust
	}
	if o.common != nil {
		opt.Policy, opt.Admission, opt.AllVersions = o.common.Policy, o.common.Admission, o.common.AllVersions
	}
	if err := o.environment(ctx, &opt); err != nil {
		return s3.Options{}, err
	}
	if !o.pathStyleSet && opt.Endpoint != "" {
		opt.PathStyle = true // Java's default for a custom endpoint
	}

	switch {
	case o.refreshSet && opt.BearerCommand == "":
		return s3.Options{}, source.Unsupported(errors.New("--s3-bearer-token-refresh-interval requires --s3-bearer-token-command"))
	case opt.Anonymous && opt.Profile != "":
		return s3.Options{}, source.AnonymousConflict("--s3-profile")
	case opt.Anonymous && opt.BearerCommand != "":
		return s3.Options{}, source.AnonymousConflict("--s3-bearer-token-command")
	case opt.BearerCommand != "" && opt.Profile != "":
		return s3.Options{}, source.Unsupported(errors.New("--s3-bearer-token-command excludes --s3-profile: the token is the credential"))
	}
	return opt, nil
}

// environment applies the AWS CLI's settings where no flag was given: its
// endpoint (client.ConfiguredEndpoint) as --endpoint-url, and
// AWS_USE_FIPS_ENDPOINT and AWS_USE_DUALSTACK_ENDPOINT as --s3-fips and
// --s3-dualstack. FIPS and dual-stack select among AWS's own endpoints, so
// either with a custom endpoint is refused, whichever named them.
func (o *s3Flagged) environment(ctx context.Context, opt *s3.Options) error {
	endpoint, fips, dualStack := "--endpoint-url", "--s3-fips", "--s3-dualstack"
	if opt.Endpoint == "" {
		e, from, err := client.ConfiguredEndpoint(opt.Profile)
		if err != nil {
			return err
		}
		if e != "" {
			opt.Endpoint, endpoint = e, from
		}
	}
	if !o.fipsSet && envTrue("AWS_USE_FIPS_ENDPOINT") {
		opt.FIPS, fips = true, "AWS_USE_FIPS_ENDPOINT"
	}
	if !o.dualStackSet && envTrue("AWS_USE_DUALSTACK_ENDPOINT") {
		opt.DualStack, dualStack = true, "AWS_USE_DUALSTACK_ENDPOINT"
	}

	switch {
	case opt.Endpoint != "" && opt.FIPS:
		return source.Unsupported(fmt.Errorf("%s has no effect with %s: it selects among AWS's own S3 endpoints", fips, endpoint))
	case opt.Endpoint != "" && opt.DualStack:
		return source.Unsupported(fmt.Errorf("%s has no effect with %s: it selects among AWS's own S3 endpoints", dualStack, endpoint))
	}
	return nil
}

// envTrue reports whether environment variable v is true, read as the AWS
// SDK reads its switches (in any case).
func envTrue(v string) bool { return strings.EqualFold(os.Getenv(v), "true") }

// s3Source is an opened S3 listing as a run takes it: its rows, bound when
// it opened, go where the run's Env sends them (registry.Bound, whose
// field hides the view's Bound method); the rest is the opened view's.
type s3Source[P any] struct {
	registry.Bound[P]
	*s3.Opened[P]
}

// The registered source's whole method set: registry.Source from both
// halves, and every optional interface of the view, which an ambiguous
// or missing method would silently turn off.
var (
	_ registry.Source     = (*s3Source[s3.Object])(nil)
	_ keyrange.Registered = (*s3Source[s3.Object])(nil)
	_ source.Identified   = (*s3Source[s3.Object])(nil)
	_ source.Capable      = (*s3Source[s3.Object])(nil)
	_ source.Reporter     = (*s3Source[s3.Object])(nil)
	_ source.Priced       = (*s3Source[s3.Object])(nil)
	_ registry.Source     = (*s3Source[s3.Version])(nil)
	_ keyrange.Registered = (*s3Source[s3.Version])(nil)
	_ source.Identified   = (*s3Source[s3.Version])(nil)
	_ source.Capable      = (*s3Source[s3.Version])(nil)
	_ source.Reporter     = (*s3Source[s3.Version])(nil)
	_ source.Priced       = (*s3Source[s3.Version])(nil)
)
