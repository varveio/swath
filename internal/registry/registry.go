// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package registry connects providers to the pipeline. The command's
// composition (package cli) registers a Factory per URL scheme; the
// providers themselves know nothing of it. An opened source is bound to
// the typed pipeline stages with its row type, which the pipeline itself
// never names: listing, order, parquetout, dataset, schema and journal
// import no provider. The binding itself is package bind's (a provider's
// Opened carries it, From joins it here); registry chooses where a run's
// rows go (Env: the Parquet router, a text stream or nowhere).
package registry

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/external"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/textout"
	"github.com/varveio/swath/internal/totals"
	"github.com/varveio/swath/reader/listing"
)

// A Factory opens one kind of source.
type Factory struct {
	// Scheme is the root's URL scheme ("s3" for s3://bucket/prefix). The
	// factory with the empty scheme takes roots without one (local paths).
	Scheme string
	// Flags registers the provider's own flags on fs and returns its
	// options value, which the flags fill when fs is parsed. The value is
	// opaque to everything but the provider: it travels in
	// Request.Options. diag adds the provider's diagnostic flags
	// (comparison modes and policy toggles, for swath diag list only).
	// shared holds the values of the groups the provider names (Shared),
	// read with Shared.
	Flags func(fs *pflag.FlagSet, diag bool, shared SharedValues) any
	// Shared are the flag groups the provider takes in common with others
	// (the transport's, the range engine's): the command registers each once and
	// passes its value to every provider naming it.
	Shared []*FlagGroup
	// Operational are the provider's own flags a resume may change: how
	// requests are authenticated, which no identity holds. Secrets are
	// operational without being listed here.
	Operational []string
	// Example is a root of the provider's for the help's examples
	// ("s3://bucket/logs/", "/data").
	Example string
	// ExampleRank orders the object stores' examples in the commands'
	// help: 1 leads, then 2, and so on; 0 (unranked) follows them in the
	// help's order. The help shows the first two, so the ranked ones are
	// the stores most readers have.
	ExampleRank int
	// Title names the provider for people: the help group of its own flags
	// ("S3", "Local") and the messages that name it.
	Title string
	// FromURL, if set, returns the provider's root for a source given in
	// another form (a service URL a console shows), and whether root is
	// one; Canonical tries it.
	FromURL func(root string) (string, bool)
	// Aliases are other schemes that name the provider's root at one service
	// (t3://BUCKET is s3://BUCKET at Tigris), and AliasFlags returns the flags
	// that reach it, given options, the parsed value of Flags. Canonical gives
	// the root; the command sets the flags as if they were typed, so what a
	// run records names the service. AliasFlags may ask the service; a command
	// line it cannot complete is source.ErrUnsupported.
	Aliases    []string
	AliasFlags func(ctx context.Context, address string, options any) ([]FlagValue, error)
	// Suggest, if set, returns the provider's root for a source it does not
	// take but recognizes (another tool's scheme, a service URL a console
	// shows), for the refusal's "did you mean"; false for any other.
	Suggest func(root string) (string, bool)
	// Defaults returns the options value used when none was given.
	Defaults func() any
	// Open validates the root and returns a source ready to list. It must
	// not touch the output directory.
	Open func(ctx context.Context, req Request) (Source, error)
	// KeyPrefix, if set, returns the key prefix root names (s3://b/logs/ →
	// "logs/"): the keys it lists start with it. Without it the keys are
	// relative to the root (a local tree's).
	KeyPrefix func(root string) (string, error)
	// EncoderBytes is the working set admitted per Parquet encoder of the
	// provider's schema (parquetout.EncoderBytes), known before the source
	// is opened; 0 prices it as parquetout.DefaultEncoderBytes.
	EncoderBytes int64
	// Workers, if set, returns the provider's default --workers, known
	// before the source is opened; without it the listing's default
	// (inventory.DefaultWorkers) applies.
	Workers func() int
	// Classify, if set, names the class of a failure the provider caused
	// ("throttle", "access_denied", ...), for the run's outcome; "" if it
	// does not know the error.
	Classify func(error) string
	// Redact, if set, returns the root with any credential it carries
	// replaced (an Azure SAS in its query), for everything that shows or
	// records a root: the command line, the terminal and the report. The
	// root itself still goes to Open.
	Redact func(root string) string
	// Secrets are the provider's flags that hold a secret, or a command
	// that prints one: the command never records their values, and a resume
	// must be given them again.
	Secrets []Secret
	// URLs are the provider's own flags whose value is a URL, redacted as a
	// shared group's are (FlagGroup.URLs).
	URLs []string
	// Usage is the root form for the command's help ("s3://bucket[/prefix]";
	// "a local directory" for local paths).
	Usage string
	// CheckTotals, if set, refuses per-prefix totals (swath du) that the
	// provider's options value cannot give, before the source is opened,
	// turns off in t a default its options do not read, and chooses the
	// primary figure and its reason when t has none (no --allocated or
	// --apparent-size). A provider that leaves it unchosen leads with the
	// size (totals.ReasonObjectStore).
	CheckTotals func(options any, t *totals.Options) error
	// CheckFilter, if set, refuses filters on columns the provider's
	// options do not fill (filter.Spec.Reads), before the source is opened.
	CheckFilter func(options any, f *filter.Spec) error
	// WithPrefix, if set, returns root naming the key prefix prefix
	// instead of its own (KeyPrefix): an anchored --include narrows the
	// listed prefix through it. prefix extends root's own, so a narrowed
	// root is never root itself: returning root unchanged declines, for a
	// root that does not parse or cannot name prefix with the same
	// meaning and credentials (filter.NarrowDeclined), and root is listed
	// as given. Without it the root is listed as given.
	WithPrefix func(root, prefix string) string
	// Schemas are the bound schemas of the rows the provider writes (its
	// current rows', and its versions' with --all-versions), by which a
	// dataset's rows are read again (SchemaInfo).
	Schemas []schema.Info
}

// FlagValue is a flag (Name, without dashes) and the value given to it.
type FlagValue struct{ Name, Value string }

// Alias returns the provider that root's scheme is an alias for
// (Factory.Aliases), and the scheme in lower case; false where it is none.
func Alias(root string) (f Factory, scheme string, ok bool) {
	scheme, _, ok = strings.Cut(root, "://")
	if !ok {
		return Factory{}, "", false
	}
	scheme = strings.ToLower(scheme)
	for _, f := range Factories() {
		if slices.Contains(f.Aliases, scheme) {
			return f, scheme, true
		}
	}
	return Factory{}, "", false
}

// SchemaInfo is the producer's declaration of schema id (Factory.Schemas):
// what a reader of its datasets interprets the rows by besides the reader
// module's spec (the storage-class column, the containers' rows). An
// external listing's rows have no provider. False when no registered
// provider writes id.
func SchemaInfo(id string) (schema.Info, bool) {
	if id == external.Schema.ID {
		return external.Schema.Info, true
	}
	for _, f := range Factories() {
		for _, s := range f.Schemas {
			if s.ID == id {
				return s, true
			}
		}
	}
	return schema.Info{}, false
}

// RegisterFlags registers f's flags and its shared groups' on fs, a flag
// set of this provider alone (a test's, a benchmark's), and returns its
// options value. The command instead registers each group once for every
// provider (Groups).
func (f Factory) RegisterFlags(fs *pflag.FlagSet, diag bool) any {
	shared := SharedValues{}
	for _, g := range f.Shared {
		shared[g] = g.Flags(fs, diag)
	}
	return f.Flags(fs, diag, shared)
}

// Groups returns the flag groups the registered factories share, each
// once (by identity), in the order the factories (by scheme) first name
// them.
func Groups() []*FlagGroup {
	var out []*FlagGroup
	for _, f := range Factories() {
		for _, g := range f.Shared {
			if !slices.Contains(out, g) {
				out = append(out, g)
			}
		}
	}
	return out
}

// Secret is a provider flag whose value is never recorded (Flag, without
// dashes) and the environment variable the provider reads the same
// credential from when the flag is absent ("" when none), which on resume
// may stand in for the flag.
type Secret struct{ Flag, Env string }

// Request is what the pipeline tells a factory.
type Request struct {
	Root string // source to open, possibly narrowed by includes
	// OriginalRoot is the source before include narrowing, when narrowed.
	OriginalRoot string
	Options      any                    // the provider's options value (Flags or Defaults)
	Workers      int                    // the order stage's worker count
	Warn         func(code, msg string) // one-time warnings for the user (code: a source.Warn*); never nil
	// Resume: the run continues an interrupted one from its journal (swath
	// resume), so the source must list as the run that wrote it did.
	Resume bool
	// Recorded is, on a resume, the provider's frozen settings as the
	// run's journal recorded them (source.Identity.Fields; nil when the
	// journal could not be read): a hint for a provider whose recorded
	// command does not say how the run listed. The pipeline still checks
	// the opened source's identity against the journal's, under the
	// output's lock.
	Recorded []source.IdentityField
	// Diag: the run is a diagnostic command, swath diag list or swath diag
	// count, or swath resume, which runs as one so that it takes a run's
	// diagnostic flags (and so continues a run that one started). A
	// provider may allow there an experiment it refuses otherwise.
	Diag bool
	// Held, if set, is a local directory the caller holds open, listed
	// instead of Root (then ""). Only the local provider (scheme "") takes
	// one.
	Held *source.Held
}

// Source is an opened provider bound to the pipeline (see Bind). It may
// also implement the optional interfaces of package source (Identified,
// Resumable, Capable, Excluder, Reporter).
type Source interface {
	Schema() schema.Info
	Locator() source.Locator
	// Listed is the number of rows emitted so far; after a listing it
	// must equal the rows the order stage handed on.
	Listed() int64
	// Run lists the source through the order stage into a part router
	// (or nowhere, for a dry run).
	Run(ctx context.Context, env Env) (order.Stats, parquetout.Encoder, error)
}

// Env is everything about a run except the row type.
type Env struct {
	Order order.Options
	// Router, if set, routes the rows into parts; nil discards them.
	Router *parquetout.Options
	// Count lists the rows without ordering them (order.Count): a dry run,
	// whose rows nothing consumes, or unordered text (Text with
	// textout.Config.Unordered), which writes them as they come; Router
	// must be nil.
	Count bool
	// Empty lists nothing: a resume whose final part is durable.
	Empty bool
	// Ordered, if set, counts rows the order stage has handed on.
	Ordered *atomic.Int64
	// Text, if set (and Router nil), writes the rows as text there.
	Text *textout.Out
	// Filter, if set, drops the rows it does not accept before the order
	// stage, counting them in Filtered.
	Filter   *filter.Spec
	Filtered *atomic.Int64
	// Sizes, if set, sums the object sizes of the rows handed to the order
	// stage (after the filters): the report's output.object_bytes.
	Sizes *Sizes
	// Versions counts the attempt's emitted version rows after filtering.
	Versions *VersionCounts
	// Totals, if set, sums the counted rows per key prefix (swath du); it
	// needs Count.
	Totals *totals.Tally
	// Unreadable, if set, is told the key prefix of each directory the
	// source could not read (a local tree's, HDFS's; safe for concurrent use):
	// swath du marks its row (totals.Tally.Unreadable).
	Unreadable func(prefix string)
	// Unread, if set, is told each place the source could not read and
	// went on past, from its workers at once (order.UnreadSink): a run
	// into a dataset's parts (Router) only.
	Unread func(listing.Unread)
}

// Sizes is the object bytes a run emitted (bind.Sizes).
type Sizes = bind.Sizes

// VersionCounts is the version rows a run handed on (bind.VersionCounts).
type VersionCounts = bind.VersionCounts

// Bound is a provider bound to its schema (bind.Bound) whose rows go where
// a run's Env sends them; embed it in an opened source.
type Bound[P any] struct {
	b bind.Bound[P]
}

// From is b, a provider its package bound when it opened (its Opened's
// Bound), with the rows going where a run's Env sends them.
func From[P any](b bind.Bound[P]) Bound[P] { return Bound[P]{b} }

// Bind erases p's range type and binds it to its row schema and its
// version roles (bind.Provider). It panics on roles that do not define the
// rows (schema.BindVersions), as schema.Bind does: a producer's bug, found
// when the source is opened, before any output exists.
func Bind[R, P any](p source.Provider[R, P], s *schema.Schema[P]) Bound[P] {
	b, err := bind.Provider(p, s)
	if err != nil {
		panic(err.Error())
	}
	return From(b)
}

// Schema is the bound schema's description.
func (b Bound[P]) Schema() schema.Info { return b.b.Schema().Info }

// Run implements Source.Run with the provider's row type: a count
// (env.Count) lists unordered into the text stream env names (env.Text,
// unordered) or no sink, any other run through the order stage into the
// sink env names, which is made once env has been checked against the
// schema.
func (b Bound[P]) Run(ctx context.Context, env Env) (order.Stats, parquetout.Encoder, error) {
	var enc parquetout.Encoder
	opt := env.Order
	if env.Router != nil && !env.Count {
		// Once listing has ended, the encoders the router reserved for
		// the drain are admitted (parquetout.Options.MaxEncoders), after
		// the writer's account up to then is recorded. enc is the router
		// by then: the order stage calls this only after the sink is made.
		prev := opt.ListingDone
		opt.ListingDone = func() {
			enc.ListingDone()
			enc.Admit()
			if prev != nil {
				prev()
			}
		}
	}
	l, err := b.b.Prepare(bind.Env{Order: opt, Empty: env.Empty, Ordered: env.Ordered, Filter: env.Filter, Filtered: env.Filtered,
		Sizes: env.Sizes, Versions: env.Versions, Totals: env.Totals})
	if err != nil {
		return order.Stats{}, nil, err
	}

	if env.Count {
		var sink order.Sink[P]
		if env.Text != nil {
			t, err := textout.NewSink(env.Text, b.b.Schema())
			if err != nil {
				return order.Stats{}, nil, err
			}
			sink = t // the count counts its rows in env.Ordered
		}
		st, err := l.Count(ctx, sink)
		return st, nil, err
	}
	sink, err := b.sink(env, &enc)
	if err != nil {
		return order.Stats{}, nil, err
	}
	st, err := l.Run(ctx, sink)
	return st, enc, err
}

// sink is where env sends a run's rows: the Parquet router (env.Router),
// set in *enc, a text stream (env.Text), else nowhere; each counted in
// env.Ordered when set.
func (b Bound[P]) sink(env Env, enc *parquetout.Encoder) (order.Sink[P], error) {
	switch {
	case env.Router != nil:
		r, err := parquetout.NewRouter(*env.Router, b.b.Schema())
		if err != nil {
			return nil, err
		}
		*enc = r
		return segSink[P]{r, env.Ordered, env.Unread}, nil // segSink counts its own rows
	case env.Text != nil:
		t, err := textout.NewSink(env.Text, b.b.Schema())
		if err != nil {
			return nil, err
		}
		return counted[P](t, env.Ordered), nil
	}
	return counted[P](discard[P]{}, env.Ordered), nil
}

// segSink is the Parquet router as the order stage's sink: rows through
// Write, and once listing is done the rest as parallel segments
// (order.Segmenter), both counted in n when set (progress).
type segSink[P any] struct {
	r      *parquetout.Router[P]
	n      *atomic.Int64
	unread func(listing.Unread) // Env.Unread
}

// Unread hands u to Env.Unread, when set.
func (s segSink[P]) Unread(u listing.Unread) {
	if s.unread != nil {
		s.unread(u)
	}
}

func (s segSink[P]) Write(ctx context.Context, segs [][]schema.Row[P]) error {
	s.count(segs)
	return s.r.Write(ctx, segs)
}

func (s segSink[P]) count(segs [][]schema.Row[P]) {
	if s.n != nil {
		for _, seg := range segs {
			s.n.Add(int64(len(seg)))
		}
	}
}

func (s segSink[P]) Plan() (dataset.SegmentPlan, bool) { return s.r.Plan() }

func (s segSink[P]) BeginSegments() (dataset.SegmentPlan, bool) { return s.r.BeginSegments() }

func (s segSink[P]) AbandonSegments() { s.r.AbandonSegments() }

func (s segSink[P]) OpenSegment(ctx context.Context, continueOpen bool) (order.SegmentSink[P], error) {
	seg, err := s.r.OpenSegment(ctx, continueOpen)
	if err != nil {
		return nil, err
	}
	return segPart[P]{seg, s}, nil
}

type segPart[P any] struct {
	*parquetout.Segment[P]
	s segSink[P]
}

func (p segPart[P]) Write(ctx context.Context, segs [][]schema.Row[P]) error {
	p.s.count(segs)
	return p.Segment.Write(ctx, segs)
}

// counted is s with the rows written to it counted in n, s itself when n
// is nil.
func counted[P any](s order.Sink[P], n *atomic.Int64) order.Sink[P] {
	if n == nil {
		return s
	}
	return countSink[P]{s, n}
}

type countSink[P any] struct {
	order.Sink[P]
	n *atomic.Int64
}

func (c countSink[P]) Write(ctx context.Context, segs [][]schema.Row[P]) error {
	for _, s := range segs {
		c.n.Add(int64(len(s)))
	}
	return c.Sink.Write(ctx, segs)
}

type discard[P any] struct{}

func (discard[P]) Write(context.Context, [][]schema.Row[P]) error { return nil }

var (
	regMu     sync.Mutex
	factories = map[string]Factory{}
)

// Register adds a factory; registering a scheme twice panics.
func Register(f Factory) {
	regMu.Lock()
	defer regMu.Unlock()
	if _, ok := factories[f.Scheme]; ok {
		panic("registry: scheme registered twice: " + f.Scheme)
	}
	factories[f.Scheme] = f
}

// Redact is root as it may be shown or recorded (Factory.Redact): with its
// provider's credential redacted, or as it is. A root whose authority holds
// user information, ? or # is SCHEME://[redacted] (source.RedactRoot), as is
// a URL of a scheme no provider takes, which none can tell a literal prefix
// from a credential in, when it has a query or a fragment or does not parse.
// An alias keeps its scheme: the root it stands for would name another
// service without its flags.
func Redact(root string) string {
	if _, _, ok := Alias(root); ok {
		return redact(root)
	}
	return redact(Canonical(root))
}

// RedactPlace is the value of a flag that takes a local path or a URL
// (cli.ShownPlace) as it may be shown or recorded: redacted as Redact
// redacts a root, in the form given, and without the query a bucket's address
// may have been pasted with (source.RedactObject): it is no root, whose prefix
// can hold any character.
func RedactPlace(place string) string { return source.RedactObject(redact(place)) }

func redact(root string) string {
	if i := credentialStart(root); i >= 0 {
		return source.RedactSigned(root[:i]) + redactedValue
	}
	if u, ok := MistypedURL(root); ok && RedactPlace(u) != u {
		return root[:strings.Index(root, ":")] + ":/" + redactedValue
	}
	if rootCredentials(root) {
		return source.RedactRoot(root)
	}
	f, err := Lookup(root)
	switch {
	case err == nil && f.Redact != nil:
		return f.Redact(root)
	case err != nil && urlScheme(root):
		if _, perr := url.Parse(root); perr != nil || strings.ContainsAny(root, "?#") {
			return root[:strings.Index(root, "://")+3] + redactedValue
		}
	}
	if err == nil && f.Scheme == "" {
		return source.RedactSigned(root)
	}
	return root
}

// MistypedURL is the URL that a path which starts with a URL's scheme and a
// colon, without the two slashes, must have meant: s3://b/p for s3:/b/p and for
// s3:b/p, which read as a local path. The schemes are the providers', their
// aliases' and those of urlSchemes. A path with a scheme and two slashes, or that
// starts with a credential, was meant for a URL too (credentialStart): u is then the
// scheme and [redacted], since a secret with a / in it reads as a key once it is in
// a URL, or empty when no scheme is given.
func MistypedURL(path string) (u string, ok bool) {
	if i := credentialStart(path); i >= 0 {
		if scheme := strings.TrimRight(filepath.ToSlash(path[:i]), ":/"); knownScheme(scheme) {
			u = strings.ToLower(scheme) + "://" + redactedValue
		}
		return u, true
	}
	scheme, rest, ok := strings.Cut(filepath.ToSlash(path), ":")
	if !ok || strings.HasPrefix(rest, "//") || !knownScheme(scheme) {
		return "", false
	}
	return strings.ToLower(scheme) + "://" + strings.TrimPrefix(rest, "/"), true
}

// credentialStart is where the part of a mistyped address that may hold a
// credential starts in path, which has no scheme and "://" before it. After a
// known scheme and two slashes (s3//) it is all that follows. Elsewhere it is a
// NAME:SECRET@: at the path's start (NAME:SECRET@BUCKET,
// NAME:SECRET@s3://BUCKET), after two slashes and any other word or none (//), or
// after a known scheme and one slash, a colon or both (s3/, s3:, s3:/). It is found
// percent-encoded too; SECRET may hold a slash, and NAME an @ (an email address).
// It is -1 for any other path: one that starts with ./ or a single /, one whose
// colon is in a later name (dir/a:b@c) or after the last @ (user@host:dir), and one
// on a drive (C:/me@x, and on Windows C:me@x). A URL, a scheme and a drive are such
// at the path's start alone; a.b:// and :// start no URL (the command's hasScheme).
func credentialStart(path string) int {
	at, slashed := 0, filepath.ToSlash(path)
	if i := strings.IndexAny(slashed, ":/"); i >= 0 {
		word, sep := slashed[:i], slashed[i:]
		slashes := len(sep) - len(strings.TrimLeft(sep, "/"))
		switch known := knownScheme(word); {
		case known && slashes > 1:
			return i + slashes
		case known && !strings.HasPrefix(sep, "://"):
			at = len(slashed) - len(strings.TrimPrefix(sep[1:], "/"))
		case slashes > 1 && word != "." && word != "..":
			at = i + slashes
		}
	}
	rest := slashed[at:]
	if plain, err := url.PathUnescape(rest); err == nil {
		rest = plain
	}
	name, secret, ok := strings.Cut(rest, ":")
	address := strings.HasPrefix(secret, "//") && name != "" && !strings.ContainsAny(name, `\.`)
	drive := len(filepath.VolumeName(path)) == 2 || len(name) == 1 && strings.IndexAny(secret, `/\`) == 0
	if !ok || strings.Contains(name, "/") || !strings.Contains(secret, "@") || at == 0 && (address || drive || knownScheme(name)) {
		return -1
	}
	return at
}

// knownScheme reports whether scheme, in any case, is a provider's, an alias or
// one of urlSchemes.
func knownScheme(scheme string) bool {
	scheme = strings.ToLower(scheme)
	known := slices.Contains(urlSchemes, scheme)
	for _, f := range Factories() {
		known = known || f.Scheme != "" && scheme == f.Scheme || slices.Contains(f.Aliases, scheme)
	}
	return known
}

// urlSchemes are the schemes of addresses that other tools take, or that a
// browser shows, for what a provider reads.
var urlSchemes = []string{"http", "https", "s3a", "s3n", "gcs", "abfs", "abfss", "wasb", "wasbs", "webhdfs", "swebhdfs", "bq"}

// redactedValue replaces a credential in a recorded or shown argument.
const redactedValue = "[redacted]"

// urlScheme says s starts with a URL scheme and "://".
func urlScheme(s string) bool {
	i := strings.Index(s, "://")
	if i <= 0 || !('a' <= s[0] && s[0] <= 'z' || 'A' <= s[0] && s[0] <= 'Z') {
		return false
	}
	for _, c := range s[1:i] {
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '+' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

// rootCredentials checks the authority, and the path for a signed URL's query
// alone: a listing prefix is a literal key.
func rootCredentials(root string) bool {
	return source.RedactRoot(root) != root
}

// RedactArgv copies a canonical command line (each flag --name=value or
// --name, then the operands) for reports and journals: registered secret
// flags, credential-bearing URL flags (Factory.URLs, FlagGroup.URLs) and
// credentials in the operands (source roots) are redacted; any other
// flag's value is data (a filter), kept as given. The command redacts by
// each flag's table entry (cli.Flag.Shown) as it records the line;
// this is the second pass of a caller that hands one on.
func RedactArgv(argv []string) []string {
	secrets, urls := map[string]bool{}, map[string]bool{}
	for _, u := range OutputURLFlags {
		urls[u] = true
	}
	for _, s := range OutputSecretFlags {
		secrets[s] = true
	}
	for _, f := range Factories() {
		for _, s := range f.Secrets {
			secrets[s.Flag] = true
		}
		for _, u := range f.URLs {
			urls[u] = true
		}
	}
	for _, g := range Groups() {
		for _, u := range g.URLs {
			urls[u] = true
		}
	}
	out := make([]string, 0, len(argv))
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		name, value, eq := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if a == "--" || !strings.HasPrefix(a, "-") {
			out = append(out, Redact(a))
			continue
		}
		hide := secrets[name]
		if urls[name] || name == outputFlag {
			if !eq && i+1 < len(argv) {
				value = argv[i+1]
			}
			hide = RedactURL(value) != value
			if name == outputFlag {
				hide = source.UnsafeURL(value)
			}
		}
		if !hide {
			out = append(out, a)
			continue
		}
		dashes := a[:len(a)-len(strings.TrimLeft(a, "-"))]
		out = append(out, dashes+name+"="+redactedValue)
		if !eq && i+1 < len(argv) {
			i++
		}
	}
	return out
}

// OutputURLFlags are the output's flags whose value is a URL that may
// carry a credential (a destination's endpoint): RedactArgv
// hides each as it hides a provider's (FlagGroup.URLs), whichever
// caller records the command line.
var OutputURLFlags = []string{"output-endpoint-url"}

// outputFlag is the output itself, a local path or a URL: RedactArgv hides
// one that may carry a credential (source.UnsafeURL).
const outputFlag = "output"

// OutputSecretFlags are the output's flags whose value is a secret (an
// Azure destination's SAS): RedactArgv hides each as it hides a provider's
// (Factory.Secrets), and a resume must be given it again.
var OutputSecretFlags = []string{"output-azure-sas-token"}

// RedactURL is a URL-valued flag's value (cli.ShownURL) as it may be shown or
// recorded: as given when it is an http or https URL that carries no
// credential (source.HTTPURL), all such a flag takes, or empty (not given).
// Any other is hidden whole: which part of it is a credential cannot be told
// (in user:SECRET@host:9870, user parses as the scheme).
func RedactURL(value string) string {
	if _, ok := source.HTTPURL(value); ok || value == "" {
		return value
	}
	return redactedValue
}

// Factories returns the registered factories, by scheme.
func Factories() []Factory {
	regMu.Lock()
	defer regMu.Unlock()
	out := make([]Factory, 0, len(factories))
	for _, f := range factories {
		out = append(out, f)
	}
	slices.SortFunc(out, func(a, b Factory) int { return strings.Compare(a.Scheme, b.Scheme) })
	return out
}

// Canonical is root as its provider takes it: a scheme in lower case
// (S3://b is s3://b), or a provider's root for a source given in another
// form (Factory.FromURL) or by an alias of its scheme, whose flags it does
// not give (Factory.AliasFlags); any other root as given.
func Canonical(root string) string {
	if i := strings.Index(root, "://"); i > 0 {
		scheme := strings.ToLower(root[:i])
		if f, _, ok := Alias(root); ok {
			scheme = f.Scheme
		}
		root = scheme + root[i:]
	}
	for _, f := range Factories() {
		if f.FromURL != nil {
			if r, ok := f.FromURL(root); ok {
				return r
			}
		}
	}
	return root
}

// Lookup returns the factory for root's scheme, in any case. A scheme no
// provider takes is refused naming the forms SOURCE takes, and the root a
// provider suggests for it (Factory.Suggest).
func Lookup(root string) (Factory, error) {
	scheme := ""
	if i := strings.Index(root, "://"); i > 0 {
		scheme = strings.ToLower(root[:i])
	}
	regMu.Lock()
	f, ok := factories[scheme]
	regMu.Unlock()
	switch {
	case !ok && scheme == "":
		return f, errors.New("no provider for local paths is registered")
	case !ok:
		// The root is quoted only as a provider suggests it: none can
		// redact the root itself (Redact).
		for _, s := range Factories() {
			if s.Suggest == nil {
				continue
			}
			if r, ok := s.Suggest(root); ok {
				return f, fmt.Errorf("unsupported source %s:// (did you mean %s?); SOURCE is %s", scheme, Redact(r), SourceForms())
			}
		}
		return f, fmt.Errorf("unsupported source %s://; SOURCE is %s", scheme, SourceForms())
	case scheme == "s3" && colonAlone(root):
		return Factory{}, fmt.Errorf("root %q: %w", source.RedactRoot(root), source.ErrTenant)
	case rootCredentials(root) && !strings.HasSuffix(source.RedactRoot(root), "://"+redactedValue):
		return Factory{}, fmt.Errorf("root %q: %w", source.RedactRoot(root), source.ErrSigned)
	case rootCredentials(root):
		return Factory{}, fmt.Errorf("root %q: user information, a query, a fragment or a bucket's port in the authority is refused; use the provider's credential settings", source.RedactRoot(root))
	}
	return f, nil
}

// colonAlone reports whether root is redacted for the colon of its authority: it
// is NAME:SECRET or TENANT:BUCKET, not a port.
func colonAlone(root string) bool {
	_, rest, _ := strings.Cut(root, "://")
	authority, _, _ := strings.Cut(rest, "/")
	_, bucket, ok := strings.Cut(authority, ":")
	return ok && rootCredentials(root) && !strings.ContainsAny(authority, "@?#%") && strings.Trim(bucket, "0123456789") != ""
}

// SourceForms names the forms SOURCE takes: the registered providers' root
// forms (Factory.Usage), by scheme, the local directory first.
func SourceForms() string {
	var forms []string
	for _, f := range Factories() {
		if f.Usage != "" {
			forms = append(forms, f.Usage)
		}
	}
	if n := len(forms); n > 1 {
		return strings.Join(forms[:n-1], ", ") + " or " + forms[n-1]
	}
	return strings.Join(forms, "")
}
