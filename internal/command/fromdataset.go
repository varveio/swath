// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/shellword"
	"github.com/varveio/swath/internal/totals"
	"github.com/varveio/swath/reader"
)

// swath du --from-dataset DIR [SOURCE] totals a committed dataset's rows
// instead of listing a source: the same tally, filters and rendering as a
// live swath du (registry.DatasetTotals), labeled as saved data on stderr
// and in JSONL rows.

// datasetFlags are the flags swath du takes with --from-dataset: the
// totals', the output's, the filters' and the terminal's that rows already
// listed can answer. Every other flag shapes a listing (a provider's, a
// limit, the run report) and is refused, never ignored.
var datasetFlags = []string{"from-dataset", "depth", "max-depth", "sort", "max-prefixes", "allocated", "apparent-size", "count-links", "max-inodes", "format", "no-header",
	"include", "exclude", "include-regex", "exclude-regex", "min-size", "max-size", "modified-since", "modified-until", "storage-class",
	"verbose", "quiet", "color", "log-format", "no-progress", "no-stats"}

// datasetOptions checks a swath du --from-dataset command line: its flags,
// at most one SOURCE, and the options' values.
func datasetOptions(f *pflag.FlagSet, o *options, operands []string) error {
	var err error
	f.Visit(func(fl *pflag.Flag) {
		if err == nil && !slices.Contains(datasetFlags, fl.Name) {
			err = usageError{fmt.Errorf("--%s: not with --from-dataset, which reads rows already listed and lists nothing", fl.Name)}
		}
	})
	switch {
	case err != nil:
		return err
	case hasScheme(o.fromDataset):
		return usageError{fmt.Errorf("--from-dataset %s: a dataset in a bucket is not supported yet; give a local dataset directory", registry.RedactPlace(o.fromDataset))}
	case len(operands) > 1:
		return seeHelp{usageError{fmt.Errorf("unexpected argument %q: --from-dataset takes one SOURCE", registry.Redact(operands[1]))}, cmdDu}
	case len(operands) == 1:
		if err := schemeTypo(operands[0]); err != nil {
			return usageError{err}
		}
		o.datasetSource = operands[0]
	}
	if err := o.term.validate(); err != nil {
		return usageError{err}
	}
	o.filter.Resolve(time.Now())
	if err := o.filter.Validate(); err != nil {
		return usageError{err}
	}
	if _, err := totalsFormat(o, false); err != nil {
		return usageError{err}
	}
	return nil
}

// openSaved opens the committed dataset in dir, refusing anything else
// with the command that reads it.
func openSaved(ctx context.Context, dir string) (*reader.Dataset, error) {
	fi, err := os.Stat(filepath.Join(dir, dataset.ManifestName))
	switch {
	case err == nil && fi.Mode().IsRegular():
		d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{Limits: dataset.ManifestLimits}) // every manifest swath may write, as swath show reads
		if err != nil {
			return nil, fmt.Errorf("--from-dataset %s: %w", dir, err)
		}
		return d, nil
	case !isDir(dir):
		if _, err := os.Stat(dir); err == nil {
			return nil, usageError{fmt.Errorf("--from-dataset %s: not a directory: give the directory swath list -o wrote", dir)}
		}
		return nil, usageError{fmt.Errorf("--from-dataset %s: no such directory", registry.RedactPlace(dir))}
	case dataset.Committed(dir):
		return nil, usageError{fmt.Errorf("--from-dataset %s: the work directory of a dataset written to a bucket, which --from-dataset does not read yet (swath show %s)", dir, dir)}
	case dataset.Resumable(dir):
		return nil, usageError{fmt.Errorf("--from-dataset %s: an interrupted run, not a committed dataset: swath show %s describes it, swath resume %s finishes it", dir, dir, dir)}
	case isDir(filepath.Join(dir, dataset.DataDir)):
		return nil, usageError{fmt.Errorf("--from-dataset %s: a run that did not commit (no %s): swath show %s describes it", dir, dataset.ManifestName, dir)}
	}
	return nil, usageError{fmt.Errorf("--from-dataset %s: no dataset (no %s): give the directory swath list -o wrote", dir, dataset.ManifestName)}
}

// duFromDataset is swath du --from-dataset DIR [SOURCE]: the totals of the
// dataset's rows under SOURCE (the dataset's source, or a path or URL below
// it: sourcePrefix), as swath du of it would print them: an object store's
// whole keys, with depth counted from its key prefix (or the dataset's
// scope) up to its last '/'; a local tree's keys below SOURCE, with depth
// counted from SOURCE, or the row of the file SOURCE names. Stderr
// says what the dataset is (eventLog.dataset); a dataset whose listing did
// not complete, or left out entries it could not read, prints its totals
// and exits 3 (incomplete), as the run that wrote it did. A file with
// several hard links counts once where the schema records links
// (a local tree's), unless --count-links.
func duFromDataset(ctx context.Context, o options, stdout io.Writer) error {
	fail := func(err error) error {
		cause := context.Cause(ctx) // a signal: interrupted, as a listing
		if cause != nil {
			err = cause
		}
		out := classify(err, cause, "")
		return &exitError{error: explain(err), code: out.ExitCode, out: out}
	}
	d, err := openSaved(ctx, o.fromDataset)
	if err != nil {
		return err
	}
	defer d.Close()
	m := d.Metadata()
	if !m.Swath {
		return usageError{fmt.Errorf("--from-dataset %s: its manifest has no swath metadata: not a dataset swath wrote", o.fromDataset)}
	}
	spec, _ := reader.Schema(m.SchemaID) // reader.Open refuses an id swath does not write
	info, _ := registry.SchemaInfo(string(m.SchemaID))
	refuse := func(flag, need string) error {
		return usageError{fmt.Errorf("--%s: the dataset's schema %s has no %s column", flag, m.SchemaID, need)}
	}
	_, hasAllocated := spec.Column(totals.AllocatedBytes)
	_, hasNlink := spec.Column("nlink")
	switch {
	case o.allocated && !hasAllocated:
		return refuse("allocated", totals.AllocatedBytes)
	case o.countLinks && !hasNlink:
		return refuse("count-links", "nlink")
	case len(o.filter.StorageClasses) > 0 && info.StorageClass == "":
		return refuse("storage-class", "storage class")
	}
	// A tree listed at the names tier has no sizes, times or link counts.
	names := info.NamesTier != "" && m.Collected != nil && m.Collected.Metadata != nil && *m.Collected.Metadata == info.NamesTier
	if names {
		if err := o.filter.CheckNames(); err != nil {
			return usageError{fmt.Errorf("%w, as %s was listed: the dataset records no sizes or times", err, o.fromDataset)}
		}
	}
	scope := ""
	if m.Scope != nil && m.Scope.Prefix != nil {
		scope = *m.Scope.Prefix
	}
	prefix, relative := scope, false
	if o.datasetSource != "" {
		if prefix, err = sourcePrefix(o.fromDataset, o.datasetSource, m); err != nil {
			return err
		}
		// A local tree's keys are relative to its root: a directory below
		// it totals as its own listing, keyed from it, a file as its row.
		if relative = prefix != "" && !hasScheme(*m.Source.URI); relative {
			if prefix, err = fileKey(ctx, d, info, prefix, o.datasetSource); err != nil {
				return err
			}
		}
	}
	origin := prefix[:strings.LastIndexByte(prefix, '/')+1]
	if relative {
		origin = ""
	}
	format, _ := totalsFormat(&o, stdoutTerminal())
	label := o.fromDataset
	if o.datasetSource != "" {
		label = registry.Redact(o.datasetSource)
	}
	view := duView(&o, format, label, stdoutTerminal())
	// Without link counts (names) files count under every name, as a live
	// names-tier swath du counts them.
	opt := totals.Options{Depth: o.depth, Origin: origin, MaxPrefixes: o.maxPrefixes, MaxInodes: o.maxInodes, LinksOnce: hasNlink && !names && !o.countLinks,
		View: view != nil, NoDirBlocks: dirBlocksFiltered(&o.filter)}
	// The figure the live run would lead with, from what the dataset
	// recorded: a local tree's allocated bytes where its listing read them.
	// A tree listed where blocks are not read (Windows) has the column but
	// no values; its first file or directory without them restarts the
	// count by size (below), so the two are never mixed.
	// A schema without the column is an object store's: a local tree's
	// has it. A tree listed with statx may lack blocks in some entries, as
	// its live run counts them missing (totals.Options.Lenient).
	opt.Primary, opt.Reason = primaryFigure(&o)
	implicit := opt.Primary == ""
	switch {
	case !implicit:
	case !hasAllocated:
		opt.Primary, opt.Reason = totals.Size, totals.ReasonObjectStore
	case names:
		opt.Primary, opt.Reason = totals.Size, totals.ReasonNamesTier
	default:
		sparse := info.SparseBlocksTier != "" && m.Collected != nil && m.Collected.Metadata != nil && *m.Collected.Metadata == info.SparseBlocksTier
		opt.Primary, opt.Reason, opt.Lenient = totals.AllocatedBytes, totals.ReasonDefault, sparse
	}
	o.filter.Base = origin
	prov := provenanceOf(o.fromDataset, m)
	t := &totalsOut{format: format, sortBy: o.sortBy, noHeader: o.noHeader, tally: totals.New(opt), view: view, scope: prefix, label: label}
	if relative {
		t.scope = ""
	}
	if t.dataset, err = json.Marshal(prov); err != nil {
		return err
	}
	l := elog()
	l.dataset(prov, time.Now())
	read, err := registry.DatasetTotals(ctx, d, prefix, relative, &o.filter, t.tally, runtime.GOMAXPROCS(0))
	var unallocated *totals.NoAllocatedError
	if implicit && errors.As(err, &unallocated) {
		// The rows read again by size; the read event accounts for both
		// scans' reads, and its reason says why.
		first := read
		opt.Primary, opt.Reason = totals.Size, totals.ReasonDataset
		t.tally = totals.New(opt)
		read, err = registry.DatasetTotals(ctx, d, prefix, relative, &o.filter, t.tally, runtime.GOMAXPROCS(0))
		read.Plan.Add(first.Plan)
		read.Scan.Add(first.Scan)
	}
	if errors.As(err, new(*registry.UnrecordedError)) {
		return usageError{err}
	}
	if err != nil {
		return fail(err)
	}
	l.read(o.fromDataset, read, opt)
	if read.Rows == 0 && o.datasetSource != "" {
		l.warn(warnPrefixNotFound, fmt.Sprintf("no key of the dataset starts with %q", prefix))
	}
	if err := t.write(stdout); brokenPipe(err) {
		return nil // the reader closed stdout: exit 0, as a live swath du
	} else if err != nil {
		return fail(err)
	}
	if err := ctx.Err(); err != nil {
		return fail(err) // stopped (a signal) while the rows were written: interrupted, as a live swath du
	}
	c := m.Coverage
	done := outcome{Class: inventory.ClassOK, ExitCode: exitOK, Complete: prov.Complete != nil && *prov.Complete, Unreadable: prov.Unreadable}
	if prov.StopReason != nil {
		done.StopReason = *prov.StopReason
	}
	if prov.partialRefresh {
		// Before the listing's own coverage, which says nothing of it: a
		// refresh of part of the dataset that could not read some entries
		// leaves the totals short whatever the listing was.
		return datasetIncomplete(done, "a refresh of part of the dataset did not read some places (unreadable, or on another device): the totals leave out what lies at or under them")
	}
	switch {
	case c == nil || c.Complete == nil:
		l.warn(warnCoverageUnknown, "the dataset's manifest does not say whether its listing completed: the totals may leave entries out")
	case c.Unreadable != nil && *c.Unreadable > 0:
		n := *c.Unreadable
		return datasetIncomplete(done, fmt.Sprintf("%s could not be read when the dataset was listed: the totals leave %s out",
			plural(n, "1 entry", count(n)+" entries"), plural(n, "it", "them")))
	case !*c.Complete:
		why := "its listing did not complete"
		if c.StopReason != nil {
			why += " (" + *c.StopReason + ")"
		}
		return datasetIncomplete(done, "the dataset is a partial listing: "+why+"; the totals count only the rows it holds")
	}
	l.ended(done)
	return nil
}

// sourcePrefix is the key prefix that arg, swath du --from-dataset's
// SOURCE, names in the dataset in dir: arg is the dataset's source as its
// manifest records it (source.uri) or a path or URL below it, in the form a
// live swath du takes it. A local path is made absolute and taken relative
// to the source's root (filepath.Rel: in any case on Windows; the names
// below it are keys, as listed), as a directory ("a/b/"); a URL's key prefix is its
// provider's (registry.Factory.KeyPrefix), the source's or one that starts
// with it, in the same bucket or container. Any other arg is refused,
// naming the source.
func sourcePrefix(dir, arg string, m reader.Metadata) (string, error) {
	if m.Source == nil || m.Source.URI == nil {
		return "", usageError{fmt.Errorf("%s does not record the source it was listed from; give no SOURCE", dir)}
	}
	src := registry.Canonical(*m.Source.URI)
	if _, _, ok := registry.Alias(arg); !ok { // one names a service, which the dataset's source does not
		arg = registry.Canonical(arg)
	}
	below := "a path below it"
	switch {
	case hasScheme(src):
		below = "a URL below it"
		if prefix, ok := urlPrefix(src, arg); ok {
			return prefix, nil
		}
	case !hasScheme(arg):
		abs, err := filepath.Abs(arg)
		if err != nil {
			break
		}
		switch rel, err := filepath.Rel(src, abs); {
		case err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)):
		case rel == ".":
			return "", nil
		default:
			return filepath.ToSlash(rel) + "/", nil
		}
	}
	return "", usageError{fmt.Errorf("%q: %s was listed from %s; give %s, or no argument", registry.Redact(arg), dir, registry.Redact(src), below)}
}

// fileKey is prefix, the directory sourcePrefix made of arg, a local path, as
// the key of the file it names when the dataset holds that key, which
// DatasetTotals then reads alone. A symbolic link (info.Links) is refused:
// a live swath du follows one to a directory, whose rows are not under
// its name.
func fileKey(ctx context.Context, d *reader.Dataset, info schema.Info, prefix, arg string) (string, error) {
	key := strings.TrimSuffix(prefix, "/")
	var cols []string
	if info.Links.Column != "" {
		cols = append(cols, info.Links.Column)
	}
	rows, err := d.SeekParquet().Get(ctx, []byte(key), nil, cols...)
	switch {
	case err != nil || len(rows) == 0:
		return prefix, err
	case len(cols) > 0:
		if v, _ := rows[0].Value(info.Links.Column); string(v.Bytes()) == info.Links.Value {
			return "", usageError{fmt.Errorf("%q: a symbolic link in the dataset; give the path it points to", registry.Redact(arg))}
		}
	}
	return key, nil
}

// urlPrefix is the key prefix of arg, a URL below src (or src): the same
// provider, bucket and container, its key prefix starting with src's.
func urlPrefix(src, arg string) (string, bool) {
	f, err := registry.Lookup(src)
	if err != nil || f.KeyPrefix == nil {
		return "", false
	}
	sp, err := f.KeyPrefix(src)
	if err != nil {
		return "", false
	}
	ap, err := f.KeyPrefix(arg)
	base := func(u, p string) string { return strings.TrimSuffix(strings.TrimSuffix(u, p), "/") }
	if err != nil || base(src, sp) != base(arg, ap) || !strings.HasPrefix(ap, sp) {
		return "", false
	}
	return ap, true
}

// datasetIncomplete is totals of a dataset that does not hold its whole
// scope (o, its coverage): printed, then exit 3 (incomplete), as a live
// swath du's.
func datasetIncomplete(o outcome, msg string) error {
	o.Class, o.ExitCode, o.Message = inventory.ClassIncomplete, exitIncomplete, msg
	return &exitError{error: errors.New(msg), code: exitIncomplete, out: o}
}

// provenance is where totals read from a dataset came from: the dataset
// directory and its manifest's source and coverage (null where the
// manifest does not say), the JSONL rows' dataset member and the dataset
// event's fields.
type provenance struct {
	Path              string          `json:"path"`
	Source            *string         `json:"source"`
	SchemaID          string          `json:"schema_id"`
	ListingStartedAt  *jsontime.Time  `json:"listing_started_at"`
	ListingFinishedAt *jsontime.Time  `json:"listing_finished_at"`
	Complete          *bool           `json:"complete"`
	StopReason        *string         `json:"stop_reason"`
	Unreadable        *int64          `json:"unreadable"`
	Filters           []reader.Filter `json:"filters"`
	Exclusions        []string        `json:"exclusions"`
	// partialRefresh: a refreshed range of the snapshot read could not
	// read some of its entries (reader.RefreshedRange.Partial), which
	// makes the totals partial whatever the listing's coverage says:
	// Complete is false then.
	partialRefresh bool
}

func provenanceOf(dir string, m reader.Metadata) provenance {
	p := provenance{Path: dir, SchemaID: string(m.SchemaID)}
	if m.Source != nil && m.Source.URI != nil {
		uri := registry.Redact(*m.Source.URI)
		p.Source = &uri
	}
	if c := m.Coverage; c != nil {
		p.ListingStartedAt, p.ListingFinishedAt, p.Complete, p.StopReason, p.Unreadable = jsontime.OfPtr(c.ListingStartedAt), jsontime.OfPtr(c.ListingFinishedAt), c.Complete, c.StopReason, c.Unreadable
		p.Filters, p.Exclusions = c.Filters, c.Exclusions
	}
	if slices.ContainsFunc(m.RefreshedRanges, func(r reader.RefreshedRange) bool { return r.Partial() }) {
		p.partialRefresh, p.Complete = true, new(false)
	}
	return p
}

// readFields are the read event's: the rows read under the prefix, those
// the filters dropped, the columns read besides the key, SeekParquet's
// account of planning and scanning (parts opened, ranges read, their
// bytes: both scans' where the count restarted by size), and the figure
// the totals lead with and why (totals.Options.Reason).
type readFields struct {
	Rows          int64    `json:"rows"`
	Filtered      int64    `json:"filtered"`
	Columns       []string `json:"columns"`
	PartsOpened   int64    `json:"parts_opened"`
	SourceReads   int64    `json:"source_reads"`
	SourceBytes   int64    `json:"source_bytes"`
	Primary       string   `json:"primary"`
	PrimaryReason string   `json:"primary_reason"`
}

// read prints what was read of the dataset in dir (-v), and by which
// figure the totals were counted.
func (l *eventLog) read(dir string, r registry.DatasetRead, opt totals.Options) {
	if !l.shows(lvInfo) {
		return
	}
	st := r.Plan
	st.Add(r.Scan)
	msg := fmt.Sprintf("read %s rows of %s (%s dropped by the filters), the key and %s: %s bytes in %s reads; totals by %s (%s)",
		count(r.Rows), dir, count(r.Filtered), strings.Join(r.Columns, ", "), count(st.SourceBytes), count(st.SourceReads), opt.Primary, opt.Reason)
	l.print(lvInfo, evRead, msg, readFields{r.Rows, r.Filtered, r.Columns, st.PartsOpened, st.SourceReads, st.SourceBytes, opt.Primary, opt.Reason})
}

// dataset prints what totals read from a dataset are (unless -q): saved
// rows, not a live listing, with the source, when it was listed and how
// far its listing reached. It is kept, never dropped.
func (l *eventLog) dataset(p provenance, now time.Time) {
	if l.quiet > 0 {
		return
	}
	src := "an unrecorded source"
	if p.Source != nil {
		src = *p.Source
	}
	msg := "totals of the dataset " + p.Path + ", not a live listing: " + src
	if at := p.ListingFinishedAt; at != nil {
		when := localTime(at.Time) // as the table below it shows times; the event's are UTC
		if l.json {
			when = at.UTC().Format(time.RFC3339)
		}
		msg += " as listed " + when
		if age := now.Sub(at.Time); age >= 0 {
			msg += " (" + ago(age) + ")"
		}
	}
	switch {
	case p.partialRefresh:
		msg += "; " + partialRefreshVerdict
	case p.Complete == nil:
		msg += "; coverage unknown"
	default:
		stop, n := "", int64(0)
		if p.StopReason != nil {
			stop = *p.StopReason
		}
		if p.Unreadable != nil {
			n = *p.Unreadable
		}
		msg += "; " + coverageVerdict(*p.Complete, stop, n)
	}
	if len(p.Filters) > 0 {
		msg += "; filtered: " + strings.Join(filter.Texts(p.Filters), ", ")
	}
	if len(p.Exclusions) > 0 {
		msg += "; excluded: " + strings.Join(p.Exclusions, ", ")
	}
	if l.json {
		noteKept(errOut, l.line(lvInfo, evDataset, msg, p))
		return
	}
	noteKept(errOut, "swath: "+escapeControl(msg)+"\n")
}

// savedInventory is the commands that list SOURCE (as given, redacted,
// quoted as an operand: shellOperand) once into a dataset, from the same
// store and with the same filters (o.saveFlags), and total it at the live
// run's depth and order: the hint a large live swath du ends with. DIR is a
// placeholder.
func savedInventory(root string, o options) []string {
	du := "swath du --from-dataset DIR"
	if o.depth > 0 {
		du += " -d " + strconv.Itoa(o.depth)
	}
	if o.sortBy == sortSize {
		du += " --sort size"
	}
	for _, f := range []struct {
		on   bool
		name string
	}{{o.allocated, "allocated"}, {o.apparentSize, "apparent-size"}, {o.countLinks, "count-links"}} {
		if f.on {
			du += " --" + f.name
		}
	}
	for _, a := range o.saveFlags {
		// The dataset holds what the filters kept, but these also leave
		// directories' own blocks out of the totals (dirBlocksFiltered).
		switch name, _, _ := strings.Cut(a, "="); name {
		case "--min-size", "--max-size", "--modified-since", "--modified-until":
			du += " " + shellword.Quote(a)
		}
	}
	list := "swath list " + shellOperand(registry.Redact(root))
	if len(o.saveFlags) > 0 {
		list += " " + shellLine(redactArgv(o.saveFlags))
	}
	return []string{list + " -o DIR", du}
}

// saveFlags is the flags of argv, a recorded swath du command line, that
// choose what its listing holds: the source's (its store and credentials;
// --stall-timeout, which bounds their --request-rate) and the filters, but
// for those of the totals alone.
func saveFlags(f *pflag.FlagSet, o *options) []string {
	var flags []string
	for _, a := range o.argv {
		name, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		fl := f.Lookup(name)
		if a == "--" {
			break
		}
		if fl == nil || !strings.HasPrefix(a, "--") || name == seedFlag || slices.Contains(localTotalsFlags, name) {
			continue
		}
		if _, provider := o.owners[name]; provider || name == "stall-timeout" || cli.Described(fl).Group == cli.GroupFilters {
			flags = append(flags, a)
		}
	}
	return flags
}

// ago is an age in whole units: seconds, minutes, hours, then days.
func ago(d time.Duration) string {
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%d days ago", d/(24*time.Hour))
	case d >= 2*time.Hour:
		return fmt.Sprintf("%d hours ago", d/time.Hour)
	case d >= 2*time.Minute:
		return fmt.Sprintf("%d minutes ago", d/time.Minute)
	}
	return fmt.Sprintf("%d seconds ago", d/time.Second)
}
