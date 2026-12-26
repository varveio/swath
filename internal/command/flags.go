// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/totals"
)

// The list commands as typed (command.name), which a flag's table entry
// names in cli.Flag.Commands.
const (
	cmdList      = "list"
	cmdDu        = "du"
	cmdDiagList  = "diag list"
	cmdDiagCount = "diag count"
)

// writing are the commands that write rows: the output, part, reorder
// and spill flags are theirs.
var writing = []string{cmdList, cmdDiagList}

// partFlags shape a dataset's Parquet parts: text output refuses them.
var partFlags = []string{"part-size", "part-interval", "part-max-rows"}

// sortFlags shape the sort: its buffer, its spill and the counted plan a
// seeded sorted listing follows. --no-sort refuses them (the diagnostic
// ones are defined for swath diag list only).
var sortFlags = []string{"sort-buffer", "spill-budget", "spill-wait-timeout", "no-spill", "spill-reserve", "spill-plain", "no-spill-compress",
	"seed-from-tile-pages", "seed-from-window-rows"}

// appendTo is a repeatable flag's value: each value given is added to *p.
func appendTo(p *[]string) pflag.Value {
	return cli.Func(func(v string) error { *p = append(*p, v); return nil })
}

// newFlags is the flag set of swath list (diag false) or swath diag list
// (diag true). Both hold every flag, the diagnostic ones included, so that
// one given to swath list is refused with a message naming swath diag
// (placement) rather than as unknown; the help shows only the command's own.
func newFlags(o *options, diag bool) *pflag.FlagSet {
	f := pflag.NewFlagSet("list", pflag.ContinueOnError)
	o.diag = diag
	registerFlags(f, o, true)
	return f
}

// registerFlags registers the list commands' flag table on f, with the
// diagnostic flags when diag: the command's own flags here, then the
// terminal's, the shared groups' and each provider's (registry).
//
// Names: a flag is bare when it applies to every object store with the
// same meaning and argument (--endpoint-url, --anonymous), or is a general
// or local-tree flag (--workers, --one-file-system); a flag only one
// provider has carries that provider's prefix (--s3-region, --gcs-
// credentials-file, --azure-sas-token). A default-on switch is turned off
// by --no-NAME, and a recorded switch a resume may change has its other
// spelling too (undoFlags).
func registerFlags(f *pflag.FlagSet, o *options, diag bool) {
	f.SortFlags = false
	def := func(fl cli.Flag) { cli.Define(f, fl) }

	o.depth, o.maxPrefixes, o.maxInodes = 0, totals.DefaultMaxPrefixes, totals.DefaultMaxInodes
	def(cli.Flag{Name: "depth", Short: "d", Value: cli.Count(&o.depth, 0), Metavar: "N", Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "also total each prefix down to N levels below SOURCE (0: the total)",
		Long:  "A prefix ends at a '/'; each includes what is below it, as du. --max-depth N, GNU du's spelling, is the same. Without it, a terminal shows the view instead: the largest prefixes and objects at any depth."})
	// GNU du's --max-depth limits the rows printed, as --depth does: a
	// second spelling, kept out of the help.
	cli.Define(f, cli.Flag{Name: "max-depth", Value: cli.Count(&o.depth, 0), Metavar: "N", Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "the same as --depth"}).Hidden = true
	def(cli.Flag{Name: "allocated", Value: cli.Switch(&o.allocated), Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "local: show and --sort size by the space on disk, and require it",
		Long: "The entries' st_blocks x 512 (on Windows the directory listing's allocation size), directories' included, as du counts them: a local tree's default where its listing reads them, so this only makes it required. " +
			"A file without them fails the count; the names metadata tier, which reads none, refuses it. TSV and JSONL rows carry both figures either way."})
	def(cli.Flag{Name: "apparent-size", Short: "A", Value: cli.Switch(&o.apparentSize), Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "show and --sort size by the files' lengths, as du -A",
		Long:  "An object store's default, and a local tree's where its listing reads no blocks (the names metadata tier). Not with --allocated."})
	def(cli.Flag{Name: "count-links", Short: "l", Value: cli.Switch(&o.countLinks), Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "local: count a file with several hard links under each of its names",
		Long:  "By default such a file counts once, as du counts it, under the first of its names in byte order. The names metadata tier, and the stat tier on Windows, read no links: every name counts there; on Windows the links metadata tier reads them."})
	o.sortBy = sortName
	def(cli.Flag{Name: "sort", Value: cli.Text(&o.sortBy), Metavar: "name|size", Default: sortName, Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "order prefixes by name, or by size, largest first",
		Long:  "By size the prefixes below each parent are ordered, each still above its own; the total keeps its place (last in the table, first in TSV and JSONL), and a prefix of unknown size comes last."})
	def(cli.Flag{Name: "max-prefixes", Value: cli.Count(&o.maxPrefixes, 1), Metavar: "N", Default: strconv.Itoa(totals.DefaultMaxPrefixes),
		Group: cli.GroupTotals, Commands: []string{cmdDu}, Usage: "fail past N prefixes held, the total row included",
		Long: "It counts the prefixes of every depth down to --depth and the total's own row: swath du -d 1 over two prefixes holds 3. " +
			"Raise it for a deep --depth over a wide tree when memory allows (about 150 bytes a prefix); it bounds memory, never the objects counted."})
	def(cli.Flag{Name: "max-inodes", Value: cli.Count(&o.maxInodes, 1), Metavar: "N", Default: strconv.Itoa(totals.DefaultMaxInodes),
		Group: cli.GroupTotals, Commands: []string{cmdDu}, Usage: "local: the most hard-linked files to remember",
		Long: "Unless --count-links. Raise it for a tree of more hard-linked files when memory allows (about 100 bytes each)."})
	def(cli.Flag{Name: "from-dataset", Value: cli.Text(&o.fromDataset), Metavar: "DIR", Shown: cli.ShownPlace, Group: cli.GroupTotals, Commands: []string{cmdDu},
		Usage: "total the dataset saved in DIR (swath list -o DIR) instead of listing",
		Long: "An optional SOURCE, the dataset's source as listed or a path or URL below it, restricts the totals to it, sought rather than scanned. DIR is a local dataset directory; " +
			"without this option swath du DIR totals DIR's own files. Options that shape a listing are refused. Stderr names the dataset's source, " +
			"when it was listed and what its listing covered."})

	def(cli.Flag{Name: "output", Short: "o", Shown: cli.ShownPlace, Value: cli.Text(&o.out), Metavar: "PATH", Group: cli.GroupOutput, Commands: writing,
		Usage: "a dataset DIR, a .tsv or .jsonl file (.gz, .zst), or - (stdout)",
		Long:  "A name ending in .parquet is refused unless it ends in / (an explicit directory). A file's name says its format; a --format that agrees with it is accepted."})
	def(cli.Flag{Name: "format", Value: cli.Text(&o.format), Metavar: "auto|table|tsv|jsonl", Group: cli.GroupOutput,
		Commands: []string{cmdList, cmdDu, cmdDiagList}, Usage: "on stdout: auto is the table on a terminal, TSV otherwise"})
	def(cli.Flag{Name: "no-header", Value: cli.Switch(&o.noHeader), Group: cli.GroupOutput, Commands: []string{cmdList, cmdDu, cmdDiagList},
		Usage: "TSV: leave out the header line of column names",
		Long:  "Not with the table, JSONL or a dataset; on a terminal the rows are then TSV."})
	def(cli.Flag{Name: "columns", Repeatable: true, Metavar: "NAME[,NAME...]", Group: cli.GroupOutput, Commands: writing,
		Usage: "TSV and JSONL: these columns, in order (repeatable)",
		Long:  "By the dataset's column names; a name the source's schema lacks is refused, listing its columns. Not with the table or a dataset; on a terminal the rows are then TSV.",
		Value: cli.Func(names(&o.columns))})
	def(cli.Flag{Name: "overwrite", Familiar: []string{"force", "restart"}, Value: cli.Switch(&o.overwrite), Group: cli.GroupOutput, Commands: writing,
		Usage: "replace a previous dataset in -o"})
	def(cli.Flag{Name: "no-sort", Familiar: []string{"unsorted"}, Value: cli.Switch(&o.noSort), Group: cli.GroupOutput, Commands: writing,
		Usage: "text rows: write each as it is listed, in no order",
		Long: "No row is held to be sorted and nothing spills: memory is the pages in flight (a provider that reads a folder whole holds that folder), each worker's formatted batch and the ranges waiting to be listed, not the listing's size. " +
			"The order changes from run to run, and a key's versions need not be adjacent. Each range's keys are still checked, but a key that two ranges list is written twice: only a sorted listing checks the whole stream. " +
			"Not with a dataset, whose parts are sorted, or with the options of the sort (--sort-buffer, --spill-budget, --spill-wait-timeout)."})
	def(cli.Flag{Name: "work-dir", Value: cli.Text(&o.workDir), Metavar: "DIR", Group: cli.GroupOutput, Commands: writing,
		Usage: "with a bucket -o: the local work directory (lock, journal, spill)",
		Long:  "Required when -o is a bucket prefix (GCS, S3 or Azure Blob), and only then. It holds what a resume needs, never a part: swath resume DIR continues the run. Size it for the spill budget, the journal and receipts, and a reserve."})
	def(cli.Flag{Name: "output-gcs-credentials-file", Value: cli.Text(&o.outputCreds), Metavar: "FILE", Group: cli.GroupOutput, Commands: writing,
		Usage: "credentials for a GCS -o (default: Application Default Credentials)",
		Long:  "A service account key or authorized-user JSON, with the read-write scope. The destination's own: the source's credentials and --anonymous never apply to it. It may change on resume."})
	def(cli.Flag{Name: "output-s3-region", Familiar: []string{"output-region"}, Value: cli.Text(&o.outputRegion), Metavar: "NAME", Group: cli.GroupOutput, Commands: writing,
		Usage: "the region of an S3 -o",
		Long:  "Default: AWS_REGION, AWS_DEFAULT_REGION, the --output-s3-profile's, else us-east-1. The region resolved is fixed for the run."})
	def(cli.Flag{Name: "output-s3-profile", Familiar: []string{"output-profile"}, Value: cli.Text(&o.outputProfile), Metavar: "NAME", Group: cli.GroupOutput, Commands: writing,
		Usage: "the shared config profile an S3 -o takes credentials (and region) from",
		Long:  "Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS). The destination's own: the source's credentials and --anonymous never apply to it, and its requests are always signed. It may change on resume."})
	def(cli.Flag{Name: "output-azure-sas-token", Shown: cli.ShownNever, Value: cli.Text(&o.outputSAS), Metavar: "TOKEN", Group: cli.GroupOutput, Commands: writing,
		Usage: "a shared access signature for an Azure -o; never recorded",
		Long:  "Default: Entra ID (DefaultAzureCredential). The destination's own: the source's SAS, key and --anonymous never apply to it. Give it again to swath resume; it may change there."})
	def(cli.Flag{Name: "output-endpoint-url", Shown: cli.ShownURL, Value: cli.Text(&o.outputEndpoint), Metavar: "URL", Group: cli.GroupOutput, Commands: writing,
		Usage: "the endpoint of a bucket -o (default: the provider's)",
		Long:  "GCS's JSON API base, an S3-compatible endpoint URL, or an Azure blob service base. GCS: as the SDK takes it (https://storage.googleapis.com/storage/v1/). S3: addressed path-style; AWS_ENDPOINT_URL and AWS_ENDPOINT_URL_S3 are never applied to the destination. Azure: the account is its first path segment, as for an emulator (http://127.0.0.1:10000 serves ENDPOINT/ACCOUNT/CONTAINER). Fixed for the run."})

	def(cli.Flag{Name: "include", Repeatable: true, Value: appendTo(&o.filter.Include), Metavar: "GLOB", Group: cli.GroupFilters,
		Usage: "keep keys this glob matches (repeatable: any of them)",
		Long: "Matched against the key below SOURCE: with a '/' from SOURCE's root (logs/*.gz), without one the last segment at any depth (*.gz). " +
			"* and ? stay within a segment, ** is whole segments, [a-z], [!a-z], {a,b}, \\c. Anchored includes narrow the listed prefix; on S3, GCS and flat Azure in parallel mode, if the store refuses to list the prefix they share, Swath lists each include's own prefix (not on GCS with --anonymous, which answers 401). Recursive excludes can also prune local traversal."})
	def(cli.Flag{Name: "exclude", Repeatable: true, Value: appendTo(&o.filter.Exclude), Metavar: "GLOB", Group: cli.GroupFilters,
		Usage: "drop keys this glob matches (repeatable; beats any include)",
		Long:  "Matched as --include is. dir/ drops a directory's own row, dir/** the rows below it. Local trees skip traversal below directories covered by a terminal /**; other excludes only filter rows."})
	def(cli.Flag{Name: "include-regex", Repeatable: true, Value: appendTo(&o.filter.IncludeRegex), Metavar: "REGEX", Group: cli.GroupFilters,
		Usage: "keep keys this RE2 regex matches anywhere in the key (repeatable)",
		Long:  "Matched against the key below SOURCE, as a glob is, on every source: ^b/ is SOURCE's b/. Any include, glob or regex, keeps a key. ^ with a literal prefix narrows the listed prefix as a glob's does."})
	def(cli.Flag{Name: "exclude-regex", Repeatable: true, Value: appendTo(&o.filter.ExcludeRegex), Metavar: "REGEX", Group: cli.GroupFilters,
		Usage: "drop keys this RE2 regex matches anywhere in the key (repeatable)"})
	def(cli.Flag{Name: "min-size", Value: cli.Text(&o.filter.MinSize), Metavar: "SIZE", Group: cli.GroupFilters,
		Usage: "keep objects (local: entries) of at least this size (1K, 1.5GiB)",
		Long:  "Every SIZE: bytes, or K, M, G, T and KiB, MiB, GiB, TiB (binary) or KB, MB, GB, TB (decimal), any case."})
	def(cli.Flag{Name: "max-size", Value: cli.Text(&o.filter.MaxSize), Metavar: "SIZE", Group: cli.GroupFilters,
		Usage: "keep objects or entries of at most this size"})
	def(cli.Flag{Name: "modified-since", Value: cli.Text(&o.filter.Since), Metavar: "TIME", Group: cli.GroupFilters,
		Usage: "keep objects or entries modified at or after TIME (2026-01-01, 7d)",
		Long:  "2026-01-01, 2026-01-01T12:00 or 2026-01-01 12:00:00 is local time (TZ), as the tables print it; with Z or an offset, that zone. A duration (7d, 12h) is that long before the run started. Either is recorded as the UTC time it names."})
	def(cli.Flag{Name: "modified-until", Value: cli.Text(&o.filter.Until), Metavar: "TIME", Group: cli.GroupFilters,
		Usage: "keep objects or entries modified at or before this time"})
	def(cli.Flag{Name: "storage-class", Repeatable: true, Metavar: "NAME[,NAME...]", Group: cli.GroupFilters, Usage: "keep objects in these storage classes (STANDARD,GLACIER; repeatable)",
		Long:  "In any case; an object without one is in none. Azure Blob: the access tier (Hot, Cool, Cold, Archive).",
		Value: cli.Func(names(&o.filter.StorageClasses))})

	o.partSize, o.partInterval, o.stall = inventory.DefaultPartSize, inventory.DefaultPartInterval, 10*time.Minute
	def(cli.Flag{Name: "workers", Familiar: []string{"concurrency"}, Short: "j", Value: cli.Count(&o.workers, 1), Metavar: "N", Group: cli.GroupPerformance,
		Usage: "listing workers (normally 64; source-specific defaults may differ)",
		Long:  "Raise it (128, 256) for a large listing the service does not throttle: listing waits on round trips, not the CPU; lower it when it throttles at the default."})
	def(cli.Flag{Name: "encoders", Value: cli.Count(&o.encoders, 1), Metavar: "N", Group: cli.GroupPerformance, Commands: writing,
		Usage: "Parquet encoders, or a .zst file's compression jobs (default: CPUs)",
		Long:  "Lower it to leave cores to other work; the default follows GOMAXPROCS, the descriptor limit and an encoder allowance of 1/16 of memory (as the default sort buffer, whatever --sort-buffer says; at most 1GiB). An explicit count is kept, with a warning when they cannot carry it."})
	def(cli.Flag{Name: "sort-buffer", Value: &o.rowBudget, Metavar: "SIZE", Group: cli.GroupPerformance, Commands: writing,
		Usage: "bytes buffered for sorted output; not a total-memory limit",
		Long:  "Covers rows ahead of output, queues and scheduler metadata. Rows spill above this budget or wait when spill is full. Request pages, directory reads, writers, compression and the Go runtime need additional memory. Draining can take another buffer. Encoders have a separate allowance. Default: 1/16 of the lowest detected physical memory, cgroup limit or GOMEMLIMIT, capped at 1GiB (128MiB if unknown). See diagnostics.sort_buffer in the report. Raise it to reduce spill if memory permits. To reduce memory use, lower it along with --workers and --encoders; a text listing that needs no order holds none of this with --no-sort."})
	def(cli.Flag{Name: "spill-budget", Value: &o.spillBudget, Metavar: "SIZE", Group: cli.GroupPerformance, Commands: writing,
		Usage: "fixed cap on spill (default: follows the spill disk's free space)",
		Long:  "By default spill may use the spill filesystem's free space after a reserve (half of it unless the dataset is in a bucket, as the output shares it), re-read while it holds listing back, so a disk grown under a live run is used. Set it when the filesystem is shared with other work. Past it, or at the reserve, listing waits instead of spilling."})
	def(cli.Flag{Name: "part-size", Familiar: []string{"parquet-part-size"}, Value: &o.partSize, Metavar: "SIZE", Default: sizeText(inventory.DefaultPartSize), Group: cli.GroupPerformance, Commands: writing,
		Usage: "target size of a Parquet part",
		Long:  "Smaller parts for readers that load whole parts, larger for fewer files on a very large listing."})
	def(cli.Flag{Name: "part-interval", Familiar: []string{"part-rotation-interval"}, Value: cli.Duration(&o.partInterval), Metavar: "DURATION", Default: source.FormatDuration(inventory.DefaultPartInterval),
		Group: cli.GroupPerformance, Commands: writing, Usage: "close a part with rows after this long, full or not",
		Long: "0: by size only. Lower it to close parts sooner on a slow listing (it bounds how long rows wait in an open part, not how much a resume repeats: a closed part still publishes in order); 0 for part boundaries independent of timing."})
	def(cli.Flag{Name: "part-max-rows", Familiar: []string{"part-rotation-max-rows"}, Value: cli.Count64(&o.partMaxRows, 0), Metavar: "N", Group: cli.GroupPerformance, Commands: writing,
		Usage: "also close a part at N rows (0: by size and --part-interval only)",
		Long:  "Set it when readers want parts of a bounded row count; it is fixed for the run."})
	def(cli.Flag{Name: seedFlag, Value: cli.Text(&o.seedFrom), Metavar: "PATH", Group: cli.GroupPerformance,
		Usage: "object stores: start from a previous listing's key distribution",
		Long:  "A committed dataset of the same source and scope (its cuts.txt, else its parts' key page index), or a cut file (one key per line, ascending bytewise, optionally TAB and the keys expected since the previous cut; a bucket dataset's cuts.txt is one); the engine still splits adaptively."})

	def(cli.Flag{Name: "max-duration", Value: cli.Duration(&o.maxDuration), Metavar: "DURATION", Group: cli.GroupLimits,
		Usage: "stop the run after this long (exit 124); 0: no limit",
		Long:  "Give every unattended run one. Only a dataset run of an object store (one with a journal) resumes where it stopped; text output and swath du run again."})
	def(cli.Flag{Name: "stall-timeout", Familiar: []string{"idle-timeout", "no-progress-timeout"}, Value: cli.Duration(&o.stall), Metavar: "DURATION", Default: source.FormatDuration(o.stall), Group: cli.GroupLimits,
		Usage: "stop as stuck after this long without progress (exit 75)",
		Long:  "0: never. Raise it for a service that is slow to answer for minutes at a time. Only a dataset run of an object store (one with a journal) resumes where it stopped."})
	def(cli.Flag{Name: "spill-wait-timeout", Value: cli.Duration(&o.spillWait), Metavar: "DURATION", Group: cli.GroupLimits, Commands: writing,
		Usage: "stop after waiting this long on a full spill cap (exit 74); 0: wait",
		Long:  "Listing waits on the output while spill is refused, which on a large bucket can be close to a stall; after 2 minutes swath says so. Set it on an unattended run to stop instead (cause spill_budget), then resume with more disk or a larger --spill-budget. Only a dataset run of an object store (one with a journal) resumes where it stopped."})

	def(cli.Flag{Name: "report", Value: cli.Text(&o.report), Metavar: "FILE", Group: cli.GroupReporting,
		Usage: "write the run report (JSON) to FILE, or - for stdout, at the end",
		Long: "Written on success or failure, not when the command line does not parse. Refused before listing (exit 2): a directory; a missing parent, unless it is the -o directory list creates; - where stdout carries rows; the local source or an existing regular file or symlink inside it, even inside -o. " +
			"This covers every local operand, file:// URL and recorded resume source, even on a refused command line. An interrupted local run records no readable source, so its resume can replace a source file. Non-regular streams are allowed; a stream to a multiply linked regular file is refused. Failing the final write exits 1."})
	o.term.register(f)

	o.spillCompress = true
	if diag {
		// The spill frame format is a runtime choice (and on resume: spill
		// is disposable, so a resume's frames never meet the crashed run's).
		def(cli.Flag{Name: "no-spill-compress", Value: cli.Off(&o.spillCompress), Commands: []string{cmdDiagList},
			Usage: "write spill frames uncompressed (not zstd level 1)"})
		def(cli.Flag{Name: "spill-plain", Value: cli.Switch(&o.spillPlain), Commands: []string{cmdDiagList},
			Usage: "write spill frames without delta coding (a comparison arm)"})
		def(cli.Flag{Name: "no-journal", Value: cli.Switch(&o.noJournal), Commands: []string{cmdDiagList},
			Usage: "publish parts only at the end, without the journal resume needs"})
		def(cli.Flag{Name: "no-spill", Value: cli.Switch(&o.noSpill), Commands: []string{cmdDiagList},
			Usage: "wait on the sort buffer instead of spilling rows to disk"})
		def(cli.Flag{Name: "spill-reserve", Value: &o.spillReserve, Metavar: "SIZE", Commands: []string{cmdDiagList},
			Usage: "free space spill leaves on its filesystem (0: derived)",
			Long:  "Derived: one part per encoder, at least 1 GiB."})
	}
	registerProviders(f, o, diag)
	undoFlags(f, o)
	f.SetOutput(io.Discard)
}

// registerProviders registers the shared flag groups and each provider's
// flags on f. Each provider owns its flag group; a group several share
// (registry.FlagGroup) is registered once and passed to each
// of them. owners records which providers each provider flag applies to
// (the flags a registration adds), so a flag given for another provider
// is refused rather than ignored (foreignFlags); a flag without a help
// group of its own is shown in its provider's (registry.Factory.Title),
// or with the object stores'.
func registerProviders(f *pflag.FlagSet, o *options, diag bool) {
	o.sources, o.owners = map[string]any{}, map[string][]string{}
	added := func(register func()) []*pflag.Flag {
		before := map[string]bool{}
		f.VisitAll(func(fl *pflag.Flag) { before[fl.Name] = true })
		register()
		var flags []*pflag.Flag
		f.VisitAll(func(fl *pflag.Flag) {
			if !before[fl.Name] {
				flags = append(flags, fl)
			}
		})
		return flags
	}
	shared, groupFlags := registry.SharedValues{}, map[*registry.FlagGroup][]*pflag.Flag{}
	for _, g := range registry.Groups() {
		groupFlags[g] = added(func() { shared[g] = g.Flags(f, diag) })
		for _, fl := range groupFlags[g] {
			cli.SetGroup(fl, cli.GroupStores)
		}
	}
	o.allVersions = f.Lookup(cli.AllVersionsFlag) // the terminal's nouns (rowNouns)
	for _, p := range registry.Factories() {
		if slices.Contains(p.Shared, cli.EngineGroup) {
			o.owners[seedFlag] = append(o.owners[seedFlag], p.Scheme)
		}
		named := registry.SharedValues{}
		for _, g := range p.Shared {
			named[g] = shared[g]
			for _, fl := range groupFlags[g] {
				o.owners[fl.Name] = append(o.owners[fl.Name], p.Scheme)
			}
		}
		for _, fl := range added(func() { o.sources[p.Scheme] = p.Flags(f, diag, named) }) {
			o.owners[fl.Name] = append(o.owners[fl.Name], p.Scheme)
			cli.SetGroup(fl, p.Title)
		}
	}
	// The totals' du flags read columns only the local schema has
	// (allocated_bytes; nlink, dev and inode), so another source refuses
	// them as it refuses the local provider's own flags.
	for _, n := range localTotalsFlags {
		o.owners[n] = []string{""}
	}
}

// seedFlag seeds the range engine's key ranges, so only a source on the
// engine takes it (registerProviders).
const seedFlag = "seed-from"

// localTotalsFlags are the totals' flags only a local source takes.
var localTotalsFlags = []string{"allocated", "count-links", "max-inodes"}

// undoName is the other spelling of switch name: --no-x for --x, --x for
// --no-x.
func undoName(name string) string {
	if n, ok := strings.CutPrefix(name, "no-"); ok {
		return n
	}
	return "no-" + name
}

// undoFlags gives each switch a resume may change (resumeFlags) its other
// spelling, so a resume can undo a switch its run was recorded with
// (--no-anonymous undoes --anonymous). The list commands take it too (a
// resume replays through them); their help leaves it out.
func undoFlags(f *pflag.FlagSet, o *options) {
	for _, n := range resumeFlags {
		fl := f.Lookup(n)
		if fl == nil || fl.Value.Type() != "bool" || f.Lookup(undoName(n)) != nil {
			continue
		}
		d := cli.Described(fl)
		u := cli.Define(f, cli.Flag{Name: undoName(n), Value: inverse{fl.Value}, Group: d.Group, Commands: d.Commands,
			Usage: "undo a recorded --" + n})
		u.Hidden = true
		if own, ok := o.owners[n]; ok {
			o.owners[u.Name] = own
		}
	}
}

// inverse is a switch that sets the opposite of v.
type inverse struct{ v pflag.Value }

func (i inverse) Set(s string) error {
	b, err := strconv.ParseBool(s)
	if err != nil {
		return errors.New("want true or false")
	}
	return i.v.Set(strconv.FormatBool(!b))
}
func (i inverse) String() string { return "" }
func (i inverse) Type() string   { return "bool" }

// mayChange reports whether a resume may give flag name again: a runtime
// or operational flag, or the other spelling of one (undoFlags).
func mayChange(name string) bool {
	return slices.Contains(resumeFlags, name) || slices.Contains(resumeFlags, undoName(name))
}

// names appends a comma list's names to dst; an empty name (an empty
// --columns, --storage-class ,) is refused, never read as no restriction.
func names(dst *[]string) func(string) error {
	return func(v string) error {
		var add []string
		for _, c := range strings.Split(v, ",") {
			if c = strings.TrimSpace(c); c == "" {
				return errors.New("an empty name: want NAME[,NAME...]")
			}
			add = append(add, c)
		}
		*dst = append(*dst, add...)
		return nil
	}
}

// sizeText is n bytes as a user types it: 64MiB, 1GiB, or the bytes.
func sizeText(n int64) string {
	for _, u := range []struct {
		name  string
		shift uint
	}{{"GiB", 30}, {"MiB", 20}, {"KiB", 10}} {
		if n != 0 && n%(1<<u.shift) == 0 {
			return strconv.FormatInt(n>>u.shift, 10) + u.name
		}
	}
	return strconv.FormatInt(n, 10)
}

// seeHelp is a usage error that ends with the help to read: Main prints
// "See 'swath CMD --help'." under it.
type seeHelp struct {
	error
	cmd string // "" for the root help
}

func (s seeHelp) Unwrap() error { return s.error }

// see is the line Main prints under s.
func (s seeHelp) see() string {
	if s.cmd == "" {
		return "See 'swath --help'."
	}
	return "See 'swath " + s.cmd + " --help'."
}

// parsed is a command line parsed with a flag set (parseFlags).
type parsed struct {
	operands []string // the arguments that are not flags, in order
	// given are the flags given, in order, each in its canonical spelling
	// (--name=value; --name for a switch), as typed: what a command hands
	// on to another (the root's global flags).
	given []string
	// recorded are given as a recorded or reported command line shows
	// them: each value by its flag's table entry (shownValue).
	recorded []string
	longHelp bool // --help (not -h) asked for help
}

// commandLine is a command line as recorded or reported: the command's
// words, the recorded flags, then the operands, redacted as roots, after
// -- when one looks like a flag.
func commandLine(words string, p parsed, operands ...string) []string {
	argv := append(strings.Fields(words), p.recorded...)
	if slices.ContainsFunc(operands, func(o string) bool { return strings.HasPrefix(o, "-") }) {
		argv = append(argv, "--")
	}
	for _, o := range operands {
		argv = append(argv, registry.Redact(o))
	}
	return argv
}

// parseFlags parses args with f, GNU-style: flags before, between and
// after the operands, short flags bundled (-vq) and their values attached
// (-d1), --name value and --name=value, and -- ends the flags for good.
// A long name typed with one dash (-depth) is refused, not read as -d
// epth. accept, if set, may refuse a flag before it is set. A help request
// is pflag.ErrHelp; any other error is a usage error naming the flag and
// pointing at cmd's help, after the --log-format the command line gives
// (as the parser reads it: argFlags) is set on f, so that the refusal is
// reported in it.
func parseFlags(f *pflag.FlagSet, cmd string, args []string, accept func(*pflag.Flag) error) (parsed, error) {
	var p parsed
	flagArgs := args
	if i := slices.Index(args, "--"); i >= 0 {
		flagArgs = args[:i]
	}
	p.longHelp = slices.Contains(flagArgs, "--help")
	// The root's flags end at the command word (dispatch).
	flags, _ := argFlags(f, args, cmd != "")
	usage := func(err error) error {
		if v := askedFormat(flags); v != "" {
			_ = f.Set("log-format", v)
		}
		return seeHelp{usageError{err}, cmd}
	}
	for _, a := range flags {
		switch {
		case a.dashLong:
			return p, usage(fmt.Errorf("unknown flag -%s (did you mean --%s?)", a.name, a.name))
		case a.missing:
			return p, usage(missingValue(a.fl, cmd))
		}
	}
	f.Usage = func() {}
	err := f.ParseAll(args, func(fl *pflag.Flag, value string) error {
		if accept != nil {
			if err := accept(fl); err != nil {
				return err
			}
		}
		if err := f.Set(fl.Name, value); err != nil {
			return err
		}
		p.given = append(p.given, flagArg(fl, value))
		p.recorded = append(p.recorded, flagArg(fl, shownValue(fl, value)))
		return nil
	})
	p.operands = f.Args()
	var ne *pflag.NotExistError
	var ve *pflag.ValueRequiredError
	var ie *pflag.InvalidValueError
	var u usageError
	switch {
	case err == nil:
		return p, nil
	case errors.Is(err, pflag.ErrHelp):
		return p, pflag.ErrHelp
	case errors.As(err, &u):
		return p, usage(u.error)
	case errors.As(err, &ne):
		// The name alone: what follows it may be a value.
		typed := "--" + ne.GetSpecifiedName()
		if ne.GetSpecifiedShortnames() != "" {
			typed = "-" + ne.GetSpecifiedName()
		}
		return p, usage(errors.New("unknown flag " + typed + suggestFlag(f, cmd, ne.GetSpecifiedName())))
	case errors.As(err, &ve):
		return p, usage(missingValue(ve.GetFlag(), cmd))
	case errors.As(err, &ie):
		shown := shownValue(ie.GetFlag(), ie.GetValue())
		if cli.Described(ie.GetFlag()).Shown == cli.ShownAccepted {
			shown = redacted
		}
		return p, usage(fmt.Errorf("--%s %q: %w", ie.GetFlag().Name, shown, errors.Unwrap(ie)))
	}
	return p, usage(err)
}

// missingValue refuses fl given without its value: as a flag that has no
// meaning for cmd when only swath du takes it (a 0.3 swath list --sort).
func missingValue(fl *pflag.Flag, cmd string) error {
	if err := duOnly(fl, cmd); err != nil {
		return err
	}
	return fmt.Errorf("--%s needs a value (%s)", fl.Name, cli.Described(fl).Metavar)
}

// argFlag is one flag of a command line as a flag set's parser reads it.
type argFlag struct {
	fl       *pflag.Flag // nil: one the set does not define
	name     string      // as typed, without its dashes
	value    string      // its value (a switch's NoOptDefVal when given bare)
	dashLong bool        // a long name typed with one dash (-depth)
	missing  bool        // an enum followed by a flag, which is not its value (--sort -o)
}

// enumBeforeFlag reports whether fl takes one of fixed choices and next,
// the argument after it, is a flag: never one of the choices, so not
// taken as the value (parseFlags refuses the missing value).
func enumBeforeFlag(fl *pflag.Flag, next string) bool {
	return cli.Described(fl).Choices() != nil && len(next) > 1 && next[0] == '-'
}

// argFlags walks args as f's parser reads them: a flag's value is
// consumed, not read as a flag (--include -verbose, --include
// --log-format), unless it is an enum's (enumBeforeFlag); the flags end
// at -- and, unless interspersed, at the first operand. A flag f does not
// define is taken to have no value (the parser refuses it there); the walk
// goes on past it, so that a refusal still finds the flags after it
// (askedFormat).
func argFlags(f *pflag.FlagSet, args []string, interspersed bool) (flags []argFlag, operands []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			return flags, append(operands, args[i+1:]...)
		case len(a) < 2 || a[0] != '-':
			if !interspersed {
				return flags, append(operands, args[i:]...)
			}
			operands = append(operands, a)
		case a[1] == '-':
			name, v, eq := strings.Cut(a[2:], "=")
			fl := f.Lookup(name)
			switch {
			case fl == nil || eq:
			case fl.NoOptDefVal != "":
				v = fl.NoOptDefVal
			case i+1 < len(args) && enumBeforeFlag(fl, args[i+1]):
				flags = append(flags, argFlag{fl: fl, name: name, missing: true})
				continue
			case i+1 < len(args):
				i++
				v = args[i]
			}
			flags = append(flags, argFlag{fl: fl, name: name, value: v})
		default:
			if name, v, _ := strings.Cut(a[1:], "="); len(name) > 1 && f.Lookup(name) != nil {
				flags = append(flags, argFlag{fl: f.Lookup(name), name: name, value: v, dashLong: true})
				continue
			}
			// A bundle (-vd 2): switches, then the first value-taking
			// flag takes the rest of the token, or the next argument.
		bundle:
			for j := 1; j < len(a); j++ {
				fl := f.ShorthandLookup(a[j : j+1])
				switch rest := a[j+1:]; {
				case fl == nil:
					flags = append(flags, argFlag{name: a[j : j+1]})
				case strings.HasPrefix(rest, "=") && len(rest) > 1:
					flags = append(flags, argFlag{fl: fl, name: fl.Name, value: rest[1:]})
				case fl.NoOptDefVal != "":
					flags = append(flags, argFlag{fl: fl, name: fl.Name, value: fl.NoOptDefVal})
					continue
				case rest != "":
					flags = append(flags, argFlag{fl: fl, name: fl.Name, value: rest})
				case i+1 < len(args) && enumBeforeFlag(fl, args[i+1]):
					flags = append(flags, argFlag{fl: fl, name: fl.Name, missing: true})
				case i+1 < len(args):
					i++
					flags = append(flags, argFlag{fl: fl, name: fl.Name, value: args[i]})
				default:
					flags = append(flags, argFlag{fl: fl, name: fl.Name})
				}
				break bundle
			}
		}
	}
	return flags, operands
}

// askedFormat is the --log-format flags give, the last one as the parser
// takes it; "" for none, or a value that is not a format.
func askedFormat(flags []argFlag) string {
	v := ""
	for _, a := range flags {
		if a.fl != nil && a.fl.Name == "log-format" && !a.dashLong {
			v = a.value
		}
	}
	if v != logText && v != logJSON {
		return ""
	}
	return v
}

// flagArg is the argument that gives fl value: a switch's name alone turns it
// on.
func flagArg(fl *pflag.Flag, value string) string {
	if fl.NoOptDefVal != "" && value == fl.NoOptDefVal {
		return "--" + fl.Name
	}
	return "--" + fl.Name + "=" + value
}

// shownValue is fl's value as a recorded or reported command line, or an
// error, shows it: by its table entry (cli.Flag.Shown).
func shownValue(fl *pflag.Flag, value string) string {
	switch cli.Described(fl).Shown {
	case cli.ShownNever:
		return redacted
	case cli.ShownURL:
		return registry.RedactURL(value)
	case cli.ShownPlace:
		return registry.RedactPlace(value)
	}
	return value
}

// duSpellings are GNU du's spellings that swath du takes another way: what
// an unknown-flag error on swath du says in their place. A plain synonym
// is the flag's cli.Flag.Familiar instead.
var duSpellings = map[string]string{
	"s":         "the total alone is the default: --depth 0",
	"summarize": "the total alone is the default: --depth 0",
}

// oldSpellings are swath 0.3's flags that no flag stands for: what an
// unknown-flag error says in their place.
var oldSpellings = map[string]string{
	"output-type": "the -o name decides: NAME.tsv or NAME.jsonl is a file, another name a dataset directory",
	"compression": "the -o name decides: NAME.tsv.gz or NAME.jsonl.zst; on stdout, a pipe (| zstd)",
	"checkpoint":  "a dataset of an object store keeps a journal; swath diag list --no-journal turns it off",
	"tune":        "the settings are flags: swath list --help, swath diag list --help",
}

// suggestFlag is the " (did you mean --x?)" of an unknown flag name on
// command cmd: what swath du takes for a GNU du spelling (duSpellings, on
// swath du only), what a 0.3 flag became (oldSpellings), a flag that names
// it as another tool's spelling (cli.Flag.Familiar), else the visible
// flag nearest it within two edits; "" for none.
func suggestFlag(f *pflag.FlagSet, cmd, name string) string {
	if s, ok := duSpellings[name]; ok && cmd == cmdDu {
		return " (" + s + ")"
	}
	if s, ok := oldSpellings[name]; ok {
		return " (" + s + ")"
	}
	best, dist := "", 3
	f.VisitAll(func(fl *pflag.Flag) {
		if fl.Hidden {
			return
		}
		if slices.Contains(cli.Described(fl).Familiar, name) {
			best, dist = fl.Name, -1
		}
		if d := editDistance(name, fl.Name); d < dist {
			best, dist = fl.Name, d
		}
	})
	if best == "" || len(name) < 2 && dist >= 0 {
		return ""
	}
	return " (did you mean --" + best + "?)"
}

// editDistance is the Levenshtein distance between a and b, in bytes.
func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}
