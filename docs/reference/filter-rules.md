# Filter matching and narrowing

These rules apply to the current listing and size-summary commands. A predicate decides whether a row is written or counted. Only some predicates also change which requests a listing makes.

## Combine predicates

| Option | Keeps a row when |
|---|---|
| `--include GLOB` | the glob matches its key (repeatable: any of them) |
| `--exclude GLOB` | drops a row the glob matches (repeatable) |
| `--include-regex REGEX` | the regular expression matches anywhere in its key below SOURCE (repeatable) |
| `--exclude-regex REGEX` | drops a row the expression matches anywhere in its key below SOURCE (repeatable) |
| `--min-size SIZE`, `--max-size SIZE` | its size is within the bounds (inclusive) |
| `--modified-since TIME`, `--modified-until TIME` | its modification time is within the bounds (inclusive) |
| `--storage-class NAME[,NAME...]` | its storage class is one of those named (repeatable) |

A row is kept when no include is given or any include, glob or regex, matches it, and no exclude matches it:
an exclude always wins, whatever the order of the options. The other filters must all hold as well.

## Globs

A glob, like a regular expression, is matched against the key below SOURCE: for `s3://bucket/logs/` the part after `logs/`;
for a local tree the path below its root. The rows still show the full key.

| Pattern | Matches |
|---|---|
| `*.gz` (no `/`) | the last segment, at any depth: `a.gz`, `x/y/a.gz` |
| `logs/*.gz` (with a `/`) | from SOURCE's root: `logs/a.gz`, not `logs/x/a.gz`; a leading `/` only anchors (`/a.txt`) |
| `*`, `?` | any characters, or one, within a segment (never `/`) |
| `**` | any number of whole segments, as a segment of its own: `logs/**`, `**/tmp`, `a/**/b`; a trailing `**` is at least one, so `logs/**` is what lies below `logs/`, not the `logs/` row (as in gitignore) |
| `[abc]`, `[a-z]`, `[!a-z]` | one character (never `/`) |
| `{a,b}` | either (not nested), each a glob of its own: `logs/{raw/,*.tmp}` is the directory `logs/raw/` or a `.tmp` name in `logs/` |
| `\c` | the character `c` |

A local directory's row has a key ending in `/` and is matched as its name: `--exclude raw` drops the row of
the directory `raw/` but lists what is below it; `--include 'raw/*'` keeps what is directly in `raw/`, not its row; `--exclude '2025/**'` drops everything below `2025/` but keeps
its row, and `--exclude 2025/ --exclude '2025/**'` drops both; `--exclude '**/node_modules/**'` drops the
contents of every `node_modules` directory. On local and mounted filesystems, an exclude glob ending in
a recursive `/**` also prevents descent into matching directories. The directory's own row still passes
through the ordinary filters. Other globs and regexes filter rows without stopping traversal; include,
size and time filters never decide whether to enter a directory. A supported recursive exclude still
prunes when combined with regex filters or includes, because excludes always win.

An empty or malformed pattern is refused with exit 2, as is a glob that ends in more than 100 `{}` groups.

A glob that looks like a regular expression (a leading `^`, a trailing `$`, `\d`, `.*\.parquet`, `.+` but not
the `.++` of a name such as `c.++`, an alternation `(a|b)`) is refused with exit 2 before anything is listed; the
message gives the `--include-regex` or `--exclude-regex` option to type instead, or says that the option refuses
the pattern (`*.parquet$` is no RE2 expression), and how to write the pattern as a glob (`?*` for `.+`, `\.+` for
a literal `.+`):

<!-- example: glob -->
```console
$ swath list media --include '\.parquet$'
stderr> swath: --include '\.parquet$' looks like a regular expression (a trailing $): give it as --include-regex '\.parquet$', or write \$ to keep it a glob
stderr> See 'swath list --help'.
```

Only such common spellings are caught: another regular expression given as a glob may be a valid glob that
matches something else (`--include parquet` keeps entries named `parquet`, not `file.parquet`;
`--include 'dir/.*'` keeps the names in `dir/` that start with a dot).

## Regular expressions

`--include-regex` and `--exclude-regex` match anywhere in the key below SOURCE, as a glob does, on every
source: `^b/` on `s3://bucket/a/` keeps `a/b/x`, as it does on the local tree `a/`. Anchor with `^` to match
from SOURCE's root. The syntax is Go's RE2: backreferences
(`\1`), lookahead and lookbehind, possessive quantifiers and atomic groups are refused with exit 2, `\z` ends
the text (`\Z` is refused). RE2 match time is linear in the length of the key.

<!-- example: regex -->
```console
$ swath du media --include-regex '(a|b)\1'
stderr> swath: --include-regex '(a|b)\1': want a regular expression in Go's RE2 syntax: invalid escape sequence: `\1`
stderr> See 'swath du --help'.
```

## Metadata refusals

The names tier cannot supply size or time bounds. A local directory has no storage classes. Both invocations exit 2 before listing. Use stat metadata for size or time and omit the class filter on a filesystem.

<!-- example: names-tier -->
```console
$ swath list media --metadata names --min-size 1
stderr> swath: --min-size, --max-size, --modified-since and --modified-until read each entry's stat: not with --metadata names
stderr> See 'swath list --help'.
```

<!-- example: class -->
```console
$ swath list media --storage-class STANDARD
stderr> swath: --storage-class: a local tree has no storage classes
stderr> See 'swath list --help'.
```

## What narrows the listing

On S3, GCS, Azure Blob and Vercel Blob, when every include has a literal prefix (an anchored glob's text up to its first wildcard, a regex's `^literal`), Swath lists only
the longest prefix common to them. `--include 'logs/2026/0*/**'` on `s3://bucket` lists `logs/2026/0` as its prefix. The rows are the same; narrowing can save requests. A folder walk may still read siblings in the containing folder. A glob without a `/`, or a regex without `^literal`, turns it
off; excludes never change it. On Azure Blob the narrowed prefix goes into the source URL beside its SAS,
and a prefix the URL cannot carry is not narrowed: a `?` in the prefix when the URL holds a SAS, or text
after a `?` that would read as a SAS (`--include 'a\?sig=1/**'`). Swath then lists the source as given and
filters the rows, and the report says why. An exclude never narrows the initial prefix. Recursive excludes can still save directory requests on Azure hierarchical namespaces.

Narrowing changes the listed scope, which a dataset given to `--seed-from` must match: a dataset of
`az://acct/ctr --include 'logs/**'` (scope `logs/`) seeds the same command, not `az://acct/ctr` without the
include, and the reverse is refused too ([the cut file](../dataset.md#the-cut-file)).

Local and mounted trees and Azure hierarchical namespaces also avoid traversing subtrees covered by recursive exclude globs, as described
above. Their run report records the rule classification in `diagnostics.source.stats.pruning` and the directories
not entered in `diagnostics.source.stats.pruned_dirs`. Swath may still read the excluded directory's own
metadata, but it does not enter the directory, so errors below it are not reported. No count or byte total is inferred for unvisited
descendants.

Without includes the report omits `invocation.narrowing`. With includes it records the reason: `narrowed` (and `invocation.source` names the
narrowed prefix), `include_without_prefix`, `no_longer_prefix` (the common prefix does not extend SOURCE's),
`provider_lists_root` (a provider that only lists its root) or `provider_declined_prefix` (the provider cannot use the inferred scope without changing the result). `output.rows_filtered` counts observed rows the filters dropped; descendants
that were never visited are not counted in either `rows_fetched` or `rows_filtered`.

On an Azure hierarchical namespace the walk starts at a directory. A partial last component can narrow the walk to its parent. If an include could select the directory row itself, Swath keeps a wider root so that row survives. [Azure Blob Storage](../sources/azure.md).

## Example

Suppose `media/photos` holds `cover.txt` and `media/notes.txt` sits beside it. Excluding the contents of `photos/` keeps the directory row, prevents descent and leaves the other file visible. This writes a new local dataset and prints the observed row and pruning counts from its report.

<!-- example: prune -->
```bash
swath list media --exclude 'photos/**' -q -o selected
jq -c '[.output.rows_emitted, .output.rows_filtered, .diagnostics.source.stats.pruned_dirs]' selected/run.json
```

<!-- example: counters -->
```text
[2,0,1]
```

Both visited entries were kept. The unseen child contributes to neither row counter. [Filter a listing](../filters.md).
