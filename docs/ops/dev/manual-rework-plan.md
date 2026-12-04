# Reworking the Swath manual

**Decision proposed.** Keep the first inventory local. Give someone who has installed Swath one short path from a directory they know to a saved result they can trust. Put the next three jobs within one click of that result: find the large files, query the rows, or take the listing into Varve. Give implementers their own complete specification and operators a direct way in from a message or exit code.

The published manual would go from **35 pages and 63,011 prose words to 77 pages targeting 47,370**. The first inventory itself goes from 724 to 450. The longer references can still be consulted directly from help, a bookmark or a downstream program’s documentation. The section ledger at the end is also the migration plan for old links.

For writing assignments use the [page tree](#proposed-pages-in-navigation-order), [topic owners](#who-owns-each-idea) and [source and fragment ledger](#source-and-fragment-ledger). For review use the [test plan](#examples-generators-and-test-changes), [evidence rules](#evidence-and-contract-review) and [work packages](#work-packages-priority-and-stopping-points).

## Scope and basis

Use Swath commit `d8a46a856b160d9bbe8cb92e6ffc236f827e5665` for the old text. This note belongs in `docs/ops/dev/`, alongside CI, release and field-investigation notes. The site explicitly excludes that directory. The public format and internal guarantees have different owners in this repository. An operational plan belongs with neither.

Use `git -C /workspaces/varve-oss show cd32550af:PATH` to read the finished Varve precedent. The sibling’s working copy at `d40c0b4c4` predates it. Read `docs/style.md`, `notes/release-review/23-manual-rework.md`, `docs/pages_test.go`, `docs/examples_test.go` and the finished getting-started, list-a-storage, inventories and troubleshooting pages at the same revision. The first moves through eight decisions on one bucket. The second puts scope, charges, retention and the affected readers immediately before the listing command. The concept separates ownership and retention from the commands. An error entry quotes the actual message and ends when the reader knows what to do. Use that structure with Swath’s own vocabulary.

**Counting.** Take the tracked Markdown under `docs/` that `site/.vitepress/config.mts` publishes. Include the two navigation pages named README, command pages and reference. Exclude `internals/`, `ops/`, `style.md` and the `sources.md` compatibility stub. The top-level README, site home, field guide, redirect pages and package READMEs are inbound surfaces outside the denominator. Replay JSON, its evidence archive, the two historical demo assets and the Go documentation tests are inputs, not pages. The ledger also accounts for the root README, style and stub separately.

- **Source words** count whitespace-delimited tokens in the Markdown, including headings, tables, code and markup. The 35 pages total 83,246. This reproducible source measure differs from the owner’s approximate rendered counts.
- **Prose words** follow Varve’s `proseSections`: remove HTML comments and fenced blocks, ignore headings and pipe-table rows, strip blockquote and list markers, then count whitespace-delimited words. Inline code and links count. This also counts the Markdown option lists. Use this unit on both sides of the budget. Tables and example output still need review in the rendered page.
- Of the 63,011 prose words, budget 38,078 to survive editing and 24,933 to leave their old explanations. Allow 9,292 for new framing, corrections, checks and the Varve handoff. Net reduction is 15,641 words (25%). The after count is a writing budget. No rewritten pages exist yet.

## Where readers lose the thread

| Current page | Owner’s prototype, approx. words | Checkout source | Checkout prose | Jobs competing on this page |
|---|---:|---:|---:|---|
| The Go library | 10,400 | 10,592 | 9,036 | Install a dependency, browse a live source, implement evidence handling, embed a command, replace ranges, promote or prune snapshots. |
| Dataset format | 5,400 | 5,683 | 3,272 | A NOAA walkthrough and SQL lesson precede requirements an independent reader must implement. |
| Check an S3 implementation’s listing | 5,400 | 5,575 | 4,318 | Run a destructive scratch-bucket test, interpret a receipt, read the generated catalog, automate CI and dispute a result. |
| Troubleshooting | 4,800 | 5,052 | 3,018 | Twenty symptoms, a release-wide limits list and a bug-reporting procedure share one address. |
| Run report and progress file | 4,500 | 4,698 | 3,460 | A supervisor needs one outcome, a monitor needs a live sample, an engineer needs changing diagnostic counters. |
| S3-compatible stores | 3,600 | 3,869 | 2,667 | Decode a matrix, read individual receipts, interpret vendor documentation and request a retest. |
| swath list | 3,600 | 3,750 | 3,500 | Output tutorial and examples wrap the flag catalog. |
| Total a source | 3,500 | 3,574 | 2,889 | Read the view, choose a depth, interpret missing allocation, deduplicate hard links and read a dataset. |
| Size a run | 2,800 | 2,941 | 2,651 | Pilot procedure, dated observations, disk arithmetic, tuning and prices. |
| swath du | 2,800 | 2,988 | 2,784 | The view and saved-dataset tutorial recur before the full options. |

Five corrections should travel with the first rewrites that touch them. Each has an independent check in this checkout.

1. **An apparently successful query can return yesterday’s rows.** `query.md` says “a glob of them reads the whole dataset” and later “The glob is not enough in two cases.” A selected local snapshot is another case. Its logical rows can come from patches and slices of original parts. Reading even *all* physical files in the selected manifest by path can overcount. Restrict the simple SQL to the initial, committed layout. Send a reader of refreshed data to a snapshot-aware reader. Test with a replacement that removes one old key and adds one new key. See `reader/snapshot_test.go` (`TestOpenFollowsCurrent`, `TestOpenDirRefusesBadCurrent`) and `reader/view/refreshed_test.go`.
2. **A downstream implementer is handed an incomplete discriminator list.** In `dataset.md` the `source.kind` row says “`s3`, `gcs`, `azure` or `local`”. The registry on the very same page includes `swath/vercel-objects/v1`. The Vercel locator returns `Kind: "vercel"` in `internal/source/vercel/open.go`, and `internal/inventory/inventory.go` writes `loc.Kind` to metadata. Include a writer-produced Vercel fixture in the field audit. Avoid turning the list of currently written kinds into a new reader rejection rule.
3. **The filesystem page can give the wrong disk total.** `sources/local.md` says “leaves their sizes out of its byte totals” about directories. Apparent file bytes exclude directory lengths. Directory allocation contributes to on-disk totals. The du accumulator even has the fixture `"directory", dir("a/d/", 4096), Totals{Allocated: 4096}` in `reader/du/du_test.go`. Explain the root separately, including the facts available from a held root and the limits of an ordinary saved listing.
4. **A tuning instruction contradicts a provider’s implemented default.** `size-a-run.md` says “64 for an object store, whatever the CPU count” and “Start at the default, 64.” Vercel’s page says “The default is four workers”. `internal/cli/vercel.go` selects `vercel.DefaultWorkers` and `internal/cli/vercel_test.go` checks four. Teach starting with the provider default. Keep numbers in their actual context, including the 64-worker measured run.
5. **The writing guide teaches a retired commit marker.** `style.md` says “`_SUCCESS` means the result was completely published”. `internal/inventory/contract_test.go` checks that `_SUCCESS` and `symlink.txt` are gone. The initial dataset commits through `manifest.json`, and `CURRENT`, where present, selects a snapshot. Publication and coverage are separate checks. Correct the style example before writers copy it.

The repetition already hides qualifications. Compare “The resume replays the recorded command” in `running.md` with the recorded-command procedure in `resume-and-refresh.md` and the same procedure in the command reference. The supervisor’s abbreviated exit table in `production.md` sends the reader to another table for three exceptions. The meaning of `complete` is taught in `first-inventory.md`, `results.md`, `query.md`, `dataset.md` and `commands/swath-show.md`. A reader trying to distinguish filters from missing rows needs one explanation and one field contract. Even clocks have drifted: `results.md` says “`swath show` prints when the dataset was published”, while the command’s example labels an interval “listed”. Keep `published_at`, the observation interval and the entry’s `last_modified` distinct.

The root README already asks “Want cost estimates, tags, and a persistent record?” and links to Varve’s repository. That README is outside the published manual. None of the 35 user pages offers the import workflow or a link to Varve’s manual. The route is missing precisely when the reader has a usable listing.

## Page kinds and the merged writing guide

Build `docs/style.md` in this order: audience and outcome, kind/limit table, page shapes, consequences and examples, Swath terms, evidence, owners and checks. Retain US English, capitalization of Swath versus literal `swath`, exact program spellings, object/key/prefix, the qualified use of *folder*, Azure hierarchical *directory*, and local *entries*, *files* and *directories*. Keep byte units and terminal rate nouns, the qualified live-listing statement, Swath dataset versus SeekParquet dataset versus part, and supported/experimental/diagnostic/planned with release boundaries. Correct faulty examples without changing those distinctions. A selected dataset snapshot is a specific file-format object. A live listing of a changing source observes an interval.

| Kind | Shape and normal target | Testable upper bound | Model to approve before assigning siblings |
|---|---|---|---|
| I · index | Choose a job from one-line links, about 150–200 words. | 300 prose words. | `docs/library.md` |
| T · getting started | One outcome, at most eight numbered actions, proof and Next. Aim for 450–600. | 1,200. | `docs/first-inventory.md` |
| H · how-to | Imperative title, outcome, prerequisites, numbered steps, check, next. Aim for 300–600. | 1,200. | `docs/totals.md` |
| C · concept | Name an idea, explain why it matters, one example, its limits, related pages. Aim for 500. | 1,000. | `docs/results.md` |
| P · provider | Address, smallest useful command, auth and permissions, source-specific choices, destination and limitations, dated evidence link. Aim for 400–700. | 900. | `docs/sources/vercel.md` |
| F · format specification | State applicability, identification, required/optional data, validation and compatibility. Copy normative tables, pinned upstream revision and counterexamples. | 1,400 prose words per leaf. Split by contract subject when necessary. Every requirement must survive a split. | `docs/format/manifest.md` |
| R · reference | One lookup surface, stability/version, fields or operations, interpretation and one small example. Aim for 300–800. Includes hand-written Go API and operational lookup. | 1,200 per leaf. | `docs/reference/progress.md` |
| G · generated reference | Synopsis, command/operation description, complete grouped entries, example and cross-references. Introductory description up to 120 words. | 120 per description and 120 per individual option/check description (count sub-bullets). Generate every applicable item. Keep full page totals visible in review. | `docs/commands/swath-list.md` |
| M · measurement | Name the question, exact run record, result, limitations and evidence. Aim for 300–700. | 1,000 of prose per leaf. Track table length and compare every row with its evidence. | `docs/measurements/listing-runs.md` |
| S · troubleshooting | Reader’s symptom as heading, exact message, cause, remedy and one check. | 150 per entry, 1,200 per page. Split by symptom family. | `docs/troubleshooting.md` |
| L · known limits | Condition, observed impact, workaround or evidence gap, linked owner. Aim for 60 per entry. | 150 per entry, 1,200 per page. | `docs/guide/known-limits.md` |

Use Varve’s section order, imperative steps, short output (normally ten lines or fewer), short paragraphs and sentence review above 30 words. In a how-to, move more than three sentences of rationale to its owner. More than eight second-level headings, two independent goals, repeated rules or several caveats in one step trigger a split review. Before a consequential command, state scope, charges and payer, what is written/replaced/deleted and who will see the result. Especially distinguish the read-only listing of source objects from destination writes and the checker’s scratch writes and deletes. Keep platform or provider branches that readers actually need. Avoid disguising excess prose as tables or overlong bullets. Internals, package API docs and historical evidence keep their own scope outside the public budget.

## Proposed pages in navigation order

Paths are relative to `docs/`. Each row is a page, each group a sidebar heading, not an extra landing page. Word targets use the prose measure above, including catalog entries. The writer column also assigns the exclusive file owner for the parallel pass. Priority ranks every page by reader value: **1** gets a reader from installation to a trusted result or import, **2** supports everyday commands, source setup and recovery, **3** supports repeat operation and downstream consumers, **4** serves specialist integrations and store implementers. Within a rank follow navigation order. A higher-numbered page can supply a model or contract needed to publish an earlier slice.

### Start

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `README.md` | I | **Swath documentation**. Find a task, provider, integration or reference by its reader-facing name. | 160 | 1 | A |
| `start-here.md` | I | **Choose a job**. Choose between a live total, a row stream and a saved inventory. | 180 | 1 | A |
| `install.md` | H | **Install Swath**. Install the published binary for your platform and check its version. | 450 | 1 | A |
| `first-inventory.md` | T | **Your first inventory**. Save a small local directory outside its source, inspect coverage and read its totals again. | 450 | 1 | A |
| `results.md` | C | **What a listing covers**. Interpret scope, exclusions, filters, unreadable entries and the listing’s observation interval. | 550 | 1 | A |

### Daily use

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `totals.md` | H | **Find where the space went**. Read the terminal view and request a fixed-depth breakdown you can pipe. | 500 | 1 | B |
| `concepts/sizes.md` | C | **File size and space on disk**. Explain apparent bytes, allocation, root and directory blocks, missing sizes and hard-link attribution. | 600 | 1 | B |
| `guide/total-a-listing.md` | H | **Total a saved listing**. Total a committed inventory for one prefix or depth and check its date and coverage. | 350 | 1 | B |
| `output.md` | H | **Export listing rows**. Choose an order and write a table, TSV or JSONL file with the columns you need. | 370 | 2 | B |
| `filters.md` | H | **Filter a listing**. Select rows by pattern, time, size or class and check the effective scope. | 530 | 2 | B |
| `query.md` | H | **Query a listing with DuckDB**. Read the largest entries of a committed initial listing and handle binary names. | 420 | 1 | B |
| `guide/read-in-python-or-spark.md` | H | **Load listing rows for analysis**. Read the same committed initial parts into a pandas or Spark data frame. | 320 | 3 | B |
| `guide/verify-a-copy.md` | H | **Verify a copied listing**. Verify selected manifest bytes and part digests for the kind of dataset copied, including an empty one. | 280 | 3 | F |
| `guide/use-with-varve.md` | H | **Use a listing with Varve**. Give Varve a local listing it can import and confirm the recorded scope. | 300 | 1 | B |

### Sources

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `sources/README.md` | I | **Choose a source**. Choose a source by address and its supported listing, version, resume and destination modes. | 200 | 1 | C |
| `reference/store-connections.md` | R | **Object-store connections**. Look up shared credential selection, endpoint, TLS and request-control rules. | 460 | 2 | C |
| `sources/local.md` | P | **Local and mounted filesystems**. List a directory with the right metadata tier and filesystem boundary for the host. | 640 | 1 | C |
| `sources/s3.md` | P | **Amazon S3**. List a general-purpose bucket with the right region, identity, permissions and destination settings. | 550 | 2 | C |
| `sources/s3-endpoints.md` | P | **S3-compatible endpoints**. Select the endpoint, listing mode and credentials for R2, B2, MinIO or another S3-compatible store. | 700 | 2 | C |
| `sources/gcs.md` | P | **Google Cloud Storage**. List a bucket with ADC or anonymous access and choose destination credentials separately. | 320 | 2 | C |
| `sources/azure.md` | P | **Azure Blob Storage**. Identify a flat or hierarchical namespace, authorize its listing and choose destination credentials. | 730 | 2 | C |
| `sources/vercel.md` | P | **Vercel Blob**. List current blobs with a store token and recognize the bounds of the folder walk. | 520 | 2 | C |

### Long runs

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `running.md` | H | **Save a bucket listing**. List a bucket or prefix to a new local directory with a deadline and verify the result. | 460 | 2 | D |
| `size-a-run.md` | H | **Size a run**. Sample a representative prefix and estimate space and resources using its report. | 620 | 2 | D |
| `watch-a-run.md` | H | **Watch a listing**. Read progress, the closing verdict and the signal that calls for intervention. | 460 | 2 | D |
| `guide/tune-a-run.md` | H | **Tune a listing**. Change one constrained resource at a time and check its effect on the next run. | 600 | 3 | D |
| `resume-and-refresh.md` | H | **Resume an interrupted listing**. Identify a resumable attempt, restore its credentials and continue from its durable state. | 560 | 2 | D |
| `guide/repeat-a-listing.md` | H | **Replace or seed a listing**. Choose a fresh destination, seed a repeat where supported and protect an existing result. | 440 | 2 | D |
| `all-versions.md` | H | **List every version**. Request the correct listing mode and identify current entries in the resulting rows. | 380 | 3 | D |
| `production.md` | H | **Schedule a listing**. Schedule bounded invocations and interpret their exit status under a supervisor. | 420 | 3 | D |
| `guide/write-to-a-bucket.md` | H | **Write a dataset to a bucket**. Publish under a fresh destination prefix and retain the work directory for recovery and cleanup. | 670 | 3 | D |

### Help

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `troubleshooting.md` | S | **Troubleshoot a listing**. Match the message from an invocation, source or output refusal to a correction. | 1050 | 2 | E |
| `guide/troubleshoot-a-run.md` | S | **Troubleshoot a running or stopped job**. Use the outcome and resource evidence to recover from interruption, throttling, a stall or a full disk. | 800 | 2 | E |
| `guide/known-limits.md` | L | **Known limits**. Find a supported workaround or the evidence boundary for a documented limitation. | 550 | 3 | E |
| `guide/report-a-problem.md` | H | **Report a listing problem**. Collect a minimal redacted report, command and version for a reproducible issue. | 260 | 3 | E |

### Install options

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `guide/verify-a-download.md` | H | **Verify a release download**. Check the checksum, publisher signature and build attestation before installing the checked archive. | 510 | 3 | A |
| `guide/run-the-container.md` | H | **Run the container image**. Mount the source and destination and run a pinned image. | 240 | 3 | A |
| `guide/build-from-source.md` | H | **Build Swath from source**. Build or install the requested revision and verify the binary. | 260 | 3 | A |

### Command and output reference

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `commands/swath.md` | G | **swath**. Find the command, global flags, argument conventions, sizes, durations and standard streams. | 650 | 3 | G |
| `commands/swath-list.md` | G | **swath list**. Look up inputs, output, flags and status for one listing. | 2900 | 2 | G |
| `commands/swath-du.md` | G | **swath du**. Look up every supported total, selection flag and output mode. | 2600 | 2 | G |
| `commands/swath-resume.md` | G | **swath resume**. Look up which recorded options can change on resume. | 1650 | 3 | G |
| `commands/swath-show.md` | G | **swath show**. Inspect a dataset or interrupted run and interpret the command’s own status. | 240 | 2 | G |
| `commands/swath-completion.md` | G | **swath completion**. Generate the completion script for the reader’s shell. | 140 | 3 | G |
| `reference/text-rows.md` | R | **Text row formats**. Decode escaping, binary names, nulls, columns, ordering and compression in listing output. | 650 | 2 | B |
| `reference/du-rows.md` | R | **Size summary rows**. Decode the fields and missing values of a machine-readable total. | 400 | 2 | B |
| `reference/filter-rules.md` | R | **Filter matching and narrowing**. Look up matching semantics and when filters reduce requests or prevent directory descent. | 640 | 2 | B |
| `reference/exit-codes.md` | R | **Exit codes**. Map a code, signal and cause to the recorded outcome and retry decision. | 600 | 2 | E |
| `reference/progress.md` | R | **Progress file**. Look up current-invocation progress counters, sample time and liveness. | 330 | 3 | G |
| `reference/run-report.md` | R | **Run report**. Decode stable identity, outcome, clocks, rows, requests and cost in a versioned run report. | 950 | 3 | G |
| `reference/report-diagnostics.md` | R | **Run diagnostics**. Find diagnostic resources, source counters, profiles and sampled history for one attempt. | 1000 | 3 | G |
| `reference/log-events.md` | R | **Log events**. Look up event names, warning codes, channels and their meanings. | 520 | 3 | G |

### Dataset specification

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `dataset.md` | F | **Swath dataset profile**. Identify and validate a Swath dataset and distinguish format, schema and extension versioning. | 720 | 2 | F |
| `format/manifest.md` | F | **Manifest and publication**. Resolve the committed initial or selected snapshot and its parts in a directory or bucket. | 700 | 2 | F |
| `format/swath-metadata.md` | F | **Listing metadata**. Implement every member of extensions.swath, including coverage, missing members and refreshed ranges. | 750 | 2 | F |
| `format/schemas.md` | F | **Row schemas**. Identify all eight registered row contracts and their columns, types, encodings, nullability and provider meanings. | 1050 | 3 | F |
| `format/key-order.md` | F | **Key and version order**. Compare raw bytes, validate disjoint part boundaries and reconstruct same-key version order. | 480 | 3 | F |
| `reference/cut-file.md` | R | **Cut file**. Read the advisory cuts format, eligibility, bounds and fallback diagnostics. | 240 | 3 | D |

### Use from Go

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `library.md` | I | **Use Swath from Go**. Choose live reads, saved reads, listing with a host program or refreshing a saved listing. | 210 | 3 | H |
| `go/open-a-source.md` | H | **Open a live source**. Require the module, register providers and open and close the source by address or handle. | 480 | 3 | H |
| `go/pages-and-lookups.md` | R | **Pages and lookups**. Implement paging and point lookup with token, evidence and error semantics. | 590 | 3 | H |
| `go/walk-a-source.md` | H | **Walk a source**. Consume borrowed batches, cancellation, evidence and errors for an entire walk. | 500 | 3 | H |
| `go/summarize-a-walk.md` | H | **Summarize a walk**. Feed entries into the du accumulator and render a bounded tree view. | 360 | 4 | H |
| `go/object-stores.md` | R | **Cloud source adapters**. Look up provider-specific Go open, page, lookup, walk and permission differences. | 950 | 4 | H |
| `go/local-directories.md` | R | **Opened directories**. Use a held root safely across platforms, including volume identity and stored entry names. | 800 | 4 | H |
| `go/refresh-a-prefix.md` | H | **Refresh a saved prefix**. Prepare a local snapshot, verify it and promote it with the expected current digest. | 570 | 4 | H |
| `go/refresh-rules.md` | R | **Refresh and retention rules**. Apply exact replacement, rejection, concurrency, rollback and prune rules to a local dataset. | 1050 | 4 | H |
| `go/run-the-command.md` | H | **Run the command in a host program**. Run the CLI with explicit streams and cancellation or choose the structured listing entry point. | 400 | 3 | H |
| `go/write-a-listing.md` | H | **Write a listing from Go**. Use structured options, observe progress and publish from an address or a held directory. | 470 | 3 | H |

### Evidence and store implementers

| Source under docs/ | Kind | Page title and scope | Target | Priority | Writer |
|---|---|---|---:|---:|---|
| `measurements/listing-runs.md` | M | **Measured listing runs**. Compare only the named run, mode, clock, resources and request cost on each dated machine. | 500 | 3 | J |
| `measurements/provider-runs.md` | M | **Provider qualifications**. Find the dated real-service evidence for each operation and credential mode. | 370 | 3 | J |
| `sources/s3check.md` | H | **Check an S3 implementation’s listing**. Choose scratch buckets, run the checker, verify cleanup and inspect its receipt. | 660 | 4 | J |
| `guide/automate-s3check.md` | H | **Run the checker in CI**. Compare a run with expected findings and retain the receipt on mismatch. | 340 | 4 | J |
| `reference/s3check.md` | G | **Listing checks and verdicts**. Look up check IDs, basis, impact, receipts, verdicts and checker exit statuses. | 2300 | 4 | J |
| `sources/s3-compatible.md` | M | **S3 listing check results**. Interpret the dated comparison tables and trace every cell to the tested configuration. | 600 | 4 | J |
| `measurements/s3-servers.md` | M | **S3 services and servers checked**. Read the per-endpoint findings alongside each receipt and run configuration. | 850 | 4 | J |
| `measurements/s3-emulators.md` | M | **S3 emulators checked**. Read the pinned emulator and replay results, including checks that could not run. | 300 | 4 | J |

## Who owns each idea

Use one sentence and a link everywhere outside the owner. Keep an immediate consequence beside the command that incurs it. The page tree assigns the remaining single-page topics. These are the boundaries most likely to produce a second explanation.

| Idea | Owner under `docs/` unless specified | What the referring page should do |
|---|---|---|
| Product fit, release and download channel | Root README for product positioning, `install.md` for the binary, site channel record for offered version | Start links to the right job. Distinguish a feature in this checkout from one available in the advertised release. |
| Local first result | `first-inventory.md` | Start with a small writable fixture and a sibling output directory. Link onward after checking the saved result. |
| Live interval, scope, completeness, unreadable versus vanished, filters versus exclusions | `results.md` for interpretation, `format/swath-metadata.md` for wire semantics | Show the verdict wherever a person must decide to use a listing. A committed partial result can exit 3. Absence in an old manifest means unknown. |
| Apparent size, allocated blocks, missing values, hard-link identity, root facts | `concepts/sizes.md` | Totals teaches selecting the measure. Local owns platform availability. Schema owns the physical fields. |
| Terminal du view, depth and sorting / reading a previous result | `totals.md` / `guide/total-a-listing.md` | Say whether a command lists the source again. Preserve saved-scope checks, lower bounds, filter and link-count limits. |
| Text selection, escaping and du row fields | `output.md` for export, `reference/text-rows.md` and `reference/du-rows.md` for wire forms | Preserve invalid UTF-8 bytes, nulls, headers, column order, stdout/TTY distinction and provenance on saved totals. |
| Row predicate versus work avoided | `reference/filter-rules.md` | Filters shows one inclusion/exclusion. Keep RE2, relative-to-SOURCE matching, exclude priority, local recursive pruning and provider-declined narrowing exact. |
| Which source supports which operation | `sources/README.md` for routing, each provider page for its real limits | The index distinguishes source and destination, current and historical rows, flat and HNS, and where resume works. Evidence is a separate axis. |
| Credentials and endpoint rules | `reference/store-connections.md` for shared rules, the respective provider page for token, permissions, routing and output credentials | A remote-writing guide gives the prerequisites applicable to its step. Keep input and output identities distinct. Never reproduce credentials from a receipt. |
| S3 endpoint differences | `sources/s3-endpoints.md` for using the endpoint, `sources/s3-compatible.md` and its two results leaves for observations | R2’s folder walk, B2’s version adaptation and conditional-write refusal, MinIO’s omission and Tigris’s tokens belong with their provider. A checker result alone cannot establish Swath listing support. |
| Resource estimate / controlled adjustment / measured run | `size-a-run.md` / `guide/tune-a-run.md` / `measurements/listing-runs.md` | Keep the worked disk calculation with the sizing procedure. A suggested calculation needs units, assumptions and distinct output/spill/headroom terms. |
| Status line, attempted versus durable versus committed | `watch-a-run.md` for a person, `reference/progress.md` for the live file, `reference/run-report.md` for the final record | The first command example identifies the verdict. Deep resource counters live in `reference/report-diagnostics.md` and `internals/counters.md`. |
| Exit codes, signs of a stall and supervisor action | `reference/exit-codes.md` for outcome/class/cause, `guide/troubleshoot-a-run.md` for symptoms | The nightly job interprets one exit and links. Keep exit 75’s different causes, SIGKILL with no fresh outcome, stale attempt IDs, committed partial 3, and a fresh external report name per attempt. |
| Interrupt/resume, replacing output, seeded repeat | `resume-and-refresh.md` owns resuming, `guide/repeat-a-listing.md` owns a fresh listing or overwrite | Separate replay of recorded identity, optional secret resupply, retained parts, resumable modes and refusal from a full relisting with a prior distribution. A seed certifies no unchanged object. |
| Production destination | `guide/write-to-a-bucket.md` | Teach the separate work disk, per-attempt names, conditional commit, unresolved outcome, lifecycle, remote orphan cleanup and Spot recovery. The format leaf owns what a downstream reader can rely on. |
| Initial commit, current selection, part list, pinned format | `format/manifest.md`, reached from `dataset.md` | Show/query points here. A selected snapshot may contain row-range entries. Use a snapshot-aware reader for it. A remote prefix may hold orphaned parts. |
| Swath identification, schema evolution and validation | `dataset.md` | Distinguish a valid product dataset, an identified schema and what a tolerant reader can open. Retain the upstream format-1 pins, checks versus reads, and version triggers. |
| Column names, types, nullability, requiredness, row meaning and bounds | `format/schemas.md` | Keep the registry, including Azure HNS directory rows and Vercel’s reported time. Link from provider, all-versions, SQL and Go. |
| Key order and current rows of version schemas | `format/key-order.md` | Link from all-versions. Preserve unsigned bytes, no normalization, decoded bounds, same-key groups, per-service order and filtered-out latest rows. |
| Advisory cut file | `reference/cut-file.md` | Repeat guide handles choosing a prior. The format profile links out because a missing cut file does not affect validity. |
| Live Go reads / reading a dataset / invoking Swath in-process | `go/open-a-source.md` and `go/pages-and-lookups.md` / package `reader/README.md` / `go/run-the-command.md` and `go/write-a-listing.md` | Preserve package boundaries, borrowed versus owned data, host signals and cancellation, and the cloud-SDK-free saved reader. |
| Preparing, promoting and pruning a selected range | `go/refresh-a-prefix.md` for the call sequence, `go/refresh-rules.md` for the caller’s obligations | Link to the file-format selection rule. Distinguish an incremental library refresh from a seeded CLI relist. |
| Varve import, eligibility and selection | `guide/use-with-varve.md` for producing and handing off, Varve’s `guide/import-a-listing.md` for import policy | Swath explains coverage and metadata. Varve owns storage matching, shared selection, cost estimates, retention and tags. |
| Error text, a limitation, a dated claim | Matching troubleshooting entry, known-limits entry, or dated measurement respectively | Quote stderr literally. Link from a short workaround to the provider/contract/evidence. Keep raw evidence in `internals/measurements.md` and `ops/dev/field-investigations.md`. |
| Flags, events and checker rules | CLI flag definitions, event emitter, checker catalog respectively | Reference renders exact spellings and generated samples. Decisions and longer examples stay in the task pages. |

## Addresses, redirects and inbound links

Keep the existing source path for every public page’s main job. In particular `dataset.md`, `library.md` and `sources/s3-compatible.md` become stable entry points. This permits a partial rollout without breaking GitHub paths. Keep the compatibility stub `docs/sources.md` in Git. Markdown within Swath uses relative `.md` links. For links across products, use the company origin and canonical product path so the same Markdown works from GitHub. Resolve the production origin and trailing-slash convention from the company site build.

**Routing rule for the entire ledger.** For each old `docs/P.md`, both `swath.varve.io/docs/P` and `swath.varve.io/docs/P.html` lead to `/swath/docs/P` on the company origin. A directory README becomes its directory with trailing slash. The original page URL without a fragment opens its principal page at the same path. The old host’s `/docs/` goes to `/swath/docs/`; the company host’s `/docs/` stays Varve. Keep both clean and explicit HTML spellings throughout the transition. Also handle `/docs/sources[.html]` → `/swath/docs/sources/`, `/docs/commands/` → `/swath/docs/commands/swath` and `/docs/reference/` → a visible reference directory of links (the existing moved/reference page). Preserve the independent home, field guide, media and `/runs/noaa-gestofs-pds/` addresses when arranging host forwarding.

For **each heading** in the ledger, take the old page and its original GitHub heading slug (including duplicate suffix); point that fragment to **the first destination in that row**, at the same slug. Attach an explicit ID there if the new heading is worded differently. For “Title and opening” use the old H1 slug at the top of the principal page. “Lead before title” needs no fragment. E.g. `/docs/library.html#prune-a-listings-snapshots` → `/swath/docs/go/refresh-rules#prune-a-listings-snapshots`; `/docs/dataset#schema-registry` → `/swath/docs/format/schemas#schema-registry`; `/docs/reference/run-report#progress-file` → `/swath/docs/reference/progress#progress-file`. Preserve each generated `#option-NAME` **on its own command page**, including flags shared by commands. Keep common headings such as “Examples” and “Exit status” on each command, with a link to shared detail. This last rule overrides the ledger when it moves the explanatory prose. The section labels inside the checker’s sample Markdown report (e.g. “Summary”) are fenced output, not old website fragments.

**Existing explicit IDs override their physical position.** Some sit on the line before the heading they introduce. Keep the same fragment at the following destination and a link/forward from the original page. In the table, paths omit `docs/` and `.md`.

| Old page | Existing IDs (each name is a fragment) | Destination |
|---|---|---|
| dataset | what-a-swath-dataset-is | format/manifest |
| dataset | query-an-inventory-with-duckdb / check-that-an-inventory-is-complete | query / results, respectively |
| running | limits-and-the-outcome-of-record | reference/exit-codes |
| running | sizing-a-run / disk | size-a-run |
| running | memory / throttling | guide/tune-a-run |
| running | cost | measurements/listing-runs |
| running | watching-a-run | watch-a-run |
| running | stopping-and-resuming | resume-and-refresh |
| running | overwrite-and-refresh / seeding-a-refresh-from-the-previous-dataset | guide/repeat-a-listing |
| running | listing-every-version / reading-the-output / verify-a-dataset / known-limits | all-versions / query / guide/verify-a-copy / guide/known-limits, respectively |
| production | three-flags-on-a-small-runner / three-bad-patterns | guide/tune-a-run |
| production | a-healthy-run-report | watch-a-run |
| production | warm-start-for-repeat-listings / resume-after-a-kill / where-things-are / disk-sizing | guide/repeat-a-listing / resume-and-refresh / resume-and-refresh / size-a-run, respectively |
| resume-and-refresh | stopping-and-resuming | resume-and-refresh |
| resume-and-refresh | overwrite-and-refresh / seeding-a-refresh-from-the-previous-dataset / warm-start-for-repeat-listings | guide/repeat-a-listing |
| watch-a-run | a-healthy-run-report / three-flags-on-a-small-runner / three-bad-patterns | watch-a-run / guide/tune-a-run / guide/tune-a-run, respectively |

A host cannot dispatch on the URL fragment because the browser keeps it. Send the path to the new principal page with the fragment intact. There, map the old fragment on load **and on hash navigation**, keeping the original page addressable without a script. In GitHub Markdown, leave an explicit old ID beside a short link to the moved section. Reuse those same links as a static fallback on the website. Implement fragment forwarding from one route table, skip identity routes, preserve search parameters and avoid redirect loops. Use the built HTML’s actual IDs to verify the map (the source checker approximates GitHub’s algorithm). Across pages that now share a destination, one ID can serve the same meaning. For distinct meanings that slug alike, qualify the new ID by the old page basename and keep separate source-side routes. Delete compatibility rows from search and sitemap only when their destination is present. Keep evidence on the old release tag addressable.

| Inbound surface audited | Required edits or tests in integration |
|---|---|
| Root README | Its install links are absolute `.html` with `#homebrew`, `#linux`, `#macos`, `#windows` and `#build-from-source`. The last goes to `guide/build-from-source`. Also repoint query, start-here, running, sources/, library and sources/s3check, and replace the Varve repository-only handoff. Preserve the release image and its field-guide and measurement references. |
| Runtime help and errors | Ordinary Swath usage refusals point to command help (e.g. “See 'swath list --help'.”), and closing lines suggest commands. A search of the CLI sources found no ordinary CLI manual URL to migrate. Preserve those messages and execution tests. The shipped checker embeds two **literal old-host URLs** in `cmd/swath-s3check/report.go` (`pageURL`, `checksURL`). New output should use the canonical pages; update its golden and generated excerpt, and keep old reports working. |
| Site | `site/index.md` buttons link to start, install, dataset, output and first inventory. Text links include sources, results, running, resume, troubleshooting and `size-a-run#workers`. The field guide links to `watch-a-run#throttling`, `size-a-run#cost`, `start-here#when-swath-fits`, resume/seed aliases, and `totals#the-view`. Repoint them directly. Port `MOVED`, README rewrites, exclusions, sidebar, nav, search, canonical URLs and sitemap from `site/.vitepress/config.mts`; inspect `site/moved/{sources,commands,reference}.md`, theme hero links, robots/CNAME and `scripts/ci/check-site.py`’s origin, channel and install requirements. Do not redirect all company `/docs` requests to Swath. |
| Varve | In the old working copy `docs/guide/getting-started.md` and `docs/guide/inventory.md` link the project, and inventory/testing link the field guide or NOAA artifact. In the rewritten manual `guide/import-a-listing.md` links `https://swath.varve.io/docs/install.html`, `concepts/inventories.md` links the NOAA run and `internals/testing.md` links the field guide. Preserve the two artifact routes. Reverse handoffs below are changes for Varve’s maintainer. |
| Generated and repository consumers | Scan Markdown, source strings, fixtures, site HTML and help goldens for `docs/`, the old origin and heading IDs. In particular check checker report/footer/sample, command-table links, option self-links, `AGENTS.md`/CONTRIBUTING, package READMEs, exported Go doc comments in `command/`, `reader/` and `refresh/`, developer docs and release notes. Update live links at source. Keep pinned historical tag URLs and immutable receipts verbatim. Source comments and local filenames in tests are dependencies even when the website link checker cannot see them. |

Before the first move, extract URLs and IDs from the baseline built site into a route fixture. For each address above and each old heading/explicit ID, resolve old clean + HTML form and the company URL, then assert the final page, fragment and visible destination heading. Cover same-page and cross-page hashes, no-JS links and back navigation. Add cross-product checks against both builds or their exported route manifests, and check reserved `/docs/` routes against Varve’s manifest. A green relative-Markdown link test cannot check the old domain or the companion site.

## The Varve handoff

The 300-word bridge is a task page, not another inventory manual. Its reader already has a directory to measure or has just saved a listing. Use this precise worked path as the writing brief.

1. **Before you begin.** Use an added Varve filesystem named `work`, a readable test folder `lab/runs/42` on that filesystem with one file `out.dat`, and a new sibling output directory `listing` outside the source. The Varve server must be able to reach the result at the supplied path. A standalone Swath binary and one Varve record suffice. Mention once that `varve swath` also exposes the embedded lister.
2. **Save measurable rows.** Show `swath list lab/runs/42 --one-file-system --metadata stat -o listing`, then `swath show listing`. Inspect the source, scope, verdict and filters. Keep the full dataset together. A names-only listing cannot supply sizes. For the positive example require the authored fixture’s complete measured rows and its one-filesystem filter.
3. **Record it.** Use `varve inventory import work ./listing --no-use -o json`. Bind `.inventory.id` from the receipt, then inspect that ID with `varve inventory show "$id"`. Check external ownership and the scoped source. Varve reads the dataset at its location. Moving it can break subsequent reads. The chosen command lets the reader inspect it before changing the reports anyone sees.
4. **Next.** Link directly to Varve’s *Import a listing* for putting the ID in use and checking `varve ls` or `varve du`. If the next step is shown, precede `varve inventory use "$id"` with its shared-selection consequence. Keep eligibility for other schemas, remote locations, bindings, selection precedence, costs and tags in Varve.

| Put the link here | Link there | Reason |
|---|---|---|
| Swath first inventory, query, saved totals and root README | `/swath/docs/guide/use-with-varve` | The reader has the listing and can reuse it. |
| Swath bridge | `/docs/guide/import-a-listing`, `/docs/guide/switch-inventories`, `/docs/guide/troubleshooting#not-in-use-because` | Continue in Varve, deliberately change the shared selection, or interpret a refusal. |
| Swath results or bridge | `/docs/concepts/inventories`, optionally `/docs/guide/see-sizes` after import | Explain why Varve can read the result offline. |
| Varve import guide | `/swath/docs/guide/use-with-varve`, `/swath/docs/install`, `/swath/docs/format/swath-metadata` | Produce a compatible local listing, install standalone, or inspect an imported scope. |
| Varve getting started and list-a-storage | `/swath/docs/start-here` and `/swath/docs/sources/` | Offer standalone listing and provider details after the first successful Varve step. |
| Varve inventories / troubleshooting unusable import | `/swath/docs/measurements/listing-runs` and `/swath/docs/results` or `/swath/docs/sources/local` | Separate request-cost evidence from monthly storage prices, and inspect the source’s metadata tier or coverage. |

Check the paired versions when publishing. Varve’s accepted imports and live providers can cover a smaller set than standalone Swath. A claim of compatibility needs a passing import in the paired consumer version.

## Examples, generators and test changes

### What runs now

| Evidence in this checkout | What it proves today | Rewrite requirement |
|---|---|---|
| `docs/links_test.go`, `docs/path_test.go`, `docs/readers_test.go` and `docs/docs.go` | `go test ./docs` checks repository-relative Markdown links, reference definitions, HTML hrefs and GitHub-style fragments outside code. It tests the `docs.Path` guard and detects readers that bypass it. External URLs are skipped. | Retain this fast, standard-library check in go-lint. Elsewhere tests reading these pages use `docs.Path` and a top-level `TestDocs…` name. The docs tier discovers packages from test imports and fails on skipped tests or no matching tests. Respect `docs.Unread` for style, ops and assets. |
| `internal/command/main_test.go` and `docmessages_test.go` | `TestDocsCLIFlags` renders the actual registered flag sets. `TestDocsCLIPages` checks command rows and writes the five subcommand synopses. `TestDocsTroubleshootingMessages` actually dispatches nine refusal cases, requires exit 2 and finds the first stderr line verbatim in the page. | Retain every command, flag, denial and exact message assertion. If an entry moves, map its case to the new page. Keep the refusal for an interrupted run inside the source as well as a committed output there. |
| `internal/command/events_test.go`, `internal/source/s3/counters_test.go` | `TestDocsLogEvents` generates actual event examples with controlled time, IDs and failing requests. `TestDocsWarningCodes` looks for every registered code. `TestDocsCounters` renders S3 counter tables in contributor docs. | Move whole marked blocks with their tests; keep redaction, levels and event/attempt/run fields. Continue to generate the contributor tables in their existing owner. |
| `internal/inventory/{reportschema,progressdoc}_test.go` | Reflection pins full report paths/types in `testdata/report-schema.golden`. The page check searches the marked report prose for *leaf names*. The progress check searches top-level JSON names other than `order`. Neither writes these pages. | When splitting stable fields, diagnostics and progress, move field descriptions and checks together. Require each full path in its proper section, including nested progress order fields. Match the reflected schema and the stable/diagnostic distinction, not a duplicate leaf elsewhere. |
| `cmd/swath-s3check/{docs,explain}_test.go` | `TestDocsChecksBlock` renders the catalog. `TestDocsS3checkSamples` uses the checker against a fake and a golden report excerpt. Start, progress, cleanup-left, report-excerpt and expect-mismatch are separate samples. | Route the first three to the quickstart, the excerpt and complete catalog to the reference, and expect-mismatch to the CI guide. Preserve the fake’s actual verdict, checked scope, cleanup status and redaction. Do not relabel samples as findings about a service. |
| Go package examples and fixtures | `command.ExampleList`, the reader, view, du tree and objfile examples with `Output:` execute under Go tests. Provider programs such as `source/s3.Example` and `Example_walk` compile without a live output assertion. A link or similar snippet in Markdown supplies no byte-for-byte copy check. | Include or extract snippets from the tested examples. Exercise local typed calls on small temporary directories and providers on fakes. Keep platform-specific handle ownership, relative access, context, borrowed data and close/error handling in scope. |
| CI, acceptance and site | `acceptance/` exercises built binaries on platforms and release/commit, the container smoke lists a real public prefix, opt-in conformance and `test_dataset_readers.py` check independent reads. The site build checks links, fragments, assets, channel/version and naming. These check behaviors and selected examples; they do not execute all prose fences. | Leave owner-controlled acceptance cases, selection and gates alone. Keep independent verifier and dataset fixtures as oracles. Retain built-site checks as well as the new example and prose checks. |

There is no general Swath README/guide fence runner or page-word limit in this checkout. Running `go test ./docs` alone today cannot catch the stale glob or prove that a reader following the tutorial reaches the promised result.

### Build the two new checks before distributing pages

1. **Publication and word budget.** Have the site and tests consume one list of published pages with kind and navigation order, or test their enumerations for exact equality. Classify every published page. Keep root README outside the word total but include it in example discovery. Port Varve’s prose counter and its unit cases (nested/tilde fences, comments, headings, tables, blockquotes, list markers). Check page and entry caps, models and required sections. For generated lists count descriptions at their source before rendering anchors. Keep a baseline of named over-limit old pages that can only shrink and must disappear at cutover. Fail on missing, duplicated, unclassified or expired exceptions. Review code/table sizes separately in the build.
2. **Run the displayed source.** In a docs-tier test package that imports `docs.Path`, discover fenced examples recursively from the same publication set. Run the built command once per example sequence with a clean environment, bounded time, temp working directory, predictable time zone and isolated credentials. A marker before each fence declares fresh fixture/continue, shell, expected exit and streams or a typed evidence/example source. Include console, bash/sh, PowerShell, SQL, Python, Go and examples embedded in lists. Connect separate output fences to their producing command. Count discovered, executed and evidence-backed examples, and fail if a runnable fence lacks a case or the required tier skips it. Keep the heavy binary harness out of the existing fast link job.
3. **Compare the claim a reader uses.** Check stable stdout, stderr, headers, ordering and exit codes exactly. Bind only named volatile values, e.g. the same generated ID throughout, timestamp, temp root, terminal width or elapsed time. Fix a TTY’s dimensions when teaching the tree view; also check a pipe. Use JSON/SQL projections for stable facts and exact row sets, including duplicates, raw-byte keys and nulls. A wildcard must never consume a warning, completeness verdict or row the text relies on. A shell-only fence can assert creation of an expected file or state. Validate setup substitutions, placeholder help and script fixtures as well as the command line.
4. **One shared story, standalone pages.** Use a tiny `media/` tree and sibling `media-inventory/` for CLI pages; define known file contents/lengths, an empty directory and a hard link where supported. Give the TTY example an independently checked view or verify conserved totals under platform-specific allocation. In the normal route list, show and total the saved dataset. For coverage, make a controlled unreadable subtree under an unprivileged account. For resume, stop a fake store at a test barrier after a durable part, resume, compare the entire ordered dataset with an uninterrupted listing. Test an empty committed listing, a filtered one, binary file names, a remote layout with an extra part, and a refreshed snapshot with a slice. Check the SQL and frame examples against their stated dataset class. Do not rely on races or wait for a state with sleeps.
5. **Use the right execution tier.** DuckDB and a pinned local Python environment read the same test-generated parts; run the Spark example in a provisioned Spark job or keep only a link to a tested recipe. Run PowerShell installation commands on Windows and shell completions in their named shell. Download/attestation or image examples need the selected release artifacts in a release/site job. Test the Varve bridge with a pinned Varve binary in a temporary `VARVE_HOME`, a known filesystem binding and a server-readable dataset. Assert the returned ID, scope, external ownership, use state and one known key. If the test machine cannot supply that consumer or release, the provisioning job must supply it before the example is published.
6. **Keep a distinct evidence path.** Replays, a loopback fake or a Docker store can verify command shape, complete rows, refusals, retry/cleanup and illustrative output. A live-only transcript carries a machine-checked evidence ID and the date/build/command/output it quotes. Validate extracted values against its stored report or receipt, use only approved redactions and label any unavailable field. Never call a fixture result a live rate, bill, support qualification or vendor behavior. For pages with no example (an index or schema registry), check links and schema coverage explicitly rather than inventing a token command.

For the first implementation, demonstrate a failure for a missing step, wrong exit or output row, wrong link fragment, lost schema item, over-budget entry and unclassified fence; then restore the intended change and rerun. Include the failing assertion and the final passing output in the integration PR. A writer who moves an existing test assertion explains its new execution path and strength.

### What changes at a generator

- **Command reference is partly generated.** Keep the five `synopsis:begin/end` blocks, five public `flags:begin/end` blocks (globals/list/du/resume/show), root command table checks, and diagnostic blocks. Root synopsis and completion-page narrative are hand-written. `internal/cli/flag.go` defines `Flag`; `internal/command/flags.go`, `internal/cli/groups.go` and the provider registration files supply the actual options. `optionList.markdown` in `internal/command/main_test.go` reads `cli.Described`, group, names, metavar, usage, default and long text. Keep `shown`, `mayChange`, global filters, option order, `--no-` forms, shell completions, escaping and `option-NAME` IDs. Keep the options exhaustive even when the description cap is hit.
- Edit a flag’s `Usage` for its short effect, `Long` for an actionable constraint or when to change it. Put tutorials in the manual. A change to shared flag text is also a change to installed help/completion output. Review short/long help and completion goldens on the affected commands. Keep help descriptions comprehensible offline. If a link or layout belongs only to the website, put it in the Markdown renderer or surrounding hand-written page. Avoid a second flag registry or handwritten lists of defaults. Retain meaningful examples for `swath ls`, `help`, `version` and the diagnostics boundary.
- Edit the hand-written `Description`, `Examples`, `Files`, exit/status explanation, “See also” and root navigation directly. Keep command-specific facts such as exactly what `show` reads, what `--journal` exposes and what exits it returns. For swath-s3check edit rules and basis in its catalog only when behavior warrants it. Keep the generated rule and its verdict semantics together. Move the marked blocks to the pages in the tree by changing the generator’s destination map.
- Run `UPDATE=1 go test -run '^TestDocs' ./internal/command ./internal/source/s3 ./cmd/swath-s3check` only when intentionally regenerating, inspect the diff, then run the same tests without `UPDATE` and `./scripts/ci/go-docs-tests.sh`. Regenerate affected checker report or completion goldens with their owning tests and review separately. The Go report schema golden’s UPDATE mode updates the golden, **not** the explanations. Keep stable fields, diagnostic fields and progress under their own checks. Do not regenerate a historical receipt, a dated store comparison or a benchmark by running UPDATE.

## Evidence and contract review

A format change can break external consumers silently. The format writer delivers a row-by-row correspondence between old and new rules. Include all eight IDs, every column’s physical/logical type and signedness, required/nullable fields, allowed unknown columns, max key lengths, every extension member, missing versus null/zero, base64 bounds, UTC microseconds, provider-specific time/ETag meaning and complete-for-filters semantics. Keep initial revision 1, selected revision 1/2, SNAPSHOT-2 pointer bytes and digest, refusal without fallback, sliced row ranges, footer stamps, first-page checks, and the distinction between identification, validation and a full part hash. Copy the pinned SeekParquet reference and check the current dependency pin separately. Publication of parts, journal ordering and I1–I12 remain in `docs/internals/contracts.md` and `durability.md`. No paragraph may disappear on the strength of its word count. Where the code and a claimed rule disagree, record a demonstrated correction as in the five findings above.

Give the spec to a second reader who implements from it. Have them resolve a missing pointer, a valid selected digest, a malformed or missing target, an older dataset, a partially covered dataset, and equal keys in a versions part. Compare their result to the independent verifier, producer schemas and `reader` fixtures. For API text preserve exact refusal classes, prefix inclusion, evidence versus absence, page-token validity, memory ownership, cancellation, retained handle and descriptor-relative access. For refresh, preserve compatibility, reparenting, dependency on caller identity where checks are impossible, immutable installs, expected-current comparison, prune lock, the keep set and the caller’s obligation to exclude concurrent preparations/readers of discarded snapshots. Existing tests in `refresh/` exercise bad current pointers, rollback, preservation and concurrent promotion/prune. Compare the contract against those tests as well as exported Go docs.

Retain a run card per measurement: build/version and commit, UTC date, source/fixture/configuration, host CPU/RAM, client and storage region, credentials mode, full sanitized command and worker count, output and sort mode, clock (listing, wall, session or publication), counts/bytes, report/trace/receipt path or digest, known omissions. Separate observed, calculated and extrapolated figures. If an input is unavailable, say which one. The 37,064,981-key NOAA run on 2026-11-15 at 64 workers and 39,016 requests is different from the 1.09-billion-object `sentinel-cogs` runs on 2026-11-17. Keep the 32-vCPU/1,024-worker and 64-vCPU/2,048-worker records separate; sorted write and count have different clocks and disk use. The 35 runs totaling 50.6 billion objects are a collection, not one timed benchmark. Preserve the links in `internals/measurements.md`, including the field guide’s trace, and the sample’s reported bytes per row. Price examples state the reference tariff, region, date and request class. Label estimates and list missing tariffs.

**Require a new real run to change an empirical claim.** Re-editing a sentence, moving an intact record or correcting a code-defined default needs no cloud account. Changing the measured rate, request count, memory/spill, qualification date, credential mode, public/private status, tested version count, severity or store image in an observation requires fresh evidence for that exact combination. Add the new dated result alongside the old one. In particular:

- S3’s billion-key anonymous listing does not qualify signed renewal, a live AWS destination, or a billion-key versions resume. Keep GCS real destination evidence separate from AWS and Azure fake-only destination cases. R2 has its own live destination evidence. GCS versions and Azure flat/HNS listings have different qualification sets; Azure versions and unrun SAS/Shared Key/Entra paths retain their labels.
- Preserve R2’s NFC/order caveats and the verified shapes, B2’s independent current/version counts and 1,024-byte caveat, MinIO’s early-final responses, Tigris’s tested tokens, and the distinction between the checker and Swath. Keep “not judged”, “skipped”, “read-only”, “differs” and every dated Docker/backend configuration. B2 and Wasabi are not rows of a completed checker run in this record. Never turn a skipped check into a pass or a Docker-image finding into a service-wide conclusion.
- Vercel’s private-store CLI evidence does not establish public-store behavior, overwrite time semantics, multi-cursor page order, live lookup or live resume. Link to the private-store measurement and retain the fake-only labels. Preserve macOS firmlink/volume and Windows allocation/junction qualifications as tested on those platforms. A replay can confirm Swath’s interpretation of recorded answers, but cannot update a service qualification.
- `swath-s3check` writes and deletes under a per-run prefix, sends billable requests, journals its writes and can leave data behind. Put versioned scratch-bucket permissions, charges, cleanup command/journal, interruption and retention consequences before execution. Use dedicated fixtures to test the instructions. A change to a published result requires the raw receipt, build and configuration and independent review against the control.

## Work packages, priority and stopping points

One integration branch and one Swath PR. Make each independently usable slice green on that branch. The tree’s writer column is the definitive allocation of Markdown paths. Shared files have a single writer as specified below; neighbouring writers submit link requests to that owner. Model files transfer to their listed writer only after independent approval. A downstream Varve or company-site change goes through its own maintainer.

| Order | Package, exclusive deliverables and review |
|---|---|
| 0 | **Foundation.** One integrator owns the merged `docs/style.md`, page-kind/publishing manifest, budget and example harness, fixture conventions, legacy-route fixture and CI wiring. A test reviewer breaks one assertion in each new check, verifies discovery and reviews its coverage. |
| 1 | **Models.** Write index, first inventory, totals, coverage, Vercel, manifest selection, progress reference, list reference, measured listing runs, troubleshooting and known limits from the kind table. Use one primary writer and independent reader per model. A newcomer follows T/H, an operator follows S/L, provider/evidence reviewers audit P/M, a consumer validates F/R, CLI maintainer diffs G, and a first-time reader uses I to find both live and saved Go reads. Revise, re-run and approve all shapes before parallel drafting. |
| 2 | **A · Entry and installation.** Own the A paths and root README copy. Keep version/channel language and OS verification steps accurate. Independent reviewer uses a clean shell and each supported install path’s artifact check. |
| 3 | **B · Daily use and Varve.** Own the B paths, fixture-backed total/export/filter/SQL/frames and the import handoff. A data reader checks exact rows and a Varve maintainer verifies the import/scope with paired versions. |
| 4 | **C · Sources.** Own the C paths and shared connection lookup. A provider maintainer checks URL parsing, separate source/destination credentials, HNS, folder-walk and platform boundaries against the ledger and code. |
| 5 | **D · Large and repeat runs.** Own the D paths, including the advisory cuts reference. An operator checks first run, interruption, same-identity resume, deadline, conditional remote publication, repeat listing and resource arithmetic. |
| 6 | **E · Failures and recovery.** Own the E paths and all edits to `internal/command/docmessages_test.go`, including any command-table test change requested by G. An independent operator starts with each actual message and verifies the recovery and exit code. |
| 7 | **F · Dataset readers.** Own the F paths, the verification recipe and proposed profile/reader fixtures. A reader implementer and a producer maintainer independently reconcile the rule ledger and older datasets. Bring the query/snapshot correction forward with B even if the rest ships later. |
| 8 | **G · CLI and machine reference.** Own G paths, flag/rendering code and the report/progress/event documentation checks. Send any command-page test adjustment in E’s file to E. A CLI maintainer and a script author diff help, anchors, field schema and old JSON samples. |
| 9 | **H · Go integration.** Own H paths and their Go example sources. A Go consumer compiles the examples and checks page/lookup/walk semantics, typed invocation, held handles, refresh, promotion and pruning against tests on the declared platforms. |
| 10 | **J · Measurements and checker.** Own J paths, checker generator/sample routing and report URL/golden changes. A reviewer independent of the writer reconciles every number, scope, severity, caveat and image to dated evidence. Separate checker quickstart, CI and historical results before trimming prose. |
| 11 | **Integration.** One integrator owns site nav, route implementation, inbound link sweep, shared manifest/fixtures and cross-repo handoff. Verify every published path and old fragment, read all model pages and follow the main journey on the company preview and on GitHub. |

Keep all cross-cutting example-runner edits with Foundation. Each writer supplies cases in a separate fixture file named for the writer’s page. The integrator merges sidebar, CI and shared manifests centrally. The limits and example tests must pass for the newly introduced pages in the same slice; continue to serve untouched pages under their existing addresses.

**If time runs out:** first ship the local walkthrough, coverage and disk-size corrections, the query/snapshot guard, install and a tested Varve handoff. Next ship source choices, save/resume and the most common refusals. Then publish the specification and script references, followed by Go API tasks and implementer/evidence leaves. Front-load a dangerous correction even if the rest of that package is later. Do not switch navigation to an unwritten leaf. Models not yet connected to complete destinations can stay on the integration branch. Ship a vertical slice with valid links, examples and aliases; a page-count goal alone is not a release gate.

For the integration PR, reconcile all section and word totals below, run `go test ./docs`, the docs-tier script and the affected package/example tests, then the site build and `scripts/ci/check-site.py` on its output. Exercise the published/hidden route sets, case/terminology, channel image pins and the new cross-host hash tests in the combined preview. Have an unfamiliar reader complete one offline example, a provider operator start from a real symptom, and an independent consumer read a selected snapshot using only the published text. Record exact outcomes and any genuinely unrun combinations. Preserve pinned historical material, contributor exclusions and acceptance ownership.

## Five owner decisions

| Decision | Recommended default |
|---|---|
| Which walkthrough leads? | Use a local directory with deterministic contents. Leave the measured public bucket on the home page and in the evidence section. |
| Which version does the company manual describe? | Mirror the checkout’s documented behavior, explicitly label release boundaries, and offer the channel’s verified binary. Test the first path against both the offered release and the branch. If their output differs, show the offered release on the install-to-first-result path. |
| Where do the durable format and API contracts live? | Keep `docs/dataset.md` as the public profile entry point with versioned upstream pins and normative leaves. Keep exact Go type/method details with the packages and link to them. |
| How far should Swath teach Varve? | End the bridge at a checked external import with `--no-use`. Give shared selection, retention, costs and tags to Varve’s manual. |
| What happens to old addresses? | Keep old-host redirects, HTML aliases, hash-aware routes and GitHub section links indefinitely. Make removal a separate decision based on inbound usage. |

## Source and fragment ledger

Read this against the baseline commit. The rows cover every real Markdown heading outside fences; a heading’s count excludes its child sections. Numbers are **estimated prose words retained and dropped**, with the old page counts measured. Dropping prose means cut duplication, rewrite framing or leave detail with the named reference; it never licenses loss of a field, condition, consent consequence, platform limit, tested message, golden block or observation. A zero-word section can hold an entire table, synopsis or executable transcript: move it intact where the kind requires it. For a split the first destination receives old bookmarks, the figures in parentheses allocate retained words. Use the address rules above for renamed headings, inline anchors and generated options.

Additional instructions for text that has no heading of its own:

- **README and routing.** Keep the root README’s badge, product and release status, measured hero, source links and project attribution. Shorten the workflow, repoint to tested tasks and retain a Varve handoff. In `docs/README.md` replace the entire Start/Use/Read the output/Reference link list with the tree above. `docs/sources.md` remains a reference-only forwarding stub. Neither the stub nor the contributor style page enters the public total.
- **Versions and totals.** In all-versions keep command, billable calls, permissions and refusals with the task; move row semantics, part boundaries and physical order to key-order and schemas. Put observed request-time differences with measurements and attempt-only counts with the report. Keep totals’ view interaction and depth in the task, wire rows in du-rows, cold/live differences in the saved guide, and sparse files/hard links/missing allocation in sizes.
- **Specification and examples.** Move dataset’s directory walk and `show` sample to first inventory/query where needed; copy layout, digest/pointer, extension, source/metadata/coverage, footer and schema tables into their specified leaves without losing cells. Keep the SQL ordering example with key-order, partitioned by manifest position and physical row number. Generic SQL and pandas/Spark examples apply only to their stated initial layout. Integrity checks cover the manifest actually selected and its parts, including an empty set. Point readers of sliced parts to the snapshot-aware Go reader.
- **Running and evidence.** Extract the worked 200-million-object estimate as arithmetic, label the stated assumptions, and keep the original measured values in listing-runs. Split progress’s live state from timings/rows/requests in the stable report; all `diagnostics` resources, source stats, history and profiles go to report-diagnostics where the report actually nests them. Preserve report field paths when organizing by topic. Keep `error.json` with the exit policy. Move scheduling’s provider IAM details to the provider pages and reference them from the remote-output guide.
- **Go library.** Retain the release/module migration in open-a-source. Partition the long refresh section by action: the short request and expected-current promotion go to refresh-a-prefix; replacement ranges, evidence, eligibility/errors, same-directory checks, immutable install and caller retention go to refresh-rules. The new manifest’s wire members go to format/swath-metadata. Cloud adapters own Go-specific paging/lookup/walk differences, each provider page owns CLI configuration. Retain per-platform held-root, volume/name and filesystem rules. A method-by-method account already specified in the exporting package is reference only; link the exact symbol or example before cutting its copy. The closing “Not in the library yet” becomes an entry-point limitation if it affects a current choice; cut speculative roadmap prose.
- **Problems and limits.** Move each symptom with its exact quoted output. Split a compound entry into distinct linkable symptoms to meet the entry cap, especially output-directory refusals. The limits page holds short entries for Windows, power loss, live observation, historical versions, seeding, durable spill, expiring credentials, folder walks, HNS, B2, Vercel, memory and measured scale as applicable to the old list. Give each condition a workaround or evidence link. Keep provider-specific tables in their owner.
- **Checker and ledger.** Move the permissions and cleanup consequence before its first write. Keep report “Summary” and “start-after-in-folder” inside their generated sample. The complete `checks` block moves as a unit. Keep method, provenance, skipped/not-judged legend and route to the actual rows together. Separate the hosted/server and emulator matrices from the individual explanatory notes only when readers can reach a row’s date/build/backend in one click. The replay row explicitly has no receipt. Copy the vendor citations and read dates with the store. Preserve the expectations/retirement history where needed to interpret old receipts.
- **Unpublished material.** Keep engine, ordering, cancellation, durability, diagnostic counters, client policy, replay, conformance and test-tier design reference only in `internals/`. Keep raw field investigations, CI policy, testing pointer, release material and decision-trace goldens in `ops/dev/`. `docs/replay-provider-{ledger.json,expectations.json,evidence.tar.gz}` remain fixture evidence. Neither old media asset is a new tutorial. Read `AGENTS.md` and `CONTRIBUTING.md` for the developer contract; retain their destinations or repoint their links at integration. No new public pages come from these inputs.

#### `README.md`

595 source words · 486 prose · keep 376 · drop 110.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Lead before title | `../README.md` | 1 | 0 |
| Title and opening | `../README.md` | 110 | 25 |
| Install and try | `../README.md` | 80 | 19 |
| Save an inventory, query it with SQL | `../README.md` | 90 | 31 |
| Go further | `../README.md` | 95 | 35 |

#### `docs/README.md`

379 source words · 355 prose · keep 140 · drop 215.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `README.md` | 140 | 215 |

#### `docs/all-versions.md`

814 source words · 771 prose · keep 387 · drop 384.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `all-versions.md` (300) + `format/key-order.md` (59) + `measurements/provider-runs.md` (28) | 387 | 384 |

#### `docs/commands/swath-completion.md`

163 source words · 118 prose · keep 90 · drop 28.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath-completion.md` | 12 | 0 |
| Synopsis | `commands/swath-completion.md` | 0 | 0 |
| Description | `commands/swath-completion.md` | 55 | 24 |
| Examples | `commands/swath-completion.md` | 13 | 4 |
| Exit status | `commands/swath-completion.md` | 9 | 0 |
| See also | `commands/swath-completion.md` | 1 | 0 |

#### `docs/commands/swath-du.md`

2,988 source words · 2,784 prose · keep 2,345 · drop 439.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath-du.md` | 20 | 8 |
| Synopsis | `commands/swath-du.md` | 0 | 0 |
| Description | `commands/swath-du.md` | 40 | 21 |
| The view | `totals.md` | 25 | 61 |
| Totals from a saved dataset | `guide/total-a-listing.md` | 14 | 11 |
| Options | `commands/swath-du.md` | 13 | 6 |
| Totals | `commands/swath-du.md` | 385 | 59 |
| Output | `commands/swath-du.md` | 36 | 5 |
| Filters | `commands/swath-du.md` | 297 | 26 |
| Object stores | `commands/swath-du.md` | 160 | 11 |
| S3 | `commands/swath-du.md` | 275 | 29 |
| GCS | `commands/swath-du.md` | 24 | 3 |
| Azure Blob | `commands/swath-du.md` | 248 | 27 |
| Local | `commands/swath-du.md` | 64 | 4 |
| Performance | `commands/swath-du.md` | 96 | 5 |
| Limits | `commands/swath-du.md` | 187 | 15 |
| Reporting | `commands/swath-du.md` | 401 | 49 |
| Examples | `commands/swath-du.md` | 30 | 41 |
| Exit status | `commands/swath-du.md` | 22 | 55 |
| Environment | `commands/swath-du.md` | 3 | 1 |
| See also | `commands/swath-du.md` | 5 | 2 |

#### `docs/commands/swath-list.md`

3,750 source words · 3,500 prose · keep 2,793 · drop 707.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath-list.md` | 18 | 0 |
| Synopsis | `commands/swath-list.md` | 0 | 0 |
| Description | `commands/swath-list.md` | 110 | 358 |
| Options | `commands/swath-list.md` | 0 | 0 |
| Output | `commands/swath-list.md` | 384 | 29 |
| Filters | `commands/swath-list.md` | 297 | 26 |
| Object stores | `commands/swath-list.md` | 160 | 11 |
| S3 | `commands/swath-list.md` | 275 | 29 |
| GCS | `commands/swath-list.md` | 24 | 3 |
| Azure Blob | `commands/swath-list.md` | 248 | 27 |
| Local | `commands/swath-list.md` | 64 | 4 |
| Performance | `commands/swath-list.md` | 448 | 32 |
| Limits | `commands/swath-list.md` | 259 | 22 |
| Reporting | `commands/swath-list.md` | 401 | 49 |
| Examples | `commands/swath-list.md` | 35 | 19 |
| Exit status | `commands/swath-list.md` | 16 | 55 |
| Environment | `commands/swath-list.md` | 6 | 5 |
| Files | `commands/swath-list.md` | 40 | 32 |
| See also | `commands/swath-list.md` | 8 | 6 |

#### `docs/commands/swath-resume.md`

2,122 source words · 1,904 prose · keep 1,514 · drop 390.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath-resume.md` | 13 | 0 |
| Synopsis | `commands/swath-resume.md` | 0 | 0 |
| Description | `resume-and-refresh.md` | 85 | 159 |
| Options | `commands/swath-resume.md` | 0 | 0 |
| Output | `commands/swath-resume.md` | 115 | 16 |
| Object stores | `commands/swath-resume.md` | 77 | 6 |
| S3 | `commands/swath-resume.md` | 58 | 7 |
| GCS | `commands/swath-resume.md` | 15 | 1 |
| Azure Blob | `commands/swath-resume.md` | 36 | 4 |
| Performance | `commands/swath-resume.md` | 380 | 39 |
| Limits | `commands/swath-resume.md` | 264 | 23 |
| Reporting | `commands/swath-resume.md` | 401 | 49 |
| Examples | `commands/swath-resume.md` | 27 | 25 |
| Exit status | `commands/swath-resume.md` | 15 | 49 |
| Environment | `commands/swath-resume.md` | 8 | 2 |
| Files | `commands/swath-resume.md` | 13 | 7 |
| See also | `commands/swath-resume.md` | 7 | 3 |

#### `docs/commands/swath-show.md`

953 source words · 706 prose · keep 231 · drop 475.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath-show.md` | 14 | 1 |
| Synopsis | `commands/swath-show.md` | 0 | 0 |
| Description | `commands/swath-show.md` | 118 | 405 |
| Options | `commands/swath-show.md` | 32 | 0 |
| Examples | `commands/swath-show.md` | 26 | 27 |
| Exit status | `commands/swath-show.md` | 23 | 31 |
| Files | `commands/swath-show.md` | 12 | 6 |
| See also | `commands/swath-show.md` | 6 | 5 |

#### `docs/commands/swath.md`

1,933 source words · 1,362 prose · keep 678 · drop 684.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `commands/swath.md` | 19 | 2 |
| Synopsis | `commands/swath.md` | 0 | 0 |
| Description | `commands/swath.md` | 36 | 17 |
| SOURCE | `sources/README.md` | 25 | 23 |
| Command line | `commands/swath.md` | 210 | 129 |
| Sizes and durations | `commands/swath.md` | 70 | 40 |
| stdout and stderr | `commands/swath.md` | 180 | 411 |
| Options | `commands/swath.md` | 98 | 38 |
| Examples | `commands/swath.md` | 14 | 16 |
| Exit status | `reference/exit-codes.md` | 8 | 2 |
| Environment | `commands/swath.md` | 9 | 0 |
| See also | `commands/swath.md` | 9 | 6 |

#### `docs/dataset.md`

5,683 source words · 3,272 prose · keep 2,658 · drop 614.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `dataset.md` | 44 | 16 |
| What is in a dataset | `format/manifest.md` | 330 | 124 |
| The `swath` extension | `format/swath-metadata.md` | 185 | 24 |
| Schema registry | `format/schemas.md` (890) + `concepts/sizes.md` (25) | 915 | 112 |
| Keys and order | `format/key-order.md` | 392 | 150 |
| A dataset in a bucket | `format/manifest.md` | 185 | 41 |
| The cut file | `reference/cut-file.md` | 170 | 104 |
| What stays stable across versions | `dataset.md` | 82 | 11 |
| Reference: the Swath dataset profile | `dataset.md` | 355 | 32 |

#### `docs/filters.md`

1,430 source words · 1,038 prose · keep 654 · drop 384.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `filters.md` | 50 | 10 |
| Globs | `filters.md` | 130 | 184 |
| Regular expressions | `reference/filter-rules.md` | 65 | 15 |
| Sizes, times and storage classes | `filters.md` | 110 | 66 |
| What narrows the listing | `reference/filter-rules.md` | 239 | 67 |
| Filtered datasets | `format/swath-metadata.md` | 60 | 42 |

#### `docs/first-inventory.md`

1,031 source words · 724 prose · keep 354 · drop 370.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `first-inventory.md` | 40 | 14 |
| 1. Find where the space went | `totals.md` | 70 | 153 |
| 2. List every entry | `output.md` | 35 | 50 |
| 3. Save an inventory | `first-inventory.md` | 95 | 97 |
| 4. Look at what you saved | `first-inventory.md` | 69 | 14 |
| 5. Total the saved inventory | `guide/total-a-listing.md` | 25 | 16 |
| Next | `first-inventory.md` | 20 | 26 |

#### `docs/install.md`

1,885 source words · 1,356 prose · keep 915 · drop 441.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `install.md` | 42 | 20 |
| Homebrew | `install.md` | 56 | 91 |
| Install a release | `install.md` | 63 | 56 |
| Linux | `install.md` | 43 | 27 |
| macOS | `install.md` | 53 | 49 |
| Windows | `install.md` | 64 | 45 |
| Verify the download | `guide/verify-a-download.md` | 100 | 47 |
| Download | `guide/verify-a-download.md` | 23 | 3 |
| Checksum | `guide/verify-a-download.md` | 35 | 8 |
| Signature | `guide/verify-a-download.md` | 31 | 4 |
| Build attestation | `guide/verify-a-download.md` | 36 | 9 |
| Install the checked archive | `guide/verify-a-download.md` | 20 | 2 |
| Container images | `guide/run-the-container.md` | 124 | 14 |
| Build from source | `guide/build-from-source.md` | 160 | 32 |
| Platforms | `install.md` | 52 | 22 |
| Shell completion | `commands/swath-completion.md` | 13 | 12 |

#### `docs/library.md`

10,592 source words · 9,036 prose · keep 5,245 · drop 3,791.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `library.md` | 96 | 57 |
| Require the library | `go/open-a-source.md` | 41 | 18 |
| Open by address | `go/open-a-source.md` | 272 | 126 |
| Open, page, look up, close | `go/open-a-source.md` | 78 | 48 |
| Pages | `go/pages-and-lookups.md` | 232 | 113 |
| Lookups | `go/pages-and-lookups.md` | 72 | 20 |
| Walks | `go/walk-a-source.md` | 380 | 149 |
| Sum a walk as du does | `go/summarize-a-walk.md` | 169 | 61 |
| Draw the view as `swath du` does | `go/summarize-a-walk.md` | 112 | 66 |
| Evidence and errors | `go/pages-and-lookups.md` | 198 | 135 |
| Cloudflare R2 and other S3-compatible stores | `go/object-stores.md` | 165 | 145 |
| Azure Blob Storage | `go/object-stores.md` | 305 | 298 |
| Google Cloud Storage | `go/object-stores.md` | 164 | 138 |
| Vercel Blob | `go/object-stores.md` | 215 | 182 |
| A local directory | `go/local-directories.md` | 550 | 495 |
| Read the volume of an opened directory | `go/local-directories.md` | 81 | 14 |
| Read the stored name of an opened entry | `go/local-directories.md` | 98 | 16 |
| Refresh part of a saved listing | `go/refresh-a-prefix.md` (420) + `go/refresh-rules.md` (630) | 1050 | 980 |
| Prune a listing's snapshots | `go/refresh-rules.md` | 299 | 126 |
| Run the command line | `go/run-the-command.md` | 215 | 87 |
| Run a listing from Go | `go/write-a-listing.md` | 270 | 207 |
| A directory the program holds open | `go/write-a-listing.md` | 165 | 294 |
| Not in the library yet | `library.md` | 18 | 16 |

#### `docs/output.md`

2,372 source words · 1,434 prose · keep 919 · drop 515.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `output.md` | 37 | 7 |
| Choosing an output | `output.md` | 95 | 60 |
| Text rows | `reference/text-rows.md` | 180 | 89 |
| TSV | `reference/text-rows.md` | 58 | 17 |
| JSONL | `reference/text-rows.md` | 77 | 23 |
| The table | `reference/text-rows.md` | 86 | 71 |
| Reading text rows in DuckDB | `query.md` | 36 | 69 |
| du rows | `reference/du-rows.md` | 350 | 179 |

#### `docs/production.md`

1,880 source words · 1,521 prose · keep 924 · drop 597.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `production.md` | 35 | 17 |
| The nightly command | `production.md` | 210 | 91 |
| Writing to a bucket | `guide/write-to-a-bucket.md` | 42 | 27 |
| What it needs | `guide/write-to-a-bucket.md` | 108 | 64 |
| What appears in the bucket, and when | `format/manifest.md` | 85 | 107 |
| Interrupted, then resumed | `guide/write-to-a-bucket.md` | 110 | 98 |
| On a preemptible or Spot machine | `guide/write-to-a-bucket.md` | 145 | 64 |
| What is left behind | `guide/write-to-a-bucket.md` | 127 | 88 |
| Limits | `guide/write-to-a-bucket.md` | 62 | 41 |

#### `docs/query.md`

889 source words · 587 prose · keep 409 · drop 178.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `query.md` | 30 | 18 |
| Query an inventory with DuckDB | `query.md` | 152 | 91 |
| pandas and Spark | `guide/read-in-python-or-spark.md` | 54 | 8 |
| Check that an inventory is complete | `results.md` | 65 | 53 |
| Verify a dataset | `guide/verify-a-copy.md` | 108 | 8 |

#### `docs/reference/exit-codes.md`

1,864 source words · 624 prose · keep 449 · drop 175.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `reference/exit-codes.md` | 229 | 110 |
| What a supervisor does with each code | `reference/exit-codes.md` | 57 | 11 |
| The outcome of record | `reference/exit-codes.md` | 163 | 54 |

#### `docs/reference/log-events.md`

1,270 source words · 595 prose · keep 460 · drop 135.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `reference/log-events.md` | 460 | 135 |

#### `docs/reference/run-report.md`

4,698 source words · 3,460 prose · keep 1,825 · drop 1,635.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `reference/run-report.md` | 155 | 213 |
| Progress file | `reference/progress.md` | 90 | 22 |
| Run report | `reference/run-report.md` | 670 | 912 |
| Diagnostics | `reference/report-diagnostics.md` | 910 | 488 |

#### `docs/results.md`

763 source words · 683 prose · keep 465 · drop 218.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `results.md` | 18 | 2 |
| Scope | `results.md` | 85 | 33 |
| Sizes and hard links | `concepts/sizes.md` | 55 | 28 |
| Coverage and unreadable entries | `results.md` | 186 | 96 |
| Observation time | `results.md` | 70 | 27 |
| Live and saved results | `results.md` | 51 | 32 |

#### `docs/resume-and-refresh.md`

2,757 source words · 2,080 prose · keep 844 · drop 1,236.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `resume-and-refresh.md` | 31 | 16 |
| Resume an interrupted run | `resume-and-refresh.md` | 0 | 0 |
| A run that can be resumed | `resume-and-refresh.md` | 148 | 227 |
| Resume it | `resume-and-refresh.md` | 95 | 84 |
| What a resume keeps and lists again | `resume-and-refresh.md` | 122 | 179 |
| When a resume is refused | `troubleshooting.md` | 37 | 31 |
| A dataset in a bucket | `guide/write-to-a-bucket.md` | 24 | 25 |
| Start over with `--overwrite` | `guide/repeat-a-listing.md` | 132 | 156 |
| Refresh from the previous dataset | `guide/repeat-a-listing.md` | 255 | 518 |

#### `docs/running.md`

1,230 source words · 1,000 prose · keep 319 · drop 681.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `running.md` | 33 | 26 |
| The command | `running.md` | 100 | 103 |
| While it runs | `watch-a-run.md` | 52 | 110 |
| When it ends | `running.md` | 66 | 158 |
| Stop it and continue | `resume-and-refresh.md` | 30 | 91 |
| List it again | `guide/repeat-a-listing.md` | 22 | 92 |
| More | `running.md` | 16 | 101 |

#### `docs/size-a-run.md`

2,941 source words · 2,651 prose · keep 1,187 · drop 1,464.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `size-a-run.md` | 44 | 24 |
| What a bucket needs | `measurements/listing-runs.md` | 168 | 74 |
| Measure a prefix of your own | `size-a-run.md` | 78 | 16 |
| Disk sizing | `size-a-run.md` | 157 | 131 |
| Example: 200 million objects | `size-a-run.md` | 116 | 91 |
| Other cases | `size-a-run.md` | 121 | 195 |
| Workers | `guide/tune-a-run.md` | 122 | 300 |
| Memory | `guide/tune-a-run.md` | 100 | 269 |
| Disk | `size-a-run.md` | 85 | 197 |
| Encoders | `guide/tune-a-run.md` | 43 | 63 |
| Part size | `guide/tune-a-run.md` | 34 | 47 |
| Cost | `measurements/listing-runs.md` | 119 | 57 |

#### `docs/sources/README.md`

1,239 source words · 654 prose · keep 536 · drop 118.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/README.md` | 79 | 45 |
| What has run against the real service | `measurements/provider-runs.md` | 89 | 12 |
| Credentials on every object store | `reference/store-connections.md` | 131 | 30 |
| Endpoints and TLS | `reference/store-connections.md` | 143 | 19 |
| Object-store requests | `reference/store-connections.md` | 94 | 12 |

#### `docs/sources/azure.md`

1,245 source words · 1,133 prose · keep 665 · drop 468.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/azure.md` | 44 | 14 |
| The smallest command | `sources/azure.md` | 15 | 3 |
| Authentication and permissions | `sources/azure.md` | 238 | 153 |
| Options for this source | `sources/azure.md` | 98 | 80 |
| Writing a dataset to Azure Blob Storage | `sources/azure.md` | 169 | 112 |
| Limits and known differences | `sources/azure.md` | 101 | 106 |

#### `docs/sources/gcs.md`

390 source words · 344 prose · keep 265 · drop 79.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/gcs.md` | 22 | 3 |
| The smallest command | `sources/gcs.md` | 14 | 1 |
| Authentication and permissions | `sources/gcs.md` | 60 | 12 |
| Options for this source | `sources/gcs.md` | 47 | 27 |
| Writing a dataset to GCS | `sources/gcs.md` | 94 | 28 |
| Limits and known differences | `sources/gcs.md` | 28 | 8 |

#### `docs/sources/local.md`

1,323 source words · 1,162 prose · keep 574 · drop 588.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/local.md` | 48 | 16 |
| The smallest command | `sources/local.md` | 12 | 3 |
| Permissions | `sources/local.md` | 46 | 47 |
| Options for this source | `sources/local.md` | 193 | 170 |
| Writing a dataset | `sources/local.md` | 83 | 41 |
| Limits and known differences | `sources/local.md` | 192 | 311 |

#### `docs/sources/s3-compatible.md`

3,869 source words · 2,667 prose · keep 1,575 · drop 1,092.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/s3-compatible.md` | 71 | 26 |
| How these results are produced | `sources/s3-compatible.md` | 200 | 203 |
| Reading the tables | `sources/s3-compatible.md` | 103 | 96 |
| Hosted services and servers | `sources/s3-compatible.md` | 20 | 2 |
| Test emulators | `measurements/s3-emulators.md` | 0 | 0 |
| What the columns check | `reference/s3check.md` | 110 | 133 |
| The stores | `measurements/s3-servers.md` | 18 | 21 |
| AWS S3 | `measurements/s3-servers.md` | 48 | 15 |
| Cloudflare R2 | `measurements/s3-servers.md` | 205 | 141 |
| Tigris | `measurements/s3-servers.md` | 79 | 40 |
| MinIO | `measurements/s3-servers.md` | 91 | 52 |
| SILO | `measurements/s3-servers.md` | 24 | 13 |
| Ceph RGW | `measurements/s3-servers.md` | 129 | 77 |
| SeaweedFS | `measurements/s3-servers.md` | 108 | 67 |
| versitygw | `measurements/s3-servers.md` | 74 | 55 |
| Garage | `measurements/s3-servers.md` | 37 | 14 |
| LocalStack | `measurements/s3-emulators.md` | 109 | 22 |
| moto | `measurements/s3-emulators.md` | 39 | 8 |
| s3proxy | `measurements/s3-emulators.md` | 39 | 9 |
| What the stores document | `measurements/s3-servers.md` | 26 | 69 |
| Corrections and retests | `sources/s3-compatible.md` | 45 | 29 |

#### `docs/sources/s3.md`

2,240 source words · 2,038 prose · keep 1,097 · drop 941.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/s3.md` | 26 | 7 |
| The smallest command | `sources/s3.md` | 14 | 4 |
| Authentication and permissions | `sources/s3.md` | 176 | 127 |
| Options for this source | `sources/s3.md` | 128 | 143 |
| S3-compatible stores | `sources/s3-endpoints.md` | 90 | 153 |
| Cloudflare R2 | `sources/s3-endpoints.md` | 179 | 150 |
| Backblaze B2 | `sources/s3-endpoints.md` | 67 | 10 |
| MinIO | `sources/s3-endpoints.md` | 52 | 10 |
| Other stores | `sources/s3-endpoints.md` | 76 | 50 |
| Check a store before you rely on it | `sources/s3-endpoints.md` | 110 | 49 |
| Writing a dataset to S3 | `sources/s3.md` | 141 | 196 |
| Limits and known differences | `sources/s3.md` | 38 | 42 |

#### `docs/sources/s3check.md`

5,575 source words · 4,318 prose · keep 3,141 · drop 1,177.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/s3check.md` | 51 | 17 |
| Why listing answers matter | `sources/s3check.md` | 45 | 44 |
| Run it in five minutes | `sources/s3check.md` | 0 | 0 |
| Get the binary | `sources/s3check.md` | 34 | 22 |
| Make two scratch buckets | `sources/s3check.md` | 53 | 18 |
| Permissions | `sources/s3check.md` | 47 | 22 |
| Credentials, region and TLS | `sources/s3check.md` | 63 | 38 |
| Run | `sources/s3check.md` (124) + `reference/s3check.md` (40) | 164 | 124 |
| What it does to the buckets | `sources/s3check.md` | 175 | 133 |
| Read the output | `reference/s3check.md` | 0 | 0 |
| Verdicts and severities | `reference/s3check.md` | 123 | 114 |
| Exit status | `reference/s3check.md` | 86 | 96 |
| The receipt and the report | `reference/s3check.md` | 111 | 200 |
| The checks | `reference/s3check.md` | 1788 | 4 |
| Run it in CI | `guide/automate-s3check.md` | 275 | 147 |
| What a pass means | `sources/s3-compatible.md` | 53 | 79 |
| Dispute a finding | `sources/s3check.md` | 42 | 93 |
| Send results or a correction | `sources/s3-compatible.md` | 31 | 26 |

#### `docs/sources/vercel.md`

1,071 source words · 1,026 prose · keep 531 · drop 495.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/vercel.md` | 41 | 14 |
| Start here | `sources/vercel.md` | 67 | 33 |
| How it lists | `sources/vercel.md` | 97 | 95 |
| Dataset and metadata | `format/swath-metadata.md` | 79 | 74 |
| Resume | `sources/vercel.md` | 77 | 56 |
| In the Go library | `go/object-stores.md` | 50 | 83 |
| Limits and known differences | `sources/vercel.md` | 120 | 140 |

#### `docs/sources.md`

51 source words · 43 prose · keep 29 · drop 14.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `sources/README.md` | 29 | 14 |

#### `docs/start-here.md`

353 source words · 265 prose · keep 153 · drop 112.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `start-here.md` | 29 | 19 |
| Pick a job | `start-here.md` | 14 | 7 |
| When Swath fits | `start-here.md` | 110 | 86 |

#### `docs/style.md`

1,302 source words · 1,034 prose · keep 954 · drop 80.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `style.md` | 16 | 1 |
| Names and voice | `style.md` | 192 | 10 |
| Core terms | `style.md` | 0 | 0 |
| Object, key, and prefix | `style.md` | 121 | 6 |
| Local trees: entry, file, and directory | `style.md` | 190 | 5 |
| Live listing, result, and snapshot | `style.md` | 50 | 16 |
| Swath dataset and SeekParquet dataset | `style.md` | 135 | 6 |
| Supported and experimental | `style.md` | 72 | 5 |
| Evidence and performance claims | `style.md` | 80 | 2 |
| Information ownership | `style.md` | 26 | 8 |
| Editing discipline | `style.md` | 72 | 21 |

#### `docs/totals.md`

3,574 source words · 2,889 prose · keep 1,181 · drop 1,708.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `totals.md` | 68 | 38 |
| The view | `totals.md` | 200 | 309 |
| Totals per prefix | `totals.md` | 121 | 326 |
| How sizes are counted | `concepts/sizes.md` | 0 | 0 |
| Apparent and allocated bytes | `concepts/sizes.md` | 317 | 348 |
| Hard links | `concepts/sizes.md` | 172 | 139 |
| Entries that could not be read | `results.md` | 34 | 170 |
| Totals from a saved dataset | `guide/total-a-listing.md` | 269 | 378 |

#### `docs/troubleshooting.md`

5,052 source words · 3,018 prose · keep 1,829 · drop 1,189.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `troubleshooting.md` | 23 | 7 |
| Credentials could not be loaded | `troubleshooting.md` | 112 | 146 |
| Access denied | `troubleshooting.md` | 37 | 5 |
| The bucket or container does not exist | `troubleshooting.md` | 60 | 27 |
| The bucket is in another region | `troubleshooting.md` | 37 | 12 |
| Unknown flag | `troubleshooting.md` | 72 | 14 |
| The output directory is refused | `troubleshooting.md` | 145 | 225 |
| `-o` names a format Swath does not write | `troubleshooting.md` | 9 | 2 |
| The run was interrupted | `guide/troubleshoot-a-run.md` | 50 | 43 |
| The resume is refused | `troubleshooting.md` | 14 | 2 |
| The listing stopped with `protocol`, `omitted_keys` or `folder_limit` | `guide/troubleshoot-a-run.md` | 61 | 12 |
| A dataset in a bucket fails | `guide/troubleshoot-a-run.md` | 51 | 14 |
| The run stops as stuck (exit 75) | `guide/troubleshoot-a-run.md` | 75 | 48 |
| The run crawls under throttling | `guide/troubleshoot-a-run.md` | 27 | 10 |
| A warning repeats about failing requests | `guide/troubleshoot-a-run.md` | 40 | 15 |
| The endpoint cannot be reached | `guide/troubleshoot-a-run.md` | 78 | 47 |
| The disk filled (exit 74) | `guide/troubleshoot-a-run.md` | 109 | 150 |
| Memory is higher than `--sort-buffer` | `guide/troubleshoot-a-run.md` | 47 | 23 |
| `swath du` shows a size of `-` | `troubleshooting.md` | 42 | 28 |
| `swath du /` on macOS shows more than the disk holds | `troubleshooting.md` | 69 | 29 |
| Entries could not be read | `troubleshooting.md` | 109 | 94 |
| Known limits | `guide/known-limits.md` | 475 | 215 |
| Reporting a problem | `guide/report-a-problem.md` | 87 | 21 |

#### `docs/watch-a-run.md`

2,928 source words · 1,936 prose · keep 726 · drop 1,210.

| Old section or fragment | New owner(s) | Keep | Drop |
|---|---|---:|---:|
| Title and opening | `watch-a-run.md` | 39 | 29 |
| Is the run making progress | `watch-a-run.md` | 161 | 172 |
| The progress file | `reference/progress.md` | 39 | 25 |
| When the run ends | `watch-a-run.md` | 143 | 179 |
| Throttling | `guide/tune-a-run.md` | 91 | 160 |
| Short of memory or disk | `guide/tune-a-run.md` | 1 | 1 |
| Memory | `guide/tune-a-run.md` | 68 | 183 |
| Disk | `guide/tune-a-run.md` | 84 | 262 |
| Is the run stuck | `guide/troubleshoot-a-run.md` | 100 | 199 |
