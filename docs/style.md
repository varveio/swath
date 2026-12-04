# Documentation style and terminology

Write for the person who opened the page. What do they have, what are they trying to do,
and how will they know it worked? A first-time reader should be able to save and inspect
one listing using only the walkthrough. An operator arriving from stderr should recognize
the message and find a remedy. A reader implementing the dataset format needs every rule
that affects the rows their program returns.

## Page kinds

Choose one job per page. The manifest lists the leaves in navigation order, with a model
for each kind. A planned page enters discovery when its file lands. At integration, mark
it published so its removal fails the check. A model needs independent reader review.
[Manual pages](manual-pages.tsv)

Use the [package writer brief](ops/dev/manual-writer-brief.md) for fixture paths,
route aliases and requests to another owner.

| Kind | Normal prose target | Upper bound | Model under `docs/` |
| --- | --- | --- | --- |
| I · Index | 150–200 | 300 | `library.md` |
| T · Getting started | 450–600 | 1,200 | `first-inventory.md` |
| H · How-to | 300–600 | 1,200 | `totals.md` |
| C · Concept | 500 | 1,000 | `results.md` |
| P · Provider | 400–700 | 900 | `sources/vercel.md` |
| F · Format specification | One contract subject per leaf | 1,400 | `format/manifest.md` |
| R · Reference | 300–800 | 1,200 | `reference/progress.md` |
| G · Generated reference | One command or catalog | 120 per description and per option or check, including sub-bullets | `commands/swath-list.md` |
| M · Measurement | 300–700 | 1,000 | `measurements/listing-runs.md` |
| S · Troubleshooting | One symptom per entry | 150 per entry and 1,200 per page | `troubleshooting.md` |
| L · Known limits | 60 per entry | 150 per entry and 1,200 per page | `guide/known-limits.md` |

Count whitespace-delimited prose, including inline code and links. Leave out headings,
tables, fenced blocks, comments and list markers. An entry extends from its second-level
heading to the next one and includes its subsections. Review the rendered length of
tables, output and full option lists separately. Internals, package documentation,
historical evidence and this guide sit outside the public word budget.
Stop cutting once the page meets its kind limit and does its job. A normal target is a
planning estimate. Do not meet a limit by moving sentences into tables or overlong bullets.

## Page shapes

- **Index.** Give each job a one-line link whose text names the destination. Stop once
  readers can choose their path.
- **Getting started.** Follow one fixture from installation to one answer. Use at most
  eight numbered actions, then *Check it worked* and *Next*.
- **How-to.** Use an imperative title. State the outcome, then *Before you begin* if
  installation, platform or filesystem requirements apply. Write steps as second-level headings numbered from one. End with
  *Check it worked* and *Next*. Explain consequential options in their step. Use the check
  to interpret the result the reader just saw. Keep branches the reader's platform or provider requires.
- **Concept.** Name the idea and explain why it matters. Follow *How it works* with
  *Example*, *What it does not do* and *Related*. Put verdicts, field meanings and
  observation times under *How it works*. Use one case. Describe limits that apply even
  after success. Link to the procedure.
- **Provider.** Give the address and smallest useful invocation. Cover authentication
  and permissions, source-specific choices, output credentials and destinations,
  limitations and a dated qualification.
- **Format specification.** Begin with applicability and identification. Preserve required
  and optional fields, validation, compatibility, normative tables, pinned upstream
  revision and counterexamples. Identify the owner of each requirement and any stricter
  reader check. Explain which rows a manifest selects. Test shortcuts against an empty
  listing, a sliced snapshot and an unlisted bucket part. Put Go calls with the Go task.
  Every requirement must survive a split.
- **Reference.** Identify the lookup and its stability or version. Group its fields or
  operations, explain how to interpret a value, and give a small example. For a counter,
  give its scope, unit and exceptions. Run the displayed projection and compare its output.
- **Generated reference.** Keep the synopsis, description, complete grouped entries,
  examples and cross-references. Edit an option's short effect and longer constraint in
  its definition. Compare shorter help against the old text and refusal tests. Keep every
  protected operand, condition, exception, timing and exit status. Regenerate each command
  sharing the option. Keep installed help meaningful offline and preserve option anchors.
- **Measurement.** Name the question, identify the run, give its result, limitations and
  evidence. Check each table row against the run that produced it.
- **Troubleshooting.** Use the symptom as the heading, quote the exact message, give
  its exit status, cause and remedy, then one check that proves recovery. Name the command
  that accepts the option and distinguish quiet stderr from ordinary stderr.
- **Known limits.** Use the condition as the heading. Give the observed impact and workaround.
  Name any evidence gap and link the owner and dated observation.

Review a split when a page has two independent goals, repeats another owner's rule or
has more than eight second-level headings (exclude *Next* in getting started). Move more
than three sentences of how-to rationale to the concept owner. Several caveats in one
step warrant another look at the normal case. Consider a simpler interface if the reader
needs several paragraphs to understand one surprising behavior.

## Consequences and examples

Put the consequence directly before the command. Name the scope, the requests and their
payer, what gets written, replaced or deleted, and who will see the result. Swath reads
source listing metadata. Saving an inventory writes a destination. The S3 checker plants
and deletes objects in its scratch buckets. Include each consequence where it affects a decision.

Address the reader as “you”. Start steps with a verb and name the actor. Aim for short
paragraphs of up to three sentences. Review sentences longer than 30 words. A link ends
a sentence. Give a standalone reference link a verb. In *Next*, name the reader’s next
action in the link. Keep a caveat beside the action it changes.

Show the smallest command that achieves the goal and the shortest output that proves
it, normally ten lines or fewer. Use the same names across related tasks and give each
page its own starting state. Preserve warnings, headers, ordering, row values and the
coverage verdict. For a terminal example give its dimensions and check a pipe separately.
Use a projection for the fields the reader needs. Compare terminal rows with their exact spacing and column order. If a pipeline selects a
column by number, name its header. Identify the values that vary by machine or run.

## Swath terms

### Names and voice

- Write **Swath**, capitalized, when the text means the tool or the project: "Swath lists a
  bucket in parallel", "Swath's measurements", "Swath 0.5.0", a heading that names the tool.
  Write `swath`, lowercase and in code font, when the prose names the command, the binary,
  the Go module or a key such as the manifest's `swath` extension: "run `swath du`", "the
  `swath` binary". This is how Git and `git` are written.
- Leave the name as it stands wherever it is not prose: inside code spans and code fences,
  link targets, paths, URLs and attributes a program reads. Program output, quoted error
  messages and log lines keep exactly what the program prints.
- Use code formatting only for literal executables, commands, flags, paths, package names,
  and artifact identifiers: `swath`, `swath list`, `--sort`, and
  `ghcr.io/varveio/swath`.
- Use US English in first-party documentation: `behavior`, `color`, `analyze`.
- Prefer direct verbs—list, write, resume, query, sort, inspect—over abstract nouns such
  as surface, disposition, or seam in user-facing pages.
- State the action and consequence before implementation rationale.

Contributor specifications can use exact internal terminology when the term has a defined
contract. User guides should introduce an internal term only when the user must recognize
it in a command, file, report, or error message.

### Object, key, and prefix

Use **object** for an S3 object and **key** for its byte-exact name. Do not use **file** as
a synonym in technical claims. A broad introduction may say “objects—the files stored in
the bucket” once.

Use **prefix** for a key prefix. Directory or folder language is acceptable only when
describing a user interface or a dataset's physical output directory, with two exceptions.
**Folder** names a key prefix ending in `/` where a listing groups keys by `/`: the **folder
walk** (S3 `--s3-listing tree`, Vercel Blob), which "lists folder by folder". An Azure
hierarchical namespace has real **directories**, and is listed "directory by directory". The
other listing is "by key ranges"; "range engine" and "tree" are names for the internals pages
and the flag's value, not for user pages.

### Local trees: entry, file, and directory

In product copy the category is **filesystems** ("local and mounted filesystems") and one instance is **a
directory**; do not write "local tree" there. Name the sources in one place, the sources page, rather than
in headlines, cards, descriptions or the social card.

A local directory tree is not an object store, and its words are its own. Its rows are
**entries**: **files** (every kind that is not a directory: regular files, symbolic links,
devices) and **directories**. Do not call a local entry an object in prose or on the
terminal. Machine-readable names (report fields, TSV columns, JSON members) stay the same
for every source so one script reads them all: there `objects` counts a local tree's files and
never a directory, and a field that means rows, directories included, says `rows` (`rows_emitted`;
`progress.json`'s `rows_fetched`). Directory lengths do not contribute apparent file bytes. Directory blocks
contribute to on-disk totals unless a size or time filter applies.

On the terminal a rate takes the rows' noun (`entries/s` for a local tree, `keys/s` for a store,
`rows/s` with `--all-versions`), what Swath writes is a **part** (Parquet) or a **file** (a `.tsv` or
`.jsonl` output), and sizes are binary (`KiB`, `MiB`), as in the tables.

### Live listing, result, and snapshot

Swath performs a **live listing** and publishes a **listing result** or **inventory**.

Do not call the result a point-in-time snapshot. Use this standard qualification when
consistency matters:

> Swath publishes the result of a live listing. On a changing source, the rows reflect
> observations over the listing interval.

The initial dataset commits through `manifest.json`. When a local dataset has a `CURRENT`
pointer, it selects a particular dataset snapshot (a file-format object, not a point-in-time
view of the source). Check the selected manifest’s coverage
before using its totals. A committed listing can be partial or complete for a filtered scope.

### Swath dataset and SeekParquet dataset

- **Swath dataset** is the product term: a committed SeekParquet dataset that carries one of
  Swath's registered schema ids and a valid `extensions.swath`. Use it in product
  documentation, CLI output and downstream integrations. On first use in a beginner or
  workflow page, define it:

  > A Swath dataset is a directory of sorted Parquet parts and a `manifest.json` that
  > commits them, in the SeekParquet format, with one of Swath's registered schema ids
  > and valid Swath metadata ([the Swath dataset profile](dataset.md)).

- **SeekParquet dataset** is the format term: any dataset that satisfies the SeekParquet
  sorted-key format, whoever wrote it. Use it when the format itself matters:
  interoperability, generic readers, conformance and diagnostics.
- **Swath dataset profile** is Swath's contract on top of the format: its schema ids, the
  `extensions.swath` metadata and what it records.
  [`docs/dataset.md`](dataset.md) owns it.
- **Parquet part** is one Parquet file the manifest lists.

### Supported and experimental

Use these labels consistently:

- **Supported:** expected to work within the documented scope and covered by the normal
  compatibility gates.
- **Experimental:** implemented but not covered to the same stability or conformance
  level; behavior may change.
- **Diagnostic:** intended for controlled measurement or investigation, not ordinary
  configuration.
- **Planned:** not implemented. Planned controls must not be presented as selectable
  current behavior.

Name the release when the support differs between releases, and leave each source's exact
limits to its page under `docs/sources/`.

## Evidence and performance claims

For a measured result record the version and commit, UTC date, bucket or fixture, client
machine and region, storage region and credential mode. Include the sanitized command,
workers, output and sort mode, clock, row and request counts, bytes, and report or trace.
Copy the numbers, units, dates and qualifications together. Give the byte basis, when
the clock started and stopped, and the concurrency reached. Keep last-page time, drain
and publication beside the table. When selecting one run, identify it and give the other
timings and any recorded difference in host load. Check later records before calling a
run unique. Name missing inputs and unqualified cases. Verify defaults and estimate
formulas against the implementation. Date a regional tariff from its own record and name
the request class.

Label an observed number as an observation, not a portable limit or promise.
Tie a rate to the run that reached it. Distinguish listing time from wall time and
publication. Label calculations and extrapolations. An empirical change needs new
dated evidence for that combination of provider, build and mode. Keep the old observation
addressable. A replay or a fake can demonstrate a command, refusal or cleanup procedure.
For a prefix example, compare the complete saved key set with the fake’s expected keys.
Check provider refusals on both `swath list` and `swath diag list`. Qualify a real service
with evidence from that service.

## Information ownership

Give each detailed fact one owner. Elsewhere give the immediate consequence and link to
the owner. Use the [topic ownership matrix](ops/dev/manual-rework-plan.md#who-owns-each-idea)
when splitting an existing page. Keep version history with the rule that changed. Use the
published title in navigation and command references. Link new readers directly to
published guidance.

| Reader's question | Owner |
| --- | --- |
| Does Swath fit my job, and which version can I install? | Root README for fit and release status, install guide for the binary, site channel record for the offered version |
| What did my first listing cover? | First inventory for the procedure, results for scope, exclusions, filters and observation time, format metadata for the wire fields |
| How do I interpret sizes and rows? | Totals for the view, sizes concept for allocation and hard links, output and filters for the task, row and matching references for scripting |
| Which source can I list? | Sources index for choosing, shared connection reference for common settings, each provider for permissions, destination and limits |
| How do I size, watch or recover a run? | Sizing, tuning, progress, resume and repeat guides for their respective decisions. Scheduling and remote writes own supervisor and destination procedures. |
| What does the CLI accept or report? | Installed help and generated command pages for option spelling, values and defaults. Exit codes, progress, run report and log events each have a reference owner. |
| What does a failure mean? | Troubleshooting for the message and remedy, known limits for the condition and workaround |
| How do I read or verify rows? | Query for initial-layout SQL, copy verification for digests, dataset profile and format leaves for selection, metadata, schemas and ordering |
| Where does a program start? | Go index for routing, the exporting packages for exact method contracts, Varve's import guide for selection and retention after handoff |
| How does the engine work and what has run? | Internals for engine and provider contracts. Measurement leaves describe dated observations, backed by `internals/measurements.md` and `ops/dev/field-investigations.md`. |

## Editing discipline

- Put a successful copy-pasteable command before architecture, tuning, or benchmarks.
- Keep a decision-critical warning beside the action it affects.
- Remove stale rollout history, review narration, and rejected alternatives from current
  guides; preserve durable rationale in an ADR, issue, or dated investigation.
- Avoid repeated declarations that a page is exact, canonical, authoritative, honest, or
  deliberate. Demonstrate rigor with clear ownership, tests, evidence, and current links.
- Prefer one short caveat over several overlapping qualifications.
- When a concept needs several paragraphs merely to explain a surprising CLI behavior,
  consider changing the interface before adding more prose.

## Checks

The fast docs tests check relative links, anchors, page budgets and required sections.
The site check compares the actual HTML pages with the manifest. Old budget exceptions
carry their measured counts. Lower the count as a page shrinks and remove the exception
as soon as it meets the limit. Preserve old headings or their explicit aliases. During
migration, keep material awaiting its owner under a final “To move” heading naming the
destination path. Keep the old bookmark on the passage it names, including parked
passages. Leave a pointer when the definition moves. Consult the fragment ledger before
linking to a sibling. Clear all parked sections by cutover.

The docs tier runs the built command against the displayed source. Mark new fences and
put cases in the fixture named for the page. Use the media tree for local examples and a
sibling directory for the result. Connect each separate output fence to its producer.
The [example fixture conventions](examples/testdata/README.md) give the marker, streams,
evidence and execution tiers. Leave schema tables and navigation pages free of artificial
examples. Check their registry rows and links directly.

Declare the runtime and the job that supplies it. Retire the old fingerprint. Say what
the check executes and which output it compares. Retain generated markers and their
owning tests. Review the diff when regenerating. Compare the old and new pages for each
diagnostic, recovery command, caveat and tracking issue. Account for each at its owner
or its named destination.
Read a page once as its intended reader before accepting a shorter version. A preserved
contract row, a working bookmark and an observable result each need their own check.
