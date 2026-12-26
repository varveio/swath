# Range engine (`internal/source/keyrange`)

The range model, seed, owner split, safe pivots, guards, demand, the probes, retry-and-requeue and their
counters, shared by the providers whose listing returns keys in unsigned byte order and can start after any
key (`Capabilities.RangeEngine()`). `Engine[P]` implements `source.Provider[Range, P]`; a provider supplies:
- a page fetch, `Fetch[P]`: one request (`Query`: prefix, delimiter, `After`, `Through`/`Bounded`, token,
  page size, `Probe` for requests whose objects are not emitted) to one `Page[P]` (rows in listing order,
  common prefixes, truncated, token). A continuation request repeats every field of its chain's first
  request and adds the token; the provider maps them onto its wire (S3 sends start-after on the first
  request only);
- a `Description[P]`:
  - *bound inclusivity:* the engine's ranges are `(lo, hi]`. `After` means keys strictly above it; a
    provider whose start bound is inclusive sends it as is and sets `StartInclusive`, and the engine drops
    a key equal to `After` from the first page of a request chain, and with a delimiter every common prefix
    at or below `After`: GCS returns `a/` for `startOffset` `a/` or `a/b`, S3's `start-after` returns
    neither (both measured on the live services; `TestInclusiveBoundDropsCoveredPrefixes`). `Through` is the inclusive end; a
    provider may ignore it (the engine trims) or bound the request with `ExclusiveEnd(Through, accept)`,
    the immediate successor (`Through` + NUL), when its own predicate accepts that string (a service may
    refuse NUL, or 1,025 bytes); otherwise it sends no end bound and the engine trims;
  - *bound admissibility:* the engine needs only valid UTF-8 bounds (it compares bytes); which strings a
    provider accepts as a start bound is its `AcceptBound` predicate, by default the pivot alphabet
    (`Safe`: valid UTF-8 without C0, DEL, C1, `%`, surrogates or non-characters). S3 declares `SafeKey`
    (`s3.AcceptBound`): the pivot alphabet plus `%`. `%` is out of the alphabet because an SDK that decodes a
    verbatim-echo endpoint's `StartAfter` crashes on it (I12); this client percent-encodes the query and parses
    no echo, so a real key holding `%` (a cursor, a folder) is a usable `start-after`. Under `Safe` a bucket
    whose every key holds `%` (URL-encoded names) had no usable cursor and listed on one worker: 107.9 s
    against 8.6 s on 2M keys at 50 ms ([measurements](measurements.md#red-team-fixes-2026-11-07)).
    Synthesized scalars always come from the pivot alphabet: a pivot is a prefix copied from one of its input
    keys (cursor, bound or anchor), up to the scalar it changes or appends, plus safe scalars, so it never
    introduces a `%` its inputs do not hold at that position (`FuzzPropose` checks it). The
    predicate guards every bound the engine sends: pivots (guard clause `unsafe_pivot`), cursors
    (`unsafe_cursor`), seed and structure boundaries and a resume's start (K's longest accepted prefix);
  - `Requeue` (which failures are asked again after a backoff instead of failing the run, for as long as
    the run lives; a library walk, which has no watchdog, sets `Policy.FailExhausted` and fails instead), `InvalidPage`
    (the error contract breaks wrap), `Size` (a row's bytes) and the provider's own `Counters`, reported
    after the engine's.

The engine's options are the scope prefix, `Sequential`, `Seed`, `Prior` (set by `SeedFrom`, below), `Structure` (`StructureOff`, `StructureAuto`, `StructureOn`),
`Workers`, `MaxKeys`, `Resume` and `PageSize`, the nominal page size: the engine fallback
is 1,000 (S3/GCS); Azure's default is also 1,000 (the service allows 5,000; at 5,000 most of a small span's page was discarded, [measurements](measurements.md#azure-page-size-2026-11-10)). Data and seed requests ask for it,
and structure probes for no more. The
engine sorts and deduplicates each page's common prefixes (`prefixes_normalized`), so a provider need not.
A continuing structure probe (a provider may cut pages short) is a partial
sample whatever its length (its furthest folder is the pivot). Its tests (`internal/source/keyrange`) run on a fake listing
API over a sorted key slice (`keyrange/keyrangetest`, with the fixture and hostile keyspaces).

**Rules** (the generic contracts are in [contracts.md](contracts.md)): a range `(a, b]`
lists `a < k ≤ b`, and its right neighbor starts after `b` (the boundary belongs to the left); a synthesized
pivot is valid UTF-8, strictly between its bounds and adds no code point from the unsafe set (safe pivots);
synthesized pivots are at most 1,024 bytes. Row key limits belong to the bound schema
(`schema.ErrKeyTooLong`), not the engine; Azure permits longer names.

**Paging.** A range is `(lo, hi]`: `lo = ""` is ⊥, the open frontier has `hi = ⊤`. The first page starts
after `lo`, later pages follow the continuation token. Keys past `hi` are trimmed (`overfetch_keys`); a page
whose last key equals `hi` ends an ungrouped range without another request; a page that is not truncated
ends it. A truncated page without a token or a descending/repeated key is an error (group mode's repeated
keys are described below). Empty continuing pages follow their tokens under the bounded cycle and
progress checks in [contracts.md](contracts.md#execution-and-recovery).

**What is trusted, and the end check.** Swath takes a page that is not truncated as the end of its range.
On a provider whose requests carry an end bound (GCS's `endOffset`, Azure through its adapter) that is all
such a page says. S3 sends no end bound, so there a page that is not truncated says more: the scope holds no
key after the page's last key `L` (after the request's start, for an empty page). In a healthy run only ranges
above the scope's last key end that way, so any key or folder the run has listed past `L` proves the page
wrong. Some S3-compatible services answer a `start-after` inside a folder with such a page while keys
follow: MinIO, when more than about `max-keys` keys start with the folder's name followed by a byte below
`/` ([s3.md](../sources/s3-endpoints.md#s3-compatible-stores), [measurements.md](measurements.md#durable-spill);
`swath-s3check` checks it as `start-after-in-folder`).

The end check (`keyrange/endcheck.go`, `Description.Unbounded`, S3's current-object and versions listings) uses that. It
checks every chain that started after a key and ends on a page that is not truncated (a claim,
`end_check.claims`): a range's, before the range declares its end (its last fence); a resumed sequential
chain's; and a resumed seed's single first page. A chain from the scope's start follows the service's own
tokens and is not checked. A page that reaches its range's `hi`, or `--max-keys`, ends the listing whatever
follows and is not checked. Every page records its greatest key and common prefix (the witnesses: ranges,
overfetched keys, the seed, structure probes; never a synthesized pivot, a prior's cut or a resume key).

The check is against the scope as it stood when the run started: a key the provider says was modified after
that, less a minute for the clocks (`Description.Modified`, S3's `LastModified`), is young. A young key never
keeps a chain going, so writes at the scope's end while the run lists do not make a chain chase them
(`TestEndCheckWritesAtTheEndDoNotChase`). It still counts against a claim when nothing older does: a claim with
no witness from before the run, confirmed by its ladder, while the run has listed a young key past `L`, is
asked again as below; an answer that reaches that key settles the claim (it may have been true when it was
made), and a service that keeps ending the listing below it omits it (`end_check.young_witnesses`). Young keys
first never hide older ones: a ladder step, a witness check and the answer asked again each read on past them,
in pages, as far as 16 pages past the first (`youngPages`), for an older key (which proves the claim wrong) or the witness; a
witness with an older version or key under it is not young. The bound counts pages that hold an entry: an empty page
that continues is followed as on every path, under the token and progress checks of **Paging** above, since it holds
no write to chase. Past that bound nothing is settled, never
taking the claim as true nor its key as young: the first time on a range the chain lists on after the claim,
as when keys follow (`end_check.young_continued`; the young keys are real, and listing them reaches the older
key or the witness, if any), and a second time on the range (its split children, a seed's tiles and the
pieces of a tile cut around reused spans included, `TestEndCheckRanOutInherited`) the run stops, the end not
confirmed and no omission claimed (`end_check.unconfirmed`, under cause `omitted_keys`), so a writer is not
chased. A chain that cannot list on stops the first time: a resumed `--sequential --all-versions` chain, and a
versions range whose final page ends inside the versions of a key it has already emitted in part (a key with
more versions than a page), which listing on would list again (`TestEndCheckYoungOpenGroupStops`). The pages
the searches read past young keys are counted in `end_check.young_pages`, and the search that ran out in
`end_check.ran_out_ladder`, `end_check.ran_out_exists` or `end_check.ran_out_follows`; an answer asked again
that reaches a young witness settles the claim (`end_check.young_settled`) (`TestEndCheckYoungRowsHideOlder`,
`TestEndCheckYoungNewestVersion`, `TestEndCheckYoungPagesBeyondBound`, `TestEndCheckYoungBurstNotOmitted`,
`TestEndCheckYoungBurstRecurs`). Before, a run within a minute of the writes on MinIO exited 0 with 13,600 of
16,000 keys, every key too young to count; it now stops with `omitted_keys` (2026-11-29,
`TestEndCheckYoungKeysOmitted`, `TestEndCheckYoungKeyOnly`). The ordering this relies on is the run's own: the witness was listed again
before the claim was asked again.

- **A witness past `L`** proves the claim wrong, at no request.
- **No witness past `L`**: the claim is confirmed by a ladder (`end_check.ladders`). It is one round trip of
  requests with max-keys 1:
  - the folder of `L`, after `L`;
  - each folder above it up to the scope, after its child folder (the child's name and `0`, the byte after `/`);
  - the keys under that name and `0` itself.

  No ladder request starts after a key below a folder of its prefix, the shape that omits keys. On MinIO the
  ladder answered 30,393 claims under four scopes (`nara-1950-census`'s first 250,000 keys and the shapes
  bucket, 2026-11-25) without a wrong answer. A key it finds contradicts the claim (`end_check.ladder_found`).
  A confirmed claim is a floor: a later claim at or above it is confirmed at no request (`end_check.floor`),
  and a claim waits for a ladder in flight from at or below it rather than ask its own
  (`end_check.ladder_waits`). The ranges above the scope's last key end together, so one ladder usually
  covers them all.
- **A claim contradicted** (`end_check.contradicted`) may be a write or a delete during the run, or a service
  whose listing lags, so the engine asks again, up to three times with the requeue backoff:
  - the witness, by a listing of its own prefix with no `start-after` (the shape those services answer whole):
    gone (deleted: while a key of any age lies under it, it is there), the claim goes to a ladder, which finds another witness,
    confirms it, or runs out among young keys and settles nothing (`end_check.raced_gone`). A claim it confirms ends: a key modified since the run started that
    the run listed past `L` is not asked about there, as it is for a claim with no witness from before the run
    recorded at all. The greatest witness is never lowered, so a deleted one never stands for a claim. A witness
    found gone spends one of the three tries, and one found gone at the last is replaced and checked once more,
    so the omission may come after fewer than three requests asked again, never after more
    (`TestEndCheckWitnessGoneAfterLastAsk`). A replacement found gone too means keys are deleted at the scope's
    end as fast as they are asked about: they are not chased, and the chain goes on after `L` as when keys follow
    (`end_check.raced_gone_followed`, `TestEndCheckWitnessesKeepVanishing`);
  - the claim, by `start-after=L` (after `L`'s longest accepted prefix, keys up to `L` dropped, when the
    provider refuses `L` as a bound; those pages must ascend and their tokens progress): keys after `L` now,
    the page is not final (`end_check.raced_new_keys`). Only keys from before the run, or a page of later keys
    that more follow, are an answer: a final page of keys written since the run started does not hold the
    witness, so the service still omits it (`end_check.new_writes`). The chain emits it, fences at `L` and goes on after
    `L` (from `L`'s longest accepted prefix, keys up to `L` dropped, when the provider refuses `L`: no start
    bound the end check sends is one the provider refuses) through its own page path, so each page is emitted
    and checked as it comes and none is buffered. A
    key at or below `L` on that chain is an invalid page; a chain after `L` that keeps listing nothing while
    asking again lists keys after it is an omission.

A witness that stays while `start-after=L` still ends the listing below it is an omission: the run fails
with cause `omitted_keys` (`source.ErrOmitted`, `end_check.omitted`), resumable, since the range never
declared its end. A resume lists it again and checks it the same way. The check knows a witness only by its
key: one deleted and written again between each check and each request asked again reads as one that outlived
them, and stops the run with `omitted_keys` though every answer was true.

**Cost.** On a correct service the check asks nothing again: only ladders, one round trip each, and in group
mode one request a claim that confirms its last key's versions. On AWS, at
1 and 64 workers (2026-11-25), it added 1 to 6 requests a run to listings of 2,180 to 62,557 keys
([measurements.md](measurements.md#the-end-check-of-s3-listings-2026-11-25);
`TestEndCheckHealthyStoresCostLittle` bounds it on the fixtures). On MinIO it turns the 107,651 listed keys
and exit 0 of `nara-1950-census`'s first 250,000 into exit 1, `omitted_keys`, at 1, 8 and 64 workers, with
and without the seed. Garage, SeaweedFS and versitygw list the shapes bucket whole.

No request the check sends starts after a bound the provider refuses: the re-ask, every restart and a ladder
step whose start is refused go after the bound's longest accepted prefix, the keys up to it dropped, under the
same ascending and token-progress guards, however many pages that takes.

In group mode (a versions listing, `--all-versions`) a page the service called final may have cut its last
key's versions, whether keys follow that key or not. When keys follow it after all the chain does not go on
after that key: its rows, on the page and held, are dropped and the chain goes on after the last complete key
before it, listing that key again whole (`regroup`, `end_check.relisted_rows`). When the claim stands, nothing
after the key contradicts it, so the key's versions are confirmed instead (`wholeGroup`,
`end_check.group_checks`): they are listed by the key's own prefix with no `start-after`, the shape those
services answer whole, as far as they go (a key that extends it ends them). The check rests on one premise: the
provider hands the engine a key's versions in one order, the same in every listing (S3 newest first), and an
early final page is a prefix of that listing, so the chain's versions of the key are a prefix of them in the
order the engine sees them, after any repair the provider makes, and a cut takes a tail. The chain's last version
of the key (on the page, held, or emitted while its group was open) is looked for by its identity
(`Description.GroupID`, S3's version id, delete markers' included), and a version after it is a cut
(`end_check.groups_cut`), answered as keys following the key. The identity must be unique among a key's versions
and stable across requests: the search takes the first version that carries it, at or before the chain's last,
so two versions listed together that share one can only make a false stop; an identity that an older version
took over after the chain's last was deleted could hide a cut. S3 reuses one: in a versioning-suspended bucket a
write to a key (an upload, or a delete's marker) replaces its `null` version with a new, newest one of the same id,
so where the chain's last version of the key was `null` and the key has others, the confirmation finds the new one
first and takes the versions after it for a cut: a false stop, as for that version deleted, never a hidden cut. A
version written since the chain listed the key comes before that one where the service lists versions in the
order they were written (S3), whatever time it carries, and a deleted version is not looked for, so neither is a cut; that version itself deleted cannot be told
from a cut and is answered as one (`end_check.group_anchor_gone`, `TestEndCheckLastKeyVersionsDeleted`). On
Backblaze B2 the premise holds for the order after Swath's repair, which sorts each page (B2's own pages put
delete markers first): a B2 page cut early in B2's wire order need not be a prefix after the repair, and such a
cut is not detected; B2 is not known to end listings early. The confirmation trusts the key's own listing: a service whose listing of
the key's prefix is itself short is not detected, and a key with more versions than a page is confirmed across
pages by the service's own markers (`key-marker` and `version-id-marker`), a request shape not measured on the
services that end listings early. On a correct service that is one request a claim where the key's versions fit a
page; the confirmation reads them from the first, so a key of more costs a request a page of them, each counted as
progress for the watchdog as far as the versions the chain listed (`end_check.group_requests`;
`TestEndCheckLastKeyVersionsWhole`, `TestVersionsLastKeyWhole`, `TestEndCheckLastKeyManyVersions`). Where
listing the key again would list again the chain's open group, emitted in part, the run fails with
`omitted_keys` (`end_check.cut_emitted`). A range goes on after a key at most four times in a row with nothing
emitted between, whatever key each time (two keys may take turns): then it stops with `omitted_keys`, naming the key
it would list again when the last early page cut one (`end_check.cut_again`, `TestEndCheckRestartsAlternate`). Only a key past `hi` ends a bounded range's versions without
the check: a page that ends on `hi` may have cut its versions too (`TestEndCheckGroupCutAtBound`). A resumed
sequential versions chain emits each page whole, so a contradicted or cut final page there fails the run with
`omitted_keys` (`end_check.cut_emitted`) rather than going on after a key it may have cut
(`TestEndCheckResumedSequentialVersions`, `TestEndCheckLastKeyVersionsCut`, `TestVersionsLastKeyCut`): list
such a run again rather than resume it. Three changes during the run end that way on a correct service, where a
range lists the key again and a group emitted in part or the sequential chain stops: the chain's last version
of the key deleted before the confirmation; on S3, that version the key's `null` one, replaced by a write to a
versioning-suspended bucket; and, on B2, which orders a key's versions by `LastModified`, a multipart upload begun
before that version and completed after the chain listed it.
On MinIO (2026-11-29) `--all-versions` of 16,000 keys and 16,480 entries listed 13,600 entries at 8 and 64
workers and 10,201 at page size 2, exit 0, before the check, and stops with `omitted_keys` with it; at one
worker and page size 1,000 it stays exact (`TestVersionsEarlyFinalPage`, `TestGroupsRegroup`). A journal
written before the check reuses its certificates on resume: ranges a build without it fenced after an
omitting page stay trusted (list such a dataset again rather than resume it).

**Root and seed.** The root is `(⊥, ⊤]`. With the seed (on by default in the command, `swath diag list --no-seed` turns it
off; never with `--sequential`) the root is a seed that emits no rows and tiles the scope at cut points
`(⊥,c1], …, (ck, ⊤]`, all real folders found by delimiter listings (`/`, the configured page size,
`Probe` set):
- *The first data page.* The first wave also carries the scope's first data page (no delimiter, from the
  start a first tile would use; `Options.SeedFirstPage`, which the command's policy sets with the seed). When it
  is not truncated the scope fits in one page: the seed emits it, the delimiter requests still in flight are
  canceled, and the seed stops there with no tile (`seed.stop.one_page`, `seed.first_page_keys`), one round
  trip in all, as `--no-seed`. A truncated page is discarded (`seed.first_page_discarded`, one
  request more), and the tiles start from the scope's start. `TestSeedFirstPageLargeFirstTile`
  checks that the first tile can split across the discarded page. Dated evidence:
  [seed measurements](measurements.md#red-team-fixes-2026-11-07).
- *Pagination.* The top level follows its continuation token up to 4 pages (`seed.pages`), so a top level
  with up to four pages of folders is tiled whole; past that it is `seed.truncated`. Four pages are already four
  times the most cuts a seed keeps. A chain whose last page held no folder (objects only) is not followed
  (`seed.flat_chains`; the level then stops as `seed.stop.flat` if it found no folder): each further page of
  a flat level is a round trip that finds no cut. The
  cost: a level with more than a page of objects before its first folder is not tiled past them, and the
  tiles split there as any range does.
- *Descent.* While a level holds fewer folders than `--workers`, the next level is listed under every one of
  them, all at once: one *wave* of independent requests, through the provider's client and admission like
  any request. Each folder's chain is paginated the same way, one wave per page. The descent stops
  (`seed.stop.<reason>`) when a level holds at least `--workers` folders (`wide`) or none (`leaf`), or at a
  budget: 4 levels below the top (`levels`; the single-root date layout
  `warehouse/events/year=Y/month=M/day=D/` needs four to reach its day folders), 64 requests (`requests`; a
  level is listed whole or not at all) or 6 round trips (`round_trips`; each wave is one request latency on the
  run's critical path before any range lists). An empty continuing page that `list` follows by its token is a
  request and, on its chain, a round trip: the seed charges each one before it is sent (a wave costs its
  longest chain), and when one would pass a budget the chain stops there, truncated, with that budget's stop
  reason; without that charge, a delimiter chain behind empty pages would run unbudgeted inside one seed page.
  A folder below the scope that the store denies (`access_denied`: a bucket policy can allow listing the bucket and
  deny one prefix) stays a cut, and its listing stops at the refusal (`seed.refused_folders`): the folders its
  earlier pages returned stay cuts and are descended, and the tiles list its keys under the scope's prefix. The
  providers give `access_denied` for a 403 whose code names no credential failure, a missing or unrecognized
  code included, so it can be a bad credential; the data pages send the same credential, and a refused one fails
  the run, so a tolerated refusal can cost cuts but never keys. Any other failure fails the run, as does the
  scope denied, unless the scope's first data page held it whole: the seed then emits that page and ignores its
  delimiter requests' errors (`TestSeedRefusedFolder`). On S3 the end check confirms the scope's end with
  requests under the folders of its last key, so a denied folder that holds that key still fails the run with
  `access_denied` rather than take the end on the store's word (`TestSeedRefusedFolderEndCheck`).
  A wave sends its requests concurrently, so the cost is the number of waves: 1 for a wide top
  level, 2 for a narrow one, 5 for the date layout.
- *Cuts.* Every folder found at every level is a cut (a descended folder stays one, and its children lie
  inside its tile), sorted, filtered by the provider's bound predicate (`seed.unsafe`) and evenly subsampled to
  at most `min(1000, 4 × workers)` (`seed.subsampled`). `seed.level.<n>.cuts` counts the folders found at each
  level, `seed.requests` and `seed.round_trips` what the seed spent, `seed.levels` how deep it went. They are
  published on every exit: a seed whose listing fails or is canceled counts `seed.stop.failed` and reports
  what it spent until then, which on a resume can be most of the run.
- *Sentinel.* When the top level was listed whole and its last page ends with a folder `pk`, the last tiles are
  `(…, prefixCeil(pk)], (prefixCeil(pk), ⊤]`, so the folder holding the end of the top level is bounded and
  not the open frontier (a page ending with an object declines it, `seed.sentinel_declined.*`). With the
  descent, a bucket whose mass sits under its last top-level folder is tiled inside that folder too.
- *A resumed scope.* After `Restart(K)` the seed tiles `(K, ⊤]` instead: every folder above `K` inside the scope
  is listed at the top, after `K`'s longest accepted prefix (each lists the siblings after `K`'s branch at its
  level, so a resume inside one day folder still tiles the rest of the month and year), and only cuts strictly
  above `K` are kept: a cut at or below `K` would list published keys again, and the drop of keys up to `K`
  covers only the first tile, `(K, c1]`. An inclusive-start provider returns the folder at or below the bound,
  which the engine drops (`bound_drops`). `seed.resumed` marks it and `resumed_ranges` counts the tiles.

**Warm start** (`--seed-from PATH`, `prior.go`; off by default). A previous listing is a cut-point set with a density
prior, so the engine can start from it instead of the seed: the root tiles the scope at the prior's cuts and lists
nothing itself, no delimiter request is sent (`seed.requests` 0, the `seed` feature off, `seed_from` on). The prior
(`source.Prior`, in `internal/source` so the pipeline fills it without importing a provider package; `source.Seeded` takes it) is source-neutral: ordered byte-exact cut keys, each with an optional count of the keys expected
in the interval it closes, and the scope they were taken under. Two sources fill it (`internal/inventory/prior.go`):
- *a committed dataset directory* (SeekParquet): its cut file (`cuts.txt`, written at its commit,
  [dataset.md](../reference/cut-file.md#the-cut-file)) when it is the dataset's own (`datasetCuts`: counted, ascending from
  the first part's first key, ending at the last key, each count positive and the counts summing to the manifest's
  rows) and its cuts pass the engine's checks (`Prior.Check`), read whole as a counted cut file and planned as one
  (`invocation.prior.cuts_file` `read`; one that is not is refused with a warning, `refused` and `cuts_refused`, and
  the page index read instead). Without it, the manifest's parts give exact bounds and row counts; the key
  column's page index (column index maxima and offset index row counts, 1,024-row pages; `parquetout.KeyPages`
  reads the footer and those two index sections, never a data page, through `seekparquet.InspectKeyPages`, which
  checks its footer and stamps first) gives cuts a thousand times finer. A run that orders its rows reads every
  part's page index as it goes, in key order (`Prior.Stream`, `inventory.pageStream`: one goroutine, at most two
  parts ahead of the plan, from the first part ending after a resume key; every key page a cut), for the plan
  below; the cuts offered up front (`invocation.prior.cuts`) are then 0. A dry run (`order.Count`, which takes no
  plan) is offered 4,096 cuts of about equal rows instead (four candidates per tile at the most tiles a run
  starts with), reading the index only of parts a cut falls in. Either way a part whose index cannot be read
  (another writer, a footer or stamp the module refuses) or does not match the manifest (its rows, its last key,
  its pages' keys ascending within the part) is cut at its own last key (`seed.from.index_failed`), and the
  dataset's last key closes the last cut;
- *a cut file*: one key per line, ascending bytewise without repeats, optionally a tab and the expected count;
  every line has a count or none does (uncounted cuts weigh one each). Its cuts are held for the run and
  merged into at most 1,000 tiles, so the file is bounded: more than 262,144 cuts or 16 MiB (counted while reading, so a
  pipe or a growing file is bounded too) is refused before listing pages (`ErrPrior`; `maxCutFileCuts`, `maxCutFileBytes`, about 30 MiB held at most). Thin a larger one,
  every nth line with its count the sum of the lines it replaces (`TestSeedFromCutFileBounded`).

Identity, checked before listing pages (exit 2, class `refused`, `ErrPrior`; Azure namespace
admission requests can precede this check): a dataset's manifest must name the
run's source kind and container (the bucket), and its scope must be the run's prefix exactly: a dataset of
`s3://b/logs/` does not seed `s3://b` nor `s3://b/logs/2026/` (a prefix mismatch is refused, not clipped).
The run's prefix is the one an `--include` narrowed it to ([what narrows the listing](../reference/filter-rules.md#what-narrows-the-listing)):
a dataset of `s3://b --include 'logs/**'` has scope `logs/`, and a cut file taken without the include
seeds it only if every cut carries `logs/`. The
manifest records no endpoint or region, so those are not checked: a dataset of another store's bucket of the same
name is accepted, which can make the run slower, never wrong. Azure's account URI is not compared
either: verify that the prior belongs to the same account yourself. A cut file records no scope: every cut must carry the
run's prefix. Either way the cuts must ascend, be valid UTF-8 and at most 1,024 bytes. The prior is not the output
directory; the sequential listing and sources off the range engine (the filesystem) refuse it.

*The plan* (`plan.go`). A run through the order stage with a counted prior (a dataset, or a cut file with
counts) does not tile the scope at once: `Planner`, which `order.Run` calls before `Root`, makes the root a plan
whose tiles the order stage admits one at a time as its [frontier window](ordering.md#the-frontier-window) lets
it. Each cut is checked as it is read (`source.CheckCut`, and ascending): one that fails, or a reader that fails,
fails the run (`seed.from.plan_errors`); the plan never ends early. A cut that repeats the previous key (a
version group across key pages) is merged into it (`seed.from.merged`), and a cut is used only once the next
greater key or the end shows it complete, across the reader's batches. Then the rules below, with two
differences: a tile holds `TilePages` pages (32, `swath diag list --seed-from-tile-pages`), whatever the
workers, and there is no cap on the tiles (`seed.from.tiles` counts them as they are made). At 32 pages of 1,000
keys a tile holds 31 key pages of 1,024 (31,744 keys) in 32 requests, 0.8 % more requests than whole key pages
would take (at 16 pages, 15 key pages: 4.2 %); a region the prior counted and the source deleted costs one
request per tile. A cut coarser than a tile (a counted cut file of one cut per part) is a tile of its own,
which splits on demand as any range. Reused certificates are cut out of each tile as it is made, one position
among the spans kept from tile to tile, so a certificate across several tiles is replayed once and every gap
around it listed. A tile is queued work for the split demand only once admitted, and once the order stage's
window binds (`Planner.Bound`, for the rest of the run: at its first refusal, a worker's or the one the drainer
forces a tile past; with spill off, not at a refusal before the first rows are measured) idle workers are demand
only for a range whose estimated remainder holds two tiles or more (a coarse cut's tile, the open frontier while
its estimate does) or that listed past its prior's count (`seed.from.outrun`), its children included
(`Engine.demand`; `split.skipped.window` counts the splits refused for want of other demand). A tile's account (its expected
keys and the keys its ranges listed, for `seed.from.error.*`) opens when it is admitted and is retired into the
error counters when its last range ends, so the engine holds accounts for the tiles still listing only, and
`Stats` scans those (`TestPlanAccountsStayBounded`: 3,000 tiles at 8 workers, at most 32 held).

Tiling (`tilePrior`; the dry run's, an uncounted cut file's): cuts at or below a resume key are dropped (a resume tiles `(K, ⊤]`, its first tile from
K's longest accepted prefix, as the seed's); a cut the provider does not accept as a bound is replaced by its
longest accepted prefix when that still sorts after the previous cut and inside the scope, else merged into the
next (`seed.from.unsafe`). A counted prior targets whole-page tiles: the prior's expected keys over 2 tiles per
worker, rounded up to a target of q whole pages (`seed.from.tile_pages`), and a tile ends at the last cut that
keeps it at most q pages less one key (a seek after a listed name can give the first page one key fewer), or at
its first cut when that alone holds more. The q-page target aims to reduce partly used requests and rows read past a tile's end;
it is not a request limit, since a coarse cut can exceed it. More tiles than `min(1000, 4 × workers) − 1` this
way (cuts coarser than the pages) falls back to the equal-mass rule, which also tiles an uncounted prior:
with more cuts than that, a cut is kept where the running mass first reaches the next multiple of
total/(tiles − 1), the last always. The tiles are `(⊥, c1], …, (ck−1, ck]`
and the open frontier `(ck, ⊤]` for keys the prior did not know (`seed.from.tiles` counts all). Each bounded tile
carries its expected keys as its estimate (`Range.est`).

*Page size.* With a counted prior the run asks for the provider's largest page (`Options.PriorPageSize`,
`seed.from.page_size`): Azure's 5,000 (S3 and GCS return at most 1,000, the default). A cold run keeps 1,000:
its ranges end as split children much smaller than a page, each discarding most of its last page, where a
prior's tiles hold whole pages. The diagnostic `--page-size` overrides it.

*The prior's count.* A counted tile's count, less the keys its ranges listed, stays its remainder estimate
(`running.held`, `seed.from.held_pages`) for the rank and the admission gates, instead of the page's gauge,
which errs long by orders of magnitude on hierarchical keys and would admit splits of a tile's last page or two;
a split shares the count between the children in the gauge's proportion (halves where the gauge cannot read a
child), normalizing the weights before scaling so large gauge estimates cannot turn a finite retained count
infinite. A range that lists past its count (`seed.from.outrun`) hands its remainder back to the gauge.

The prior sets the initial tiles and their retained counts; the adaptive engine is the same for every source
(owner splits on demand, the gauge, the admission gates, the override, structure probes). How a stale prior is
corrected: a grown segment lists past its count, and from then its gauge's remainder ranks it; an uncounted
tile's first page replaces its estimate with the gauge's. Once workers go idle (hunger) it splits inside like any
range, the gates using its retained count while it lasts and the page's gauge afterwards. A gauge that
cannot read the bound (+∞) ranks it above every finite estimate; where the gauge errs, the admission override (4
refusals in a row) and hunger cover the rest. An emptied segment costs one request for its tile; a new folder
between cuts lies inside one tile and is split there. The report shows it: `seed.from.error.within_2x`, `.grown`,
`.shrunk` and `.max_grown` compare every prior tile's listed keys (its descendants included, exact once the run
ends) with the prior's count; `split.pivot.*`, `split.max_depth` and `child_empty.*` show the splits it took, as on
any run; `seed.from.expected_keys` against `objects` is the scope's growth. The run report's `invocation.prior`
names the path, the source (`dataset` or `cuts`), the cuts offered and whether they were counted. On a resume the
prior is read again; one that is gone or no longer matches is a warning, and the resume lists without it.

There are no finer cuts than the page index: the index gives every 1,024th key, more than the 1,000 tiles a run
starts with need, and a tile's own pages measure the rest.

The seed is a serial pre-phase of 1 to 6 waves; on a bucket of one page the first wave is the whole listing.
The default is measured against `swath diag list --no-seed` on production key lists of 1M objects and more
([measurements](measurements.md#engine-campaign-2026-11-07-prod-key-lists-through-a-fake-at-50-ms)), and on
100 to 10,000 keys ([measurements](measurements.md#red-team-fixes-2026-11-07)).

The seed only paginates and descends narrow levels, in parallel waves, under fixed budgets. Java Swath's hybrid
seed descent (`HybridSeedPlanner`: a walk of the folder hierarchy that classifies truncated levels, samples
ambiguous folders and cuts dense flat folders into radix bands) has no counterpart: measured on the replayed
recordings it gave no gain on any of them and 30-60 % more requests on the shallow ones
([measurements](measurements.md#policy-switches)).

**Splits are owner-side.** A range's children become claimable only when its `Expand` returns, so there are
no thieves. After each full page the owner takes the provider mutex and computes demand,
`hunger = workers − active − queued`. If `hunger > 0`, the range ranks among the `hunger` largest eligible
ranges, the guards allow the pivot and admission does, it emits `Child((c, m])` and `Child((m, hi])` and
returns, where `c` is the last key emitted. `(lo, hi] = (lo, c] ∪ (c, m] ∪ (m, hi]`, disjoint and in order.
Every split feeds an idle worker and no LIST is repeated.

**Admission** (`admission.go`): demand is the only trigger (no rate limit, no feedback loop); what admission
adds is whether a split is worth its requests. Each child pays a first request, and on S3, which has no end
bound, a child's last page overfetches up to a page past its `hi`; the split saves at most the page latencies
the owner would spend on the rest alone. Without the gates a small list splits about once per page and half
the children come back empty (measured without them on os-climate-physical-risk: 674 splits, 426 empty
children, 1.82 requests per 1,000 keys). One estimate serves both the rank and the gates:
- *The gauge.* The keys in an interval `(x, y]` are estimated from the range's last page, from its run of keys
  under the prefix `x` and `y` share (a page that crosses folders would otherwise measure the density of
  folder names). Keys are read as numbers in the run's own alphabet: the distinct bytes past the run's shared
  prefix, a byte outside it rounding up to the next one in it, the end of a key below them all. The run's
  keys per unit scale the interval. The page's alphabet, not base 256, keeps decimal counters in proportion
  (base 256 reads a remainder one decimal digit above the page 25 times too long), and a synthesized pivot
  past the run's digits (`logs/p/00001l` after `logs/p/000019999`) reads as the end of them. Where the run
  cannot read the interval the estimate is +∞ and no gate engages: no run of two keys under the prefix, or a
  difference above the run's varying digits at a position whose byte in the run is not one of its digits (a
  bound in another folder). A folder gap still reads as keys (a page cannot know that a folder ended), so on
  hierarchical keys the estimate errs long, where the gates stay out of the way.
- *The gates,* on bounded ranges only, after the guards, in pages of the range's own page length (a
  provider may return fewer keys than asked): no split when the remainder `(c, hi]` is under 2 pages (the
  owner lists it in at most two more requests; `split.skipped.remainder`), or when either child, `(c, m]` or
  `(m, hi]`, is under 1 page (the owner's next request covers a small lower child anyway; a small upper child
  leaves the lower one nearly the whole remainder, and an empty one overfetches a full page;
  `split.skipped.lower_tiny`, `split.skipped.upper_tiny`). The frontier's remainder is unbounded, and a
  frontier refused for a near pivot would keep its anchor at ⊥. A refusal declines that page's split only:
  the range decides again after its next page (`TestAdmissionRedecides`), and after 4 refusals in a row, each
  with demand, the next split is taken (`split.admission.overridden`, `TestAdmissionOverride`). The policy can
  propose one refused pivot page after page: on e11bio-prism the midpoint `…/0/1>` lies in the gap past
  `…/0/19…` below `hi` `…/0/2`, its upper child is truly empty, and its lower child holds a million keys;
  refused for the range's life, those went to one worker and the run fell to 4–13 wide (66 s against 7 s on a
  6M-key slice). A page of fewer than two keys gives no estimate (`split.estimate_none`).
- *The rank* is by estimated remainder: the open frontier first, then the larger remainder `(c, hi]` by the
  range's last page, ranges whose page could not read their bound (+∞, a bound in another folder) above every
  finite estimate, and age within a class and on ties: a strict total order (`TestRank`). A child starts with its share of the parent's estimate, `(c, m]` or
  `(m, hi]`, until its own first page; without either, the keys it has listed. The keys listed alone reset in
  every child, so a rank by them is a rank by age, blind to an upper child holding most of a remainder.

The pivot is not touched by admission; the gates refuse, they do not move a pivot, and they apply to a
structure boundary as to the policy's pivot. On the 4.1M-key noaa-nws-fourcastnetgfs-pds list and synthetic
1-2M-key lists the gates cut requests per 1,000 keys by 2-15 % with no wall increase
([measurements](measurements.md#split-admission-on-small-lists)); a flat million-key list ends in about 250
ranges where it ends in 630-810 without them (`TestAdmissionFlat`: 1,000 pages at 64 workers, 100,000 keys in
pages of 100 by default, the million-key list in pages of 1,000 with `SWATH_PERF=1`). What remains are empty upper children of pivots placed in a folder
gap (a date's `day=32`-`day=99`, a letter after a counter's digits), which only a structure probe can see.

**Slow-range splitting** (off by default, `swath diag list --slow-split`; `Options.SlowSplit`). Demand is idle
workers and the rank counts keys, so a range whose pages are slow can stay on one worker
until the rest drains (`split.skipped.no_demand`).
With the switch each range keeps its page latency (an EWMA, weight 0.5 on the newest page; children start from
their parent's), the rank reads time left (keys left × page latency) in place of keys left, and a bounded range
splits without an idle worker (`split.reason.slow_range`) when its page latency is at least 4 times the run's
mean (a latency outlier: neither jitter of 20-500 ms nor a slow half of the keyspace reaches it) and its time
left is at least twice the running ranges' mean. Keys left are the gauge's remainder or, where that is +∞ (a
seed tile's bound is the next folder, and a page cannot see where its own folder ends), the keys the range has
listed; a slow split's child that is still an outlier halves again without that test. Bounded: one slow split's
children wait at a time (they are queued, not run, until a worker frees up), and the admission gates apply.
Counters `split.slow.max_range_latency_ns`, `split.slow.run_latency_ns`. Measured: on a scaled slow folder
(`TestSlowRangeSplits`) 9 % off the wall; on the suite ([measurements](measurements.md#red-team-fixes-2026-11-07))
too little to adopt: the slow folder still peels a few pages per split, as the pivot policy hands out what an
idle worker can take, not half a folder whose end no page shows.

**Structure probes** (on their evidence by default; `swath diag list --structure=on` probes every range in a
folder, `--structure=off` none; a library caller's zero `Options` has none). A page's density is
leaf-local and the anchor reflection overshoots into gaps between sparse folder names, so neither can place a
pivot on a distant folder boundary; a delimiter listing can. A probe is one delimiter request per folder level
(`max-keys` 32, start-after the cursor), all levels at once, alongside the range's next page, only while a
worker is idle and with at most one probe in flight per range; it takes its admission permit from the same pool
as pages. Who probes, and why (`structure.sent.*`):
- *the open frontier* (`frontier`), while its cursor has a folder below the scope: the scope root and the two
  folders above the cursor's own (its own folder lists the cursor's siblings, rarely a folder). The furthest
  boundary of the coarsest level that has any is the frontier's pivot when it lies further than the policy's
  pivot (`structure.frontier_pivots`); the lower child inherits the other boundaries and halves on them. One
  probe moves a date-partitioned frontier from `month=01/day=02` to `month=12/`;
- *a bounded range on evidence of a stall* (`stall`): the split that made it kept its pivot inside the cursor's
  own folder while `hi` lies beyond that folder, the shape where a chain peels one folder per round trip. Its
  levels are the folder where the cursor and `hi` diverge, then the next folder below it on the cursor's path.
  A flat keyspace inside one folder never shows that evidence, since its `hi` shares the cursor's folder;
- *every bounded range in a folder* with `--structure=on` (`forced`), a diagnostic.
The coarsest level with a folder inside `(c, hi)` gives the range its boundaries (`structure.boundaries`). At a
later split decision, if the result has arrived, a bounded range pivots on the median boundary inside
`(c, hi)`, or the furthest when that level's page was full; the policy's pivot is used otherwise. A split never
waits for a probe (`structure.late` counts decisions taken while one was in flight). A probe still in flight
when its range's `Expand` returns is canceled. Children inherit the boundaries inside their bounds, so one
probe serves several generations of splits. A full page's folders are complete up to its furthest boundary: a
lower child whose pivot lies there or before holds every folder of its range and pivots on their median
(`structure.lower_complete`, `TestCappedSampleLowerChildHalves`); the upper child, and a lower child whose
pivot lies past the sample (a policy pivot on the open frontier), keep taking the furthest. Children also inherit the count of consecutive probes that found no
folder at any level: eight in a row along a range's ancestry stop probing there and below
(`structure.suppressed`; `structure.suppressed_inherited` when the eight were all an ancestor's), so a flat
keyspace pays at most eight probes along any chain.

**Guards**, checked before any child and counted per clause (a page that ended the range never reaches
them: the loop ends before the decision): `no_pivot` (the owner keeps listing), `unsafe_cursor` (`c` must be a usable start-after), `cursor`
(`m > c`), `unsafe_pivot` (the provider's `AcceptBound` vetoes `m`), `bound` (`m < hi`, or below
`prefixCeil(scope)` on the frontier). Each declines only that page's
split, and the next continuing page is evaluated afresh, except `no_pivot` after a safe cursor: a later cursor only
narrows `(c, hi]`, so the range stops considering splits (`TestSingleUnsafeCursorDoesNotDisableLaterSplits`: one
unsafe or vetoed page-ending key among 100,000 still leaves 98 splits). That `no_pivot` is reached only when the
midpoint `between(c, ceiling)` finds neither a safe scalar nor a sliver, so it is a fact about the interval, never
a synthesis step that could not run on its inputs (`TestInvalidScopeCeiling`).

**Pivots.** A split waits for a page, so a chain of `d` dependent splits costs at least `d` page latencies:
the pivot policy is judged by the depth of the split tree it builds (`split.max_depth`), which a balanced tree
keeps near `log2(pages)`. A pivot that peels a few pages off the cursor and leaves the remainder in the upper
child makes the depth linear in the range's size. So the pivot is the further of two steps (`propose`):
1. **The anchor reflection.** Each chain of upper children carries an anchor: on the open frontier a seed or
   resume tile's `lo`, or, for a chain that started at ⊥, its first pivot (⊥ itself measures nothing); on a
   bounded chain the first key its first range listed. The cursor is reflected from the anchor at the scalar
   where they diverge, by `idx(c[i]) − idx(anchor[i])` (`forwardReflect`). The covered distance then doubles
   per split (δ, 3δ, 7δ, …) and climbs folder levels by itself: from `day=01` the frontier reaches `day=03`,
   `05`, `09`, then `day=A`, which sorts after `day=31`, and the next month; reflecting from the previous
   pivot instead would cover one page per split, since the upper child's cursor is one page past it. A
   reflection at or past the range's ceiling (`hi`, or `prefixCeil(scope)` on the frontier) falls back to the
   safe midpoint `between(c, ceiling)`, and the upper child starts a new chain measured from its own keys
   (`split.reflect.ceiling`): the remainder is then shorter than the distance already covered. A ceiling
   that is not UTF-8 (`prefixCeil("ÿ")` is `c3 c0`) is replaced by the least valid string at or above it
   (`Ā`), which bounds exactly the same valid keys, so a scope ending in a multi-byte scalar still has a
   midpoint. An anchor that is not UTF-8 (a first key) measures nothing, and the reflection is taken from ⊥.
2. **The galloped density step.** Keys are read as numbers in the alphabet seen on the last page (safe ASCII
   and `%`; the target's first new character is synthesized, so a `%` there is snapped up to `&`); the target is `c + page span × (max(4, hunger) << g)`, at most halfway to `hi`, cut after its first
   character that differs from `c`. `g`, the gallop generation, counts the consecutive upper children along the
   chain (a lower child is 0, at most 16), so a remainder that keeps splitting hands out twice as much per
   round trip. A target past the representable keys, with a hole, or outside `(c, hi)` is halved within the
   decision, down to 4 page spans (`split.gallop.halvings`). The step is leaf-local: one page's span lives in
   the last folder's digits, so it cannot reach a parent folder; that is the reflection's job. It may move the
   pivot further than the reflection, never nearer (`split.density.shrink_prevented`), on the frontier and in
   bounded ranges alike: a nearer pivot would make the frontier crawl one folder per round trip.
A folder boundary known from a structure probe inside `(c, hi)` takes precedence over both in a bounded range; on
the frontier it is taken when it lies further. A sliver, the
only pivot when nothing safe lies between the cursor and the ceiling and the density step is refused
(`cursor + " "`, or the 1,024-byte cap's bump), leaves the lower child all but certain to be empty: it is
refused (`split.sliver_refused`). The range is not made unsplittable; it keeps listing and decides again after
its next page. The split's demand slot is reserved in the same decision, so concurrent owners do not split for
the same idle worker. Every pivot is safe (I12); `FuzzPropose` checks it over the policy's inputs.

The pivot is placed outside the decision mutex, from the page and a snapshot of the demand taken with the
page's bookkeeping: the density step's big-number arithmetic, up to one evaluation per halving, is the costly
part of a decision. The decision itself (demand, rank, a structure boundary, the guards, the reservation) stays
under the mutex; a page whose snapshot saw no demand is not split even if demand arose since
(`split.skipped.no_demand`). Counters are atomic and are not a reason to take the mutex: a path that only
counts (requests, pages, overfetch, structure probes) does so without it, and `SWATH_SPLIT_TRACE` prints after
the split is committed and the mutex released, so `mutex.wait_ns` measures decisions. Generation and anchor live on the immutable `Range`; nothing persists them (a
resume starts new chains).

There is no 1-key pivot probe (Java's `max-keys=1` request after the pivot, moving an empty upper child's
pivot toward the cursor): on the deep replayed recordings ([measurements](measurements.md#policy-switches))
it cost more than the empty children it saved, a serial round trip before each split that lowered
concurrency: 27–31 % more requests and 2.2–2.3× the wall.

**Counters** (in the run summary): objects, bytes, pages, requests, retries, `overfetch_keys`; seed
(prefixes, pages, requests, round trips, levels, cuts per level, why it stopped, cuts, unsafe, subsampled,
sentinel and why declined, resumed); warm start (`seed.from.*`: parts, indexed and failed parts, cuts, unsafe
cuts, tiles, expected keys, the prior's error per tile); splits (considered, accepted bounded and
frontier, rejected per guard clause, skipped for no demand, outranked, or by an admission
gate), each accepted
split's pivot source, the density refinement's refusals by reason; `child_empty.{lower,upper}` and by pivot
source and kind of `hi`; small children; depth; unsplittable ranges; structure probes and
their pivots; `peak_active`, `peak_queued`, `mean_active`; busy, idle-with-demand and sink-wait time.

**Reading a split chain from the report.** Every accepted split counts one pivot source:
`split.pivot.reflect` (the anchor reflection), `split.pivot.midpoint` (a safe scalar between the cursor and the
ceiling, after a reflection reached it), `split.pivot.density.bounded` and `.frontier` (the galloped density
step lay further), and `split.pivot.structure`. `split.frontier.anchored` counts frontier splits whose chain had
an anchor, `split.gallop.max_generation` the longest run of upper children that split, and
`split.reflect.ceiling`, `split.density.shrink_prevented`, `split.gallop.halvings` and `split.sliver_refused` the
decisions where those rules engaged. When the density step is refused, `split.density.refused.*` says why
(`alphabet` is a page with a non-ASCII or control byte: such keys turn density off, and only the reflection and the
midpoint remain). A child carries its parent's pivot source, so an empty child is attributed
(`child_empty.by.<source>.<lower|upper>`) and classed by its `hi` (`child_empty.hi.pivot`: a pivot; `.bound`: a
seed cut, the scope's end or ⊤). The chain's length is `split.max_depth`, its mean over the leaves
`split.leaf_depth_sum` / `split.leaves`; at one page latency per step, depth times `inflight.p50_ns` is a floor
under the wall time. Children ending under one page (`child_small.*`) and the keys a frontier split handed to
its lower side (`split.frontier_handout_keys` / `split.accepted_frontier`) show the balance of the splits;
`idle_demand_ns` is worker time idle while work was wanted, the cost of a policy that cannot hand work out fast
enough; `split.unsplittable` and `split.unsplittable_keys` are ranges a guard made unsplittable and the keys one
worker then drained alone. `SWATH_SPLIT_TRACE=1` prints each split with its pivot source, depth, gallop
generation and the anchor its upper child carries.

**The run trace.** `swath diag list --trace FILE` records the ranges themselves: each tile, claim, page
(cursor before and after, rows, request time), split (cursor, pivot, mechanism, the demand and estimates the
decision saw) and end, timestamped, from which the tiling can be rebuilt and checked ([trace.md](trace.md)).
The hooks sit beside the coverage test hook (`Options.Trace`) and cost a nil check when off; with a trace, events
are encoded outside the decision mutex and never wait for the file.

**Sequential oracle.** `swath diag list --sequential` lists the scope as one continuation-token chain; its dataset is
byte-identical to the parallel core's. It is the only mode where `--max-keys` stops early (the dataset is
then marked incomplete).

## Resume

`func (*Engine[P]) Restart(after string) error` sets the engine's `Options.Resume` and returns `nil`.
Call it before execution (`Root` or `Expand`). S3, GCS and Azure promote this method; they keep no separate
resume state in provider options. The registered source exposes it through `keyrange.Registered`.

`Restart(K)` makes the scope `(K, ⊤]`: with a prior or the seed it is tiled as above, without them the root
is one range `(K, ⊤]`, split as on a fresh run. The engine chooses K's longest accepted start bound and drops
rows through K. Group mode drops every version of K, across pages. `cli` `TestRegisteredRestart` checks
remaining keys and complete version groups through registry opening; engine resume and crash tests cover
range tiling and recovery ([durability.md](durability.md)).

## Group mode (`groups.go`)

A versions listing (`Description.Groups`, which must agree with the bound schema's `Info.Groups`, and
`Description.Detach`, the schema's) returns a key once per version, consecutive, and a page may end inside a
key's rows. Every consumer treats the last key it saw as finished (a split's lower child starts after it, the
journal records it as published, a resume lists after it), so within one chain (an `expandRange` call or the
sequential chain) the engine emits a row only once its key's rows are proven complete:

- *Hold-back.* A continuing page's trailing key group is held and prepended to the next page; a later key or
  the chain's end (EOF, or a row above `hi`) completes it. A page that is all one new key is held whole; a page
  that repeats the held or emitted key cannot be held (a key can span any number of pages), so it is emitted as
  it arrives and the chain's group is *open*. Held rows come from at most one page; the emitted and the held
  sides of a partial page are both copied out of the page (`Detach`), so a few rows never pin
  a page the order stage did not charge.
- *Splits.* A range splits only at its last emitted key, which is complete: never while its group is open, and
  not before it has emitted a key (a split at `lo` would hand the whole range on again). The veto is in
  `wanted`, in `decide` (before the coin, structure boundaries and the gates) and asserted before `commit`;
  such a range is left out of the split rank. Both children are ordinary fresh ranges; held rows are dropped
  and listed again by whichever child owns their key (`groups.split_relisted_rows`). Nothing crosses an
  `Expand` call: a retry, a requeue or the drainer's expansion starts fresh.
- *Bounds.* A bounded range lists until a key above `hi` or EOF, not until `c == hi` (hi's rows may continue).
  A resume drops every row at or below its key, across pages, without moving the cursor. The inclusive-start
  drop removes the bound key's whole group across pages.
- *Order and progress.* Rows are nondecreasing; a row equal to the previous page's last key is allowed only
  when that key's group may continue. A continuing page that shows no key above the chain's last must carry a
  token outside the window of such pages' tokens (1,024), or it is an invalid page; ever-fresh tokens over one
  key earn watchdog credit only within the first 1,024 pages of a no-advance run. Raw keys are
  validated before bound and resume suppression; suppressed rows cannot reset that window.
- *Units.* `st.keys` counts rows (work); density, the gauge and the pivot take distinct keys.
- *Counters:* `groups.open_pages`, `groups.held_rows`, `groups.split_relisted_rows`, `groups.max_rows`, `groups.overfetch_rows`,
  `split.skipped.group_open`.

Group page fragments are detached on both sides before emission or retention: their row arrays and
string arenas cannot retain excluded rows outside the order budget. Native chains validate raw keys
before inclusive or resume suppression. Only a strictly greater observed key resets the token window;
same-key pages earn watchdog credit for at most the first 1,024 pages of a run. GCS also validates
strictly ascending generation ordinals across page seams, including empty and suppressed pages,
with state owned by each chain. `groups.max_rows` scans every group, including interior groups,
sequential listings and seed EOF. `groups.overfetch_rows` counts only rows above a range's upper bound
read to close its last group; resume suppression and split relisting have separate accounting.

## Directory-local intervals

`Engine.Within` creates an interval in a caller-owned scope, used by [tree sources](tree-sources.md)
to split one directory. Its scope and ceiling travel with child ranges. It does not inherit the flat
namespace prefix or publish flat coverage fences and end checks. The caller establishes the directory
listing order before handing pages to the engine.

## Multiple narrowed prefixes

When `--include` / `--include-regex` filters imply disjoint literal sub-prefixes strictly inside the logical
scope (`filter.Spec.DisjointPrefixes`), the decision between single-prefix and multi-prefix listing is made
**before** the range engine starts (`Engine.ResolvePrefixes`, called once in `inventory.owned` before
`TraceTo`, durable-spill cache startup, and `order.Run`). An engine is then either single-prefix or
multi-prefix for its whole life, with no mid-run transition.

- **Pre-start probe (`ResolvePrefixes`).** For a parallel range run (`!Sequential`) with candidate disjoint
  prefixes, `ResolvePrefixes` sends one small listing request (`Prefix: opt.Prefix, Max: 1, Access: true`, no
  delimiter, not following empty pages) through `listFollowing` so it shares the engine's normal retries,
  requeue backoff, and prefix containment validation (`narrowed.probes`). It consumes exactly one wire listing
  answer (`Query.Access`): S3 skips continuation-token verification, and Azure's ordering adapter stops after its
  first wire response without following empty continuing pages:
  - *Answered:* the engine stays single-prefix (`roots = [opt.Prefix]`, `multi = false`, `narrowed_prefixes`
    feature off). Seed, prior, plan, trace, and report run unchanged; the one small probe is the only extra
    request.
  - *`access_denied`:* `setMulti` configures `roots = prefixes`, allocates per-root `witnesses`, sets
    `multi = true`, clears `Seed`/`Prior` (`inventory` warns and drops `invocation.prior`; so `Planner()` returns `nil` and `Root()` is `kind: resume`), and
    sets `narrowed.prefixes`. `expandResume` emits one plain unseeded `interval` range per active prefix and
    lets existing adaptive owner-side splitting spread the work. The shared prefix is never requested again.
  - *Any other error:* `ResolvePrefixes` returns the error and the run fails as an ordinary first request.
  - Runs without disjoint sub-prefixes (or with `--sequential`) send no probe.
- **Isolation and response validation.** Every range and query carries its root index `root`, and each root
  owns its own `witnesses` state for end checks. In multi-prefix mode every request (data pages, structure
  probes, end-check ladders, retries, splits) carries its range's own prefix `roots[root]`, never the shared
  parent prefix or any gap. The bucket must allow listing at and below each folder, since a run also lists
  narrower prefixes inside it (for structure probes, end checks, and version-group checks); a policy that
  allows only the exact folder string can still fail. Any failure of a request the listing needs in multi-prefix
  mode is wrapped with `(prefix %q)` and cancels the run through `order.Run`'s normal cancellation (including
  bad credentials across many prefixes). Before using any response for output, witnesses, or seed descent,
  `listFollowing` verifies that every returned key and common prefix starts with the request's prefix,
  rejecting violations as `source.ErrProtocol` (`OutsidePrefix`, counted as `violations.raw_prefix`), which fails the run also
  where nothing needed the page (a structure probe); Azure's
  ordering adapter also validates every raw blob and roll-up prefix immediately after `List`, before discarding
  out-of-prefix items.
- **Prefixes with no key.** A range that starts at its prefix's start, ends open and emitted nothing marks its
  root empty (`EmptyPrefixes`): the report's `output.empty_prefixes`, and the command's warning.
- **Global order.** Because `roots` are disjoint and sorted by unsigned bytes
  (`prefixCeil(P_i) <= P_{i+1}`), emitting one range per prefix in order preserves global byte order across
  the whole dataset without merging.
- **Fences and durable spill.** In multi-prefix mode every sealed certificate stays wholly inside its own
  prefix: an unsplit range starting from the beginning of its prefix (`llo == ""`) skips durable capture,
  while its split children and any range resumed inside the prefix have `llo` inside `P_i` and fence
  normally; open ranges close at their last emitted key `c` inside `P_i`, never at `⊤`. Certificates sealed
  in multi-prefix mode therefore never overlap across prefixes and never cover gap keys even if permissions
  later open up and a resume runs single-prefix.
- **Resume and permission changes.** The logical scope stays at `Options.Prefix` (computed by `NarrowPrefix`
  over all includes), so older datasets and priors keep identical scope and identity. The one exception is an
  include holding `U+FFFD`: its literal now stops before it, so the scope is shorter and an older dataset or
  interrupted run of that kind must start afresh (`--overwrite`). A resume decides again with
  `ResolvePrefixes`:
  - On a multi-prefix resume after `K`, any prefix whose `prefixCeil(P_i) <= K` is skipped without a request;
    a prefix containing `K` resumes after `K` (clamping `safeStart(K)` to `""` if it falls below `P_i`);
    later prefixes start from `""` so an exact key equal to `P_i` is included.
  - Before `order.Cache.Start`, `inventory.startCache` calls `Cache.Keep` with `source.SpanWithinPrefixes`
    so any certificate from an earlier single-prefix attempt that crosses a prefix boundary or is open at `⊤`
    is retired and relisted cleanly, while certificates wholly inside one prefix are spliced by `aroundReuse`
    and replayed.
- **Sequential and non-range modes.** `--sequential` skips the probe and keeps one chain over the shared
  prefix, and providers not built on the range engine (S3 tree walks, Azure HNS, Vercel Blob) do not
  implement `source.MultiPrefix`; both keep single-prefix listing and existing `invocation.narrowing`
  reasons.
