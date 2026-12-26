# Ordering

`order.Run(ctx, provider, sink, Options)` turns a provider's range tree into one ascending stream.
`order.Count` walks the same tree without ordering it, for a dry run (below).

## Ranges and nodes

Each range becomes a node holding an item list: row segments and child nodes, in key order, as `Expand`
emits them. Workers pop queued nodes from a LIFO stack; children are pushed in reverse so the next-needed one
is on top. Emitters batch items locally and publish them under the lock at once when the drainer is on that
node, every 1024 rows, or when `Expand` returns: one lock round trip per directory, while long streaming
ranges stay visible as they grow.

The drainer walks the tree depth-first: it hands the sink each row segment in order (in batches of at least
4096 rows, and whatever is batched before it waits on the frontier or lists a range itself, so a part's age bound
and its durability see every row the walk has reached; `TestTimeCutPartDoesNotCalibrate` holds the source after a
few rows and needs them in a part), descends into each child, and frees a node once it is drained and its `Expand` has returned. It
streams the frontier: rows of the node it is draining are consumed as they arrive, and once the consumed items of
a node still being listed are at least 256 and half of its items, they are dropped with their storage, so a long
streaming range retains only what is not yet drained (`TestRunningNodeStorageIsBounded`).

## The order guard

Every row the drainer hands on passes a stream-wide guard: its key must sort strictly after the previous
row's, and on a resume after the last published key (`Options.After`). A provider that breaks its ordering
contract (two ranges each ascending whose boundary keys repeat or descend) fails the run with a
`*dataset.InvariantError` naming the row, before any sink sees it (`TestOrderGuard`), so text sinks get the
same protection as Parquet. The stage also counts the rows its emitters received and refuses to report success
unless it handed on exactly as many (spill, compaction and replay conserve rows); the pipeline compares both
counts with the provider's and the router's.

**Group mode** (`Options.Groups`, from the schema's `Info.Groups`: a versions listing). A key may repeat, on
consecutive rows: the guard accepts a key equal to the previous row's, never one below it, and never one equal
to `Options.After` (a resume continues after a complete key). `Stats.DistinctKeys` counts the keys, and `Count`
applies the same rule per range (ranges are key-disjoint in group mode too, so their distinct counts sum). That
no part, split or resume boundary falls inside a key is the engine's and the router's work (range-engine.md, "Group
mode"; parquet-output.md).

**Repeated keys and durable spill.** A durable certificate `(cs, ce]` covers keys, and its bounds are fences.
In group mode the engine declares a fence only at a complete key. A page that ends inside a hot key's group,
leaving the group open, declares no page-end fence (`groups.fence_deferred`). A range's end fence comes after a key above its bound,
and its split fence at a complete key. So no certificate bound cuts a version group: every version of `cs` lies
before the capture, and every version of `ce` inside the certificate. K is a whole key too (no part ends inside
a key), so recovery replay's rows above `max(cs, K)` drop or repeat no version. Replay accepts a key repeated
within its group, and only in group mode. With versions a range's fresh data request starts after its
key-marker, which stands in for `start-after` in the reuse checks; a continuation (key-marker and version-id
marker) lists the rest of its marker's group, so it lies inside a certificate only when its key-marker is
above `max(cs, K)`, which the test's request log rules out as well. A claimed part whose record was lost is
reproduced after K at its claimed row count (parquet-output.md) from the replayed and listed rows; on a
static source they are the cold run's rows in the cold run's order, so the pinned cut falls where it did
and does not raise `ErrAmbiguousTail` (`keyrange` `TestGroupsFencesAtCompleteKeys`; `inventory`
`TestVersionsDurableSpill`, including kills at `journal-append` with K inside a live certificate).

**Repeated keys and the drain tail.** The segment-parallel tail ([Segments](#segments-parts-written-in-parallel-after-listing)) cuts the rest of the stream where the
router would close its parts, and in group mode the router defers a cut its rule asked for until the first row of
a greater key. The planner (`cut`) does the same: a boundary that falls inside a group moves forward to the next
key change, the rows it passes counted (`drain.segments.deferred_rows`); while a cut is pending it reads every
row, comparing a unit's first key with the last key walked (the drainer's last, for the open part the first
segment continues). With boundaries only at key changes the seam check between segments stays strict: a key equal
across a seam would be a part ending inside its group, and is refused. The one boundary a group may cross is
segment 0's first row after the drainer's last (the open part's group, continued), which segment 0's row guard
checks as `send` does: inside a segment equality is accepted only in group mode, across one group's consecutive
rows in provider order, never against `Options.After`. Segments count their distinct keys into
`Stats.DistinctKeys`, and the versions counts see the segments' rows as well (bind's `versionSegmenter`).
`order` `TestSegmentsCutAtKeyChanges` (7-row groups cut every 5 rows, the parts the serial drain's) and
`TestSegmentsSeamInsideAGroup` (planned without the rule, the seam check refuses); `inventory`
`TestVersionsTailSeamsAtKeyChanges` (the serial tail), `TestVersionsSegmentsAtKeyChanges` (hot keys, segments
engaged from memory, byte-identical to the one-encoder run) and `TestVersionsSegmentsReadDurableFiles` (segments
reading sealed durable files, byte-identical to a serial run).

A failed range stops the stream at its node: the failure is latched under the stage's mutex before the node is
marked done, so the drainer never passes it and hands on a later sibling's rows. What a sink received is then
a prefix of the keyspace without a gap, the prefix a resume continues after. The context's stop callback
also sets the flag, but on its own goroutine and later: left to it alone, the drainer could pass the failed
node and publish a later tile's rows past the gap its dropped children leave, and a resume would then skip
those children's keys (`TestFailedRangeStopsTheStream` forces that window with `hookStopCallback`).

## The budget

`Options.Budget` is a byte budget, `--sort-buffer`, for rows in flight: by default 1/16 of the least detected memory
limit (physical, cgroup, `GOMEMLIMIT`), between 128 KiB and 1 GiB (`inventory.rowBudgetFor`). A row counts its value (`schema.Row[P]`, the
key and the payload), its key bytes and the payload's strings (`Schema.RowBytes`, with the producer's `Heap`). The strings are views of the page arena they came from, so
counting them approximates the arena they keep alive. That holds only while most of a page is handed on: a row
filter (`registry/filtered.go`) that keeps at most half of a page's rows or charged bytes detaches the survivors
(`Schema.Detach`: a row slice and one string buffer sized to them, through the payload codec), so a sparse filter
cannot hold whole pages for a few charged rows (`TestSparseFilterPipelinePlateau`). The encoders' queues add the bytes of every queued
batch to the same budget (`order.Shared`, fed by the router's `Account` hook) and release them once
written. A slow encoder therefore slows producers instead of growing a second, unaccounted buffer.
Response buffers, decoded pages, codecs and garbage collector headroom are outside it;
[shared body handling](clients.md#what-swath-keeps) distinguishes accepted-body limits from memory usage.

The budget bounds the bytes of rows read but not yet drained. A worker waits before claiming a range, and before
publishing rows, while the budget is used up. Two exceptions keep the walk live and both were forced by S3,
where one range can hold a whole bucket:

1. **Only the awaited node may exceed the budget.** The node the drainer is waiting for publishes regardless;
   other nodes, even ones on the drain path, wait. (Exempting the whole drain path lets a bucket-wide range
   buffer every row: measured at 971,927 rows, 621 MiB RSS.)
2. **The drainer streams what it expands.** When the drainer expands the range it needs itself, rows up to
   that range's first child are next in global order and go straight to the sink.

**Metadata is charged too.** A child node counts its node and item (`childUnits`, 176 bytes) and a
spill marker its item (`markerUnits`) against the same budget, as metadata: a publish of only children and
markers waits once the metadata in memory would fill the budget by itself, so a provider emitting many
children, or a deep speculative tree behind a slow frontier, is bounded (`TestDelayedFrontierPlateaus`:
2,201 ranges, outstanding nodes peak at about 710 under a 128 KiB budget; without the charge at about 1,620, where
the spill markers fill it).

**Batches are bounded.** An emitter publishes after `publishRows` (1,024) rows or 1,024 items, and a single
`Rows` call larger than that is published in pieces of at most 1,024 rows, so one producer batch never exceeds
about 2,048 rows. The awaited node's lead is one such batch: the drainer clears the exemption once it wakes and
takes what was published. A range the drainer expands itself cannot be drained until its `Expand` returns;
past a full budget its published lead is capped at a quarter of the budget and its rows spill
(`TestDrainerExpandedLeadIsBounded`). Without spill (off, or the disk budget refusing) that one range is the
remaining exception: it proceeds, since the drainer cannot wait for itself. Object-store ranges return right
after their children, so they never take it.

Beyond the budget the walk holds the rows pending on the root-to-frontier path (the O(depth × fan-out) of any
depth-first walk, the awaited root's children included) and one publish batch per worker.

### What a waiting range retains

A queued range, or one finished ahead of the drain, waits with its `Range` value for as long as the frontier
takes, and the budget charges it as a node (`childUnits`). Its strings must therefore hold only their own
bytes. A page's strings are views of one buffer: the S3 parser copies a page into one arena and every key,
ETag and token is a view of it (`s3/client/xml.go`, `finish`), and the local provider slices a directory's
keys from one arena (`localfs/getdents_linux.go`, `buildKeys`). A bound that is such a view keeps the whole
page alive: about 1,000 keys and ETags, some 130 KB at 100-byte keys, for a range charged 150 bytes. A split's
lower child is the case that matters (`lo` is the cursor, the last key of its parent's page): on a 3M-key
reproduction with a held-up first range (4,800 outstanding ranges at a 128 MiB budget) the peak RSS is
808 MiB with the cursor as a view and 333 MiB with it copied ([measurements](measurements.md#memory-behind-a-held-up-frontier)).

So every string the engine keeps past its page is copied, once per page, where it is retained:

| Retained | Where it comes from | Copied |
|---|---|---|
| the cursor `c` (the next page's order check, a structure probe's start, a lower child's `lo`) | the page's last key, or the last resume-skipped key | `expandRange`, after the page's rows are checked: one `strings.Clone` per page |
| the range's first key `head` (an upper child's reflection `anchor`) | the first page's first key | `expandRange`, once per range |
| structure-probe boundaries (`sb`, inherited by children) | a probe page's common prefixes | `probeStructure`, into one buffer per probe (`detach`) |
| seed cuts (tile bounds) | the seed's delimiter pages | `expandSeed`, into one buffer once the cuts are chosen (`detach`) |
| a local subdirectory's `prefix` | its row's key in the directory arena | `localfs.Provider.emit` |

Not retained, so not copied: the density observer's first and last keys (it keeps only a rate), the per-page
key list a split decision reads (dropped when it returns), the continuation token (replaced by the next
page's), a resume's `after` (read from the journal, never from a page), and pivots (the pivot functions
encode fresh strings). GCS pages are decoded by `encoding/json`, which allocates each string on its own: a
retained GCS key pins only itself, and the engine's copy covers it anyway. The order stage itself keeps only
rows (charged as rows, `Schema.RowBytes`) and the drainer's last key, which aliases the page of a row it has
already handed on. `TestRetainedBoundsAreCopies` (`keyrange`) checks the copy itself: over pages whose keys
are views of one buffer, as the S3 parser's are, no split child's bound or anchor points into a listed page.
`TestRetainedBoundsDoNotPinPages` (listing; real XML through the production parser, a held-up first range)
bounds the peak live heap by the budget and the pages in flight. It holds the smallest peak of three runs to
that bound: the sampled live heap reads high for one sample when a collection lands at a burst. It bounds the
envelope, not the copy: with the cursor left a view of its page it still passes (2026-11-19).

**What `--sort-buffer` is not.** It is not a cap on the process's resident memory. It bounds rows and
metadata in flight; outside it are response buffers and decoded pages
([body limits and allocations](clients.md#what-swath-keeps), probes included), arena slack (a surviving string keeps its page's allocation alive, which the row count only
approximates), compression scratch (a pooled spill encoder per concurrent writer, about 1.5 MiB each with its 1 MiB
window), open spill readers (at most 8 × 64 KiB) and the drainer's reused read and decode buffers (each the size of the
largest delta frame replayed), the writers' pooled frame buffers, the encoders' writers (budgeted
at `parquetout.EncoderBytes` each, apart from it: below) and the garbage collector's
headroom. The envelope that has been measured: `TestDelayedFrontierPlateaus` (synthetic, above) grows the heap
by about 15 MiB at the smallest `--sort-buffer`; RSS at 512 workers with 1 KiB keys has not been measured.

**Encoder admission.** The default encoder count is `GOMAXPROCS`, admitted against the run's resources with
a floor of one: as many encoders as fit in an encoder allowance of their own, apart from the row budget, each
priced from the provider's schema before the source opens (`parquetout.EncoderBytes`,
`registry.Factory.EncoderBytes`) plus, for a dataset in a bucket, the one buffer its upload holds (`inventory.uploadBytes`): 8 MiB by default
for every provider; a GCS chunk asked is rounded up to 256 KiB as GCS's resumable upload protocol requires, an S3 part (5 MiB to
5 GiB) and an Azure block (1 byte to 256 MiB) are exactly the size asked, any other size refused. The allowance is the default row budget's share of the
memory found (1/16, at least 128 KiB, at most 1 GiB; 128 MiB when no limit is found), whatever `--sort-buffer`
says: the sort buffer sizes row storage only, and a small one does not starve the writers. [Writer buffers and admission](parquet-output.md#writer-buffers-and-admission)
own the calculation, per-schema prices and measured margins. Descriptors bound the default count too:
as many as the soft limit leaves after 16 spill descriptors (`order.MaxSpillReaders`), two per worker
and a reserve of 32 (`inventory.admitEncoders`). An explicit `--encoders N` bypasses default memory
and descriptor admission and is honored with a warning on a resource shortfall.

Once the provider has finished listing (every range expanded, none in flight: `order.Options.ListingDone`,
the report's `timings.provider_finished_at`), the default count is raised to `inventory.admitAfterListing`: no page is
in flight any more, so the memory the workers' pages held outside the budget (counted at 1 MiB each, a
1,000-key S3 response and its arena) is added to the encoder allowance, still at most `GOMAXPROCS` and the
descriptors. For S3's schema (31.5 MiB a writer; 39.5 MiB with an 8 MiB GCS chunk, S3 part or Azure block), before `GOMAXPROCS` caps it:

| Memory | Allowance | Output | At start | After listing, 64 / 256 workers |
|---|---|---|---|---|
| 2 GiB | 128 MiB | local | 4 | 6 / 12 |
| 2 GiB | 128 MiB | GCS, S3 or Azure | 3 | 4 / 9 |
| 8 GiB | 512 MiB | local | 16 | 18 / 24 |
| 8 GiB | 512 MiB | GCS, S3 or Azure | 12 | 14 / 19 |

An 8-vCPU host with 8 GiB therefore starts eight writers, local or in a bucket, whatever `--sort-buffer` is. The router holds the extra slots from the
start and releases them then (`parquetout.Router.Admit`); each writer is created with that many column
goroutines, so a part opened before the raise uses them too (the bytes are identical whatever the count).
An explicit `--encoders` is never raised. The report's `diagnostics.resources.drain` carries `encoders_at_start`,
`encoders_after_listing` and `encoder_admission`: `listing_done`, `explicit`, `at_cap` (the start already
admitted the most the host carries) or `not_reached` (listing never finished); beside them the allowance
(`encoder_allowance_bytes`), an encoder's prices (`encoder_writer_bytes`, `encoder_upload_bytes`) and what bound
each count (`encoders_at_start_bound_by`, `encoders_after_listing_bound_by`: `memory`, `cpu`, `descriptors`,
`minimum` or `explicit`).

## The frontier window

A run seeded from a counted prior (`--seed-from` a dataset, or a cut file with counts) lists front to back: the
provider's root is a *plan* (`source.Planning`, the range engine's `Planner`), whose tiles the order stage takes
one at a time, in key order, and appends to the root as its children (`order/window.go`). The plan root is never
claimed or expanded; it stays open, counted in the ranges not yet done, until the plan ends, so listing is not
done (`ListingDone`) between two tiles. Unseeded runs, uncounted cut files and `order.Count` (which never asks
for a plan) keep the root as a range and the paths above unchanged.

**Credit.** Each admitted tile holds a credit: `est`, the rows the prior expects in it, and `held`, the rows its
ranges have received and the drainer has not yet handed to the sink. A row is charged to its tile when an emitter
of any node in the tile receives it (published, spilled, emitted directly by the drainer's own expansion, or
replayed from a certificate): a spilled publication's rows stay charged though its items are markers. The
charge comes back when the drainer's batch holding the row is handed to the sink (`sink.Write` returned), not
when its budget bytes are released (the drainer releases them before a batch is written). A tile's charge is
the larger of `est` and `held`; it is released, in key order, once the drainer has closed the tile's node (every
range in it drained) and nothing of it is held.

**Admission.** A worker with nothing queued admits the next tile, and lists it, when the charges of the tiles
held, with the next tile's `est`, fit the window's rows; live spill, less the drained certificates waiting for K,
is at most half its cap (the cap in effect, risen as it follows the disk) and no frame was refused; and no tile held has grown to 4 times its expectation (`growth`: no tile is admitted
ahead of a grown one until the frontier passes it). Otherwise it waits at the window (`window`) holding no
range. The window's rows are a target of 8,000,000 (`rows`; `swath diag list --seed-from-window-rows` sets
another, `set`), but never more than what the storage gives: half the spill cap over a spilled row's bytes (the
run's frames' bytes over their rows, before the first frame the prior's part bytes per row, else 64) plus what
the row budget holds (its bytes over the budget bytes per row the emitters measured; nothing before the first
rows), `spill_cap`; with spill uncapped the target alone; with spill off, what the row budget holds alone,
`budget`. So the window binds on a generously sized disk too: listing in order beats listing ahead, spilling
and draining a tail. 8M is a measured starting default: about 250 tiles of 32 pages, enough for about 5M rows a
second of listing at 50 ms a page while one writer takes about 1M rows a second; at 2,048 workers on ample disk
the default finished a median 31 s against 41 s for a window that never bound
([measurements](measurements.md#the-seeded-frontier-window)). It is an admission target, not a storage or
recovery bound. The drainer, having drained and handed on every admitted tile, admits the
next regardless (`forced`), so a window smaller than one tile still lists, a tile at a time, and the run cannot
stop on the window. A tile not yet admitted is not queued work: the range engine counts a tile queued only once
admitted. Once the window binds (it refused a tile, for the rest of the run: a worker's refusal and the one the
drainer forced a tile past alike, since which asks first is scheduling; with spill off, not before the first rows
are measured), idle workers are demand only for a range whose remainder holds two
tiles or more (a coarse cut's tile, the open frontier) or that listed past its prior's count, and its children
(a grown region, whose remainder is unknown), which split for them as any range does
(`keyrange` `TestPlanSplitsBehindTheWindow`); a tile-sized range is not sliced for them (`split.skipped.window`):
while the window binds, the output, not the listing, sets the pace, and slicing would only add requests and
overfetch. Measured on a production list of 85.9M keys at 2,048 workers under a 10 % spill cap before this
rule: the held workers sliced the admitted tiles below a page (48,190 bounded splits, 27,447 empty upper children,
47 % of the keys overfetched, 1.39 requests per 1,000 keys against 1.08 uncapped) (`TestPlanManyWorkersFewTiles`:
256 workers, a window of a few tiles, the requests of one worker and no split). While a forced admission did not
bind, a run whose drainer forced the first tile before a worker asked sliced the tiles until a worker was refused:
155 of 200 runs of that test on 18 cores split, up to 1,013 requests against 888 (`order` `TestRefusalBinds`:
a worker's refusal and the drainer's forced admission each bind, the other side held until then). The workers at the window wait on a condition
of their own and are woken as room comes back, one per tile released, one when the tile refused fits its rows
(with durable spill, also one once the spill gate that refused a tile no longer refuses), the next after each
admission, one per child queued, one per spill credit, and all at a stop or the plan's end, not at every step of
the drainer.

**Spill behind the output.** A durable certificate the drainer has passed stays on disk, charged to the live
spill, until the part holding its last row publishes (K covers it): with a 30 s part interval and 64 MiB parts,
tens of MB of a small cap can lie behind the output, which no drain lowers. Counted against the gate it held
admission with nothing ahead to write: the drainer drained every admitted tile and forced the next one, a tile at
a time (145 million keys at 2,048 workers, 57 MB cap: 219 s against 78 s uncapped, 84 forced admissions,
[measurements](measurements.md#the-seeded-frontier-window); it appeared when the slots went from one per MiB to
one per 64 KiB of the cap, #560, so most spilled ranges became certificates). The gate leaves those certificates
out, and while live spill is past half the cap it evicts them, oldest first, as a refused frame does
(`window.evicted`; a crash then relists their keys); until the unlinks return the credit the window waits
(`TestWindowWaitsForEvictedCredit`), so
the spill ahead of the output, not the spill behind it, holds the window. The files already retired and awaiting
their unlink count as credit on its way: a check before the flusher's next cycle evicts only past them
(`TestWindowEvictsOnlyTheExcess`). Where the spill a window of 8M rows
needs at that concurrency is past half the cap, the window holds fewer tiles, admitted in order as the spill
ahead drains (`window.spill_rows` is the mean rows the tiles held were charged over the admission probes the
spill gate refused, a forced admission's included) (`TestWindowShrinksToTheSpillCap`: 64 workers, a 48 KiB cap, every eighth tile stalled,
certificates whose K never comes; the window bound by the spill cap, no frame refused, no tile forced, where the
gate counting them forced 295 of 320). The wake paths added with this gate (the spill gate no longer refusing, and the read-ahead's planning and
its return under half its share waking a worker at the window, below) engage only with durable spill
(`window.wakes`); without a durable cache (no journal, or a cap under 16 MiB) nothing lies behind the output,
the gate is live spill past half the cap, and the window wakes as before.

**The plan.** The range engine reads the prior lazily (a dataset's page index part by part, at most two parts
ahead of the plan, from the first part ending after a resume key; a cut file from memory), checks every cut as
it reads it, and closes a tile only once the cut after it is known: a key repeated across key pages (a version
group) is merged into its cut across batches ([range-engine.md](range-engine.md), "Warm start").
A failure of the plan (an invalid cut, the reader's error) fails the run with it; it never ends the plan as if
complete. Cancellation stops the reader at its next batch, a full buffer included, and wakes the window's and
the plan's waiters; the reader is joined after the workers.

**What it bounds.** The window is an admission heuristic, not a storage bound: a tile already listing keeps
listing whatever it holds (a region grown since the prior, keys appended past its last cut, the open frontier
after it), and certified durable files stay on disk until K covers them. What it removes is the cause of spill
on a fresh prior: rows listed across the whole keyspace ahead of the output. Rows ahead of the output stay near
the window's rows plus one tile per worker, so a cap a fraction of a cold run's spill is expected to hold without
a refused frame (`order` `TestWindowSpillCapHeld`, `inventory` `TestPlannedRunIsTheUnseededRun`: a cap at a fifth of
the unseeded run's spill peak, none refused from the dataset's tiles, the parts identical). Expected, not guaranteed, even on a fresh prior
with exact counts: admission gates tiles, not the listing inside a tile admitted. A tile of 200,000 rows that
splits, whose lower range stalls while an upper range lists 100,000 poorly compressible rows of about 1 KiB, puts
some 100 MB ahead of the output whatever the window; past the cap, its frames are refused as on any run (a
stale prior's grown region larger than the cap crawled so with caps of 2 to 6 MB). Under a small cap many workers
hold fewer tiles under a small cap: past half the cap (the certificates behind the output aside) no tile is
admitted, so the workers wait at the window (`spill`) while the tiles admitted drain. The rows still leave through the one
part writer, so a capped planned run can be bound by it. The read-ahead plans frames inside the tile being drained only (the
plan root stays open). The scheduling changes only when rows arrive: a planned run's parts are the unseeded
run's byte for byte without time cuts, at 1, 4 and 64 workers (`TestPlannedRunIsTheUnseededRun`).

The report's `diagnostics.resources.window` ([counters.md](counters.md#order-stage-and-encoders-run-summary-top-level))
counts the tiles admitted and forced, the tiles grown, the window's rows and what set them, the waits at the
window by the refusal that held them, the drainer's wait for the plan, and the peaks of the tiles held, the
rows charged to them and the bytes held at an admission, and under the spill gate the window it allowed, the most
spill seen behind the output and the certificates it evicted. Tests: `order` `TestWindowBoundsRowsAhead` (a stalled
frontier: workers wait at the window holding no range, the tiles held stay within it, the run completes when
released), `TestWindowSmallerThanATile`, `TestPlanWaitWakes`, `TestPlanFailureStopsTheStream`,
`TestWindowCancelWhileWaiting`, `TestWindowGrowthGuard`, `TestWindowSpillCapHeld`, `TestWindowShrinksToTheSpillCap`; `keyrange` `TestPlanTilesAsTilePrior`,
`TestPlanListsEveryKey`, `TestPlanFailureFailsTheRun`; `inventory` `TestCrashMatrix` (`s3-seeded`, the prior's reader killed
too, and `s3-coarse`, its cuts split behind the window), `TestDurableResumePlannedAcrossTiles` (certificates spanning many tiles); `command`
`TestSIGKILLAtEveryPoint` (`s3-planned`).

## The waits

Every wait is on one of two condition variables under the stage's mutex, and every event that can make a
waiter eligible broadcasts to both; each waiter rechecks its own condition. The one exception is the frontier
window's, which has a third, woken one waiter at a time (below). Each wait is driven to its wait
and released by one event in a test with a deterministic barrier (`hookWait`):

| Wait | Who | Released by | Test |
|---|---|---|---|
| idle (`work`) | a worker, nothing queued and no spilled frame planned to read | a range completing with children (pushed then), frames planned for the read-ahead, the drain ending, a stop | `TestIdleWorkerWakesOnChildren` |
| ahead (`work`) | a worker, nothing queued, the read-ahead holding its share of the budget | the drainer taking read frames until the read-ahead holds half its share or less, the drain ending, a stop | `TestAheadWaitWakes` |
| admission (`work`) | a worker, ranges queued, the budget used and spill unavailable (off, or the disk budget refused) | drained bytes released, bytes released downstream, spill credit returned (a drained range's file deleted), a stop | `TestAdmissionWaitWakes` |
| publish (`drain`) | an emitter of rows facing a full budget; of markers, while the markers alone would fill it; after a refused frame | the same releases, a marker replayed while the total stays full, spill credit, the drainer awaiting its node, a stop | `TestPublishWaitWakes`, `TestMarkerSaturationWakes`, `TestRefusedSpillWakesOnCredit` |
| frontier (`drain`) | the drainer, the range it needs being listed | that range publishing, completing (with rows, children only, or nothing), a stop | `TestFrontierWaitWakes` |
| fetch (`drain`) | the drainer, its next frame being read by a worker (read-ahead) | that read completing, a stop | `TestFetchWaitWakes` |
| segment (`drain`) | a segment worker whose next unit would take the encoders' queues and the units being read or gathered past the row budget (a safety: the workers are sized to the budget when planned) | an encoder taking a batch (bytes released downstream), another worker writing its frames, a stop | `TestSegmentsStayWithinBudget` |
| window (its own) | a worker, nothing queued, the [frontier window](#the-frontier-window) refusing the plan's next tile | one waiter at a time: a tile released (one per tile), the refused tile fitting once rows are handed on or the window's measure grows, and with durable spill the spill ahead drains (checked at the drainer's steps and at every publish), the first rows measured, another worker's admission, a child queued (one per child), spill credit, with durable spill frames planned for the read-ahead (one per read it can start); all at a stop or the plan's end or failure | `TestWindowBoundsRowsAhead`, `TestWindowCancelWhileWaiting` |
| plan (`drain`) | the drainer, every admitted tile drained, the plan's next tile not yet read | the prior's reader handing on a batch, ending or failing (its wake), a stop | `TestPlanWaitWakes` |

The read-ahead's waits are woken on transitions only, not on every frame, so hundreds of idle workers are
not woken per frame: planning signals as many idle workers as can start a read when it queued frames
(refilling at half of its window), and the drainer wakes the workers held at the share once the read-ahead
holds half of it. With durable spill, each signal also wakes a worker held at the frontier window, which waits
on its own condition: refused again, it reads ahead before it waits (`window.wakes.read_ahead`,
`.read_ahead_share`). Without durable spill it does not (`keyrange` `TestPlanStaleManyWorkersSmallCap`: no such
wake). A release of drained
bytes wakes every waiter, not only when it ends a full budget: an emitter of markers
waits for the marker bytes alone, which can fall while the total stays full. A deleted spill file returns
its credit and wakes every waiter, so a worker held at admission and an emitter whose frame was refused retry
at once. Publishing only children waits only while the metadata in memory would by itself fill the budget
(`TestChildOnlyPublishIsAdmitted`, `TestMarkerSaturationWakes`). The run's own `WaitGroup`
waits for providers and spill I/O to return: a stop wakes every condition variable but cannot interrupt
arbitrary I/O, which the command's forced-exit grace covers.

The sink's own waits are outside these: the drainer hands a batch to the sink and waits for it to return,
holding the drained bytes until then. A Parquet router's is `encoder_wait_ns` (a full part queue); a text
sink's is `output.text.sink_wait_ns`. A text file's rows are formatted by `--encoders` goroutines: the drainer
hands each batch, numbered by its order, to their queue (two batches per formatter) and returns; a sequencer
writes the formatted chunks to the one stream in that order, waiting for each (`output_wait_ns`: the
compressor's, a synchronous encoder or every parallel job's slot full, or the file's). A queued batch's row
bytes are charged to the shared budget (`Shared`, as a Parquet part queue's) from hand-off until its chunk is
written or dropped, so the drainer's wait is the queue full and listing waits on the budget as for any
storage. The sequencer's first write failure (the file, or the compressor) cancels the run at once with that
cause, as an encoder's does, since the drainer may be waiting for a page and hand on nothing that would see it;
the output keeps it through the abort, so the run reports it rather than a later deadline or stall
(`TestTextWriteFailureStopsListing`). So does the destination's own first failure, which with parallel zstd
jobs the compressor's background flusher meets after the sequencer has gone idle: the destination writer
records the original error and reports it the same way, and the abort does not replace it
(`TestTextCompressorFailureStopsListing`, `textout` `TestIdleCompressorFailureReported`). With one formatter (stdout, or `--encoders 1`) the drainer formats and
writes itself, and meets a failure in its own write. An abort stops
the formatters at their next batch, drops the queue (releasing its bytes) and joins them before the
compressor. The compressor queues bytes, not rows: its sections are bounded by its jobs (`textout.JobBytes`
each, admitted apart from the budget) and nothing it holds is charged to the budget. A file is installed only after
the run's rows reconcile (emitted, less filtered, plus replayed, against received and handed on) and the sink has
written every row handed on; a stop that lands before the rename, during the final flush or the file's sync
included (`dataset.Pending.CommitContext` checks it just before each rename attempt), leaves the destination as it
was and is what the run reports (`inventory` `TestTextUnreconciledKeepsThePreviousFile`, `textout`
`TestCommitStoppedKeepsThePreviousFile`, `TestCommitStoppedDuringSyncKeepsThePreviousFile`,
`TestCommitChecksRowsWritten`).

## Counting without order

A count (`swath du`, `swath diag count`: no dataset, no text) consumes no row in order, and neither do text rows in
no order (`--no-sort`), so the pipeline runs `order.Count` instead of `Run` for both (`registry.Env.Count`). Workers
pop ranges from a LIFO stack and push a range's children when its `Expand` returns, as in `Run`; rows are counted
as they arrive and dropped, or handed to the text sink. There is no tree, no budget, no drainer and no spill:
memory is the pages in flight (a provider's whole folder, where it reads one whole), each worker's formatted text
batch and the ranges queued for a worker, and the run creates no file but its text
output (`TestCountOnlyHoldsNothing`, `TestUnorderedTextHoldsNothing`). A stop reaches the providers through the emitter: every
`Rows` call, empty ones included, and every `Child` returns the cause once the run has stopped, and a child
handed over then is disposed, never expanded, so a range emitting only children (a wide local directory
with `--no-dirs`) stops at its next child (`TestCountStopsAChildOnlyRange`, with and without empty `Rows` batches
between the children). The report says so: `features.order` false, `spill` absent,
`peak_buffered_bytes`, `peak_ahead_rows` and `max_frontier_stuck_ns` 0.

`order.CountWithSink` hands each range's validated batch to an observer, concurrently from the workers, which
must neither keep nor change the rows: the versions counts, and `swath du`'s per-prefix totals
(`bind` `totalsSink` over `internal/totals`); and the text sink of `--no-sort` (`textout.Config.Unordered`), which
formats a batch on the worker that hands it on, into a buffer of the worker's own, and writes its lines whole under
the output's lock, one batch after another in the order they arrive, so no line is cut by another's and no row
outlives its `Write` (`TestUnorderedWritesWholeLines`). The table, whose widths grow with its rows, is formatted
under the lock. A stop seen before a batch is formatted, or once the lock is held, writes nothing and is the
`Write`'s error, so batches queued at the lock when the run stops are dropped (`TestUnorderedStopDropsWaitingBatches`).
A write that fails is the `Write`'s error, which fails the count; a parallel compressor's failure
seen apart from a `Write` cancels it (`textout.Config.Fail`, `TestUnorderedFailure`). In a count a batch counts
(rows emitted, the versions counts, `--no-sort`'s text rows) once its sink has taken it: the versions are
classified before the hand-off and added after it, as the sink may consume the rows, so a failed write leaves
`versions` plus `delete_markers` equal to `rows_emitted` (`inventory` `TestVersionCountsAgreeOnFailedWrite`). The totals keep no row and no order: a batch sums its rows into
one entry per run of equal prefix at each level (rows of a range ascend, so consecutive rows share them), then
merges into the shared tally under one lock, copying a prefix only when it first enters. Addition and maximum
commute, so the result is the same whatever the ranges' interleaving (`TestTallyMatchesBruteForce`, shuffled
and concurrent batches against a brute-force sum); memory is the distinct prefixes, never the objects, capped
by `--max-prefixes` (a merge past it fails the run, `totals.LimitError`, cause `prefix_limit`). The prefixes are
sorted by byte once, at the end, and written through `inventory.Config.Deliver` after the count completes and
before the run's end is stamped, so a failed write or a stop during it fails the run.

A sink that is an `order.RangeSink` takes the rows in runs instead: the emitter opens a run at a range's first
rows and ends it when the range emits a child or its `Expand` returns. A provider emits a range's rows and
children in key order, so in an ordered count a run is a contiguous stretch of the stream: the range engine
emits `(lo, c]` and only then the children that split `(c, hi]` (splits are owner-side, a range's children are
claimable only once its `Expand` returns, [range engine](range-engine.md)); a local directory emits each
subdirectory as a child right after its own row, which ends the run there. `swath du`'s adaptive view
(`totals.ViewRun`, the `bind` `viewSink`) relies on it: a prefix a run enters after its first row and leaves
before its last is complete, so it is kept only among the 100 largest complete ones of its depth and is
otherwise dropped, its bytes already in its parent; the prefixes at a run's two ends are partial, summed by name
across runs. A `RangeSink`'s run that is an `order.CoveredRun` is also told, in an ordered count whose provider
declares its ranges' intervals (`source.Fencer.Span`, the range engine's), the interval its rows cover: from
the range's lower bound, through its last row or fence at a split (the children start after it) or the range's
end when it returns; a range that listed no row the sink sees (none in its interval, or all filtered out) tells
its interval through an empty run, so that the intervals around it meet (`TestCountCoveredEmpty`,
`TestViewCoveredEmptyRuns`). The view completes an edge prefix inside that interval at once, records the intervals of
the runs that ended, joining those that meet at a bound, and completes a partial prefix cut at a bound once the
stretches on both sides have joined around it (`totals` `view.cover`): the partial prefixes held are then those
cut by the bounds of ranges still listing, a few a range in flight, not one per range listed
(`TestViewCoveredRuns`: 20,000 runs fed in order by eight workers hold at most 24; `TestCountCoveredRuns`). A
dataset's shards are not told (a few, eight a worker): theirs complete at the end. An unordered count (the local source) gives no order inside a run: there
only objects complete in a run. A sink that is also an `order.SubtreeSink` is told when a range that declared
the prefix it owns (`source.Subtreer`, which every emitter adapter forwards: a local directory's range owns
its prefix, its chunks and subdirectories being its descendants) has ended with every range it emitted: the
count keeps a node per queued range, with its parent and its pending descendants, and the worker that settles
the last one reports the prefixes that ended, the deepest first. The view then completes that directory
through the same rule. The 100 largest of each depth are a min-heap a depth, ordered by bytes and then by
key, so which are kept does not depend on the order they complete in; a node below the least of a full depth
is dropped without the lock (an atomic floor a depth), and at the end the partial and pinned nodes join the
heaps' in one cut per depth, so a listing and its dataset hold the same nodes; `--max-prefixes` bounds the local directories being listed and the prefixes kept for a hard
link (an ordered run's partial prefixes are its two edges, a few a range, and count against nothing). A
run's children are counted once: by the run when complete there, else when first summed as a partial prefix.
`TestViewExactOrdered` and `TestViewExactUnordered` check the view against a brute-force tree over random
contiguous runs fed concurrently, and directories completed as their subtrees end; `TestViewLocalBudget`
checks that a local tree and the same rows in order give the same view within a small budget;
`TestCountRuns` checks that each range's rows reach one run per stretch between its children, and
`TestCountSubtrees` that a subtree ends after its runs and its descendants'.

It keeps conservation (rows received equal rows counted, then the pipeline's `reconcile` against the
provider), the progress file's `rows_emitted` counter, and a per-range order check: each range's keys strictly
ascending across its `Rows` calls, and after `Options.After` (`TestCountGuardsEachRange`). A provider that
skips its sort for a count sets `Options.Unordered`, which drops that check and counts every row as a distinct
key; it takes no `After` and no groups (`TestCountUnordered`). The local source does, since names in a
directory are distinct and nothing consumes a count's order. What it does not
verify is the stream-wide guard across ranges: two ranges that overlap, each ascending, are counted
(with `--no-sort`, written) twice where `Run` would fail on the repeated key. Coverage and disjointness are the provider's tiling in
either case, and the object-store providers check it per range: the range engine sends each range's first
request after its `lo`, refuses any key at or below the last one (`lo` first) and trims keys past its `hi`
(`keyrange` `expandRange`), so a service answering out of bounds cannot make two ranges overlap; only
intervals that overlap from the engine's own splits or seed cuts could, which T1, the metamorphic laws and
`TestSeedListsEveryKey` test. A local directory's children are its distinct subdirectories. The guard
across ranges protects against a provider that breaks its tiling and runs on every listing with ordered output. `Count` cannot apply it cheaply: the stream order is a tree walk, and checking it means
keeping each finished range's first and last key until its neighbors finish, the tree `Count` exists to
avoid.

A sink that is an `order.UnreadSink`, a count's or an ordered run's, is told each place a provider could not read
and went on past, as the provider reports it through its emitter (`source.Unreader`,
[providers](providers.md#provider-capabilities)); a stop reports nothing (`TestCountTellsUnread`,
`TestRunTellsUnread`). A library walk is such a sink ([library](../go/walk-a-source.md#walks)), and so is a library
listing with its rows' type erased (`bind.Listing`, which a refresh runs). For a sink that is an
`order.Recovering`, as both of those are, a panic in a provider's `Expand` ends the count or the run with an
error that names it, not the process, its children dropped as at any stop (`TestCountRecoversAPanic`,
`TestRunRecoversAPanic`): a library's listing runs in its host's process. The command's listings let a panic end
the process, as they always have.

### Drawing the view

What `swath du`'s view shows is chosen from the nodes kept above by the public package `reader/du/tree`
(`Select` over `totals` `View.Tree`; `command` `duview.go`; `textout.WriteView`, which names the columns, over
`tree.Render`); the user's account is [the view](../totals.md#the-view). The view takes the
terminal's height less the lines printed after it (the line of totals, the unreadable and lowered-depth lines,
the closing line, the `hint:` lines and the prompt, each counted as it wraps at the terminal's width:
`closingRows`), so its heading and total stay on screen. Line by line, what is not broken down yet (a fold, or
a node shown whole) gives its largest child, a node a fold for the rest too: the one whose child is the
largest, so the largest nodes come first and the largest prefixes open. No line goes to a node under a floor,
the larger of 0.5 % of the total and a quarter of one line's share (`floor`): a long tail of small prefixes
stays in its fold, and the view ends when nothing above the floor is left. A fold of no bytes is left out
unless it holds an unreadable directory. A prefix with one child shares its line with it.

The columns fit the terminal's width: from 100 columns the bar has 20 cells (the rest goes to the paths), around
80 up to 10 while the paths keep room, around 60 none; narrower, the share goes, then the date, then an embedding
program's own columns, the last first (`tree.Render` takes them; `swath du` has none). The size, the count and
the path always stay; a path is written as the other terminal lines write it (a control character as an escape)
and cut in the middle, its end kept, where the line would pass the width. A line passes it only where the room
left for the paths is less than its row's indentation and an ellipsis or, in the heading, than `path`
(`tree.Render` states the rule). Past `--max-prefixes` (the local directories being listed and the prefixes kept
for a hard link) the view keeps fewer levels rather than fail (`View.MaxDepth`) and says so on stderr; the run report's
`diagnostics.totals_view` counts what was kept, dropped and merged ([run report](../reference/run-report.md)).

The tree with shares is the idea of [dust](https://github.com/bootandy/dust) and
[pdu](https://github.com/KSXGitHub/parallel-disk-usage) (both Apache-2.0), implemented from their documented
behavior. It differs in what it leaves out: dust shows the largest entries of the whole tree whatever their
parents, and pdu hides entries below 1 % of the total; Swath folds each parent's smaller children into a
counted line.

## Cancellation

A stop (sink error, provider error, or context cancellation) sets an atomic flag and broadcasts to every
waiter; `ctx.Err()` is not polled on the hot path because it takes a mutex. Workers return, the drainer
returns the first error.

## Spill

When the budget is used up, a range that is not the one being drained spills instead of waiting. Its
emitter writes the rows it would have published to the range's spill file and publishes markers in their
place, so the range keeps listing while a slow frontier holds the output back. A range that ends with
nothing left to publish (its last batch went out with its last page), or with only children, never waits
either. Waiting at a range's end would free nothing and keep the node from being done; on a deep bucket, where
rows far ahead of the frontier keep the budget full, it would leave the drainer listing the frontier alone (one
range in flight of 64, as measured with that wait). Spill does not remove every wait: a worker still waits when the disk budget refuses a frame,
and an emitter of markers waits once the markers in memory would fill the budget by themselves, so at
sufficient scale (hundreds of finished ranges ahead of a stalled frontier) producers wait even with unlimited
disk. On the finite fixture of `TestSpillKeepsWorkersBusy` no worker waits on the budget.

- **Order.** The rows of one range are already in key order, so the drainer replays a range's frames front to
  back when it reaches the markers: no index, no merge, no dictionaries. Frames are written before their
  markers are published, so the drainer never reads ahead of the writer.
- **Active ranges spill too.** The unit is a publish batch of a running range, not a finished range. A
  range larger than the remaining budget therefore does not block on the row budget while the disk budget
  and reserve admit its frames (the waits above); this is what the slow-frontier shape needs.
- **Files.** One file per range under `DIR/.swath/spill/spill-*/` (for a text file, under `.NAME.swath-ATTEMPT-RANDOM/spill/spill-*/` beside it, a directory its attempt made and removes; for stdout, `swath-ATTEMPT-RANDOM/spill/spill-*/` in the temp directory; a dry run never spills). The scratch directory is created exclusively and named for the file and the attempt (`inventory.textScratch`), so two attempts writing sibling files, the same file, or streams never share or remove each other's (`TestTextScratchPerAttempt`); a killed attempt leaves its own, with the file's `.NAME.*.tmp`, for the user to delete.
  Frames are length-prefixed (4 bytes, little-endian), carry a CRC-32C of the payload, and are typed by the
  payload's first byte: `Y` delta rows compressed with zstd level 1 (the default), `D` delta rows
  uncompressed (`--no-spill-compress`), `Z` and `R` plain rows, compressed and not
  (`--spill-plain`, the comparison arm; both flags are diagnostic runtime flags (`swath diag list`), and a resume may
  change them: disposable spill is removed when a run starts, so a resume never reads another run's
  disposable frames, and a durable file's frames decode whatever the flags), and `T` the trailer with the row count. A run writes
  one rows type and its reader refuses every other, so a frame of an unknown or foreign format is never
  decoded. The trailer is written when the range ends and checked after replay. Children have their own
  files, so a parent's trailer says nothing about them.
- **Delta rows.** Within a range rows are sorted, so neighbors share long key prefixes, times cluster and
  storage classes and owners repeat. A delta frame's body is the row count, the storage its decoded rows may
  own (the keys' bytes plus the payloads' `Heap`, an upper bound on what decoding copies), the payload coding
  (contextual or stateless), then per row: the length of the prefix its key shares with the previous key
  (bytes, not UTF-8 units: keys are bytes), the rest of the key, length-prefixed, and the payload. A producer
  with a `schema.DeltaCodec[P]` (S3, GCS and Azure) codes its payload against the previous row's: `s3.Object` writes a flags
  byte, its size as a signed varint (as the plain codec does), its time as the signed (zigzag) varint of its
  difference from the previous time, or the time itself when the difference overflows int64, its ETag as 16
  raw bytes when it is exactly 32 lowercase hex digits (an MD5, as `s3.Object` carries it, quotes stripped),
  as a flag when it repeats the previous one and as the string itself otherwise (uppercase, multipart
  `hex-N`, quoted or empty: only a spelling that round-trips byte for byte is taken raw), and each other
  string as a flag when it repeats the previous row's, else the string. GCS and Azure use the
  [shared payload delta codec](#payload-delta-codec). The filesystem uses its stateless `schema.Codec[P]`
  (`localfs.Entry` writes its present values) inside delta frames; its keys are still prefix-coded. A plain frame holds each key whole and the
  payload through `schema.Codec[P]`. The previous row is the frame's own, reset at every frame: a frame
  decodes alone, without the file before it, which reopening an evicted reader at its position needs, and the codecs hold no state, so one serves every emitter at once (`Schema.Detach`
  uses the stateless codec too). On the fake S3 fixture of `TestSpillFormatsIdentical` delta frames take
  24 B/row against 67 B/row plain (zstd: 22 and 21); the measured runs are in
  [measurements.md](measurements.md#delta-coded-spill-frames).
- **Compressed by default.** zstd level 1 runs over the delta frames: what delta coding leaves are the
  bytes it cannot predict (raw ETags, key suffixes, sizes), and zstd still finds repeats among them,
  while its input is already a few times smaller than a plain frame's, so its CPU cost is bounded by
  the coded bytes, not the rows' logical size. The numbers that justify the default are in
  [measurements.md](measurements.md#delta-coded-spill-frames).
- **Defensive reads.** A frame length is checked against a bound (256 MiB) before anything is allocated, and
  the reader is closed on every error path. A delta frame decodes into storage of its own (an owning
  `schema.Decoder`, 64 KiB chunks): no decoded key or string views the read buffers, which the drainer
  therefore reuses from frame to frame (`TestDeltaFramesRoundTrip` overwrites them after each frame). Its
  header is checked before anything is allocated: at most as many rows as the largest frame its file was
  given, at most as much declared storage as the largest declared, and at most 256 MiB. Every byte the rows
  own is charged to the declared storage, because a few encoded bytes can stand for a 1,024-byte key (a
  shared prefix) or a 32-byte ETag: a frame expanding past it is refused (`spill.decode_refused`). Prefix
  lengths longer than the previous key, lengths past the frame, an unknown ETag form, a foreign payload
  coding and trailing bytes are refused too (`TestDeltaFrameMalformed`), and the stream-wide order guard
  checks every replayed row as before.
- **Readers are capped.** A deep walk leaves a partly replayed file per spilled ancestor. At most 8 drainer
  readers (a 64 KiB buffer and a lease on the file's read handle each) are open; past that the least recently
  used one is dropped and reopened at its position when the drainer comes back to it
  (`TestSpillReadersAreCapped`). The read-ahead reads at most 8 frames at once. A read-ahead read decodes into
  fresh buffers (it runs beside the drainer); only the drainer reuses its own.
- **Read handles** (`order/spillhandles.go`). Every read of the run's spill files leases the file's one read
  descriptor and reads it with `pread`, which is safe concurrently: a frame read at an offset (the read-ahead,
  the segments), a trailer read and the drainer's sequential reader (a `pread` cursor under its buffer, so it
  shares the descriptor and sees frames the frontier's owner appends after it). The handle stays open between
  reads, so a file is opened once for its reads, not once per frame read and again for its trailer; when the
  read-ahead has read every frame, the drainer checks the trailer at its offset on the same handle, with no
  reader opened. Writes still open the file per frame (unchanged). Bounds: `order.MaxSpillReaders` (16)
  is a retention target, not a ceiling: idle handles are kept only while the descriptors open and being opened
  stay within it, the least recently used closed first (`evictions.capacity`), and a miss makes room that way
  before it opens. A leased handle is never closed, so with every handle leased a miss opens past 16: the
  descriptors open are at most the larger of 16 and the concurrent readers (the drainer's 8 readers, the
  read-ahead's 8 reads, the segment workers `inventory.segmentWorkers` admits, more than 16 where the descriptor
  limit allows), the bound descriptor admission priced before; the cache adds none (`peak_readers` counts its
  descriptors). A spill open refused for
  want of descriptors (EMFILE, ENFILE), a read miss's or a frame's write, closes every idle handle and is retried
  once (a write's after the ownership check, before anything is written), and the cache keeps no idle handle for
  the rest of the run (`evictions.low_fd`; `TestHandlesLowFD`, `TestHandlesWriteRetryOnce`, and
  `TestHandlesLowFDLimit` and `TestHandlesWriteAtFDLimit` under a real descriptor limit). Lifetime: a handle is retired, out of the cache at once and closed at its last
  lease's release, when its file is drained (before the unlink, or before a durable file goes back to its
  cache: `evictions.retired`; a lease whose open was under way then gets a descriptor for itself alone, closed at its
  release: `TestHandlesRetiredDuringOpen`), when the file is truncated (an ENOSPC rollback: `evictions.truncated`), and
  every handle when the run stops (success, failure, cancellation) or the output's identity check fails
  (`evictions.closed`). Retirement takes a handle out of the cache; it does not revoke reads: an idle one is
  closed at once, a leased one stays usable by its holders and closes at its last release, and a lease after a
  stop opens the file uncached, for itself alone. Cancellation and the output's ownership checks are what stop
  a stopped or replaced run from publishing. Tests: concurrent reads, retirements
  and evictions on a two-handle cache (`TestHandlesConcurrentReadsAndEviction`, under `-race`), truncation,
  stop and replacement (`TestHandlesTruncation`, `TestHandlesStop`), row and payload conservation at caps
  0, 1, 3 and 16 and in group mode (`TestHandlesConserveRows`, `TestHandlesConserveGroups`), and a durable
  kill and resume with a smaller sort buffer, fewer workers and a smaller spill cap, objects and versions
  (`inventory.TestDurableResumeSmallerBudget`). The report's `spill.read_handles` counts hits, misses (one
  open each, two when the first is refused for want of descriptors), races, evictions by reason and
  `peak_open` (descriptors open at once, opens under way not counted); a recovered certificate's replay
  (`durable_replay.go`) opens its own reader, outside these counters (in `spill.opens` and `peak_readers`); `spill.frame_bytes` and `spill.frame_rows` give the row frames'
  size distribution. A range that spills one frame can at best share that frame's read with its trailer's:
  the writes' per-frame opens and the per-file create and unlink remain (packing tiny ranges is the next
  step).
- **Disposable.** A drained range's file is deleted. Run removes the whole spill directory when it returns,
  on success or failure. A crash leaves at most an orphan directory. The next run on the same output removes it (spill on or off; a failed removal is a warning), under the output
  lock, and the resume relists from the durable frontier. The exception is a journaled run's durable
  spill (next section), which a resume keeps and replays.
- **Memory.** In-memory buffered rows stay within the budget plus one publish batch per worker plus the
  frontier path, with or without spill (`TestSpillKeepsWorkersBusy`). Workers also claim new ranges while
  the budget is full, since their rows will spill, unless the disk budget has refused a frame.
- **Disk budget.** A frame is written only if the live spill bytes stay within the spill cap and the spill
  filesystem keeps a reserve free afterwards (below). The cap is `--spill-budget`, fixed, or by default one
  that follows the disk (`inventory.spillMax`, `order.Options.SpillShare`): the space free on the spill
  filesystem after the reserve (retained certified spill counted as free), all of it for a dataset in a
  bucket (its parts are uploaded from memory), half of it otherwise, as the filesystem is shared: a dataset on
  disk spills under its directory and a text file beside itself, so the output keeps room, and a stream spills
  under `$TMPDIR`, which other programs use. A frame the cap would refuse re-reads the free space
  (`spiller.follow`): when that share of the free space plus the spill already on the filesystem admits the
  frame, the cap rises to it and a standing refusal ends as when credit returns. A frame is tried only when
  something wakes its emitter, and the frontier window stops admission at half the cap, before any frame
  reaches it, so the run's follower (`spiller.follower`, a goroutine the run owns while the cap follows the
  disk, stopped with it) also rereads the free space every 2 s while the cap holds the run back: a frame
  refused, or workers waiting at the window, in publish or at admission; otherwise a tick reads nothing. A
  rise, at a frame or a recheck, wakes every waiter through the follower, which holds no lock of the order
  stage (`TestFrameRaiseWakesWaiters`); a recheck also wakes them when the free space grew under a refusal
  the reserve may have made (`TestRefusedSpillWakesOnGrowth`, `TestWindowFollowsGrownDisk`). An emitter
  tries its frame without the order stage's lock, so room that comes back (credit, a rise) can be woken for
  before it waits: each such return moves a count (`spiller.room`) before its wake, and an emitter whose
  frame was refused tries again instead of waiting when the count moved meanwhile
  (`TestRefusedSpillRetriesOnRoomBack`). So a filesystem grown under a live run (a
  cloud disk resized and its filesystem grown online) is used without a restart, and with free space
  unchanged the cap stays where it started. The cap never falls: the parts written meanwhile take free
  space, and the reserve check, which reads the free space at every frame, guards the disk itself. Where free
  space cannot be measured the default is no cap; a library caller's negative value means none. The report
  says what set the cap (`spill.max_by`: `spill_budget`, `disk`, `disk_half` or `none`), the cap the run
  started with (`start_max_bytes`), the cap in effect at the end (`max_bytes`), how many times it rose
  (`cap_raises`, `TestSpillCapFollowsDisk`) and the follower's rechecks (`cap_rechecks`, `cap_recheck_raises`); `progress.json`'s `order.spill_max_bytes` rises with it. The
  reserve is checked against the filesystem afterwards (`inventory.spillReserve`: one part per encoder at
  full size, at least 1 GiB, so the parts being written, which share the filesystem with the spill directory
  under the output, and the journal and manifest have room; `swath diag list --spill-reserve` sets it; the
  reserve in effect is the report's `spill.reserve_bytes`). The two protect different things and are both
  kept: the cap bounds spill's own use, the reserve what spill may take from the parts and from other
  processes on the filesystem, whose use the cap cannot see. A refused
  frame is not an error: the emitter waits on the reorder budget, as with `swath diag list --no-spill`, and retries after the
  drainer moves. An ENOSPC or EDQUOT (a full quota) on a frame of rows is handled the same way after truncating the torn frame; one
  that cannot be undone, or on a trailer, stops the run (resumable: nothing durable is lost). A
  range's bytes return to the budget when its file is deleted after replay, not frame by frame: a consumed
  frame's bytes stay on disk until the file goes (punching holes is not portable, and a range's file is
  deleted at its trailer), so live spill is what the disk really holds. Trailers (a few bytes) are
  always admitted, and concurrent emitters can each pass the free-space check before either writes, so the
  reserve can be undershot by at most one frame per worker; the reserve is checked, not held, so parts
  being published can use it too (what a frame read back may claim: **Defensive reads**, above). A spill marker (the item a node keeps per frame on disk) counts its own
  size against the row budget: after a spill, markers and children are admitted without a wait unless the
  markers in memory would by themselves fill the budget, and a marker's bytes are released when its frame
  is replayed (`TestSpillMarkersInByteMode`, the one order test in byte mode). A failed run closes every
  open spill reader. The report's `resources` carries `peak_nodes`, `peak_markers`, `peak_ahead_rows` (rows received and
  not yet handed on, in memory or spilled), `max_frontier_stuck_ns` (the longest interval in which the
  drainer handed nothing on, closed on every drain exit, so a canceled or failed run reports its last
  stall: `TestInterruptedRunReportsStall`; the interval is closed after the final flush, so a last sink write that
  blocks counts: `TestFinalFlushReportsStall`) and, under `spill`, `peak_bytes`, `peak_readers`, `max_bytes`,
  `reserve_bytes`, `dir` and `fs_type` (the spill filesystem: on `tmpfs` spill is memory, and the run warns
  at its first rows frame spilled, `order.Options.Spilling`; a run that never spills does not: `TestTmpfsSpillWarning`); `progress.json` carries the same as live values with their peaks
  under `order` (`nodes`, `markers`, `spill_readers`, `spill_bytes`, `ahead_rows`, each with a `peak_` twin),
  with `spill_max_bytes`, `spill_reserve_bytes` and `spill_pressure_since`: since when spill has stood refused
  (the spiller's `full`) while workers wait on it, in publish or at admission, recorded where either changes
  under the spiller's refusal mutex. It is present only while that holds and listing is not done; since `full`
  clears at every credit return, a wait that comes back within 30 s keeps its start (`TestSpillPressure`). The command's watchdog reads it (`spillWatch`): the `spill_pressure` event at 2
  minutes, and `--spill-wait-timeout`.
  The stage's `Stats` carry `SpillPeak` and `SpillRefused`, the report's `spill.peak_bytes` and `spill.refused`
  (`TestSpillDiskBudget`: a cap at a quarter of the uncapped peak is held with identical output; a reserve
  larger than the disk spills nothing).
- `swath diag list --no-spill` restores waiting on the budget.

### Read-ahead

After listing ends, or wherever nothing is queued, the workers are idle while one drainer replays the spill:
read, decode, order check and hand-on, frame after frame (on Batch at 256 workers about half of a sorted run's
wall time, every worker idle). A finished node's items never change, so the frames the drainer replays next are
known before it reaches them, and idle workers read them ahead of it (`order/readahead.go`):

- **Planning.** Each spill marker records its frame's offset, size and the budget units its rows were
  published with. The drainer plans: a cursor walks the finished nodes ahead of it in drain order and queues
  each marker it meets (at most 64 frames, `aheadFrames`, refilled at half; at most 1,024 items per step,
  `aheadScan`). It enters finished nodes only, and restarts at the drainer's position whenever nothing is
  queued: the drainer may then have passed it, or a node it stopped at have been compacted since.
- **Reading.** An idle worker (nothing queued to list) claims the next queued frame, reads it with one
  `pread` on its file's read handle and decodes it through the same frame decoder as the drainer's own reads
  (frames are independently decodable); at most 8 at once (`aheadReads`), each with its own zstd decoder,
  and at most one fewer than `GOMAXPROCS`, so the drainer keeps a processor. With one processor there is no
  read-ahead: an idle worker's read would only take turns with the drainer (on Batch, one core, the three
  largest lists ran 5 to 11 % slower with it), and the drainer replays alone (`max_reads` 0,
  `TestReadAheadOffOnOneProcessor`). Planning wakes as many workers as can start a read (`Signal`), not every
  idle one.
- **Order.** The drainer takes frames from the head of the queue: it must be the marker the drainer is at,
  or the run fails with an invariant error. A frame still queued is read by the drainer itself; one being
  read is waited for (`fetch`); then the drainer only checks order and hands on. Its sequential reader skips
  the frames read ahead (reopened at its position), so the trailer check still counts every row.
  `TestReadAheadKeepsOrder` (random node shapes, frame sizes, budgets and compression) matches the oracle
  row for row, and every spilled frame is replayed exactly once through one path.
- **Memory.** A claimed frame's rows are charged to the row budget until the drainer takes them, so producers
  still listing see them. Past a full budget the read-ahead holds at most a quarter of it (`aheadShare`, as
  the awaited node's lead), or one frame when it holds nothing; a worker past that waits (`ahead`)
  (`TestReadAheadMemoryIsBounded`).
- **Failure.** A frame that fails its CRC or its decoding fails the run when the drainer reaches it: the rows
  before it were handed on, none of its own or after (`TestReadAheadCorruptFrame`). A stop wakes both waits;
  every read releases its lease (a stopped run's handles are closed at their last release), and the run's
  `WaitGroup` waits for reads in flight
  (`TestReadAheadCancelMidReplay`).

The report's `diagnostics.resources.drain.read_ahead` and the drainer's times (`replay_read_ns`, `ahead_wait_ns`,
`order_check_ns`, `sink_write_ns`; fields in [counters.md](counters.md)) say what the drainer spent its time
on. The drainer's times accumulate over the whole run, not the tail alone, so they split `tail_ns` only to the
extent that the tail is most of the run: then a drainer whose `sink_write_ns` dominates is bound by the sink,
one whose `replay_read_ns` or `ahead_wait_ns` does, by the spill read-back. On one processor the drainer may
replay every frame before an idle worker is scheduled: `drainer_frames` then counts them all.

### Segments: parts written in parallel after listing

The read-ahead removes the replay from the drain, but on Batch (16 cores) the tail stayed at half the wall:
the drainer hands rows to one open part at a time, and one part encodes one page at a time, so more encoders
did not help (`sink_write_ns` 86 % of the tail, unchanged from 5 to 16 encoders). Queuing a later part's rows
while an earlier one encodes would hold a whole part's rows in memory (a median 13.9M rows). So once listing
is done, the order stage cuts the rest of the stream into parts itself and writes several at once
(`order/segments.go`, `parquetout/segments.go`):

- **When.** Listing is done (every range finished, so the rest is immutable; a resume's reused certificates
  are not listed, so listing ends with the gaps around them), the sink states its cut rule
  (`order.Segmenter`: the Parquet router once part 0 has frozen its size ratio, and no recovered boundary,
  `parquetout.Options.Cut`, lies ahead), at least two encoders are admitted and two processors are spare
  beside the drainer's. With two processors or one nothing changes.
- **How many workers.** Each feeds one part's writer and reads one frame at a time: at most the encoders
  admitted after listing (each writer's working set, `parquetout.EncoderBytes`, is that admission's), one per
  processor beside the drainer's (`spareProcs`), and the descriptors (`inventory.segmentWorkers`: the 16
  spill descriptors reserved at admission, whose drainer readers close when segments begin, plus what the limit
  leaves beside the workers' connections, the part files and the reserve), and at most one per two processors
  (at least 8, `minSegmentWorkers`): a worker drives its part's encoder too. And the row budget, at plan time:
  each worker holds at most the next unit it reads (a spilled frame) or gathers (rows in memory), the batch it
  gathers, the batch its encoder writes and its part's queue (`dataset.SegmentPlan.Queue`, two batches; the open part
  the first continues has the serial part's 16-batch queue, and the router holds that segment to two queued
  batches as well, with tokens returned as its encoder takes them; and a worker closing a part waits until its
  encoder has taken that part's batches, so it holds one part's queue at a time): consecutive rows, priced at the heaviest run of that many
  consecutive rows in what is left, so a cluster of long keys is priced as such (`segmentShare`); the
  workers are as many as that fits in the budget, less what the encoders' queues already hold
  (`budgetWorkers`), and one only leaves the tail serial (`row_budget`). The report names what decided
  (`workers_by`) and both sides (`per_worker_bytes`, `free_bytes`): when `workers_by` is `row_budget`, a
  `--sort-buffer` larger by (workers wanted − `workers`) × `per_worker_bytes` restores the workers the encoders
  and cores allow. Measured: at 16 vCPU 8 workers
  beat 15 (0.75× against 0.81× of the serial build's wall over 64 lists); on sentinel-cogs (1.09B keys, 32
  cores), on the build that introduced segments (#281, 2026-11-08), 31 workers bought 10 s of a 140 s tail
  over 8 and cost 3 GB of RSS. On the 0.4.0 release, 1,024 workers, the same bucket's tail took 87 s with 16
  segment workers (`workers_by` `processors`;
  [measurements](measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)).
- **What bounds the tail.** On sentinel-cogs with 31 workers on that build the segments' time split 1,724 s writing
  (the parts' encoding), 714 s reading spill frames and 621 s decoding them: about 68 % of 32 cores through
  the 140 s tail. On that build the tail was CPU-bound on Parquet encoding and spill read-back, and was
  judged near its floor on that machine, with cheaper encoding per row or overlapping the drain with listing
  (claiming nearer the publish frontier) as the next levers, not more workers. The 0.4.0 release measured the
  same bucket on a 32-vCPU machine with a tail of 87 s (16 segment workers, 32 encoders, at 1,024 listing
  workers; [measurements](measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)),
  so 140 s was not the floor on 32 cores; which change shortened it was not measured. Before listing is done
  nothing changes either: the drainer walks the tree as always, and it asks again each time it has handed rows
  on while the rule cannot be stated yet.
- **Where the parts end.** Every spill marker records its frame's rows and their logical bytes
  (`schema.LogicalBytes`, summed when the frame is written); in-memory rows are summed when the rest is
  listed. The cut follows the router's rule exactly: a part closes after the row whose logical bytes bring it
  to the frozen limit, or else at `--part-max-rows` rows. A frame that may hold a boundary is decoded
  to find the row; the others pass whole. The first segment continues the open part. So the parts are the
  ones the serial drain writes, row for row, and their bytes the same (`TestSegmentsCutWhereTheSinkWould`,
  2, 3 and 8 encoders admitted against the serial drain, with and without a row cap). In group mode a
  boundary inside a key's group moves to the next key change, as the router's deferred cut does
  ([Repeated keys and the drain tail](#the-order-guard)).
- **The part interval stops.** Once segments begin, the rest is cut by size and row count only:
  `--part-interval` closes no part in the tail. Its purpose, a recent durable point behind a slow frontier,
  does not arise there: every row is listed, and the parts publish as fast as they encode. With
  `--part-interval 0` the parts are identical either way; with it on, boundaries already depend on timing.
- **Order.** A worker takes the next segment, opens its part in order (ordinals stay dense), reads its
  frames on their files' read handles, checks every row against the one before (the first segment also against the
  drainer's last key), and closes the part. The router publishes in ordinal order, each part checked against
  the one before it (`adjacent`) before it is journaled, so a later part never becomes durable before an
  earlier one; the order stage checks each seam again. A seam that descends stops the run before the first
  row of the later segment is published (`TestSegmentsSeamError`; `TestSegmentsDescentAtASeam`: a descent at
  exactly a seam, into a sink with no adjacency check, is the stage's check alone). Every spill file's trailer is checked
  against the rows the drainer and the segments replay from it before any segment opens
  (`TestSegmentsTrailerFailureClosesNoPart`), including the file of a range whose every frame the disk
  budget refused, which holds its trailer alone (`TestSegmentsRangeWithEveryFrameRefused`), and the last
  segment does not close its part: it hands it back as the router's open part, which the router's `Close` marks final once the stage's conservation
  check and the pipeline's reconciliation have passed, as on the serial path. A resume therefore never
  finds a final record from a run that failed its checks.
- **Locks.** The drainer calls the router without the stage's lock: the router's interval cut holds the
  router's lock while it waits for part 0's encoder, whose byte accounting wakes the stage under its lock
  (`TestSegmenterCalledUnlocked`). `BeginSegments` stops the interval cut and states the rule in one step,
  so no cut closes the open part after it was planned against; `AbandonSegments` restarts it when the rest
  turns out to be one part. The read-ahead's reads in flight end before the segments read.
- **Failure.** Any failure stops every worker. A segment that did not finish leaves its part unclosed, and
  the router's abort discards it: no partial part is published (`TestSegmentsFailureClosesNoPart`). The
  parts before it that finished may publish, in order: a durable prefix, as always. A segment refused at the
  part ceiling (`dataset.MaxParts`) waits for the part before it to publish, but not past a cancellation, and
  gives its encoder slot back: a failed segment's part is never published, and the abort that discards it runs
  only once every worker has returned (`TestSegmentPastLimitCancels`). A process killed inside
  the tail (segments planned, a segment's part published with later ones open, every row handed on with the
  last part held) resumes from that prefix like any other run, and with `--part-interval=0` the resumed
  parts are the uninterrupted run's, byte for byte (`TestSIGKILLInSegments`).
- **Memory.** When listing ends the tree holds about the row budget (spill keeps it there), and its rows stay
  until the drain ends; the serial drain adds a frame and its part's 16-batch queue on top. What the segments
  add beside the tree stays within one more `--sort-buffer`: the encoders' queues (`Shared`: every part's
  batches from the moment they are queued until its encoder has written them, what the serial drain left in
  the continued part's queue included) and the units the workers have read or gathered and not yet written. The workers are sized
  to it when planned (above), so each holds its share; a worker still reserves a unit's budget bytes before it
  reads or gathers it (`segReserve`) as a safety: past the budget it writes the batch it has gathered, then waits
  (`segment`) for the encoders or the other workers to release, and goes on alone when nothing is held, so
  the tail never stops. What a queue counts is what it keeps: a segment that hands on a span of a unit (a
  frame decoded whole, or a chunk of rows in memory, cut at a part boundary) copies the span
  (`Schema.Detach`), so the batch does not keep the whole frame alive, and once the segments are committed the
  tree's items drop their rows and the last segment to read a unit drops the stage's reference to it
  (`TestSegmentsReleaseSpanStorage`: eight workers, each with a span of its own decoded 1,000-row frame queued,
  encoders held: within 3 MiB, about 9 before). The seam keys a finished segment leaves for the seam check are
  copies too, so a finished part keeps nothing of its rows (`TestSegmentsCompletedPartsReleaseStorage`: about
  1,200 finished parts, spilled or in memory, within two budgets when the last segment finishes). `TestSegmentsSizedToBudget` plans exactly two workers at 1,000-byte keys among
  220-byte ones into stalled encoders: they wait fewer than 16 times and hold within the budget;
  `TestSegmentsStayWithinBudget` understates the share so that the safety must hold the bound. Beside its writer and that share a worker
  holds one batch of row headers, and the read-ahead stops when segments begin.

The report's `diagnostics.resources.drain.segments` (fields in [counters.md](counters.md)) gives the engagement `reason`,
what sized the workers (`workers_by`, with both sides of the plan), and the time's split. A tail whose
`write_ns` is most of `time_ns` is bound by the parts' encoding; one whose `read_ns` is, by the spill disk;
`budget_waits` well above zero means the plan's share was short and the safety gate held the bound.

- **Durable files.** The read-ahead and the segments read a durable spill file's rows frames as they read a
  run-private file's, by the offset its marker records (a header or capture frame may precede a rows frame:
  the offset is the rows frame's own), checking the CRC; the drainer's reader skips to the end of a
  frame read ahead, past any capture frame before it. The segments check a durable file's trailer (its total
  rows) before any segment opens, and once they are done hand each file they finished back as the drainer's
  trailer read would: a run-private file removed, a durable one to its cache (`drainedFile`: retired when K
  covers it). The report counts what the segments read: `durable_files_read` and `durable_boundaries`.
- **Reused certificates.** On a resume a reused certificate is a replay range, which no worker lists, so it
  does not count toward the end of listing: listing ends when the gaps around the certificates are listed
  (`timings.provider_finished_at`, and the encoders admitted after listing with it). Before that the drainer
  replays a certificate it reaches as always, and so it does after listing until the segments are planned,
  which needs the router's cut rule: a resume whose interrupted run published no part has no frozen part
  limit and states its rule only once its own part 0 has closed by size. The certificates it has not reached
  by the time the segments are planned are the segments' (#288): `flatten` notes their replay ranges in drain order, and the plan
  reads their files before the cut (`scanCert`, at most one per spare processor and eight at once, on the
  descriptors of the drainer's readers, closed first). The scan reads each file once, sequentially, and
  checks it as the drainer's replay does (each frame's CRC; every key in `(cs, ce]` and ascending, or in
  group mode repeating the one before; the trailer's captured count). It keeps no row: each captured frame
  holding a row above `max(cs, K)` becomes a unit with its offset and size, the rows above, their logical
  bytes, the frame's budget bytes and the rows to skip at its head (the frame that holds K). The cut needs
  those rows and logical bytes, and neither the file nor its ledger record has them by frame, so the scan
  reads the certified rows once more than the drainer would. Each scan holds one frame at a time and reserves
  it first, as a segment worker reserves a unit (`segReserve`; `scanHold`: its 64 KiB read buffer, three times
  the largest storage a frame of the file declared, and its rows' headers), so the scans stay within the budget
  beside the tree. The bytes they read are the run's progress (`progress.json` `scanned_bytes`, in `advance`):
  a scan of a large certified tail hands no row on, and is not stopped as stuck for it. Only the merged units
  are kept, 104 bytes per certified frame above K, uncharged, until the tail ends: 2 to 4.5 MB per GiB of
  certified spill at 25 to 55 bytes a row and about 1,000 rows a frame. A fresh run's tail holds a unit as
  well per spilled frame, but its frames are bounded by the 88-byte markers the budget admits; a certified
  tail is bounded by the spill cap, so past about Budget/88 frames (300 to 650 GiB of certified spill at a
  1 GiB `--sort-buffer`) a resume holds more than a fresh run would. A segment reads such a frame by its offset,
  checks its CRC again, accepts any rows frame type (an earlier attempt may have spilled with other flags),
  and checks its rows against the scan's. Accounting is the drainer's replay's: the rows are received and
  replayed (`listed - filtered + replayed = received = rows`), and the cache counts `replayed_rows`,
  `replay_skipped_rows`, the certificate and its requests saved once the segments are written.
  The segments hand a certificate back (`drained`, then `drainedFile`) only after every segment is written,
  so while one may still read it, it is undrained: neither K, whatever the published segment parts advance it
  to, nor eviction (of drained files only) retires it. A crash anywhere in the tail leaves the file and its
  record, and the next resume replays from `max(cs, K)`. A certificate whose scan fails stops the run before
  `BeginSegments`, so no segment is opened; the resume validates the file again (a damaged frame is
  `rejected.corrupt` and its interval listed). `spill-replay` is reached at each certificate's scan and
  `spill-replay-frame` before each certified frame a segment reads, so the recovery points keep their meaning
  on either path. `TestSegmentsReplayCertificates` (a certificate straddling K, part and segment boundaries in
  certified frames, no certificate drained or retired while K moves at every part; the uninterrupted run's
  parts), `TestSegmentsCertificateScanFails`, `command` `TestSegmentsReplayDurableFiles` (resumes engaged
  and killed in their tail at `faults.SegmentPoints`, `spill-replay` and `spill-replay-frame`) and `inventory`
  `TestVersionsSegmentsReadDurableFiles` (a versions resume) cover it. The report counts the segments' share:
  `certificates_read`, `certified_rows` and `certificate_scan_ns`, beside the resume's `replayed_certificates`.

## Payload delta codec

`schema.AppendDelta(dst []byte, prev, cur schema.DeltaFields) []byte` and
`schema.DecodeDelta(d *schema.Decoder, prev, cur schema.DeltaFields)` implement the GCS and Azure payloads'
field encoding. Each provider selects fields in its own spill order using `DeltaFields{Ints, Strings}`;
previous and current lists must have equal lengths, every pointer must be non-nil, and at most eight strings
fit the mask. These are programmer preconditions. The helper owns no field selection or null policy.

The byte contract is one string-repeat mask byte, then each integer's signed varint of
`int64(uint64(cur) - uint64(prev))`, then each changed string as an unsigned-varint byte length followed by
its raw bytes. Mask bit i means string i repeats; unused mask bits are invalid. Decoding adds the integer
difference with unsigned wrapping arithmetic and converts back to `int64`. This preserves integer extremes
without an absolute-value fallback. Repeated strings share previous storage; changed strings use the
`Decoder`'s storage and owning budget. Malformed or truncated data fails through the decoder.

GCS current objects and generations and Azure blobs use this helper. S3's payload codec has its own flags
and absolute-time fallback, described in [delta rows](#spill); it does not use this encoding.
`schema` `TestDeltaExtremeIntegers`, `TestDeltaRepeatMasks`, `TestDeltaMalformed` and `TestDeltaOwningBudget`
cover the helper. `TestDeltaHistoricalBytes` in each of `source/gcs` and `source/azblob` pins fixed payload
vectors as well as round trips, so shared implementation alone cannot establish byte compatibility.

## Durable spill

A journaled run keeps the spill files that certify their rows: a resume replays them
instead of listing those keys again. The design record is the durable-spill contract; this section is what
the code does (`order/durable*.go`, `listing/journal.go`, `keyrange` fences).

- **Fences.** A range engine range (`keyrange`, S3, GCS and Azure) declares coverage through the emitter
  (`source.Fencer`): `Span(llo, hi, open)` before its first row, `llo = max(lo, after)`, so after an unsafe
  resume key the logical start is K, never the request bound below it; then a fence after every page (its
  cursor), at a split (the split cursor, before the children) and at its end (`hi`, or ⊤). A fence is
  declared only at a bound the provider accepts or at K, never below K; the seed and resume wrapper ranges
  and the sequential chain declare nothing. The adapters between provider and order stage (`source.Erase`,
  the filters, the object-size counter) forward both calls, `Fences` and `Replay`
  (`bind` `TestWrappersForwardDurableSpill`), and the provider says it fences (`source.Fencing`); durable
  spill engages only then. Fences are not items: the emitter keeps, for its unpublished list, the index of the
  first fence in it and the latest fence (O(1)), so a wholly filtered page costs nothing and fences never
  accumulate (`TestDurableZeroRowCertificate` allocates nothing per fence). A fence after a child certifies
  nothing (`TestFencesHoldTheContract` holds every range to these rules on random keyspaces, splits and
  resume keys, unsafe ones included).
- **Capture.** When a range first spills with a free slot it gets a durable file in
  `DIR/.swath/spill/durable/`. Its capture starts at the first fence of the list being spilled: the rows
  before that fence are written as pre-capture frames, then the `C` frame (`cs`), then the rest; a fence
  lies between items, so no frame straddles `C` (`TestDurableCertifiesExactRows` at page sizes 1, 999, 1,025
  and 3,000 against the 1,024-row publish batch). With no fence in the list the capture is pending until a
  later spill finds one; a pending range that publishes rows to memory meanwhile counts
  `capture_pending_dropped`. Once capturing, every batch of rows is a frame, budget full or not, until the
  seal. One that would go to memory instead (the drainer awaits the range, or a refused frame with room in
  memory) abandons the capture: the file then serves the live run only, keeps one trailer at its end,
  uncertified, and its slot and history go back (`TestDurableAbandonThenSpill`).
- **Slots and history.** One non-blocking reservation takes a certificate slot and two ledger records (its
  seal and its retirement); without either the range spills disposably, as before (`no_slot`,
  `history_exhausted`), so admission never holds the frontier (`TestDurableSlotsFull`). Both limits scale
  with the spill the attempt may hold (`order.Limits`): one slot per 64 KiB of the spill cap when the run
  starts (a cap that follows the disk and rises later leaves them as they were), or without a cap of the
  spill filesystem's free space when the run starts (on a resume the certified files it kept count as
  free in both), at most 262,144 slots, the metadata ceiling, reached at 16 GiB (10,000 when neither is known; below 16 MiB
  durable spill is off, `durable_off`), and a history cap H of four records per slot, at least 40,000. H
  bounds the ledger's retained prefix plus outstanding reservations; on a resume the prefix's record count is
  what counts, so history a truncation dropped is refunded (`TestDurableHistoryRace`: racing captures never
  pass H). The report says what the limits derive from and what bound the slots (`limit_bytes`;
  `limited_by`: `spill_cap`, `free_space`, `metadata` or `fixed`).

  The limits were fixed at 10,000 slots and H = 40,000 until they bound billion-key listings, which spill
  nearly every range ahead of the output at once ([measurements](measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13)):
  73,081 spilled ranges, 20,000 sealed. One slot per MiB then still ran out on listings of 200 to 600 million
  keys at 2,048 workers, whose ranges are small: 16 of 28 had `no_slot` above 0, and those resumes replayed as
  little as 35 % of the keys from certificates where the others replayed 93 to 97 % ([measurements](measurements.md#durable-spill-slots)).
  Their spill cap was 220 to 450 KiB per spilled range, so one slot per 64 KiB admits every range, and the
  metadata ceiling, not the spill, is what bounds the slots from a 16 GiB cap. The 64 KiB keeps the ledger
  proportional to the spill below the ceiling. A listing whose ranges spill less than 64 KiB per range of its
  cap on average, past 262,144 live ranges, or whose spill turns over more than about twice within one ledger
  (the ledger is never compacted), still runs out (`no_slot`, `history_exhausted`, `metadata_exhausted`) and
  relists those ranges after a crash.
  The bounds, per 64 KiB of the spill the limits derive from: in memory one live certificate; and
  whatever the spill at most 512 MiB of certificate metadata. Each certificate is charged what it holds
  (`certMetadata`: 512 bytes for its `Cert`, file name and recovery's ledger entry and map slot, plus its three
  keys with the allocator's rounding; 893 bytes with 99-byte keys, 4,016 with 1 KiB keys, measured above what
  recovery holds by `TestDurableMetadataCharge`) from its seal, or recovery's reading of its record, to its
  retirement. A seal past the bound is not certified (`metadata_exhausted`: the file serves the live run,
  its slot and history go back; `TestDurableMetadataBound`), and recovery cuts the ledger before a record
  past it (`ledger_cut`). A sealed or recovered certificate keeps no other key: its range bounds and first
  key are dropped once written, and its keys are its own copies. The slots stop at 262,144, the bound at a
  2 KiB charge (keys of about 300 bytes), which holds 590 to 720 GiB of spill at 2.3 to 2.8 MiB per range (a
  `--spill-budget none` run on a 4 TiB disk stops there, `limited_by` `metadata`); with longer keys the bytes
  bind first. On disk, per slot, at most two certificates' records, a seal of at most 56 bytes plus its
  three keys and a 26-byte retirement each: about 1.2 % of the spill with 100-byte keys and under 10 % with
  1 KiB keys (`TestDurableLimits`). At the ceiling, H = 1,048,576 records bound the ledger at about 200 MB
  with 100-byte keys (1.6 GB with 1 KiB keys), against a spill cap of at least 16 GiB, and recovery's scan,
  which read 100,000 records of 100-byte keys in about 40 ms from the page cache
  ([measurements](measurements.md#durable-spill-limits-2026-11-14)), at about 0.4 s plus the disk read. A
  1 GiB cap has 16,384 slots and H = 65,536: at most about 12 MB of ledger with 100-byte keys. Below 625 MiB
  H stays at its 40,000 floor, so a 16 MiB cap (256 slots) may still write about 7 MB of ledger.
- **Seal.** After `Expand` returns and its last batch is published, outside the order mutex, a capturing
  file whose last fence closes it (no row after it) is sealed with `ce` that fence: the trailer and tail are
  written, the file is fsynced, and its record goes to the flusher; the node is marked done only then, and
  never waits for the ledger. A seal error is latched (the run stopped) before the node is done or its
  children exposed (`TestDurableSealErrorStopsRun`: the output is a prefix of the oracle). A capture that
  started at its closing fence certifies nothing and is abandoned (`empty`); rows after the last fence
  (`unfenced`), or a stop or failed ledger at the seal (`stopping`) abandon too.
- **File format.** Frames (the journal's envelope: length, CRC-32C over the length and the
  payload): `H` (magic, format version 1, run UUID, file ID, the journal identity's digest, the row codec ID
  and its version, the writer's frame limits, the range's logical bounds), the rows frames (the disposable types, each
  decoded whatever the run's flags), `C`, `T` (total and captured rows, flags, `cs`, `ce`, first and last
  captured key, the trailer's offset, the CRC-32C of every byte before it), then a 16-byte tail (the
  trailer's offset and the magic). Files are named by their random ID; nothing depends on a path or inode.
  Disposable spill files keep the version-1 frames above. The durable row codec revision is 1; a file whose header names another codec or revision is rejected as
  `rejected.codec` and its intervals are relisted.
- **The ledger** (`spill/durable/ledger`) is a file of its own, not journal frames: the part journal keeps
  its single committer and its strict corruption rule, and no cache failure touches it. Its first frame is
  the magic, its version, the run UUID and the identity digest; then `sealed {file_id, cs, ce, ce_open,
  rows, last_key, bytes, file_crc}` and `retired {file_id, reason}`. Recovery reads its durable prefix, up
  to the first invalid frame or the end, and truncates (and syncs) it there before any append: interior
  damage, a torn tail and frames persisted out of order all reduce to a shorter prefix, safe because every
  certificate is then validated against its self-describing file. A foreign or unreadable header discards
  the ledger and every spill file (`TestDurableLedgerPrefix`).
- **The flusher** belongs to the attempt's cache (`order.Cache`), not to `order.Run`. One goroutine owns
  every ledger append and every durable file's unlink: per cycle, at most every 100 ms, a sync of
  `spill/durable/` (covering every name handed to it), the queued records, a ledger sync, then the queued
  unlinks, with `Lock.Verify` immediately before each of these mutations, not once per cycle: a
  replacement while an earlier step was blocked stops the next one (`TestDurableReplacedMidCycle`). It never takes the order mutex, and no code holding that mutex takes the ledger mutex
  (`ledgerOrder` asserts it in the durable tests). An unlink's credit lowers the live spill bytes and
  signals a one-slot channel that `order.Run`'s waker turns into a wake (`TestDurableCreditWithoutOrderLock`:
  credit returns with the order mutex held throughout). A ledger failure latches: no new slot, queued
  records dropped (recovery relists), but unlinks go on, so eviction still returns credit
  (`TestDurableLedgerFailureEvicts`). The output's replacement, or an unlink failing other than for a
  missing file, stops the flusher and cancels the run with that cause.
- **Shutdown.** A stop sets the cache stopping (no slot or seal starts after it); `order.Run` joins its
  workers (seals in flight finish), closes its readers and its waker; the router's `Close` or `Abort`
  finishes, its part records still moving K; then the listing detaches the K callback and closes the cache
  (the queue drained, the flusher joined, the ledger closed); on a commit `spill/durable/` is removed after
  the manifest is installed. A failure keeps it for the resume.
- **Retirement.** After each part record the journal stores K in the cache and returns. A sealed file is
  retired (`published`) once K reaches `ce` and its reader has closed, whichever comes last; neither waits on
  the other (`TestDurableRetireDefer`). A drained certificate stays charged to the live spill bytes until
  its unlink; a refused frame evicts the oldest drained one (`evicted`, never an undrained file:
  `TestDurableEviction`), and so does the frontier window while live spill is past half the cap, oldest first
  until enough is evicted, the files retired and not yet unlinked counted as evicted
  ([spill behind the output](#the-frontier-window)). A live-only durable file is unlinked when drained.
- **Recovery** (`order.RecoverDurable`, after the parts' recovery, single-threaded, through the output root,
  `Lock.Verify` immediately before each mutation: every directory sync, ledger write, sync and truncation,
  every unlink): K from part records only; the ledger's prefix, bounded by the format rather than by
  trusting the writer, within the largest limits any attempt has (262,144 certificates, 512 MiB of their
  metadata, H = 1,048,576), never
  the resuming attempt's, which depend on the free space it finds: the scan stops where the records kept plus one retirement owed per live certificate
  (written by recovery, or reserved for an accepted one) would pass that H (`TestDurableRecoveryHistory`), and before a sealed record that would make more
  certificates live than that; the ledger is truncated there like a damaged
  tail (`ledger_cut`), and the files named after it are orphans (`TestDurableRecoveryBounds`;
  `TestDurableRecoveryPastFixedLimits` recovers, starts and replays a planted state past the old fixed bounds,
  killed mid replay and recovered again);
  the directory streamed, every file no record names unlinked (`orphans`); every recorded file validated: regular, its recorded length and CRC, every frame's
  CRC, the header (run UUID, file ID, identity, and a row codec ID and version this run replays: another is
  `rejected.codec`, its interval a live gap, decided here rather than at replay), every rows frame's claimed rows and storage within the
  header's limits and the hard ones before anything sized by them is allocated (zstd frames decoded under
  the bound), one `C` equal to the record's `cs`, a certified trailer equal to the record, and the tail
  (`TestDurableCorruption`). Then: `ce <= K`, missing, corrupt, foreign, other-codec or overlapping certificates are
  retired (`retired.recovery`, `rejected.*`); recovery appends and syncs those records, unlinks, syncs the
  directory, and only then does the attempt start its flusher, after applying its own caps (the
  highest-keyed beyond the slots or the spill cap: `rejected.budget`). A crash anywhere in it reclassifies
  identically.
- **Recovery replay.** The accepted certificates become replay ranges: the engine's resume tiling
  (`keyrange.aroundReuse`, seed or not) emits one at each certificate's position and tiles only the gaps
  between them, their edges as bounds (`TestReuseTilesAroundSpans`: the gaps and the replays tile (K, ⊤],
  and no data request starts inside a certificate). No worker lists a replay range, and it does not count
  toward the end of listing. The drainer expands one it reaches, directly: sequential, never split or
  spilled; it skips the pre-capture frames, emits the captured keys above max(cs, K) only
  (`TestDurableReplayAboveK`), rechecks every key's order and membership in (cs, ce] (`InvariantError`),
  and hands the file back for retirement. The ones it has not reached when the segments are planned, after
  listing, the segments replay with the same checks and the same rows ([Reused
  certificates](#segments-parts-written-in-parallel-after-listing)). Live replay of this run's durable files still
  consumes every rows frame, pre-capture included. Replayed rows reach the order stage without the
  provider: `listed - filtered + replayed = received = rows = routed`, and they are never counted in
  `objects`, `pages`, `requests` or the filters' counts.
- **Report.** `diagnostics.resources.spill.durable`: `slots`, `history`, `history_cap`, `limit_bytes`, `limited_by`, `captured_ranges`, `capture_at.{range_start,fence}`,
  `capture_pending_dropped`, `no_slot`, `history_exhausted`, `metadata_exhausted`, `abandoned.{awaited,refused,unfenced,stopping,empty}`,
  `sealed_files`, `sealed_durable` (records known synced), `flush_ns`, `flush_cycles`, `ledger_failed`,
  `retained_bytes`, `peak_retained_bytes`, `retired.{published,evicted,recovery}`, `retire_deferred`, and on a
  resume `resume.{ledger_dropped_bytes, ledger_cut, accepted, accepted_bytes, rejected.{missing,corrupt,foreign,codec,overlap,budget},
  orphans, replayed_rows, replay_skipped_rows, replayed_certificates, gaps, requests_saved_est}` (requests saved at the engine's
  1,000-key page). `spill.durable_off` says why durable spill was off when it could have run. The engine's
  counters add `reuse.ranges`, `reuse.gaps` and `reuse.boundary_overfetch_keys` (keys a gap listed past its
  end, a certificate's start).
