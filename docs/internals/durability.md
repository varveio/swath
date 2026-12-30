# Durability and resume

A resumable S3, GCS or Azure Blob run with an output directory keeps a journal so that `swath resume DIR` continues an interrupted run. A resume never
publishes a key twice and never skips one, and the final dataset holds an uninterrupted run's rows: byte-identical
to it on a static source when no part was cut by time, the same rows with timing-dependent part boundaries when
`--part-interval` cut one (the promise below). Package `internal/journal` holds the journal; `internal/inventory/journal.go` connects it to the router
and the provider. Filesystem runs opt out: they are fast enough to restart.

## Progress states

A key passes through six states. Certified, durable and published rows can survive a crash. Durable progress always runs ahead of
the rename into `data/` (a record is synced before its part is renamed), and recovery closes that gap:

| State | Where it lives | After a crash |
|---|---|---|
| fetched | a response body in the client | fetched again |
| emitted | rows in the order stage (memory, or a disposable spill file) | listed again from the durable frontier |
| certified | rows in a sealed durable spill file whose ledger record survived ([ordering.md](ordering.md#durable-spill)) | replayed from the file (rows above K only), not listed |
| encoded | an open or closed part in `.swath/parts/` | discarded unless its journal record is durable; a claimed part is set aside (below) |
| durable | a synced journal record for a synced part | kept; the part is renamed if the rename was lost |
| published | renamed into `data/` (early, part by part; not yet a dataset) | kept |

The dataset is committed only when `manifest.json` names every part. The durable frontier K is the max key of the last record, and records exist only for a contiguous ordinal
prefix (part i is published only after part i−1). No worker's cursor is ever persisted: a worker that has
fetched far past K holds rows that exist only in memory, so the resume lists from K, not from any cursor.

| Crash boundary | Recovery |
|---|---|
| response fetched, nothing emitted (`response-read`) | fetched again; the frontier does not move |
| split decided, children partly queued (`split`) | in memory only: the resume starts from K; the split is lost harmlessly |
| rows buffered or queued to an encoder (`range-done`, `encoding`) | relisted from K |
| part closed and synced, not claimed (`part-closed`) | the orphan in `.swath/parts/` is removed and the part is reproduced byte for byte |
| part claimed, record not yet written (`journal-append`) | the claimed part is set aside and must be reproduced exactly (below): on disk this is the same as an acknowledged record lost whole since. The resume closes that ordinal after the claimed part's row count, so a part the part interval closed is reproduced whatever the resume's timing or interval (`TestTimeCutClaimResumes`), and writes it with the claimed part's columns and `created_by`, so a build that adds an optional column reproduces it (`TestClaimedPartKeepsItsColumns`, also for a torn record). A reproduced part that reaches the size target at that boundary was closed by size, and when it is the first such part it calibrates the size ratio as the original did, before its successor is routed (`TestCalibratingClaimRecoversRepeatedly`, `journal-append#2` in both crash matrices) |
| record written, not synced (`journal-sync`) | a whole unsynced frame that survived is a valid record of a synced part, and recovery syncs the journal before acting on it; a torn tail (power loss) is dropped, and its claimed part is set aside and must be reproduced exactly (below) |
| record durable, rename absent (`recorded`, `rename`) | the part in `.swath/parts/` is checked against the record (size, SHA-256), then renamed into `data/` |
| record durable, rename absent, the record truncated or zeroed since (damage, not a crash) | reads as a torn tail: the part is set aside in `.swath/suspect/`; the resume records that ordinal again only if it reproduces the part byte for byte, and otherwise refuses (`ErrAmbiguousTail`) with the part kept (`TestAmbiguousTailRefusesOnChangedSource`) |
| record durable, rename absent, the whole frame lost since (the journal ends cleanly at the frame before) | reads as an append that never began: the claimed part is set aside the same way, reproduced or refused (`TestAcknowledgedWholeLastFrameLossPreservesPart`) |
| rename done, directory sync absent (`renamed-unsynced`) | the same check: the part is either at its final name or still in `.swath/parts/`; recovery syncs `data/` before it removes the temporary parts |
| recovery itself interrupted after its renames (`recovered`, a resume-only point) | the next resume recovers again from the same journal (`TestRepeatedRecovery`) |
| several parts closed out of order | only the contiguous ordinal prefix was published; later parts are reproduced |
| every part published, no manifest (`published`) | the final part is durable: the resume does not list, and installs the manifest |
| manifest installed (`manifest`) | committed; `swath resume` reports `ErrComplete`. The run reports are written after the commit and cannot revoke it |

Every boundary in the left column is a named crash point (`internal/faults`). `TestCrashMatrix` stops the run
there without cleanup for S3, GCS and Azure Blob; `TestSIGKILLAtEveryPoint` has the real process SIGKILL itself there
for S3, GCS and Azure. Both then
resume and compare with an uninterrupted run: byte for byte with the part interval off, and row for row (no
refusal) with it on, where parts are closed by time (a trickling source in `TestCrashMatrix`, a slower bucket
with a 1 ms interval in `TestSIGKILLAtEveryPoint`).

The durable spill has crash points of its own. `faults.SpillPoints`: the sync of each directory the run
creates, a durable file's first write (its header, with the capture start at a range's start), later frames
and trailer writes, its seal's fsync, the flusher's directory sync, ledger append, ledger sync and unlink.
`faults.RecoveryPoints`: a resume's ledger truncation, the moment after it (truncated, not yet synced), its
retirements' append and sync, an unlink, the directory sync, a recovery replay's start and each captured
frame it replays (the drainer's replay, or the segments': a certificate's scan, and each certified frame a
segment reads; [ordering.md](ordering.md#segments-parts-written-in-parallel-after-listing)). `TestDurableKillMatrix` (in process: each point's 1st and 4th occurrence; writes torn at
an explicit offset inside a header, a capture start, a rows frame, a trailer, a tail and a ledger record;
lost unsynced state) and `TestSIGKILLDurableSpill` (the real process) run them on a slow-frontier fixture
and fail if a point is not reached. In process the fixture is gated, not timed: each seal waits until the seal
before it has a ledger append of its own (so four seals are four appends for the fourth-occurrence ledger
points), and the torn-ledger test holds the frontier until its tear, so the part records it needs follow.
`TestDurableRepeatedRecovery` interrupts a resume twice inside recovery, each schedule on its own copy of a
damaged snapshot, with the truncation or the retirements' append lost where the schedule says so. Each
then resumes to the uninterrupted dataset. Its snapshots are built by barriers, not sampled. The
request continuing after the bucket's first page (1,000 keys) is held, its retries too, until a ledger sync
finds eight seal records or more. Killed there, every certificate lies above K. In the second snapshot the ledger
is frozen at that sync and the hold released; the run is killed at the first recorded part whose K covers a kept
certificate, lies inside another and leaves three or more uncovered, so recovery retires a covered certificate
beside the missing one and replays one from inside. If K passes every point where that holds, the
test fails at once, saying so; it does not sample again. The lost retirement append and the mid-replay pair run from both snapshots. In the real process the same seal gating is
`SWATH_TEST_SERIAL_SEALS`, a test hook beside `SWATH_TEST_KILL_AT`: each seal waits until the earlier seals'
records were appended by ledger cycles of their own, so `TestSIGKILLDurableSpill` reaches its fourth-cycle
arms by construction. Its recovery arms seed their damaged ledger from a run whose first part's close is held
(`SWATH_TEST_HANG_AT=part-closed:1`: no part published, K at ⊥) and killed at the sixth ledger sync, so certificates stay live above K for the recovery
replay.

The same schedule also runs, opt-in, against MinIO and against production key lists, through the real
binary: SIGKILLs at the durable steps, after a part record, mid recovery replay, with unsynced state lost,
and at 40 % and 70 % of the keys. Each resume is checked for oracle equality, reconciliation, and that no
data request starts inside a replayed certificate ([testing.md](testing.md#durable-spill-campaign-opt-in)).
The results, and the full-scale Batch runs (64 lists of 20 to 150 million keys, killed at 40 % and 70 %), are
in [measurements.md](measurements.md#durable-spill).

**Priors and certificates.** A prior (`--seed-from`: a previous dataset's or a cut file's keys used as seed
tiles), like `--seed`, only shapes the tiling of the live gaps and, when counted, the order they are listed
in ([the frontier window](ordering.md#the-frontier-window)). On a resume with reused certificates the
prior's tiles of `(K, ⊤]` are cut around the certificates (`keyrange.aroundReuse`, as for the seed and the
plain resume tiling; a planned run cuts each tile as it is made, so a certificate across many tiles is
replayed once). A certificate becomes a reused range that the order stage replays, and no data request
starts inside its `[max(cs, K), ce)`. A prior confers no coverage: no key range is skipped or certified because
a prior listed it. Coverage above K comes only from certificates that this run's ledger and files prove, and
a certificate never depends on a prior. The tests are `keyrange` `TestReuseTilesAroundSpans`, prior arm (prior cuts inside
and around spans; without the cut the resume listed every key), `inventory` `TestDurableResumePlannedAcrossTiles`
(certificates spanning many tiles of a counted prior) and the campaign's `seed-from` arm.

**The recovery point's age.** Durable progress advances a part at a time, and a part closes at its size
target or, on a slow frontier, once it has been open for the part interval (default 30 s,
[parquet-output.md](parquet-output.md)). `progress.json` reports the age (`part_age_ms`: since the last part
was published, or since the start). What a crash loses is not bounded by that age: rows listed past the
frontier (in memory or spill) and parts encoded after a gap in the ordinals are listed again too.

**The part limit.** A dataset has at most 100,000 parts (`part-00000` to `part-99999`: ordinals have five digits, `dataset.MaxParts`); at the defaults (64 MiB parts, about 30 bytes per row) it takes about 200 billion objects or 35 days of uninterrupted 30-second time cuts; in practice a small `--part-size` or `--part-max-rows` reaches it. A run that reaches it publishes and records every
part up to 99,999 and stops (exit 1, `cause` `part_limit`, not resumable: the part size and row cap are in
the identity, so a resume would stop at the same part); its journal and parts are kept, and the run starts
over with a larger `--part-size` ([parquet-output.md](parquet-output.md)). Its readers accept a manifest of every dataset within the limit:
`reader.Limits` (`dataset.ManifestLimits`) sizes the manifest for 100,000 parts with keys up to 4,096 bytes (about 1.1 GiB),
where the seekparquet module's default (64 MiB) would refuse, for example, 30,000 one-row parts of 1,024-byte
keys (about 82 MB). `TestManifestLimitsReadSwathsLargest` proves the sizing by arithmetic from a measured part
entry, reads a 3,000-part manifest within it, and shows a smaller limit refusing the same manifest. Every
reader of a Swath dataset opens with them: `swath show`, `du --from-dataset`, `--seed-from`, the `reader`
package's opens when the caller leaves the limits zero (and so `view` and `refresh`; `TestOpenDefaultsToLimits`),
and the replay server. A local tree's keys may be longer than 4,096 bytes, so its manifest can pass the limit
within 100,000 parts; publication encodes the manifest (`dataset.EncodeManifest`) and refuses one past the limit
rather than write a dataset its readers refuse (exit 1, `cause` `manifest_limit`, not resumable, as `part_limit`;
`TestManifestPastLimitsRefused`).

**The promise:**
- On a static source, recovery is byte-identical to an uninterrupted run when no part was cut by time;
  otherwise it is the same rows, with boundaries that depend on when each attempt cut.
- On a live bucket, durable output is exactly-once: no published key is listed again into the dataset, and
  none is skipped. Objects that change during the run change the rows, and so the part boundaries, as they
  would in any run.
- When K is not a bound the provider accepts (for S3, scalars outside the pivot alphabet), the resume fetches
  from K's longest accepted prefix and drops keys up to K, also in ranges split off before the cursor passes
  K. Such keys are fetched again but never published twice.

## The unit is the part

Parts are published as soon as they close, in ordinal order, by the router's `Publish` hook. That hook is
the one ordered committer: the router calls it for one part at a time (part i after part i−1), and it owns
the append, the sync and the rename; the journal's `Append` is a plain synchronous call, with no writer
goroutine, request or acknowledgement channel.

1. The part's encoder closes the file and fsyncs it (`.swath/parts/part-NNNNN.parquet`).
2. The committer claims it: renames it to `part-NNNNN.parquet.claimed` and fsyncs `.swath/parts/`. Only the
   part being recorded is ever claimed, so recovery can tell it from parts that closed early and were waiting
   for their turn, which no record can name.
3. One journal record is appended and fsynced: the ordinal, the part's `dataset.PartInfo` (rows, bytes,
   SHA-256, min and max key: the same type the manifest lists), the part's object bytes (its rows' sizes, as
   its writer summed them) and the writer state (the router's frozen part limit, the total rows so far). The
   journal is about committed output only: no split history, no cursor.
4. The part is renamed to `data/part-NNNNN.parquet` and the directory is fsynced.

This is commit-before-emit (I1) at part granularity: no row is published before the record that covers it.
Rows may sit in memory, or in an unpublished `.tmp` part, beyond the last record; a crash loses them and the
resume lists them again. At the end, `manifest.json` is installed by an atomic rename and a directory sync:
that is the commit. The run reports follow it.

The part file itself is written by the seekparquet module's part writer (`write.NewPart`; `Seal` writes the
footer, syncs and closes the file, and returns the part's rows, size, exact bounds and the SHA-256 of every
byte written, footer included, computed as the bytes went out). Its writes and sync go through Swath's
`faults` (the disk-fault matrix). The claim, the record, the rename into `data/` and the manifest's
installation stay Swath's (`inventory.runJournal.publish`, `dataset.PublishPartWith`/`PublishPartIn`,
`dataset.Publish` through `dataset.Replace`), not the module's `local.PublishPart` and `local.Commit`: those
take no fault hooks, so the crash matrix's `renamed-unsynced` point and the disk-fault matrix's manifest write
and sync could not be reached through them; and at the pinned version `PublishPart` renames over an existing
final name rather than refusing it. The manifest's bytes are the module's (`seekparquet.MarshalManifest`).

Every JSON file Swath replaces goes through one primitive, `dataset.Replace`, with a temporary file of its
own beside the target (`.NAME.*.tmp`, so concurrent writers never share one; an overwrite removes leftovers)
and a stated durability: `Durable` (file synced before the rename, directory after) for `manifest.json` and
`run.json`, and for the outcome files a supervisor acts on, `error.json` and the `--report` file; `Atomic`
(never torn, not synced) for the file rewritten as the run goes, `.swath/progress.json`.

## A dataset in a bucket

A dataset written to GCS, S3 or Azure Blob Storage (`-o gs://BUCKET/PREFIX`, `-o s3://BUCKET/PREFIX` or
`-o az://ACCOUNT/CONTAINER/PREFIX`, with `--work-dir DIR`) keeps the same journal, ordering and resume
rules; what changes is where a part goes and what claims it. The work directory `DIR` is a dataset directory
without `data/` or a manifest: its `.swath/` holds the lock, the journal, spill and the remote state
(`.swath/remote/`). Its lock protects the local recovery only; two runs writing one prefix are kept apart by
their part names (unique per run and attempt) and the manifest's precondition, never by a lock.

**The work directory's state is confined.** The remote state (the allocation log, the claim receipts, the
candidate manifest, the commit marker) is read, appended to, replaced and synced only through the locked work
directory's `os.Root`, as recovery's other paths are, and each directory and file is checked by lstat
(`dataset.CheckRemoteLayout`, and before every mutation) so a link or a file where a directory belongs is
refused (`ErrUnsafeLayout`) before anything is written; the root refuses a path that leaves the directory. A
link swapped in while the run goes fails the next write there (`TestRemoteWorkDirLinks`).

**A part's life.** Its name, `data/RUN/ATTEMPT/part-NNNNN.parquet`, is appended to `.swath/remote/allocated`
(`A NAME`) and fsynced before its upload begins, so recovery and cleanup know every name the run may have
written without listing the bucket. The part writer writes into an artifact (`dataset.Artifact`), never into
the SDK's writer: SeekParquet's `Seal` calls `Sync` then `Close`, and its `Abort` calls `Close`, so the remote
artifact's `Sync` completes the upload and its `Close` aborts it unless completion succeeded.
The [objfile upload contract](../../objfile/write.go) owns completion and abort semantics; provider
adapters own multipart cleanup. An S3 abort that fails or stays unconfirmed is counted in
`aborts_unconfirmed` and left to the bucket's incomplete-upload lifecycle rule.
A failed completion may still have created an object: `objfile.ErrUnresolved` means the outcome is unknown,
and `ErrExists` may come from a retry that found its own successful creation. Such a part is never claimed
or deleted without a recorded creation identity. Once completion is confirmed, that identity (the GCS
generation; the S3 version id, or its ETag in an unversioned bucket; the Azure ETag) is appended to the same log
(`C NAME GENERATION`) and fsynced: the only evidence cleanup accepts that an object is this run's. A torn
last line (an append cut short) is cut, durably, when the log is opened again, before the next line follows.
The module's running SHA-256 is the digest recorded; nothing is read back. The ordered committer then, for one
part at a time:

1. writes the claim receipt `.swath/remote/claims/part-NNNNN.json` (the object name, its identity, the
   `PartInfo`, and the reproduction inputs: rows, columns, `created_by`), durable;
2. appends and fsyncs the journal record, which names the object and its identity (`Record.Object`,
   `Identity`);
3. moves K: only now may the order stage's durable spill retire certificates K covers.

Upload completion, durable claim, journal sync, then K: the remote analogue of seal, claim, record, rename.
Receipts are kept until the commit. A completed upload with no receipt was never named by a record and is
disposable; a receipt at the ordinal after the last record is the one claim whose record may have been
acknowledged and lost since, exactly as a local `.claimed` part. A journal whose header reads as damaged while
the work directory holds remote state (an allocated name, a receipt, a candidate: written only after a durable
header) is corruption (`journal.ErrCorrupt`), never a fresh start that would discard acknowledged parts.

**Commit.** After the router's publication gate (dense ordinals, strictly ascending disjoint keys, rows
written equal to rows routed), the manifest naming each part by its object name is saved durably as
`.swath/remote/manifest.candidate.json`, then created at `PREFIX/manifest.json` with `ifGenerationMatch=0`
(GCS), `PutObject` with `If-None-Match: *` (S3) or `Put Blob` with `If-None-Match: *` (Azure)
(`dataset.PublishRemote`), within the commit's time bound (10 minutes). S3's 409 `ConditionalRequestConflict`
(a conflicting conditional write in progress) is retried as a transient answer; a 412 is the precondition
failing, handled as GCS's. Azure answers a blob found at the name with 409 `BlobAlreadyExists` (a 412 is taken
the same way), and has no conflict answer: it serializes conditional writes of a name. That creation is the commit. A
candidate an earlier attempt saved that names the same parts is created as it is, its publication time
included. A creation that is not answered with success is resolved by reading the manifest back and comparing
it with the candidate, byte for byte: the same bytes are this run's commit (`commit: confirmed`); other bytes a
lost race (`dataset.ErrLostRace`; a resume that finds it, after a kill, deletes the run's own uploads as the
loser does). Absence settles nothing after `objfile.ErrUnresolved` or `ErrExists` (which may follow an
unacknowledged success). A request the service accepted can outlive its failed connection and still create
the manifest later, so the same bytes are created again, up to
three creations in all, so whichever lands is this commit; if none is answered the commit is unresolved
(`dataset.ErrCommitUnresolved`). Only a creation the service refused outright (another 4xx, with no earlier
attempt of it retried after an ambiguous failure, every provider's alike) and absent afterwards is no commit (the run fails; resumable when journaled). A read-back that fails, or a commit that
runs out of time, is unresolved too. An unresolved commit removes nothing: the parts and the candidate stay,
and a resume reads the manifest back and creates the same candidate again. The manifest is never overwritten
or deleted (`TestRemoteDelayedCommit` replays a creation that lands after the run gave up).

**Aftermath.** Once committed, `DIR/commit.json` records the commit before cleanup is finalized.
Its name is reserved in the work directory (no report or profile may use it), and its contents must parse
as a commit record. Within its own time bound, the committing run deletes unreferenced objects with a
recorded creation identity (`dataset.DeleteOwned`), creates `run.json` beside the manifest only if absent,
and marks the commit finalized. Only the winner writes `run.json`; a report failure never revokes the commit.
An allocated name without a recorded creation is left alone and counted in `orphans_unproven`.

Cleanup uses [objfile's conditional deletion contract](../../objfile/write.go): a GCS generation or S3
version id addresses that version, even if no longer current; an ETag conditions deletion of the live object.
An S3 replacement with the same ETag can match, so an ETag is not proof of a distinct creation. Providers'
retention and incomplete-upload rules are covered under **Limits** below.

A run killed during aftermath, or whose aftermath failed, finishes it idempotently on `swath resume DIR`
before reporting completion. A loser deletes its recorded creations that the winner's manifest does not
name. An unjournaled run that fails before commit deletes its recorded creations unless the commit is
unresolved.

**Resume.** `swath resume DIR` replays the recorded command with DIR as the work directory (the recorded `-o`
stays). Before recovery, when the run saved a candidate manifest, the destination's manifest is read, whole in
one request (`objfile.ReadObject`, bounded by the manifest limit): the
candidate means the commit happened (the marker is written and the aftermath finished, and the run is
complete); another manifest, a lost race (refused); none, recovery goes on and the commit creates that
candidate. Recovery (`inventory.recoverRemote`) then syncs the journal, refuses a receipt beyond the ordinal
after the last record (an acknowledged record was lost), and checks every recorded part: the object at its name
must still be the recorded version (generation, version id or ETag), and its bytes, read whole through that
pinned version as a stream (opened at the recorded size, with no metadata request: the first read checks the
size and the version before any more is read),
must have the recorded size and SHA-256 (`dataset.VerifyObject`); a replaced, deleted or altered object is
refused (`dataset.ErrRemoteAltered`) before anything is listed. A receipt at the next ordinal is the suspect:
the resume cuts that part at the receipt's rows, writes it with its columns and `created_by`, and records it
only if its bytes are the receipt's (else `ErrAmbiguousTail`). Parts are never continued from an old upload
session (a GCS session URI, an S3 multipart upload id): an incomplete part is written again from the recovered
rows, to a new attempt's name. An S3 completion refused with 409 is not retried in place either (its upload is
aborted and the part fails with `objfile.ErrConflict`); the run's resume writes the part again. A killed run's
unfinished S3 multipart uploads are not aborted by anything in Swath (their ids die with the process), nor is
a part still in flight when an abort was sent: the bucket's lifecycle rule for incomplete multipart uploads
removes them ([production.md](../guide/write-to-a-bucket.md#writing-to-a-bucket)). Azure needs no rule: a killed run's
staged blocks are uncommitted, never a blob, and discarded by the service a week after the last was staged.
Block ids are fixed-width and the upload's own (a random nonce and the block's index), so two uploads of one
name never replace each other's staged blocks. Nothing remote
is deleted during recovery; the crashed attempts' orphans go at the commit.

A journaled run whose output (the work directory, for a bucket destination) is on a filesystem that
refuses a directory sync is refused with `inventory.ErrUnenforced` and the filesystem's error, whether its
destination is local or in S3, GCS or Azure Blob: `openJournal` probes the nearest existing directory on the
output's path once (`dataset.CheckDirSync`) before taking the output lock, and a bucket destination still
needs the local `--work-dir` entries synced, so direct uploads do not bypass the refusal. Recovery and
bucket finalization through resume are refused the same way. The CLI handles an already committed,
finalized dataset before reaching this guard: there is no work to continue. Every dataset run, journaled or
not, syncs its output's directories when it prepares them (`dataset.Prepare`), so no dataset run writes to
such a filesystem; text output does. Only Windows probes (below); on Linux and macOS a directory opened for
reading is fsynced, and the probe passes.

**Identity, route and credentials.** The destination's provider, bucket, literal prefix, effective endpoint
(the flag, or for GCS the emulator `STORAGE_EMULATOR_HOST` names, resolved once when the run starts, and
passed to the client explicitly; an S3 destination never takes one from the environment: `AWS_ENDPOINT_URL`,
`AWS_ENDPOINT_URL_S3`, FIPS and dual-stack are not applied, nor does an Azure one), Azure's account, S3's region (as resolved from
`--output-s3-region`, the environment or the profile) and the layout version (`swath/remote-1`) are frozen in the resume identity
(`journal.Identity.Destination`, compared and hashed; no credential): a resume under another endpoint or
another emulator is refused (`TestRemoteEndpointFrozen`). Credentials are resolved again on every invocation
(`--output-gcs-credentials-file` and `--output-s3-profile` may change on resume; `--output-azure-sas-token`
is never recorded and is given again), and are the destination's
own: the client is read-write scoped (GCS), always signing (S3) or authorized by its SAS or Entra ID (Azure), built apart from the source's, and the source's `--anonymous` never reaches it.
`--output-endpoint-url` and `-o` are recorded as URLs, redacted when they carry user information or a query.

**Secrets and bounds.** The [objfile adapters](../../objfile/README.md) redact upload handles and
credential-bearing URLs before errors reach reports or stderr; the Azure destination also scrubs its SAS
from error bodies. The SDK loggers and token clients are configured by
[`remote.OpenDestination`](../../objfile/remote/create.go): the S3 credential chain sends through the
destination's own client and response-header timeout, and the AWS SDK's logger is silenced for it; the Azure
SDK's process-wide log is turned off by the command before any SDK use. Its `Options` own credential,
endpoint and response-header timeout policy; each provider's `WriteOptions` owns upload buffering and retries.
A response-header timeout does not bound the upload's body transfer or all retries. Requests use the
operation's context, except S3 multipart initiation and abort cleanup, which use independent contexts
bounded by `AbortTimeout`. Cancellation can therefore wait for those steps. Swath additionally bounds
commit and aftermath separately.

**Limits.** The bucket is outside the run's control once a dataset is committed: a lifecycle rule, a retention
change or a person that deletes or replaces a committed part makes the manifest name an object that is gone or
different, and Swath does not notice (a reader that checks the manifest's SHA-256 does). Configure lifecycle
rules on the dataset's prefix only for runs you have abandoned. An incomplete-upload rule is safe, and S3 needs
one (`AbortIncompleteMultipartUpload`): S3 never expires an incomplete multipart upload a killed run left, or
one whose abort was not confirmed. Azure's uncommitted blocks expire on their own; in an Azure account with
blob versioning, the orphans Swath deletes remain as previous versions, billed, until a lifecycle rule or a
person deletes them ([production.md](../guide/write-to-a-bucket.md#writing-to-a-bucket)).

**Crash points.** `TestRemoteCrashMatrix` kills a run (spill off and on) at each of `allocated`,
`upload-chunk`, `upload-completed`, `part-closed`, `claim-receipt`, `claimed`, `journal-append`,
`journal-sync`, `recorded`, `candidate-saved`, `manifest-put`, `manifest-created`, `manifest`, `run-report`
and `finalized`, besides the listing's points, and requires the resume to commit the uninterrupted run's parts
byte for byte with no orphan left and the run report in place; `TestRemoteRecoveryKilled` kills the resume in
its verification and after it; `TestRemoteMultiChunk` drops a connection in a middle chunk of a multi-chunk
upload and kills a run inside a later chunk; `TestRemoteResumeMovedWorkDir` resumes a run with durable spill
from a copy of its work directory at another path, the original removed, and requires the certificates
replayed and nothing created at the old path. A failed upload, a cancellation, a lost manifest answer, a delayed
creation, a race of two work directories with different rows, retained objects replaced, deleted or altered,
links in the work directory, a damaged header and a drifted endpoint have their own tests
(`internal/inventory/remote_test.go`, `remote_faults_test.go`). The tests of `remote_test.go`, and the lost-race
resume and profiles-and-spill tests of `remote_faults_test.go`, run once per provider, against its in-process
fake (`objfile/gcs/gcsfake`, `objfile/s3/s3fake`, `objfile/azblob/azfake`; the S3 and Azure harnesses lower the
part and block size to 4 KiB, so a listing part is a multipart upload, or blocks and a block list); the rest of
`remote_faults_test.go` is GCS's. A fake is not the service: its preconditions, resumable sessions, multipart
uploads and staged blocks follow the documented protocol, not observed GCS, S3 or Azure behavior.

## Resume

`swath resume DIR` (it replays the command recorded in the journal header; only the runtime and operational flags that the generated usage in [../commands/swath-resume.md](../commands/swath-resume.md) lists (from `runtimeFlags` and `operationalFlags`, which `swath resume --help` prints; `--adaptive-limit-slow-start` among them) may be given again, the last value winning; the source and output identity stays frozen, so an override that resolves another route is refused by the identity check below):

1. Takes the output lock (`DIR/.swath/lock`, `flock`) before recovering, removing or writing anything (the
   command reads the journal header first, to replay its command, and the read-only refusals come before the
   lock so a refused directory is left as it was). It is held through the run's cleanup, publication and the
   command's `error.json` and progress writes (`inventory.Config.Settle`, `Progress.Owned`); a failure under the
   lock (a damaged journal, a mismatch, a failed recovery) is settled before it is released, and a resume whose
   source does not open takes the lock to settle, so the interrupted run's outcome never stands as current
   (`TestOutcomeIsCurrent`). Such an early failure settles only the run it saw: it takes `journal.Witness` (a
   digest of the journal and `error.json`) before the lock and records its outcome only if, under the lock, the
   dataset is uncommitted and the witness unchanged; a run another process completed, replaced or continued
   meanwhile keeps its outcome (`TestOutcomeSettlementAfterConcurrentCommit`). A directory without a journal is
   nothing to resume and is left untouched, without a lock (`TestNothingToResumeLeavesDirectoryUntouched`). Every run with an
   output takes it: fresh runs, overwrites and filesystem runs, which keep no journal.
   Replacing a previous run empties `.swath/` except the lock, so a live owner's lock is never unlinked;
   replacing a committed dataset holds its lock while the replacement runs in `.swath/next/` under a lock of
   its own ([parquet output](parquet-output.md)).
   A lock on an inode does not prove the pathname still names that directory: the lock records the output
   directory's and the lock file's identity (device and inode, `os.SameFile`) and `Lock.Verify` checks both
   before each operation that creates, writes, renames or removes something in the output by its pathname:
   the router's parts directory and each part file created, the claim and the rename into `data/`,
   recovery's renames and removals, cleanup of temporary parts, the spill directory and each spill file
   created, appended to (a frame opens the file by name: two stats per frame) or removed, the spill cleanup,
   the manifest, the run report, the outcome file (also a refused command's, `settleOutside`), and the
   command's writers through `Progress.Owned` (`progress.json` before listing and every 2 s,
   goroutine dumps, a forced exit's outcome). Writes through a descriptor already open (the journal, a part being encoded) go to the locked
   inode, so into the moved directory, never its replacement. A directory moved or replaced during the run
   stops it with `journal.ErrOutputReplaced`, and the moved directory resumes at its new path
   (`TestReplacedOutputIsNeverTouched`; `TestReplacedOutputWithLiveWriters`, where the replacement is a copy
   holding the run's own spill and progress files, rewritten every millisecond). The part files are created,
   claimed and renamed into `data/` relative to the locked directory (an `os.Root` opened after a check,
   before the router starts), so a replacement between a check and those actions cannot reach the impostor
   (`TestReplacedAfterCheckGetsNoPart`, the fault point `part-create` between the router's check and the
   create; under a load average of 13-20 `TestReplacedOutputIsNeverTouched` had seen a part created by
   pathname in the impostor's `.swath/parts`). Resume recovery (step 3) opens a root before it reads the
   journal and does through it: the journal's read, sync and reopen; the lstat, open and verification of
   parts; the renames into `data/`, each followed by the data directory's sync (`dataset.PublishPartIn`), and
   into `.swath/suspect/`, followed by syncs of `.swath/suspect/` and `.swath/`; the removal of unrecorded
   entries and stale suspects; the removal and re-creation of `.swath/parts/`; and its directory syncs. Still by pathname with no identity check before
   them (nothing is locked yet, or the lock's identities are not yet compared): taking the lock (after lstat
   checks of `.swath/`, the journal and the lock file) and `journal.Witness` (a read, before the lock and in
   the settlement before its identity check). Still by pathname, each after an identity check: a fresh run's
   preparation and the restart of a run whose journal header never became durable, the journal's creation
   for a fresh run, the live run's claim-directory sync and the data directory's sync after each
   live publication, the final publication of a run without a journal, the manifest, the run report and the
   outcome file (`dataset.Replace`), the workspace and spill cleanup, and `progress.json` and stack dumps
   under `Progress.Owned`. What is not excluded: a replacement between a check and its action for those
   pathname operations, and helpers of several steps (preparation, the manifest's write and rename) check
   once before they start, so that window spans the helper. The root itself is opened by pathname and the
   lock's identity checked by pathname after, so a replacement and its undoing around the opening is not
   excluded either. Below the root, recovery's type checks (step 3) close the case of a link already in
   place when the resume starts; a path below the root replaced after those checks and before an action is
   the same check/action window: the root refuses a link that leaves the output, but follows one that stays
   inside it, and a part's identity check after it is opened (`dataset.OpenRegularIn`, `os.SameFile`)
   proves the inode, not that each path component stayed the same.
2. Checks the identity in the journal header against the request (`journal.Check`, a pure function). The
   pipeline freezes the schema, key cap, writer recipe (`parquetout.Recipe`: encodings, geometry, part-size rule) and
   part size; the source names the rest as fields with a canonical form (`source.Identified`). For S3 that
   is the provider, the source (bucket and prefix), the recorded endpoint inputs and `--s3-fetch-owner`: the
   endpoint as given (`--endpoint-url`, empty for AWS's own), the signing region (`--s3-region`, else what the
   environment or profile resolves, so a resume that resolves another region is refused even when the flag was
   not given), and the addressing flags (path-style, FIPS, dual-stack), compared as given, not resolved to a
   URL. A field added, dropped or changed is a typed `*journal.MismatchError`. The endpoint's canonical form is
   `objhttp.CanonicalRoute` (shared with GCS) (scheme and host case), after one trailing slash is folded only
   where the client sends the same requests without it (path-style addressing, or an endpoint with no path;
   virtual-host addressing sends `/base` and `/base/` as given), the only equivalences allowed: another
   endpoint, path or addressing style may serve another bucket of the same name. A library caller's supplied
   `s3.Options.Client` must name its route (`s3.Routed`), recorded as the endpoint and compared byte for byte
   past the scheme and host case, or the run declines resume. Workers, encoders,
   row budget and credentials may change; so may the seed for a library caller (the seed is not part of
   the identity), but the CLI's `swath resume` replays the recorded `--no-seed` and does not accept it. A run with `--max-keys` keeps no journal and cannot resume: the cap counts what
   one process listed.
3. Recovers `data/`. Every path it acts on is checked first by lstat, never following a link. Before the
   lock is taken, for the run or for a refusal's settlement, an existing `.swath/` must be a directory and an
   existing journal and lock file regular files (`journal.TakeLock`, so the lock file is never created through
   a link, nor in an output refused for its journal: `TestLockRefusesLinkedJournal`); a journal read types
   `.swath/` before the journal (`TestReadRefusesLinkedWorkspace`). Before the journal is read,
   `.swath/` must be a directory, `data/`, `.swath/parts/` and `.swath/suspect/` directories where they
   exist, and `.swath/journal` a regular file (this also precedes the restart of a run whose journal header
   never became durable, which empties the workspace; that restart also requires every entry of
   `.swath/suspect/` and `.swath/parts/` to be a regular file first, `TestRestartRefusesLinkedSuspect`). Before recovery renames or removes anything, `data/`
   must exist as a directory and every retained part, a claimed part and every entry of `.swath/suspect/`
   (the one read and the ones removed) must be regular files (`TestRecoveryRefusesLinkedSuspectUnchanged`). Anything else (an interrupted output whose `data/` or journal became a link to something
   elsewhere, which cleanup would delete from or the reopen would truncate) is refused with
   `dataset.ErrUnsafeLayout` (`inventory.ErrUnsafeLayout`; a `*LayoutError` naming the path; exit 1, class
   `fatal`, `cause` `unsafe_layout`, not resumable, whatever stop cause was selected meanwhile,
   `TestTerminalCausesOutrankStops`; the report is written, and `error.json` when the settlement can take the
   lock, which a refused workspace or journal prevents) (`TestRecoveryRefusesSymlinkedData`, `TestRecoveryRefusesSymlinkedSuspectDir`,
   `TestRecoveryRefusesNonRegularPart`, `TestRecoveryRefusesLinkedJournal`, `TestLockRefusesLinkedWorkspace`,
   `TestRestartRefusesLinkedParts`, `TestRestartRefusesLinkedSuspect`). Recovery then reads, syncs and reopens the journal and reads, renames,
   removes and syncs parts through the output root (`os.Root`), as part creation does; an unrecorded entry of
   `data/` that is a link is removed itself, never what it names.
   The journal is synced first (its accepted frames are acted on). Every retained part
   must match its record's size and SHA-256 (`ErrPartAltered` otherwise). A part whose record is durable but whose
   rename did not happen is renamed during recovery. Every unrecorded file in `data/` is removed, `data/` is synced, the
   part of a torn last record is set aside (the journal, below), and only then are the temporary parts removed.
   Verification reads every retained part in full and checks SHA-256, so it costs O(dataset bytes).
   Throughput depends on disk/cache behavior and CPU SHA support; measurements belong in
   [measurements.md](measurements.md). The read stops when the run is stopped (a signal, `--max-duration`) and
   before recovery renames or removes anything, and its bytes count as progress (`progress.json`
   `verified_bytes`, included in `advance`), so the stall watchdog does not stop a long verification
   (`TestRecoveryVerificationIsCancellableAndReported`).
4. Calls `source.Resumable.Restart(K)`, where K is the last recorded part's max key. The
   [range engine owns restart](range-engine.md#resume) for all object stores; the provider keeps no second
   resume state.
5. Continues the router at the next ordinal with the recorded limit, so size cuts fall exactly where the
   uninterrupted run would have put them (a cut by `--part-interval` depends on timing in either run).

A record also carries whether its part is the final one. Once the final part is durable, a
resume does not list again: it only publishes. On a changed bucket, listing again could add a second final
part. The journal grows with parts only. A record over the frame limit is refused on append as well as on read.

**The trade-off.** The journal records no split boundary, so a resume cannot start with the interrupted
run's tiling: recording one would cost journal growth and tie the journal to the range engine's model. A
resume tiles `(K, ⊤]` afresh instead (the seed's listings above K, or one range), and splits engage after the
first page of each range, as on a fresh run. The ramp-up cost has not been measured.

A journaled run that fails with an ordinary error (not a crash) leaves its temporary parts in place: one
may already be recorded (its rename failed), and only `swath resume`'s reconciliation decides which are.
`swath resume` on a committed dataset meets `ErrComplete`: complete coverage exits 0 (class `ok`, the
report saying `complete`; idempotent, as Java's), partial coverage (a key limit, unreadable entries) exits 3 (`incomplete`); on a directory without a journal (an empty
workspace included), `ErrNothingToResume`; neither changes the directory. A new run over an interrupted one needs `--overwrite`.
`swath resume` judges DIR by what is on disk, not by its name: a directory named `rows.tsv/` that holds an
interrupted dataset run resumes, and a text file `rows.tsv` is refused as text output.

**The workspace.** `DIR/.swath/` holds `lock` (one process per output, above), `journal`
(`swath show --journal` dumps it), `parts/` (encoded parts not yet published), `spill/` (disposable spill,
removed by the next run, and `spill/durable/`: the certified spill files and their `ledger`, kept for the
resume and removed when the dataset commits, [ordering.md](ordering.md#durable-spill)), `suspect/` (a part a
resume must reproduce, [the journal](#the-journal)) and `progress.json`. A SIGKILL, an OOM kill or a power loss
leaves the published parts, the journal, encoded parts not yet published, the disposable spill and the durable
spill: certified files with their ledger records, and files whose record never reached the ledger. The resume
validates every recorded spill file (size, checksums, every frame, its certificate) and unlinks every other; a
missing or damaged one is relisted, never an error. Removing `spill/durable/` before a resume costs only the
relisting it would have saved: the resume lists everything above K, as the source is then.

## The outcome of an attempt

The durable output says what was committed; how an attempt ended is a separate record. Each invocation gets an
attempt (`inventory.Attempt`: a random 128-bit id and its start time). The report a supervisor names with
`--report FILE` (outside the output, a fresh path per attempt) is written when the attempt ends, on every
outcome, refusals before the run included, and carries the attempt and the outcome; `error.json` in the output
carries the same attempt and outcome when the attempt could record it under the lock. The contract for a
supervisor is therefore the exit code plus that report; `error.json` is the dataset-local convenience, current
only when its attempt id is the report's. An attempt that cannot write `error.json` (the storage refuses the
write, another process owns the output, or the run changed before this process held the lock) leaves the
previous file in place, perhaps with the same class and exit code, and says why in the report's
`outcome.unrecorded` (never empty then) and on stderr (`TestAttemptIdentifiesTheOutcome`,
`TestOutcomeSettlementAfterConcurrentCommit`). Nothing can promise a new file on
storage that refuses writes: without a report, only the exit code is current. A report that cannot be written
is named with its attempt id on stderr. A stop (a signal, `--max-duration`, `--stall-timeout`) that the run does
not finish within 15 s (I/O that does not return) ends the process. Its exit timer is armed first, before any
lock, file or diagnostic, so the exit comes at most 5 s after the grace whatever blocks, a full stderr pipe or a
classification on a disk that does not return included (`TestDeadlineExitsAfterGrace`,
`TestForcedExitWithFullStderr`, `TestForcedExitBackstopFirst`). The forced exit takes one snapshot of the
terminal result, waiting at most 2 s, and its exit code, `error.json` and report all derive from it: the run's
classification once made, else the forced one, frozen then so nothing later reclassifies the run. The commit is
one step with its account: the manifest's durable installation and the freezing of the committed result happen
under one gate, so a forced exit sees either a run not committed (and a commit after it is refused) or the
committed result (complete exits 0; partial coverage stays incomplete and nonzero) (`TestForcedExitAtCommit`,
`TestForcedSnapshotIsTheResult`). A snapshot that cannot be taken in time writes no outcome and exits with the
stop's code, or with the result's if it arrives before the exit. A manifest renamed into place whose directory
sync then fails is visible but not committed: the run fails, and `swath resume` finds the dataset complete. A
supervisor's own process deadline covers a process that cannot even do that.

## Places that could not be read

A provider can go past a directory it may not list (`source.Unreader`; HDFS is the one that also resumes). A resume does
not visit such a place again when it lies before K, and would call the listing complete. So a part's record has the
places before the part's last key that no earlier record has (`unread`), each a key and a reason as in the manifest.
They are all known by then: the rows after a place are handed on only once it was read. A place at that key or after it
is left to the resume, which visits it, unless the record is the final one, which has every place left.

A resumed run starts with the recorded places: they add to its `coverage.unreadable` and `coverage.unread`, and it is
never complete, whatever could be read by now. A run holds at most what a manifest names (1,000 places, 256 KiB as
listed there). Those past it have no key to tell by, so the next record counts them (`unread_more`), wherever they lie:
a resume can count one twice, and misses none. One record lists at most 32 KiB of places and counts the rest too, to
stay within the 64 KiB in which recovery looks for a whole frame under a damaged length ([below](#the-journal)).

A run of no part has no record. Only a bucket run that saved its candidate manifest has anything to keep then: a resume
creates that manifest, and its report states that manifest's coverage, not its own listing's.

Tests: `TestUnreadPlacesJournaled`, `TestUnreadRecordBound` (`inventory`), `TestHDFSDatasetResumes`,
`TestHDFSBucketDatasetResumes` (`cli`).

## Why splits need no transaction

Splits are owner-only (no thieves), so there is no stale-snapshot race and no compare-and-swap, and they are
never durable: resume correctness depends only on K, and any tiling of `(K, ⊤]` is valid. Nothing blocks
under the split mutex.

## The journal

`DIR/.swath/journal` is append-only. Each frame is a 4-byte little-endian length, a CRC-32C (Castagnoli) over the length and
the payload, and the payload (JSON); journal version 1. A record's `object_bytes` is optional: a record without it leaves the dataset's object bytes unknown. So are `unread` and `unread_more` ([above](#places-that-could-not-be-read)).
A journal of another version is refused with a `journal.VersionError` (exit 1, class `fatal`, not resumable by this build) and the directory's parts and journal
are left as they are: an interrupted run of an older build is finished with that build or started over with
`--overwrite`. The first frame is the header (tool, format, identity, creation time, and the run UUID).
Every later frame is a part record, with the ordinals dense from 0. `Append` writes and returns after
`fsync`; its one caller is the ordered committer. A record must follow the one before it
(`journal.Follows`: the next ordinal, no record after the final one, a nonempty part strictly after the last
record's max key, a running row total that adds up): `Append` refuses one that does not before writing
anything (`*dataset.InvariantError`), and `Read` treats a journal whose records do not chain as
`ErrCorrupt`, so a resume never continues after overlapping parts. The router checks the same adjacency
before it calls the committer ([parquet-output.md](parquet-output.md#publication-gate-and-order)).
A run that fails on a protocol violation (`source.ErrProtocol`: an invalid page the range engine cannot
recover from, keys out of order or repeated, a repeated continuation token, a truncated page without a token
or without a key in its range) ends its journal with a terminal `unresumable` frame (cause `protocol`, the
reason, the time), synced, as Java's `markRunUnresumable`: a resume would walk back into the same service.
No frame may follow it (`Append` refuses, `Read` treats one as `ErrCorrupt`), and `swath resume` and a resumed
run refuse the run with a `journal.UnresumableError` (exit 1, `cause` `protocol`), the parts and journal left
as they are; `swath list --overwrite` starts over (`TestProtocolViolationIsUnresumable`, `TestUnresumableMark`).
Transient oddities are not violations and keep their handling: an unparsed body is
retried, unsorted common prefixes are normalized, empty continuing pages are followed.

Only an append that never completed is a torn tail, and only at the end: fewer bytes than the last frame's
length says, a whole last frame with a bad checksum whose payload ends in a zero byte (bytes that never
reached the disk read as zeros; a payload is JSON and ends in `}`), or zeros from a frame's start to the end of
the file, as many as one append writes, the frame limit and its 8-byte header at most (a file system that grows
the file before its data reaches the disk, as ext4 `data=writeback` and XFS may, leaves them; each append syncs
before the next; no frame has a zero length and checksum; `TestZeroFilledTail`). A reopen truncates it. After an append fails (its write or its sync), the journal takes
no other frame, so its torn bytes stay the tail a resume reads past rather than become damage with a frame
after it; the allocation log does the same (`TestNoAppendAfterFailure`, `TestAllocationsStopAfterFailure`). A record cut short
this way after its sync is indistinguishable from a torn append unless its part was renamed (below), and a
record lost whole, the journal ending exactly at the frame before it, is indistinguishable from an append that
never began. So neither a torn tail nor a clean end is taken as proof that nothing depends on the next
ordinal: whenever that ordinal's part is claimed (synced and renamed `.claimed` in `.swath/parts/` before its
append began), it is moved to `.swath/suspect/` before the temporary parts are removed, and the resume must
reproduce it byte for byte (size and SHA-256) before it records that ordinal again. The claimed part carries its
boundary: its footer's row count, synced with it before the append, and the resume closes the reproduced part
after exactly that many rows (`parquetout.Options.Cut`), neither earlier by the part interval nor later by
size. Without it, a part first closed by the interval would take more rows in a faster resume, or one with
another `--part-interval`, and an unchanged source would be refused. The footer also says how the part was
written: its columns and its `created_by`. The resume writes the reproduced part with those (the schema's
columns that the footer names, in order) and the parts after it with its own, so a resume by a build that
writes a column the claimed part lacks (the test drops GCS's `created_at`), or that names itself differently in
`created_by`, still reproduces an unchanged source's part (`TestClaimedPartKeepsItsColumns`,
`parquetout` `TestCutReproducesClaimedFooter`). An unreadable footer gives no boundary, and the byte comparison
decides as before. A suspect already set aside
by an earlier resume is never replaced by a later claimed part. The cost: a crash or failure between the claim
and the end of the append, followed by a source change inside that part, refuses rather than relists. On a static source it does, and the resume
continues as if the append had never happened; when the source changed in that part's range, or no longer
yields a part there, the resume refuses with `ErrAmbiguousTail` and keeps the part, at every later attempt too.
A resume by a build with another Parquet encoder can refuse the same way on an unchanged source. Builds before
parquet-go v0.34.1 encode some dictionary pages differently on amd64 with AVX2
([parquet-output.md](parquet-output.md#byte-identity)); resuming with the original version, on a machine like the
original one, reproduces the part.
The operator decides: `--overwrite` starts over, and removing `.swath/suspect/` accepts the current source.
Everything else is corruption (`ErrCorrupt`), and the resume refuses before deleting or renaming
anything: zeros with a nonzero byte after them, or more of them than one append writes; a bad checksum with data after it; a whole last frame with a bad checksum whose last byte is not
zero, `}` or any other (an acknowledged record damaged since, its closing byte included: its part may be
durable only in `.swath/parts/`, which nothing else names); a length over the frame limit; a length that
overruns the file over bytes that hold a whole frame under a smaller length (the checksum covers the length,
so a match proves the damage); a part published under its final name beyond the recorded ones; an unknown
header version. A journal file that is empty or whose header frame is incomplete means the header never
became durable, and the run starts over, but only when no part file exists in `data/` or `.swath/parts/`:
the header is synced before any part exists, so a part proves damage. A part directory that exists but cannot
be listed is an error, never "no part" (`TestDamagedHeader`). `swath show --journal DIR` prints the header, every record and any torn
tail as JSON lines.

**The contract, precisely.**
- **Process crash (SIGKILL, panic, OOM kill) on a running kernel.** Every acknowledged step survives, because
  the page cache does. This is what the crash matrix and the SIGKILL tests demonstrate.
- **A write or an fsync that fails** (a part file, a journal record, the manifest; half the bytes written then
  `ENOSPC`, or the bytes written and the sync failing with `EIO`): the run fails with that error and no
  manifest, the published parts stay, and a resume completes the uninterrupted run's dataset
  (`TestDiskFaultMatrix`, through the `faults.SetIO` seam). The same faults on the run report, written after
  the commit, are a warning: the run is committed and a resume finds it complete. A full disk exits 74, class `disk_full`, resumable
  (`TestDiskFullExits74`). The kernel's behavior after a failed fsync
  (pages it may drop or mark clean) is not modeled.
- **Power loss or a kernel crash.** Recovery holds when the filesystem honors `fsync` on files and
  directories (ext4, XFS and APFS do), or on Windows `FlushFileBuffers` on both (below). Before a journal record names a part:
  - the part file is synced, and so is its claimed name in `.swath/parts/`;
  - `data/` and `.swath/` were created with their entries in the output directory synced;
  - the journal frame is synced before `Append` returns;
  - a rename is followed by a sync of `data/`;
  - recovery syncs the journal before renaming on its strength, and `data/` before removing temporary parts.

  Nothing tests this: SIGKILL cannot show power-loss behavior.
- **Windows:** the contract holds through the same steps, with Windows' calls. A file's sync is `File.Sync`,
  `FlushFileBuffers`. A directory's sync (`dataset.SyncDir`, `SyncDirIn`) is `FlushFileBuffers` on the
  directory: a handle from `os.Open` or the output's `os.Root` has no write access, which the flush needs, so
  the directory is opened again from that handle (an `NtCreateFile` relative to it with an empty name, as
  `ReOpenFile` does) with `FILE_APPEND_DATA`, the least access the flush accepts (on a directory,
  `FILE_ADD_SUBDIRECTORY`, which whoever could create the output has). Swath relies on that flush for a
  directory's creations and renames as it relies on a directory's fsync on Unix. Only NTFS persists a
  directory on that flush (MS-FSA); other filesystems (ReFS, an SMB share) may return success without
  persisting, so there a crash or kill is still recovered but a power loss may lose the latest part names,
  a documented limit rather than a refusal. The renames by path
  (`dataset.Replace`: `manifest.json`, `run.json`, the outcome files; `Publish`; a replacement's
  installation) are `MoveFileEx` with `MOVEFILE_REPLACE_EXISTING` and `MOVEFILE_WRITE_THROUGH`, which
  returns once the move is on disk; the renames through the locked output's `os.Root` (a part's claim and
  publication, recovery, the remote state) are made durable by the directory sync that follows each, as on
  Unix. A filesystem that refuses the directory's flush is found by the probe
  before the run writes anything, and a journaled run or resume there is refused with
  `inventory.ErrUnenforced` and its error (`TestUnenforcedPlatformRefusesJournal`), never run without the
  syncs. The output lock is enforced (`LockFileEx`, exclusive and failing at once, with the same identity
  checks as on Unix). The seekparquet module's own publication still refuses on Windows
  (`local.ErrDirSyncUnsupported` unless `Ops.AllowUnsynced`); Swath does not publish through it (above).
  CI's `go-xos` job runs the whole suite on Windows: the crash matrices
  (`TestCrashMatrix`, `TestDurableKillMatrix`, `TestDurableRepeatedRecovery`), resume and recovery, and the
  process-kill matrices (`TestSIGKILLAtEveryPoint`, `TestSIGKILLDurableSpill`, `TestSIGKILLInSegments`),
  where a process that kills itself terminates with exit code 137, Windows having no SIGKILL. As on Linux,
  nothing tests a power loss. `Replace` retries its rename there for up to two seconds while another
  handle holds the target (`ERROR_ACCESS_DENIED`, `ERROR_SHARING_VIOLATION`: a reader of the report, a
  concurrent replacement), which leaves the old file in place until it succeeds; a rename still refused
  then names the likely cause (another program holding the file, or a file in the directory, open). An
  `--overwrite` whose retirement of the old dataset is refused so (a reader holding a part keeps `data/`
  from moving) moves back what it moved (`dataset.restore`), the manifest last and only once every other
  entry, `data/` among them, is back and the output directory synced; the retirement it undoes moved the
  manifest first and synced both directories before any other entry moved. When the rollback completes, the old dataset stays readable and the
  replacement pending until `swath resume` installs it (`TestOverwriteWithAReaderHoldingAPart`). When an
  entry cannot return (a scanner holds a part of the retired `data/`), the manifest stays retired too, so
  the output never names parts that are gone: it holds no dataset until `swath resume` finishes the
  replacement, and the error says so (`TestReplaceRefusedInstallation`). A refusal is not a crash: a crash during the restore leaves a partial retirement, which `InstallNext` finishes forward
  as it does after a crash during the retirement.
