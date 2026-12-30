# Field tests

`bench/fieldtest` checks that Swath lists real object stores exactly right. A known corpus stands in a private
bucket of each store; the tool lists it with a built `swath` binary, as a user would, and compares every row with
the record of what was written there. It is a maintainer's tool, run by hand, and no CI job runs it against a
store. Its own tests run in-process ([testing.md](testing.md#field-tests)).

It answers a question the neighboring tools do not:

| Tool | Question |
|---|---|
| `bench/fieldtest` | does the `swath` binary list this store's real answers exactly, key for key? |
| `cmd/swath-s3check` ([store conformance](providers/s3.md#store-conformance)) | does this store keep the S3 listing contract Swath relies on? It sends requests of its own and never runs `swath` |
| `bench/replaydiff` ([replay server oracle](testing.md#replay-server-oracle)) | does the replay server answer as another server did? No store is listed |

## Commands

```bash
just fieldtest-plan aws     # what a fill writes and a check asks; no request, no credentials
op run --env-file bench/fieldtest/env/aws-filler.env.tpl -- just fieldtest-fill aws
op run --env-file bench/fieldtest/env/aws-lister.env.tpl -- just fieldtest-check aws
```

A fill writes about 3,100 small objects to the target's bucket, which its account pays for and which stay there. A
check only lists. `go run ./bench/fieldtest` without arguments prints the options: `check -verify-store` first
compares the store itself with the record, to tell a store that changed from a `swath` that lists it wrong.

The targets are a table in `bench/fieldtest/targets.go`, and the table is the whole list: no option or environment
variable names another bucket or endpoint. `aws` has no bucket yet, so only `plan` works for it.

## The corpus

The corpus is derived from the code alone: the keys, sizes, bodies and which objects are written as a one-part
upload are the same on every machine. It is about 6 MB, every object at most 4 KiB, and is made of **suites**
(`bench/fieldtest/corpus.go`), each under its own prefix:

- `core`: portable keys, from small instances of the [bucket shapes](testing.md#shape-suite), enough for several
  pages;
- `cases/*`: one suite for each kind of key that some store treats apart: folder markers, an object named as a
  folder is, code points that sort differently in UTF-16, control characters, empty and dot segments, the longest keys.

A target takes a suite whole, refuses it whole, or does without it. A refusal names the one status and code that
count; a suite left out says why. `aws` takes all of them.

The corpus stands under a **revision** prefix, `r1/`. A change to a suite, a shape or an expected answer makes
another corpus and needs the next revision of every filled target; `TestCorpusPinned` fails until its digest is changed.

## Filling

A fill either writes exactly the corpus or leaves no record of having done so:

- It refuses a revision that has a fill record, a record path it could not write, and a prefix that holds any key.
- Every write is create-only (`If-None-Match: *`), names the `STANDARD` class and, on AWS, the account that must own
  the bucket.
- Only a throttle (429 or 503) is retried, a fixed number of times. Any other answer it did not expect stops it: a
  key refused that was to be accepted, a key accepted that was to be refused, or a refusal with another code.
- A key that is to be refused is asked for with one `PutObject`. An upload that fails is aborted; if the abort fails
  too, the fill stops and names the upload, whose parts may still be in the bucket.
- At the end it lists the prefix with a plain serial walk and compares key, size, ETag and class with what it wrote.
  Every row must have an ETag and a time. Then it writes the **fill record**,
  `bench/fieldtest/records/TARGET-REVISION.jsonl`: a header that identifies the target and the corpus's SHA-256, then
  each object's key, size, ETag and modification time. It names no account. Times are kept and compared to the
  microsecond, the precision of Swath's schema.

A fill that stopped after its first write has spent the revision. Nothing it wrote is completed or overwritten:
on a versioned bucket that would leave a history the record does not tell of. Give the target the next revision.

## Checking

A check refuses a record that is not of this target, revision and corpus. Then it runs these cases, in order:

| Case | What must hold |
|---|---|
| `store` (`-verify-store`) | the plain serial walk shows the record's rows |
| `list-w1`, `list-w64` | `swath list -o` with 1 and 64 workers exits 0 and complete; its dataset validates; its rows, read with parquet-go in the order they are stored, are the record's in key, size, ETag, class and modification time |
| `du` | the rows `swath du` prints are the record's totals for each prefix, in order and in every [field](../reference/du-rows.md) a bucket's rows have |
| `anonymous` | without credentials the listing exits 1 with cause `access_denied` and leaves no manifest |

A missing, extra, repeated or changed row, or one out of order, is a difference. The check counts them all and
describes the first 20. `report.json` in the `-out` directory (a temporary one by default) holds the verdict, the
binary's and the record's SHA-256 and each case, beside Swath's own reports, logs and datasets.

| Verdict | Exit | Meaning |
|---|---|---|
| pass | 0 | every case held |
| fail | 1 | a case did not hold |
| incomplete | 2 | a cap, a signal, a lost log or a store that did not finish the `store` listing cut the check short, with no failure before that: it says nothing of Swath |

Exit 2 also means that the command was refused before it sent a request: a fill whose revision has a record, for
one. A fill that stopped after its first request exits 1.

## Caps

Each invocation is bounded in time and in HTTP requests, retries included, and a fill also in bytes (`s3Caps` in
`targets.go`; `plan` prints the request caps). A fill and the `store` case count requests in their own client, which
refuses the one past the cap before it is sent. The one exception is the abort of an upload that the cap cut short: it
is sent and counted, and the fill's error says by how many requests the cap was passed.

`swath` has no request cap, so a check counts the requests in its log as it runs and kills it at the first one past the
cap. No run starts with nothing left of the cap. Two things can still pass it:

- the requests in flight at the kill, at most one for each worker, still go out;
- `swath` drops request lines from its log when they are not read fast enough, so the live count can be short and the
  kill late. Its run report counts every request, and a run whose report shows more than were left is incomplete.

## Credentials

Each target has two roles with separate credentials. A **lister** may list the corpus bucket and nothing else. A
**filler** may write it, and only the owner runs one. The environment names the target and the role it is for, and a
command refuses credentials of another target or role:

| Variable | Holds |
|---|---|
| `SWATH_FIELDTEST_TARGET`, `SWATH_FIELDTEST_ROLE` | the target's name; `lister` or `filler` |
| `SWATH_FIELDTEST_ACCOUNT` | the account that must own the bucket; read only for a target that is held to one, such as `aws` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | the role's static key |

`AWS_SESSION_TOKEN` is ignored: one in the shell would be another login's.

`bench/fieldtest/env/TARGET-ROLE.env.tpl` sets them from 1Password references, never values: the vault
`swath-stores-read` holds the listers' keys and `swath-stores-write` the fillers', with one item for each target. The tool
reads no profile or shared credentials file, and `swath` runs with an environment made for it, so neither
the host's profiles nor its endpoint settings take part.

## Independence

The check would prove little if it read Swath's output with Swath's own code. `bench/fieldtest` links the
module's plain S3 access (`internal/plains3`), the key generator (`internal/shapes`) and the public `reader`, and
nothing that lists a store, orders keys or writes a dataset. `TestIndependent` holds the list of packages.

## Adding a target

Add it to `targets` with a bucket, its caps and any suites it refuses or does without, and add its two templates under
`env/` (`TestEnvironmentTemplates`). Run `plan`, then the fill, and commit the record. If the store answers
otherwise than the table says, the fill stops: record the answer in the table and take the next revision.
