# Field tests

`bench/fieldtest` checks that Swath lists a real object store exactly right. It writes a known corpus to a bucket of
yours, lists it with a built `swath` binary, as a user would, and compares every row with the record of what was
written. Anyone can run it, by hand, on a bucket they may write to; no CI job runs it against a store. Its own tests
run in-process ([testing.md](testing.md#field-tests)).

It answers a question the neighboring tools do not:

| Tool | Question |
|---|---|
| `bench/fieldtest` | does the `swath` binary list this store's real answers exactly, key for key? |
| `cmd/swath-s3check` ([store conformance](providers/s3.md#store-conformance)) | does this store keep the S3 listing contract Swath relies on? It sends requests of its own and never runs `swath` |
| `bench/replaydiff` ([replay server oracle](testing.md#replay-server-oracle)) | does the replay server answer as another server did? No store is listed |

## Commands

```bash
just fieldtest-plan s3://BUCKET/PREFIX -store aws                 # what a fill writes and a check asks; no request
just fieldtest-fill s3://BUCKET/PREFIX -store aws -record FILE    # write the corpus, once
just fieldtest-check s3://BUCKET/PREFIX -store aws -record FILE   # build swath and check it, as often as you like
```

The recipes pass their arguments on to `go run ./bench/fieldtest plan`, `fill` and `check`; a `check` run directly
also needs `-swath BIN`.

| Argument | Meaning |
|---|---|
| `s3://BUCKET/PREFIX` | where the corpus stands. The prefix is required, holds nothing else, and is at most 256 bytes, the last `/` included, of plain names: ASCII letters, digits, `.`, `_`, `=` and `-` between single slashes. Keep the bucket private, or the `anonymous` case fails |
| `-store KIND` | the kind of store the bucket is on: which of the corpus's keys it takes, and the caps. `aws` is the only one so far |
| `-record FILE` | the [fill record](#filling), which `fill` writes and `check` reads |
| `-endpoint-url`, `-s3-region` | the store's endpoint and the bucket's region, named as `swath` names them. The endpoint has no user, query or fragment |
| `-expected-bucket-owner ID` | the account that must own the bucket, sent with the tool's own requests. `swath` sends none, so a `check` takes it only with `-verify-store` |
| `-verify-store` | first compare the store itself with the record, to tell a store that changed from a `swath` that lists it wrong |
| `-out DIR` | an empty or absent directory for what the check leaves; a temporary one by default |

A fill writes about 3,100 objects, 6 MB in all, with about 3,150 requests, most of them writes, which the bucket's
owner pays for. The objects stay, at one version each, until you delete them. A check only lists, with about 650
requests.

## The corpus

The corpus is derived from the code alone: the keys, sizes, bodies and which objects are written as a one-part
upload are the same on every machine. It is about 6 MB, every object at most 4 KiB, and is made of **suites**
(`bench/fieldtest/corpus.go`), each under its own prefix. A key with a control character is never written as an
upload: S3 answers the start of an upload with the key in XML, unencoded, and that answer cannot be parsed.

- `core`: portable keys, from small instances of the [bucket shapes](testing.md#shape-suite), enough for several
  pages;
- `cases/*`: one suite for each kind of key that some store treats apart: folder markers, an object named as a
  folder is, code points that sort differently in UTF-16, control characters, empty and dot segments, the longest keys.

A kind of store takes a suite whole, refuses it whole, or does without it. A refusal names the one status and code that
count; a suite left out says why. `aws` takes all of them.

The keys begin with the prefix, and an object's size and the way it is written follow from its key, so each prefix
has a corpus of its own. A change to a suite, a shape or an expected answer makes every record stale and needs a new
fill; `TestCorpusPinned` fails until its digests are changed.

## Filling

A fill either writes exactly the corpus or leaves no record of having done so:

- It refuses a record that exists, a record path it could not write, and a prefix that holds any key. An answer
  that is no listing does not count as an empty prefix.
- Every write is create-only (`If-None-Match: *`), names the `STANDARD` class and, with
  `-expected-bucket-owner`, the account that must own the bucket.
- Only a throttle (429 or 503) is retried, a fixed number of times. Any other answer it did not expect stops it: a
  key refused that was to be accepted, a key accepted that was to be refused, or a refusal with another code.
  A redirect is not followed.
- A key that is to be refused is asked for with one `PutObject`. An upload that fails is aborted; if the abort fails
  too, the fill stops and names the upload, whose parts may still be in the bucket, whatever else stopped the fill.
- At the end it lists the prefix with a plain serial walk and compares key, size, ETag and class with what it wrote.
  Every row must have an ETag and a time. Then it writes the **fill record**: a header with the kind of store, the
  prefix and the corpus's SHA-256, then each object's key, size, ETag and modification time. It names no bucket,
  endpoint, region or account. Times are kept and compared to the microsecond, the precision of Swath's schema.

A fill that stopped after its first write has spent the prefix. Nothing it wrote is completed or overwritten:
on a versioned bucket that would leave a history the record does not tell of. Fill another prefix, and delete what
stands under the spent one.

## Checking

A check refuses a record of another kind of store, prefix or corpus. The record does not say which bucket it was made
in: against another one, a check fails with differences. Then it runs these cases, in order:

| Case | What must hold |
|---|---|
| `store` (`-verify-store`) | the plain serial walk shows the record's rows |
| `list-w1`, `list-w64` | `swath list -o` with 1 and 64 workers exits 0 and complete; its dataset validates; its rows, read with parquet-go in the order they are stored, are the record's in key, size, ETag, class and modification time |
| `du` | the rows `swath du` prints are the record's totals for each prefix, in order and in every [field](../reference/du-rows.md) a bucket's rows have |
| `anonymous` | without credentials the listing exits 1 with cause `access_denied` and leaves no manifest |

A missing, extra, repeated or changed row, or one out of order, is a difference. The check counts them all and
describes the first 20. `report.json` in the `-out` directory holds the verdict, what was listed, the
binary's and the record's SHA-256 and each case, beside Swath's own reports, logs and datasets.

| Verdict | Exit | Meaning |
|---|---|---|
| pass | 0 | every case held |
| fail | 1 | a case did not hold |
| incomplete | 2 | a cap, a signal, a lost log or a store that did not finish the `store` listing cut the check short, with no failure before that: it says nothing of Swath |

Exit 2 also means that the command was refused before it sent a request: a fill whose record exists, for one. A fill that
stopped after its first request exits 1. If `report.json` cannot be written, a check that passed exits 2 and one that
failed still exits 1.

## Caps

Each fill and check is bounded in time, from before it looks for credentials, and in HTTP requests, retries included,
and a fill also in bytes (`s3Caps` in `site.go`; `plan` prints the request caps). A fill and the `store` case count
requests in their own client, which refuses the one past the cap before it is sent. The one exception is the abort of
an upload that the cap cut short: it is sent and counted, and the fill's error says by how many requests the cap was
passed.

`swath` has no request cap, so a check counts the requests in its log as it runs and kills it at the first one past the
cap. No run starts with nothing left of the cap. Two things can still pass it:

- the requests in flight at the kill, at most one for each worker, still go out;
- `swath` drops request lines from its log when they are not read fast enough, so the live count can be short and the
  kill late. Its run report counts every request, and a run whose report shows more than were left is incomplete.

## Credentials, endpoint and region

The tool finds credentials as `swath` does, through the AWS SDK's default chain, and `swath` runs in the caller's
environment: a profile, a session or a static key all work. A fill needs to list and write the prefix and to abort
uploads there (`s3:ListBucket`, `s3:PutObject`, `s3:AbortMultipartUpload`). A check needs only to list. The tool does
not look at what else the credentials may do: a key that can only list is the runner's choice, and the safer one.

The endpoint and the region are settled once, before the first request: the options, else what the environment and
the profile say, else the provider's own endpoint and `us-east-1`. The tool prints them, uses them for its own requests
and passes them to `swath`, so both ask the same store. An `AWS_ENDPOINT_URL` in the shell therefore moves both;
`-endpoint-url` overrides it.

## Independence

The check would prove little if it read Swath's output with Swath's own code. `bench/fieldtest` links the
module's plain S3 access (`internal/plains3`), the key generator (`internal/shapes`) and the public `reader`, and
nothing that lists a store, orders keys or writes a dataset. `TestIndependent` holds the list of packages.

## Adding a kind of store

Add it to `stores` in `site.go` with its caps and any suites it refuses or does without. Run `plan`, then a fill. If
the store answers otherwise than the table says, the fill stops: correct the table and fill another prefix.
