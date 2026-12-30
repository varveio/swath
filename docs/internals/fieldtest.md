# Field tests

`bench/fieldtest` checks that Swath lists a real object store exactly right. It writes a known corpus to a bucket of
yours, lists it with a built `swath` binary, as a user would, and compares every row with the corpus, which the code
generates again. Anyone can run it, by hand, on a bucket they may write to; no CI job runs it against a store. Its own
tests run in-process ([testing.md](testing.md#field-tests)).

It answers a question the neighboring tools do not:

| Tool | Question |
|---|---|
| `bench/fieldtest` | does the `swath` binary list this store's real answers exactly, key for key? |
| `cmd/swath-s3check` ([store conformance](providers/s3.md#store-conformance)) | does this store keep the S3 listing contract Swath relies on? It sends requests of its own and never runs `swath` |
| `bench/replaydiff` ([replay server oracle](testing.md#replay-server-oracle)) | does the replay server answer as another server did? No store is listed |

## Commands

```bash
just fieldtest-plan s3://BUCKET/PREFIX -store aws                      # what a fill writes and a check asks; no request
just fieldtest-fill s3://BUCKET/PREFIX -store aws                      # write the corpus, once
just fieldtest-check s3://BUCKET/PREFIX -store aws -filled FROM/TO     # build swath and check it, as often as you like
```

The recipes pass their arguments on to `go run ./bench/fieldtest plan`, `fill` and `check`; a `check` run directly
also needs `-swath BIN`.

| Argument | Meaning |
|---|---|
| the source | where the corpus stands, as `swath` takes it (below). The prefix is required, holds nothing else, and is at most 256 bytes, the last `/` included, of plain names: ASCII letters, digits, `.`, `_`, `=` and `-` between single slashes. Keep the bucket private, or the `anonymous` case fails |
| `-store KIND` | the kind of store the bucket is on |
| `-endpoint-url`, `-s3-region` | the store's endpoint and an S3 bucket's region, named as `swath` names them. The endpoint has no user, query or fragment |
| `-filled FROM/TO` | when the corpus was written, as `fill` prints it. Without it a check accepts any modification time up to now |
| `-out DIR` | an empty or absent directory for what the check leaves; a temporary one by default |

| Kind | Source | Suites | Endpoint |
|---|---|---|---|
| `aws` | `s3://BUCKET/PREFIX` | all | AWS's own, or `-endpoint-url` |
| `r2` | `s3://BUCKET/PREFIX` | `core` | `-endpoint-url https://ACCOUNT.r2.cloudflarestorage.com`, required; the region is `auto` |
| `gcs` | `gs://BUCKET/PREFIX` | `core` | Google's own, or `-endpoint-url` |
| `azure` | `az://ACCOUNT/CONTAINER/PREFIX` | `core` | the account's own, or `-endpoint-url`. Use an account with a flat namespace: a hierarchical one lists its directories too |

A fill writes about 3,100 objects, 6 MB in all, with one request each, which the bucket's owner pays for. The objects
stay until you delete them. A check only lists: about 650 requests on AWS, and about 1,550 on R2, which Swath walks
folder by folder.

## The corpus

The corpus is derived from the code alone: the keys, sizes and content are the same on every machine. Every object is
at most 4 KiB. It is made of **suites** (`bench/fieldtest/corpus.go`), each under its own prefix:

- `core`: portable keys, from small instances of the [bucket shapes](testing.md#shape-suite), enough for several
  pages;
- `cases/*`: one suite for each kind of key that some store treats apart: folder markers, an object named as a
  folder is, code points that sort differently in UTF-16, control characters, empty and dot segments, the longest keys.

Every kind of store takes `core`, and only `aws` the rest: how a store treats unusual keys is `swath-s3check`'s
subject.

The keys begin with the prefix, and an object's size and content follow from its key, so each prefix has a corpus of
its own. A change to a suite or a shape makes another corpus and needs a new fill, under another prefix;
`TestCorpusPinned` fails until its digests are changed. `plan` prints the digest.

## Filling

A fill writes each object with `PutIfAbsent` of the module's [`objfile`](../../objfile) packages, on every store: one
request that creates the object or, if one stands at the key, changes nothing.

- An object that stands there already is read back. If it holds the same bytes it is kept: an earlier fill wrote it, or
  this one did and lost the answer. If not, the fill stops.
- Any other failure that `objfile`'s retries do not mend stops the fill. The same command then goes on from there.
- A fill does not look for other objects under the prefix. A check reports them as extra.
- At the end it prints how many objects it wrote and kept, and the time window for `-filled`, a minute wider on both
  sides than the fill took. It leaves no file.

The oracle needs the content's MD5 in the listing, so an S3 bucket must not encrypt with SSE-KMS or SSE-C, whose ETags
are something else.

## Checking

A check generates the corpus and runs these cases, in order:

| Case | What must hold |
|---|---|
| `list-w1`, `list-w64` | `swath list -o` with 1 and 64 workers exits 0 and complete; its dataset validates; its rows, read with parquet-go in the order they are stored, are the corpus's in key, size and content MD5, with a modification time within the window |
| `du` | the rows `swath du` prints are the corpus's totals for each prefix, in order and in every [field](../reference/du-rows.md) a bucket's rows have |
| `anonymous` | without credentials the listing is refused and leaves no manifest. On `aws` it must exit 1 with cause `access_denied`; elsewhere exit 1 or 2, and the report tells the cause |

The MD5 is the `etag` on S3 and the `md5` column on GCS and Azure. A row without one fails, except on Azure, where the
check compares the rest of the row and counts such rows in `rows_without_md5`.

A missing, extra, repeated or changed row, or one out of order, is a difference. The check counts them all and
describes the first 20. `report.json` in the `-out` directory holds the verdict, what was listed, the corpus's digest,
the binary's SHA-256 and each case, beside Swath's own reports, logs and datasets.

A difference does not say which side is wrong: an object changed or removed since the fill is one too. Another fill of
the same prefix tells: it stops at a changed object and writes a missing one again.

| Verdict | Exit | Meaning |
|---|---|---|
| pass | 0 | every case held |
| fail | 1 | a case did not hold |
| incomplete | 2 | a cap, a signal or a lost log cut the check short, with no failure before that: it says nothing of Swath |

Exit 2 also means that the command was refused before it sent a request. A fill that stopped exits 1. If `report.json`
cannot be written, a check that passed exits 2 and one that failed still exits 1.

## Caps

Each fill and check is bounded in time, from before it looks for credentials (`defaultCaps` in `site.go`; `plan` prints
the request caps).

A fill is also bounded in bytes and in requests: one write for each object, and a number of retries for all of them
together. The retry past that number ends the fill; the writes in flight by then, at most 16, may still go out. An object
that stands at its key costs its read besides.

`swath` has no request cap, so a check counts the requests in its log as it runs and kills it at the first one past the
cap. No run starts with nothing left of the cap. Two things can still pass it:

- the requests in flight at the kill, at most one for each worker, still go out;
- `swath` drops request lines from its log when they are not read fast enough, so the live count can be short and the
  kill late. Its run report counts every request, and a run whose report shows more than were left is incomplete.

## Credentials, endpoint and region

Credentials come from each provider's standard environment, for the fill and for `swath`, which runs in the caller's:

| Kind | Credentials of a fill | Permissions |
|---|---|---|
| `aws`, `r2` | the AWS SDK's default chain | `s3:PutObject`, and `s3:GetObject` to go on after a stop |
| `gcs` | Application Default Credentials | `storage.objects.create`, and `storage.objects.get` to go on after a stop |
| `azure` | the SAS in `AZURE_STORAGE_SAS_TOKEN`, else Entra ID through the SDK's default chain. `swath` also takes `AZURE_STORAGE_KEY`; a fill does not | create, and read to go on after a stop |

A check needs only to list. The tool does not look at what else the credentials may do: a key that can only list is the
runner's choice, and the safer one.

The endpoint is the option's or the provider's own, for the fill and for `swath` alike: one that the environment or a
profile names is not used. Without `-s3-region`, both take the region that the AWS SDK finds, else `us-east-1`.

## Independence

The check would prove little if it read Swath's output with Swath's own code. `bench/fieldtest` links the
module's object files (`objfile`), the key generator (`internal/shapes`) and the public `reader`, and nothing that
lists a store, orders keys or writes a listing's dataset. `TestIndependent` holds the list of packages.

## Adding a kind of store

Add it to `stores` in `site.go`: its scheme, its dataset schema and the column that holds the content's MD5, its caps
and any suites it does without. A scheme that `objfile/remote` does not open also needs a writer in `site.open`. Run
`plan`, then a fill and a check.
