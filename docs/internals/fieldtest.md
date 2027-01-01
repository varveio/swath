# Field tests

`bench/fieldtest` keeps a small, known set of objects, the **corpus**, in a bucket of yours, and checks that a built
`swath` binary lists it exactly. It serves two purposes:

1. **Standing test data.** Integration tests of a program that runs `swath`, or shows what it listed, need a real bucket
   with known contents. Fill one once for each provider, then list it from any test ([use the corpus in other
   tests](#use-the-corpus-in-other-tests)).
2. **A repeatable regression check.** `fieldtest check` runs `swath` against the bucket and compares every row with what
   the bucket is known to hold: the corpus, or the objects in a [manifest](#check-a-bucket-that-something-else-filled) if
   something else filled it.

It works on AWS S3, Cloudflare R2, Google Cloud Storage and Azure Blob. You bring the bucket and the credentials, and run
it by hand: no CI job and no schedule runs it against a store. Its own tests run in-process
([testing.md](testing.md#field-tests)).

A pass says that this binary listed these few thousand objects correctly. What it does not cover lives elsewhere:

| Not checked here | Where it is |
|---|---|
| what the store's API does, and whether it is right | `swath-s3check` ([store conformance](providers/s3.md#store-conformance)) |
| object versions and delete markers | in-process tests of `--all-versions`; on real stores by hand, as in [measurements.md](measurements.md) |
| kill and resume | the [crash and kill matrices](testing.md#crash-kill-and-durable-spill-matrices) in CI, and the opt-in [durable spill campaign](testing.md#durable-spill-campaign-opt-in) |
| large buckets, and keys made to break a listing | the [shape suite](testing.md#shape-suite), on an in-process fake; on real stores a campaign by hand |
| speed and memory | [measurements.md](measurements.md) |

[Which tool for which job](testing.md#which-tool-for-which-job) describes the tools for real stores side by side.

## Commands

```bash
just fieldtest-plan s3://BUCKET/PREFIX -store aws                      # what a fill writes and a check asks; no request
just fieldtest-fill s3://BUCKET/PREFIX -store aws                      # write the corpus, once
just fieldtest-check s3://BUCKET/PREFIX -store aws -filled FROM/TO     # build swath and check it, as often as you like
```

The recipes pass their arguments on to `go run ./bench/fieldtest plan`, `fill` and `check`; a `check` run directly
also needs `-swath BIN`. The recipes run at the repository's root, so give `-manifest` and `-out` absolute paths.

| Argument | Meaning |
|---|---|
| the source | where the corpus stands, as `swath` takes it (below). The prefix is required, holds nothing else, and is at most 256 bytes, the last `/` included, of plain names: ASCII letters, digits, `.`, `_`, `=` and `-` between single slashes. No segment ends in a `.`, and `.well-known/acme-challenge/` does not begin it: Azure and GCS refuse or change those. Keep the bucket private, or the `anonymous` case fails |
| `-store KIND` | the kind of store the bucket is on |
| `-endpoint-url`, `-s3-region` | the store's endpoint and an S3 bucket's region, named as `swath` names them. The endpoint has no user, query or fragment, and no quote, angle bracket, space or control character |
| `-manifest FILE` | `check` only: the objects to compare with, instead of the corpus ([the manifest](#the-manifest)). The source may then be any prefix that is a clean path, or the whole bucket: the rules above are for the corpus's prefix |
| `-anonymous=false` | `check` only: leave out the case that lists without credentials, for a bucket that is public. The report shows the case as `skipped` |
| `-filled FROM/TO` | when the objects were written, as `fill` prints it. Without it a check accepts any time after the epoch's first second and up to a minute from now, and reports that as the window |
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

## Use the corpus in other tests

Fill each bucket once and let nothing else write under the prefix. A test then needs credentials that can list, and the
expected objects:

```bash
go run ./bench/fieldtest plan gs://BUCKET/PREFIX -store gcs -keys > corpus.jsonl
```

It sends no request and prints the same lines on every machine: one JSON object for each object in the bucket, with its
`key`, its `size` in bytes and its content's `md5` in hex, in unsigned byte order of the key. The lines are JSON because
some keys hold line breaks. A test can keep the file, and then needs neither this tool nor Go. The file does not go
stale: [the corpus never changes](#c1-does-not-change).

## Check a bucket that something else filled

A check needs to know what the bucket holds, not who wrote it. Say so in a manifest, made from what you uploaded. For
example, upload the directory `files` with the AWS CLI, which sends a request or more for each file, and write its
manifest. The script leaves out the MD5 of a file from 8 MiB up, which the CLI uploads in parts by default: its ETag is
then not an MD5. It expects a bucket without SSE-KMS or SSE-C, where no ETag is one; for such a bucket leave every `md5`
out.

```bash
aws s3 cp --recursive files s3://BUCKET/PREFIX/

python3 - files PREFIX/ > /tmp/manifest.jsonl <<'EOF'
import hashlib, json, pathlib, sys
root, prefix = pathlib.Path(sys.argv[1]), sys.argv[2]
for path in root.rglob("*"):
    if path.is_file():
        row = {"key": prefix + path.relative_to(root).as_posix(), "size": path.stat().st_size}
        if row["size"] < 8 << 20:  # the CLI's multipart_threshold
            row["md5"] = hashlib.md5(path.read_bytes()).hexdigest()
        print(json.dumps(row))
EOF

just fieldtest-check s3://BUCKET/PREFIX -store aws -manifest /tmp/manifest.jsonl
```

The check prints what it held `swath` to, for example `held to a manifest: 1103 objects, sha256 …; 1103 with an MD5 to
compare, 0 without`, then each case, and the verdict last. It needs only credentials that can list. For a public bucket
add `-anonymous=false`.

Make the manifest from the source of the upload, never from a listing of the bucket: a listing that lacks an object
would agree with a `swath` that misses it. For another provider, upload with its own CLI (`gcloud storage cp`, `az
storage blob upload-batch`), and give the check that source and `-store`. The manifest is made the same way, but for
[which rows have no MD5](#the-manifest).

### The manifest

A manifest is what `plan -keys` prints, one JSON object a line:

```json
{"key":"PREFIX/docs/a b.txt","size":3,"md5":"b8a9f715dbb64fd5c56e7783c6820a61"}
{"key":"PREFIX/video.bin","size":73400320}
```

| Field | Rule |
|---|---|
| `key` | required: the full key in the bucket, under the source's prefix. It is compared byte for byte: nothing trims, cleans, normalizes or percent-decodes it. An object whose key ends in `/` is a row like any other |
| `size` | required: bytes |
| `md5` | the MD5 of the content, in 32 lowercase hex digits. Leave the field out when the listing cannot show it |

The lines may be in any order. The check refuses the file before any request, and names the line, for a line that is not
one such object, an unknown or repeated field, a key given twice or outside the prefix, and text that is not valid
UTF-8. So it does for sizes that add up to more than 9,223,372,036,854,775,807 bytes. It refuses a file without rows
too. JSON cannot hold a key that is not valid UTF-8, so a bucket with such a key cannot be checked this way.

**Rows without an MD5.** The key, size, order and modification time of such a row are compared, and its content is not.
A row that has an MD5 is always compared with it. The report counts both (`with_md5`, `without_md5`). Leave the MD5 out
where the store lists none:

- S3: an object uploaded in parts, whose ETag is not an MD5 (`aws s3` uploads so from 8 MB up by default), or one
  encrypted with SSE-KMS or SSE-C;
- GCS: a composite object, or one encrypted with customer-managed or customer-supplied keys;
- Azure: a blob uploaded in blocks without a `Content-MD5`.

**A manifest of the corpus.** A manifest exported with `plan -keys` has the corpus's digest, and the report then names
the corpus (`"corpus": "c1"`). Only the whole of what a fill writes to that source and kind of store gets the name.

**Size.** The [caps](#caps) do not grow with a manifest. A check lists three times, at best 1,000 objects a request, so
more than some 600,000 objects cannot fit in its 2,000 requests, and a bucket with many folders runs out far earlier. The
check is then `incomplete`. The file must be a regular one, not a pipe, of at most 1 GiB: room for that many rows with
keys of 1,024 bytes, unless most of their characters are escaped. Larger buckets are not this tool's job.

## The corpus

The corpus is named `c1`. It is derived from the code alone: the keys, sizes and content are the same on every machine.
Every object is at most 4 KiB. It is made of **suites** (`bench/fieldtest/corpus.go`), each under its own prefix:

- `core`: portable keys, from small instances of the [bucket shapes](testing.md#shape-suite), enough for several
  pages;
- `cases/*`: one suite for each kind of key that some store treats apart: folder markers, an object named as a
  folder is, code points that sort differently in UTF-16, control characters, empty and dot segments, the longest keys.

Every kind of store takes `core`, and only `aws` the rest: how a store treats unusual keys is `swath-s3check`'s
subject.

The keys begin with the prefix, and an object's size and content follow from its key. So the digest, which covers every
key, size and MD5, differs from prefix to prefix, and between `aws` and the other kinds. `plan` and a check's report give
the name, the number of objects and the digest.

### `c1` does not change

The standing buckets hold `c1`, and tests elsewhere keep its keys, so the name always means the same objects.
`TestCorpusPinned` holds the digests of both sets, all the suites and `core` alone. It fails when a change to a suite, to
`internal/shapes` or to how an object is derived changes a key, a size or a byte of content.

If it fails, do not update the digests. Undo what changed `c1`; if a shape has to change, keep the old keys for the
corpus. Other objects are a new corpus: give it a new name, and fill it under a new prefix.

## Filling

A fill writes each object with `PutIfAbsent` of the module's [`objfile`](../../objfile) packages, on every store: one
request that creates the object or, if one stands at the key, changes nothing.

- An object that stands there already is read back. If it holds the same bytes it is kept: an earlier fill wrote it, or
  this one did and lost the answer. If not, or if the credentials may not read it, the fill stops.
- Give the credentials permission to read, for a first fill too. If the answer to a write is lost, the retry finds an
  object and the fill must read it to know it for its own. Credentials that can only create stop there, and cannot go on
  after any other stop either: allow reading, or fill another prefix. Each object is whole or absent, whatever stopped
  the fill.
- Any other failure that `objfile`'s retries do not mend stops the fill. The same command then goes on from there.
- A fill does not look for other objects under the prefix. A check reports them as extra.
- At the end it prints how many objects it wrote and kept, and the time window for `-filled`, a minute wider on both
  sides than the fill took. It leaves no file.

The oracle needs the content's MD5 in the listing, so an S3 bucket must not encrypt with SSE-KMS or SSE-C, whose ETags
are something else.

## Checking

A check generates the corpus, or reads the manifest, and runs these cases, in order:

| Case | What must hold |
|---|---|
| `list-w1`, `list-w64` | `swath list -o` with 1 and 64 workers exits 0 and complete; its dataset validates; its rows, read with parquet-go in the order they are stored, are the expected ones in key, size and content MD5, with a modification time within the window |
| `du` | the rows `swath du` prints are the expected objects' totals for each prefix, in order and in every [field](../reference/du-rows.md) a bucket's rows have, with no other field |
| `anonymous` | without credentials the listing asks the store, is refused as below and leaves no `manifest.json`. `-anonymous=false` skips it |

The MD5 is the `etag` on S3 and the `md5` column on GCS and Azure. Every row must have one, unless a manifest gives none
for it: a null is a difference, shown as `NULL`, and so is an empty value.

The `anonymous` case passes only for these, and never for a run that sent no request:

| Kind | Exit | Cause |
|---|---|---|
| `aws` | 1 | `access_denied` |
| `r2` | 1 | none: Swath does not class R2's answer, a 400. The error that Swath reports must begin with `S3 400 InvalidArgument` |
| `gcs` | 1 | `auth` or `access_denied` |
| `azure` | 2 | `unsupported`: Swath asks for the account's namespace first, and was refused that |
| `azure` | 1 | `auth` or `access_denied`: the account told its namespace, and refused the listing |

A missing, extra, repeated or changed row, or one out of order, is a difference. The check counts them all and
describes the first 20. `report.json` in the `-out` directory holds the verdict, what was listed, what it was held to
(`expected`: `from` the `generator` or a `manifest`, the corpus's name, the digest and the counts), the binary's SHA-256
and each case, beside Swath's own reports, logs and datasets.

A difference does not say which side is wrong: an object changed or removed since the fill is one too. Do not fill again
to find out: that writes a missing object back, and the evidence is gone. [Go on as
below](#an-independent-listing-when-a-check-fails).

| Verdict | Exit | Meaning |
|---|---|---|
| pass | 0 | every case held, but for one that was left out, which is shown as `skipped` and named in the last line |
| fail | 1 | a case did not hold |
| incomplete | 2 | a cap, a signal or a lost log cut the check short, with no failure before that: it says nothing of Swath |

Exit 2 also means that the command line was refused or that a check could not begin. A fill that did not come to its end
exits 1, whether it stopped on the way or never sent a request (a cap, or credentials that cannot be loaded). If `report.json`
cannot be written, a check that passed exits 2 and one that failed still exits 1.

## An independent listing, when a check fails

`swath`, the store and the test data can each be at fault. In this order:

1. **Keep everything, and do not fill again.** The `-out` directory holds `report.json`, and `swath`'s reports, logs and
   datasets. Read the reason first: `incomplete` is a cap, a signal or a lost log, not a wrong listing.
2. **Run the last good binary on the same data**, with the arguments of the check that failed:

   ```bash
   go run ./bench/fieldtest check s3://BUCKET/PREFIX -store aws -swath /path/to/last-good/swath -out /tmp/last-good
   ```

   If it passes and the new binary fails again, suspect a regression in `swath`. If both fail, the store or the data may
   have changed, or the fault may be an old one.
3. **List the prefix without Swath's code**, and compare that with what should be there. For S3:

   ```bash
   go run ./bench/fieldtest plan s3://BUCKET/PREFIX -store aws -keys | jq -c . > /tmp/expected.jsonl
   aws s3api list-objects-v2 --bucket BUCKET --prefix PREFIX/ --output json |
     jq -c '.Contents[] | {key: .Key, size: .Size, md5: (.ETag | fromjson)}' > /tmp/listed.jsonl
   diff /tmp/expected.jsonl /tmp/listed.jsonl
   ```

   For R2, plan with `-store r2` and give `aws` the account's `--endpoint-url`. In place of the plan, use your own
   manifest if the check had one, its rows sorted by the bytes of the key. The CLI follows the pages and keeps the
   store's order. No difference means that the store listed the right rows in byte order, which points at `swath`.

   For the other stores, compare names, sizes and MD5s (in Base64 there), but not the order, which these commands or, on
   Azure, the service may make another one:

   ```bash
   gcloud storage objects list "gs://BUCKET/PREFIX/**" --raw --format=json
   az storage blob list --account-name ACCOUNT -c CONTAINER --prefix PREFIX/ --num-results "*"
   ```

   These clients have limits too. The AWS CLI and SDKs parse a page as XML, and stop at a store that puts a control
   character in a page token as it is, as [DigitalOcean Spaces](../sources/s3-compatible.md#digitalocean-spaces) and
   [Ceph RGW](../sources/s3-compatible.md#ceph-rgw) do. A listing that stopped tells nothing of the keys after that page.
   `--page-size` moves the ends of the pages, and may avoid such a token.
4. **Ask the store**, if it is S3-compatible. Run the `swath-s3check` checks that fit the difference, in scratch buckets
   and never in the standing one ([how to run it](../sources/s3check.md)):

   | The check found | Run |
   |---|---|
   | rows out of order | `--only order-prefix-key,order-unnormalized,order-random` |
   | rows missing, extra or repeated | `--only pages,start-after,delimiter` |
   | keys changed | `--only key-charset,encoding-roundtrip,nfd-nfc-distinct` |
   | a wrong size, ETag or time | `--only metadata` |

   Compare with the store's [recorded results](../sources/s3-compatible.md). A check that conforms does not clear the
   store: it covers its own rule only.

Fill again only once you know that the data was wrong. A fill writes a missing object back, and stops at a changed one,
which you delete first.

## Caps

Each fill and check is bounded in time, from before it looks for credentials (`defaultCaps` in `site.go`; `plan` prints
the request caps).

A fill is also bounded in requests and bytes. It sends one write for each object and one read for each that stands there
already, and at most 200 retries of all of these together; an object is at most 4 KiB. The byte cap is on the corpus, not
on what retries send again. The retry past the cap ends the fill, but the count is not exact:

- the requests in flight by then, at most one for each of the 16 workers, still go out. On Azure a write's retry is counted
  when it ends, so each of these may be one more retry;
- Go's HTTP client may on its own send a read once more whose connection the store had closed, and that is not counted.

One object's write or read is given up after five attempts at most, whatever the environment sets (`AWS_MAX_ATTEMPTS`).
On S3 a read whose body is cut short is asked for up to twice more, each time with its own five. An attempt that is not
answered within 20 seconds has failed.

The read of an object that stands there is given up after two minutes in all: the token it may need, its requests, their
retries and the waits between them. Five attempts without an answer fit in that; a store that asks for longer waits may
use it up sooner. Requests for credentials are not counted, and a write that waits for a token ends only with the
fill's ten minutes.

`swath` has no request cap, so a check counts the requests in its log as it runs and kills it at the first one past the
cap. No run starts with nothing left of the cap. Two things can still pass it:

- the requests in flight at the kill, at most one for each worker, still go out;
- `swath` drops request lines from its log when they are not read fast enough, so the live count can be short and the
  kill late. Its run report counts every request, and a run whose report shows more than were left is incomplete.

## Credentials, endpoint and region

Credentials come from each provider's standard environment, for the fill and for `swath`, which runs in the caller's:

| Kind | Credentials of a fill | Permissions |
|---|---|---|
| `aws`, `r2` | the AWS SDK's default chain; for `r2` not Amazon's keys (`AKIA…`, `ASIA…`), which are refused before they are sent | `s3:PutObject` and `s3:GetObject` |
| `gcs` | Application Default Credentials | `storage.objects.create` and `storage.objects.get` |
| `azure` | the SAS in `AZURE_STORAGE_SAS_TOKEN`, else Entra ID through the SDK's default chain, which takes an app's `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`. `swath` also takes `AZURE_STORAGE_KEY`; a fill does not | create and read |

A check needs only to list, and only `swath` uses the credentials. The tool does not look at what else the credentials
may do: a key that can only list is the runner's choice, and the safer one.

The endpoint is the option's or the provider's own, for the fill and for `swath` alike: one that the environment or a
profile names is not used, nor are AWS's FIPS and dual-stack hosts, whatever the environment says. Without `-s3-region`,
`r2` is signed for `auto`, and on `aws` both take the region that the AWS SDK finds, else `us-east-1`. The option is the
bucket's region alone: a token service that issues the credentials keeps the environment's.

No secret is printed: URLs in errors are shown without their query, where a SAS goes, and the SDKs' own logs are off. A
SAS with a quote, an angle bracket, a space or a control character in it is refused before anything is sent.

## Independence

The check would prove little if it read Swath's output with Swath's own code. `bench/fieldtest` links the
module's object files (`objfile`), the key generator (`internal/shapes`) and the public `reader`, and nothing that
lists a store, orders keys or writes a listing's dataset. `TestIndependent` holds the list of packages.

## Adding a kind of store

Add it to `stores` in `site.go`: its scheme, its dataset schema and the column that holds the content's MD5, its caps
and any suites it does without. A scheme that `objfile/remote` does not open also needs a writer in `site.open`. Run
`plan`, then a fill and a check.
