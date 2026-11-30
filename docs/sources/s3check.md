# Check an S3 implementation's listing

`swath-s3check` checks how an S3-compatible endpoint answers listing requests, against AWS's documentation and
AWS S3's own answers. It writes small fixtures to a scratch bucket, lists them, reports a verdict for each check
with the requests and answers behind it, and deletes what it wrote.

It ships with [Swath](../start-here.md), a tool that lists object stores and filesystems in parallel. Uses no
Swath listing code; maintained by Swath's authors.

## Why listing answers matter

A backup tool, a sync or an inventory trusts what a listing says: that keys come in byte order, that a
continuation token resumes where its page ended, and that a page without one is the last. When a store breaks one
of these rules, such a client finishes without an error and with the wrong set of objects. On 2026-11-29 a prefix
of 2,000 keys on Tigris, whose 1,000th key held an escape character, listed as 1,200 keys by every client that
follows continuation tokens ([details](s3.md#s3-compatible-stores)).

## Run it in five minutes

### Get the binary

`swath-s3check` is in every Swath release archive from 0.5.0, beside `swath`. On Linux or macOS:

```bash
VERSION=0.5.0
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
curl -fLO "https://github.com/varveio/swath/releases/download/v$VERSION/swath-$VERSION-$OS-$ARCH.tar.gz"
tar -xzf "swath-$VERSION-$OS-$ARCH.tar.gz"
cd "swath-$VERSION-$OS-$ARCH"
./swath-s3check version
```

Windows archives, checksums and signatures are under [Install](../install.md#install-a-release); from source,
`go install github.com/varveio/swath/cmd/swath-s3check@VERSION`.

### Make two scratch buckets

The checks need one bucket, and a second with versioning on for the three versions checks. Use buckets that hold
nothing else and have no Object Lock, replication or event notifications: Object Lock keeps the cleanup from
deleting, and the others copy or announce every fixture write. With the AWS CLI:

```bash
ENDPOINT=https://s3.example.com
aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket s3check
aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket s3check-versioned
aws --endpoint-url "$ENDPOINT" s3api put-bucket-versioning --bucket s3check-versioned \
  --versioning-configuration Status=Enabled
```

Outside `us-east-1`, `create-bucket` also needs `--create-bucket-configuration LocationConstraint=REGION`.
Without the versioned bucket the run skips the versions checks and says so.

### Permissions

These are every request the checker sends, with the permission each needs where the store follows AWS's
policy language:

| Request | Permission |
|---|---|
| `ListObjectsV2` | `s3:ListBucket` |
| `ListObjectVersions` | `s3:ListBucketVersions` |
| `GetBucketVersioning` | `s3:GetBucketVersioning` |
| `PutObject`, plain and with `If-None-Match` or `If-Match` | `s3:PutObject` |
| `GetObject`, `HeadObject` | `s3:GetObject` |
| `HeadObject` with `versionId` | `s3:GetObjectVersion` |
| `DeleteObject` | `s3:DeleteObject` |
| `DeleteObject` with `versionId` | `s3:DeleteObjectVersion` |

Give both buckets all of them. Before its first write the run lists the versions under its prefix in each
bucket, so `ListObjectVersions` is needed on the unversioned bucket too, unless the store answers it 501 (not
implemented). As a policy, with the objects limited to the default prefix `swath-s3check/`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:ListBucketVersions", "s3:GetBucketVersioning"],
      "Resource": ["arn:aws:s3:::s3check", "arn:aws:s3:::s3check-versioned"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:GetObjectVersion",
                 "s3:DeleteObject", "s3:DeleteObjectVersion"],
      "Resource": ["arn:aws:s3:::s3check/swath-s3check/*", "arn:aws:s3:::s3check-versioned/swath-s3check/*"]
    }
  ]
}
```

### Credentials, region and TLS

Requests are signed with SigV4 by the AWS SDK for Go, with credentials from its default chain: the
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` variables, or a profile of the shared
`credentials` and `config` files (`AWS_PROFILE`). `--region` is the region requests are signed for; it defaults to
`AWS_REGION`, then `AWS_DEFAULT_REGION`, then `us-east-1`. `--anonymous` sends requests unsigned.

An endpoint whose certificate a private certificate authority signed needs `--ca-bundle FILE`, a PEM file trusted
besides the system's (default `AWS_CA_BUNDLE`). `--no-verify-ssl` checks no certificate, for a test endpoint
only, and warns that it does. A store that needs the bucket in the host name takes `--virtual-host`.

### Run

```bash
./swath-s3check run --endpoint "$ENDPOINT" --region us-east-1 \
  --bucket s3check --versions-bucket s3check-versioned --costly --target "Example Store 4.2"
```

`--target` names the store in the receipt and the report; without it they name the endpoint. Before its first
write the run prints what it is about to do: the target, the endpoint, the buckets, the run's prefix, about how
many objects and requests it will send (the cleanup's included), and where the journal and the receipt go:

<!-- sample:run-start -->

Then one line when planting starts, one line for each check as it finishes (its verdict, severity and first
finding), and a line when the cleanup starts and when it ends:

<!-- sample:run-progress -->

`--costly` adds the two checks that plant 1,001 and 500 objects. The AWS S3 control run of 2026-11-30, with
`--costly` and both buckets, sent 1,954 requests for its checks, 1,734 of them PUTs; the cleanup then sends a
DELETE and a HEAD for each object and version written, and lists the run's prefix in each bucket. Without
`--costly`, the run sends about 1,500 fewer PUTs.

`--only` and `--skip` take check ids or group names, comma-separated; `--only` naming a costly check runs it.
`swath-s3check list` names every check and its group, and `swath-s3check -h` every flag.

A store that cannot be written, or a run split into phases, uses `swath-s3check fixture`: `plant` writes the
listing checks' fixtures and keeps them (their checks show `planted`), `judge` judges a store that already holds
them, and `export` writes their keys as a fixture file for a read-only server.

## What it does to the buckets

A run writes only under a prefix of its own: `--prefix` (default `swath-s3check/`), a UTC time stamp and 64
random bits, such as `swath-s3check/20261130T094512Z-3f9c0a1b2c3d4e5f/`. Before writing, it requires that prefix
to hold no object or version, checks that the versioned bucket has versioning on, and writes one empty object to
each bucket to prove that the credentials may write. Each check then writes under its own folder of that prefix:
small objects, keys of up to 1,025 bytes holding characters such as control characters and `.` segments,
conditional writes, and, in the versioned bucket, versions and delete markers.

Every write is recorded in a journal before it is sent, and its outcome after: the version it made, or the
store's refusal. The journal is `swath-s3check-STAMP-RANDOM.journal` in the working directory, or `--journal
FILE`. When the checks end, the cleanup deletes exactly what the journal records, by version id where the store
gave one, and requires each object to be gone (HEAD 404). It then lists the run's prefix in each bucket and names
whatever is still there. It never deletes an object the journal does not record. A cleanup that leaves nothing
removes the journal.

When the cleanup cannot show everything deleted, the run prints each object left and the command that finishes
the job, and exits 2. Keep the journal until that command succeeds:

```bash
./swath-s3check cleanup --endpoint "$ENDPOINT" --bucket s3check --versions-bucket s3check-versioned \
  swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.journal
```

<!-- sample:cleanup-left -->

The printed command carries every flag the cleanup needs; copy that one. Ctrl-C stops the checks and starts the
cleanup; a second Ctrl-C ends the process, and the journal remains for `cleanup`. `--keep` leaves the objects
in place for inspection and prints the `cleanup` command that removes them.

## Read the output

### Verdicts and severities

Each check ends in one verdict:

- **conforms**: the store answered as S3 does.
- **deviates**: it breaks a rule AWS documents, with one of three severities:
  - **silent**: a client that follows S3's rules gets wrong output and cannot tell;
  - **stop**: it gets an answer it can detect and stop on;
  - **minor**: harmless to a listing.
- **differs**: unlike AWS, where AWS promises nothing.
- **skipped**: no verdict, and why: the run lacks what the check needs, the store refuses fixture keys it needs,
  or the store's answers say nothing either way (not judged).
- **error**: the check could not finish (throttling or refused credentials that did not end, a lost answer),
  which says nothing of the store.

A check can hold several findings; its verdict and severity are the worst of them, silent first. Each check
states its rule and its basis: **documented** (an AWS page states the rule, and the check links it),
**established** (AWS S3 does it without promising it: a store that does otherwise differs), or **capability**
(what keys a store accepts). A documented rule broken inside a check of another basis is a deviation that names
its own rule and AWS page. `swath-s3check explain CHECK` prints a check's rule, basis and AWS page, what it plants
and asks, and what each severity it can report means for a client.

A listing that gets no answer within `--timeout` (default 30 seconds) is a deviation (stop): the store hangs.

### Exit status

- **0**: no check that ran deviated or erred. Each conformed, differed or was skipped.
- **1**: at least one check deviates.
- **2**: an error of the run: a check not judged, the setup failed, an answer lost (a write's, a read's, a cut
  connection, any request of the preflight or the cleanup), the run interrupted, or a cleanup that could not show
  everything deleted.

With `--expect`, 0 and 1 say whether the results matched the expectations ([below](#run-it-in-ci)); 2 keeps its
meaning and wins.

### The receipt and the report

The receipt is a JSON record of the run: every request the checks sent and every answer, the findings, the
run's selection, timeout and target, whether it completed, and what the cleanup left. It is written on every
run that reached the preflight, failures included; by default beside the journal, with the same name and
`.json`, or to `--receipt FILE`. Requests keep only the headers that decide an answer (`If-Match`,
`If-None-Match`; from answers `ETag`, `x-amz-version-id`, `x-amz-delete-marker`), never authorization. Signing
echoes, owner ids, the access key ids and session tokens the run signed with, and account-like labels of the
endpoint's host (unless `--record-endpoint`) are removed from the bodies. The scrub is aimed at those, not a
guarantee that nothing else identifying remains, so the file is readable by its owner only: read it before you
share it.

`swath-s3check report RECEIPT` turns a receipt into a Markdown report, from the receipt alone, with no
credentials and no request:

```bash
./swath-s3check report swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json > report.md
```

It opens with the run and its outcome in at most three sentences, then a table of the checks that do not
conform with what each means for a client, and a section for each of them: the rule, the basis and its AWS page,
every finding, the request and answer behind the first finding with what AWS answers (observed in the control
run, or expected from the documentation) above what the store answered, and how to reproduce it. The run's
details, the verdict legend and how to repeat the run follow.

<!-- sample:report-excerpt -->

## The checks

<!-- checks:begin -->
The catalog of checks (id, rule, basis and impact) is generated here from `swath-s3check list`.
<!-- checks:end -->

## Run it in CI

A store that does not conform to every check still needs a gate that fails only on change. An expectations file
lists the checks a store is known not to conform to; `--expect FILE` compares the run with it.

```text
# Example Store 4.2, 2026-11-30
start-after-in-folder  deviates silent    # tracked in our issue 1234
key-charset            differs
long-key-bounds        skipped            # the store refuses 1,024-byte keys
```

One line a check: its id, its verdict, and for `deviates` its severity; `#` starts a comment. A check not listed
is expected to conform. A check the store makes unjudgeable (skipped because the store refused fixture keys or
could not answer) is listed too; a check skipped because the run lacks something (no `--versions-bucket`, not
selected) is neither expected nor compared. An unknown id, a duplicate or a malformed line stops the run with
exit 2 before any request.

Write the first file from a receipt of a run that completed without an error, then review it:

```bash
./swath-s3check expect s3check.json > s3check.expect
```

`expect` lists the checks in catalog order and never writes over a file. `swath-s3check expect --check
s3check.expect RECEIPT` compares a receipt already written, with the same exit statuses as a run.

The comparison covers the checks that ran. When everything matches, the run prints `expectations matched; N known
deviations remain` and exits 0. Otherwise it exits 1 and labels each mismatch: `regressed (now deviates silent):
CHECK`, `fixed (now conforms): CHECK`, or `changed (deviates stop, expected deviates silent): CHECK`. A check that
conforms where the file expects otherwise is a mismatch too: update the file in the same change as the fix.

<!-- sample:expect-mismatch -->

Expectations are per check, its verdict and worst severity: a second finding of the same severity in a check
already expected to deviate changes nothing.

`--junit FILE` writes a JUnit XML report for a CI test view: one test case a check, in a class named for its
group. A check that conforms or differs passes (a difference's findings in its output); one that deviates fails,
with its first finding as the message and every finding in the body; a skipped check is skipped with its reason;
a check in error is an error. With `--expect`, an expected non-conformance is skipped as `expected-deviation`, and
every mismatch, an unexpected pass included, is a failure, so the XML agrees with exit 1. A case named `__run__`
carries a failure of the setup, the cleanup or an interrupted run.

A GitHub Actions job that starts the store, checks it against the expectations kept in its repository, and keeps
the JUnit report and the receipt:

```yaml
name: S3 listing conformance
on:
  push:
    branches: [main]
  pull_request:

jobs:
  s3check:
    runs-on: ubuntu-latest
    env:
      SWATH_VERSION: 0.5.0
      ENDPOINT: http://127.0.0.1:9000
      AWS_ACCESS_KEY_ID: s3check
      AWS_SECRET_ACCESS_KEY: s3check-secret
      AWS_REGION: us-east-1
    steps:
      - uses: actions/checkout@v7
      - name: Start the store
        run: ./ci/start-store.sh  # your own: serves S3 on $ENDPOINT with the keys above
      - name: Install swath-s3check
        run: |
          base=https://github.com/varveio/swath/releases/download/v$SWATH_VERSION
          archive=swath-$SWATH_VERSION-linux-amd64.tar.gz
          curl -fsSLO "$base/$archive"
          curl -fsSLO "$base/SHA256SUMS"
          sha256sum --check --ignore-missing SHA256SUMS
          tar -xzf "$archive"
          echo "$PWD/swath-$SWATH_VERSION-linux-amd64" >> "$GITHUB_PATH"
      - name: Make the scratch buckets
        run: |
          aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket s3check
          aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket s3check-versioned
          aws --endpoint-url "$ENDPOINT" s3api put-bucket-versioning --bucket s3check-versioned \
            --versioning-configuration Status=Enabled
      - name: Check the listing
        run: |
          swath-s3check run --endpoint "$ENDPOINT" --bucket s3check --versions-bucket s3check-versioned \
            --costly --target "$GITHUB_REPOSITORY@$GITHUB_SHA" \
            --expect ci/s3check.expect --junit s3check.xml --receipt s3check.json
      - name: Keep the results
        if: always()
        uses: actions/upload-artifact@v7
        with:
          name: s3check
          path: |
            s3check.xml
            s3check.json
          if-no-files-found: ignore
```

The job fails on exit 1 (a result changed) and on exit 2 (the run could not judge, or could not clean up).

## What a pass means

A pass covers only the checks completed on this endpoint, configuration and date. It says nothing of other
endpoints, regions or bucket settings, nor of the S3 API beyond listing and the few writes the checks make. A
skipped check covers nothing. The fixtures are small, the largest 1,001 keys, and the checks run one after
another, one request at a time: a pass does not show how a store lists at scale or under concurrent clients.

For the rest of the S3 API, Ceph's S3 compatibility tests are maintained in the Ceph repository,
[`src/test/rgw/s3-tests`](https://github.com/ceph/ceph/tree/main/src/test/rgw/s3-tests); their former repository,
[`ceph/s3-tests`](https://github.com/ceph/s3-tests), was archived on 2026-10-12. MinIO's
[Mint](https://github.com/minio/mint), which runs the SDKs and tools of several languages against a server, was
archived, read-only, on 2026-03-26. Tigris publishes
[`s3-api-compat-tests`](https://github.com/tigrisdata-community/s3-api-compat-tests), which runs S3 operations
against several providers.

## Dispute a finding

Each finding names its rule and basis. A documented rule links the AWS page that states it. An established rule
is AWS S3's behavior: every check is run against AWS S3 with the same build as the control, and where that run
shows the answer, the report labels it "AWS, observed". A check that fails on AWS S3 is a fault of the check, or
a change at AWS, and is fixed in the checker.

To look at one finding on your store, run that check alone and keep its fixture, send the request the report
gives for it as a `curl --aws-sigv4` command, and then clean up with the journal the run names:

```bash
./swath-s3check run --only start-after-in-folder --keep --endpoint "$ENDPOINT" \
  --bucket s3check --versions-bucket s3check-versioned
./swath-s3check cleanup --endpoint "$ENDPOINT" --bucket s3check --versions-bucket s3check-versioned JOURNAL
```

To check the checker, run the same check against two scratch buckets on AWS S3. If AWS answers as your store
does, or the AWS page does not say what the rule claims, open an issue with both receipts or the page.

## Send results or a correction

[S3-compatible stores: what was checked](s3-compatible.md) records the stores run so far. To add a store, correct
a row, or ask for a retest after a fix, open an [issue](https://github.com/varveio/swath/issues) with the receipt
and the store's version and configuration. Read the receipt first: the scrub removes the credentials it knows of,
not everything that could identify an account.
