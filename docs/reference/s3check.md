# Listing checks and verdicts

Look up a check in the installed checker's catalog, then use the receipt to see which requests your endpoint actually answered. The checker is maintained by Swath's authors and uses no Swath listing code.

## Synopsis

Use `swath-s3check list` for IDs, groups, basis and rules, `explain CHECK` for one check's fixture, requests, AWS citation and impacts, and `run -h` for every run option.

## Description

Select comma-separated check IDs or groups with `--only` or `--skip`. Selecting a costly check by ID runs it. Selecting its group requires `--costly` to include it. For a phased run, `fixture plant` keeps listing fixtures and reports `planted`, `fixture judge` checks existing fixtures, and `fixture export` writes their keys for a read-only server. The target label comes from `--target`, or defaults to the endpoint.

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
- **2**: a usage error or an error of the run: a check that could not finish, the setup failed, an answer lost (a write's, a
  read's, a cut connection, any request of the preflight or the cleanup), the run interrupted, or a cleanup that
  could not show everything deleted.

A listing the store still answers with a 5xx other than 501 after retries (excluding throttling and credential errors), while it answers a
listing of the check's prefix, is not judged: the check names it, with its exchange, as a finding of the kind
**not judged**, and goes on with its other listings. Its verdict comes from what else it found, or is `skipped`, the
store its cause, when it found nothing else; it is no error of the run. When the listing of the check's prefix
fails too, the store is down, which says nothing of its listings: exit 2.

With `--expect`, 0 and 1 say whether the results matched the expectations ([Run the checker in CI](../guide/automate-s3check.md)); 2 keeps its
meaning and wins.

### The receipt and the report

The receipt is a JSON record of the run: each check request and its answer, the findings, the
run's selection, timeout and target, whether it completed, and what the cleanup left. It is written on every
run that reached the preflight, failures included; by default beside the journal, with the same name and
`.json`, or to `--receipt FILE`. Requests keep only the headers that decide an answer (`If-Match`,
`If-None-Match`; from answers `ETag`, `x-amz-version-id`, `x-amz-delete-marker`), never authorization. Signing
echoes, owner ids, the access key ids and session tokens the run signed with, and account-like labels of the
endpoint's host (unless `--record-endpoint`) are removed from the bodies. The scrub is aimed at those, not a
guarantee that nothing else identifying remains, so the file is readable by its owner only: read it before you
share it.

`swath-s3check report RECEIPT` turns a receipt into a Markdown report, from the receipt alone, with no
credentials and no request. Substitute your receipt path for `example.json`. The shell creates or truncates `report.md`.

<!-- sample:report-command:begin -->
```sh
./swath-s3check report example.json > report.md
```
<!-- sample:report-command:end -->

It opens with the run and its outcome in at most three sentences, then a table of the checks that do not
conform with what each means for a client, and a section for each of them: the rule, the basis and its AWS page,
every finding, the request and answer behind the first finding with what S3 answers (expected from the
documentation, or what AWS S3 does for a rule it keeps without documenting it) above what the store answered, and
how to reproduce it; a long listing shows where the lists first differ and the entries the finding names, with
their neighbors and how the store read the request. Then every exchange of the check, one line each; the receipt retains up to 64 KiB per response body after redaction, marks truncation and base64-encodes non-UTF-8 bytes. A listing not judged is counted in the opening and named with its exchange. The
run's details, the verdict legend and how to repeat the run follow.

The excerpt below comes from a separate fake receipt with three nonconforming checks.

<!-- sample:report-excerpt:begin -->
````markdown
# S3 listing conformance of `https://s3.ACCOUNT.example.com`

`swath-s3check` `v0.5.0 0123456789abcdef` ran 26 checks against `https://s3.ACCOUNT.example.com` (bucket `bkt`, versioned bucket `vbkt`) on 2026-11-29 12:00 UTC. 2 deviations, 2 of them silent; 1 difference; 23 of 26 checks conform.

## Summary

| Check | Verdict | Impact | First finding |
|---|---|---|---|
| [`start-after-in-folder`](#start-after-in-folder) | deviates silent | A client that resumes a listing from a folder's name misses the folder's keys and finishes as if it had them all. | start-after "a/" at max-keys 5: 3 missing ("a/1", "a/2", "a/3") |
| [`conditional-put`](#conditional-put) | deviates silent | An exclusive create or a compare-and-swap write can overwrite an object it was meant to leave alone, or report a write it did not make. | If-None-Match: \* on an existing key: written (200, read back), S3 answers 412 |
| [`prefix-invalid-utf8`](#prefix-invalid-utf8) | differs | A client that lists with a prefix that is not valid UTF-8 gets other keys than AWS S3 lists for it. | prefix "\\xc3" lists "éy", where AWS, reading it as U+FFFD, lists "�y" |

## start-after-in-folder

Rule: start-after a folder name lists the folder's keys, whatever sorts between them.

Basis: documented: AWS's S3 documentation states this rule, on [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html).

Impact: A client that resumes a listing from a folder's name misses the folder's keys and finishes as if it had them all.

Findings, worst first:

1. **deviates silent**: start-after "a/" at max-keys 5: 3 missing ("a/1", "a/2", "a/3") (exchange 14)
2. **deviates silent**: start-after "a/" at max-keys 10: 3 missing ("a/1", "a/2", "a/3") (exchange 15)

### Evidence for the first finding

Expected (expected from the documentation): start-after a folder name lists the folder's keys, whatever sorts between them.

```
a/1
a/2
a/3
```

Actual: start-after "a/" at max-keys 5: 3 missing ("a/1", "a/2", "a/3")

```
(none)
```

Exchange 14, the request as sent:

```
GET https://s3.ACCOUNT.example.com/bkt/?list-type=2&encoding-type=url&prefix=swath-s3check%2F20261129T120000Z-beef%2Fstart-after-in-folder%2F&start-after=swath-s3check%2F20261129T120000Z-beef%2Fstart-after-in-folder%2Fa%2F&max-keys=5
```

The answer:

```
200 OK

<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <KeyCount>0</KeyCount>
</ListBucketResult>
```

### How to reproduce

Plant the check's fixture and keep it, send the request of exchange 14 under the new run's prefix, then delete the fixture:

```sh
swath-s3check run --endpoint https://s3.ACCOUNT.example.com --region us-east-1 --bucket bkt --only start-after-in-folder --keep --journal start-after-in-folder.journal
ROOT='the prefix the run prints'
curl --aws-sigv4 aws:amz:us-east-1:s3 --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "https://s3.ACCOUNT.example.com/bkt/?list-type=2&encoding-type=url&prefix=${ROOT//\//%2F}start-after-in-folder%2F&start-after=${ROOT//\//%2F}start-after-in-folder%2Fa%2F&max-keys=5"
swath-s3check cleanup --endpoint https://s3.ACCOUNT.example.com --region us-east-1 --bucket bkt start-after-in-folder.journal
```

With temporary credentials, add `-H "x-amz-security-token: $AWS_SESSION_TOKEN"` to the curl command.

The receipt masks the endpoint's account labels: put them back.

````
<!-- sample:report-excerpt:end -->

## What the columns check

Swath relies on each of these when it lists a store ([how](../sources/s3-endpoints.md#s3-compatible-stores)).

- **Keys and order** (`key-charset`, `order-prefix-key`, `order-unnormalized`, `prefix-raw-bytes`,
  `nfd-nfc-distinct`, `prefix-invalid-utf8`, `encoding-roundtrip`, `order-random`). Keys are listed in ascending
  byte order of the key as uploaded, and a key comes back exactly as it was written.
- **Start keys** (the four `start-after-*` checks, `bounds-special`, `long-key-bounds`). `start-after` lists only
  what follows it, wherever it falls, including inside a folder and at a 1,024-byte key. Swath lists key ranges
  in parallel, each from a start key.
- **Pages** (`token-resume`, `page-shape`, `max-keys-cap`). A continuation token resumes right after the page it
  came from, and a page ends early only with a token.
- **Folders** (`delimiter-spellings`, `prefixes-encoded-order`, `delimiter-paginated`, `delimiter-start-after`).
  With a delimiter, keys roll up into common prefixes, in byte order, across pages, and none at or before
  `start-after`.
- **Versions** (the three `versions-*` checks; Swath's `--all-versions`). Versions and delete markers form one
  sequence in key order, newest first, one marked latest a key, and the markers resume where the page ended.
- **Writes** (`conditional-put`, `metadata`; Swath's `-o` to the store). `If-None-Match` and `If-Match` refuse
  what they should, and do not change the object when they refuse.

These columns group the checks in the [results tables](../sources/s3-compatible.md); `swath-s3check list` gives each check's own group, which `--only`
and `--skip` take, with its basis and rule; `swath-s3check explain CHECK` gives, for a
documented one, the AWS page that states it, and for each what it plants, what it asks, and what each deviation
means for a client.

## The checks

<!-- checks:begin -->
- **`key-charset`** (group keys; capability: what AWS S3 accepts): S3 stores keys of up to 1,024 bytes holding any character but NUL, C0 controls, DEL and . segments included, and lists them.
  - differs: Objects cannot be copied between this store and AWS S3 under keys that one of them takes and the other refuses.
- **`order-prefix-key`** (group order; documented in [Naming Amazon S3 objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html)): ListObjectsV2 returns keys in UTF-8 binary order: a key before the keys it begins.
  - deviates silent: A listing can finish successfully while omitting keys, or listing keys that are not there.
  - deviates stop: A client that relies on byte order, as a resumed or merged listing does, finds a key out of order or twice, or a page it cannot continue, and stops.
- **`order-unnormalized`** (group order; documented in [Naming Amazon S3 objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html)): keys sort by their bytes as stored, not by a Unicode normal form.
  - deviates silent: A listing can finish successfully while omitting keys, or listing one spelling of a name for another.
  - deviates stop: A client that relies on byte order finds keys sorted by another form than their bytes, or a page it cannot continue, and stops.
- **`prefix-raw-bytes`** (group prefix; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): prefix matches the stored bytes: e matches a decomposed é, é does not.
  - deviates silent: A listing of a prefix returns keys that do not begin with its bytes, or leaves out keys that do, and the client cannot tell.
  - deviates stop: A client listing a prefix finds keys out of order or twice, or a page it cannot continue, and stops.
- **`prefix-invalid-utf8`** (group prefix; established: AWS S3 does this but does not document it): a prefix that is not valid UTF-8 is refused when signed (AWS signs its U+FFFD form), or read as U+FFFD.
  - differs: A client that lists with a prefix that is not valid UTF-8 gets other keys than AWS S3 lists for it.
- **`nfd-nfc-distinct`** (group keys; established: AWS S3 does this but does not document it): the NFD and NFC spellings of a name are two keys, two objects (AWS documents keys as UTF-8 bytes, not normalization; AWS keeps both, and a store that folds them differs).
  - differs: A client that writes both spellings of a name keeps one object: the second write replaces the first, or one spelling cannot be read back.
- **`start-after-exclusive`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): start-after lists the keys after it, whether it is a key, a gap, the prefix or before it.
  - deviates silent: A client that resumes a listing from start-after misses keys after its bound, or gets keys that are not there, and cannot tell.
  - deviates stop: A client that resumes from start-after gets entries at or before its bound, out of order, or a page it cannot continue, and stops.
- **`start-after-byte-order`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): start-after compares in byte order: after q:7 comes q:8, never q.
  - deviates silent: A client that resumes a listing from start-after misses keys that follow its bound in byte order, or gets keys that are not there, and cannot tell.
  - deviates stop: A client that resumes from start-after gets entries at or before its bound, or a page it cannot continue, and stops.
- **`start-after-in-folder`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): start-after a folder name lists the folder's keys, whatever sorts between them.
  - deviates silent: A client that resumes a listing from a folder's name misses the folder's keys and finishes as if it had them all.
  - deviates stop: A client that resumes from a folder's name gets entries at or before its bound, or a page it cannot continue, and stops.
- **`start-after-tokens`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a listing from start-after, continued by tokens, stays above the bound to its end.
  - deviates silent: A client that resumes from start-after and pages by tokens misses keys, or gets keys that are not there, and cannot tell.
  - deviates stop: A client that resumes from start-after and pages by tokens gets entries at or before its bound, or a page it cannot continue, and stops.
- **`bounds-special`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a start-after holding space, + or % means its own bytes.
  - deviates silent: A client that resumes from a key holding a space, + or % misses keys, or gets keys that are not there, and cannot tell.
  - deviates stop: A client that resumes from a key holding a space, + or % gets entries at or before its bound, or a page it cannot continue, and stops.
- **`delimiter-spellings`** (group delimiter; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a delimiter rolls keys up by their bytes: two spellings of a folder are two common prefixes.
  - deviates silent: A client walking folders misses a folder, or gets one that is not there, where two folders differ only in their Unicode spelling.
  - deviates stop: A client walking folders gets common prefixes out of order or twice, a key not rolled up, or a page it cannot continue, and stops.
- **`prefixes-encoded-order`** (group delimiter; documented in [Naming Amazon S3 objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html)): common prefixes come in byte order of their decoded names.
  - deviates silent: A client walking folders misses a folder, or gets one that is not there, and cannot tell.
  - deviates stop: A client that relies on the order of common prefixes, as a resumed folder walk does, finds them out of byte order and stops.
- **`delimiter-paginated`** (group delimiter; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a delimited listing continued by tokens returns each common prefix once, and a folder's marker under the folder.
  - deviates silent: A client walking folders page by page misses a folder's keys, or gets entries that are not there, and cannot tell.
  - deviates stop: A client walking folders page by page gets a common prefix twice or out of order, or a page it cannot continue, and stops.
  - deviates minor: A client that reads KeyCount, rather than counting a page's entries, misjudges the page; the listing itself is right.
- **`delimiter-start-after`** (group delimiter; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a delimited listing from start-after returns no common prefix at or below the bound.
  - deviates silent: A folder walk resumed from start-after misses entries after the bound, or gets entries that are not there, and cannot tell.
  - deviates stop: A folder walk resumed from start-after gets the bound's own folder again, or a page it cannot continue, and stops.
- **`long-key-bounds`** (group start-after; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a 1,024-byte key can be a start-after, and the token after it continues.
  - deviates silent: A client that resumes after a 1,024-byte key misses keys, or gets keys that are not there, and cannot tell.
  - deviates stop: A client cannot resume after a 1,024-byte key: the store refuses the bound or its token, and the listing stops.
- **`encoding-roundtrip`** (group pages; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): with encoding-type=url the answer says so and every key decodes to its stored bytes.
  - deviates silent: A client that decodes keys as S3 encodes them reads other keys than the ones stored, and cannot tell.
  - deviates stop: A client cannot parse or decode the listing, finds its keys out of order, or gets a page it cannot continue, and stops.
- **`token-resume`** (group pages; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a continuation token resumes right after the page's last entry, whatever that entry holds.
  - deviates silent: A client paging by continuation tokens skips keys, or gets entries that are not there, and finishes as if its listing were right.
  - deviates stop: A client paging by continuation tokens gets a token it already followed, or entries twice or out of order, and stops.
- **`page-shape`** (group pages; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)): a page holds at most max-keys entries, KeyCount counts them, and a truncated page has a token.
  - deviates silent: A paged listing misses keys, or holds keys that are not there, and the client cannot tell.
  - deviates stop: A client gets more entries than max-keys asked for, or a truncated page it cannot continue, and stops.
  - deviates minor: A client that reads KeyCount, rather than counting a page's entries, misjudges the page; the listing itself is right.
- **`metadata`** (group pages; documented in [Object](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html)): a listed object has its size, ETag and modification time; a time far from this machine's clock only differs.
  - deviates silent: An inventory records wrong sizes, and the totals built on them are wrong, without an error.
  - deviates stop: A client cannot read an object's modification time and stops.
  - deviates minor: A client that compares objects by ETag has none to compare.
  - differs: A client that compares modification times with its own clock misjudges which objects are recent.
- **`versions-order`** (group versions; documented in [AWS SDK for Java: AmazonS3.listVersions](https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/AmazonS3.html); needs `--versions-bucket`): ListObjectVersions returns every version and delete marker once, keys in byte order, each key's newest first.
  - deviates silent: A versions inventory or a restore can finish successfully while omitting versions or delete markers, or listing ones that are not there.
  - deviates stop: A client paging through versions gets an entry twice or out of order, or a page it cannot continue, and stops.
- **`versions-interleave`** (group versions; established: AWS S3 does this but does not document it; needs `--versions-bucket`): Version and DeleteMarker entries are sent as one sequence in that order.
  - differs: A client that takes the entries in the order sent, as AWS S3 sends them, gets a key's versions and delete markers out of order.
- **`versions-latest`** (group versions; documented in [ObjectVersion](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ObjectVersion.html); needs `--versions-bucket`): exactly one entry of a key is marked latest, its newest, on every page size.
  - deviates silent: A client that takes the entry marked latest as an object's current state reads an old version, or a deleted object as present.
- **`conditional-put`** (group writes; documented in [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)): PUT honors If-None-Match: \* and If-Match.
  - deviates silent: An exclusive create or a compare-and-swap write can overwrite an object it was meant to leave alone, or report a write it did not make.
  - deviates stop: A client cannot make conditional writes as on S3: the store refuses them, or answers with another status, and the client stops.
- **`max-keys-cap`** (group pages; documented in [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html); runs with `--costly`): max-keys above 1,000 returns at most 1,000 keys.
  - deviates silent: A listing of over 1,000 keys misses keys, or holds keys that are not there, and the client cannot tell.
  - deviates stop: A client paging through over 1,000 keys gets entries twice or out of order, or a page it cannot continue, and stops.
  - deviates minor: A client that sizes its buffers for at most 1,000 entries a page gets more.
- **`order-random`** (group order; documented in [Naming Amazon S3 objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html); runs with `--costly`): a random corpus of order-sensitive keys lists in byte order.
  - deviates silent: A listing can finish successfully while omitting keys, or listing keys that are not there.
  - deviates stop: A client that relies on byte order, as a resumed or merged listing does, finds keys out of order or twice, or a page it cannot continue, and stops.
<!-- checks:end -->

## See also

[Run the checker](../sources/s3check.md) · [Interpret a CI mismatch](../guide/automate-s3check.md) · [Compare tested configurations](../sources/s3-compatible.md)
