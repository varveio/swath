# Report a listing problem

<a id="reporting-a-problem"></a>

Give someone enough information to reproduce a failure or a confusing message. Keep a private copy of the
original evidence before preparing the copy you will share.

## 1. Identify the attempt

Record the command, Swath version, provider, region, exit status and exact diagnostic. If a local
directory reproduces the problem, use it. A bucket rerun sends listing requests billable to the bucket
owner or requester. Use the smallest prefix that still shows the problem.

Use the committed dataset’s `run.json`, or an interrupted dataset’s `error.json`. For a bucket
destination, inspect its local work directory. If you need another attempt, choose a fresh external report
name. A report describes one invocation. Match its attempt ID before attributing an error file to this
run. [Check the outcome of record](../reference/exit-codes.md#the-outcome-of-record).

## 2. Capture a small reproduction

Here the listing account can open `media` and read one file, but cannot enter its `locked` subdirectory.
This writes the rows Swath could read to a fresh sibling dataset. It saves an external report and exits 3.
Capture the version from the same binary.

<!-- example: reproduce -->
```sh
swath --version > swath-version.txt
swath list media -q -o media-inventory --report attempt-1.json
```

<!-- example: diagnostic -->
```text
swath: 1 entry could not be read and is missing from the output
```

For a stall, keep `DIR/.swath/stacks-stuck.txt`. For a forced exit, keep
`DIR/.swath/stacks-forced-exit.txt`. Copy it before a subsequent attempt replaces it. With `-v`, Swath
also prints the stacks on stderr. If the warning names a temporary file, use that path. With JSON logging
and no output directory, look in the warning event’s `stacks` field. Request and retry details appear on
stderr with `-vv`.
[Read how Swath captures stacks](../internals/run-lifecycle.md#stopping-and-the-forced-exit).

For a credential-loading failure, verbose text includes the full cause in `message`. The JSON outcome
event uses `msg`, the report uses `outcome.error` and the dataset’s `error.json` uses `message`. Transient
credential errors and service refusals can already print their cause in full.

## Check it worked

Read just the fields that explain the incident. This example’s report should show exit 3 and one unreadable
entry. Its `build.version` should match `swath-version.txt`. The first command checks the version and any
recorded revision. A match produces no output.

<!-- example: check -->
```sh
jq -er '.build | "swath " + .version +
  (if (.revision // "") == "" then "" else " (" + .revision + ")" end)' attempt-1.json |
  diff - swath-version.txt
jq -c '.outcome | {exit_code,class,complete,unreadable}' attempt-1.json
```

<!-- example: result -->
```json
{"exit_code":3,"class":"incomplete","complete":false,"unreadable":1}
```

## Next

Review the command, report, logs and stacks before posting them publicly. Bucket destination errors strip
URL user information and queries, including resumable-upload session secrets. They mask S3 upload IDs as
`[upload-id]`, Azure block IDs as `[block-id]` and echoed SAS signatures as `[redacted]`. Remove
credentials, private bucket and account names, object keys, paths and filter patterns. Use consistent
substitute names so readers can still match the source and destination. Include the version, redacted
command, observed and expected results, and the smallest evidence that distinguishes them.
[Open a Swath issue](https://github.com/varveio/swath/issues/new) or
[look up the files under the work directory](../internals/durability.md).
