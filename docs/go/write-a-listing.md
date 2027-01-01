# Write a listing from Go

Use experimental `command.List` to run one listing with typed options, observe its progress and inspect the outcome in the calling process. It uses the same listing and publication code as the CLI. The host controls cancellation.

<a id="run-a-listing-from-go"></a>

## 1. Choose the source and output

Set exactly one of `ListOptions.Source` and `Root`. For a path or object-store address, put the entire operand in `Source`. Flag-tagged fields take the values and defaults of the corresponding [list options](../commands/swath-list.md). A string beginning with a hyphen stays a value. Nil pointer options retain the CLI default.

To say how to reach an object store, set `ListOptions.Connection` to a pointer to the `source.Options` you give `source.Open`. Each option means what it means there, so a live read and a listing reach the same store. Nil reaches it as `swath list` without connection flags does. `AzureSASToken`, `S3BearerTokenCommand` and `NoVerifySSL` add what `source.Open` has no option for. `List` returns `command.ErrUsage`:

- with `Connection.MaxRequests` beside `Workers` or `NoAdaptiveLimit`;
- for an anonymous S3 connection with a `Profile` or `CredentialsFile` and no `Region`, which `source.Open` could take from them;
- for S3 without an `Endpoint` while `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` or the profile's `endpoint_url` is set (the environment's profile when anonymous). A listing reads those settings and `source.Open` does not. Give the endpoint, or set `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true`.

<a id="a-directory-the-program-holds-open"></a>

For a directory your program already holds on Linux, macOS or Windows, use `command.HeldRoot`. Keep its [opened directory](local-directories.md) alive until `List` returns. Swath opens descendants relative to it, one component at a time. A subsequent replacement of the original path or its parent cannot redirect the listing. Swath never follows symbolic links or Windows reparse points and never descends onto another device or volume. The manifest records `one_file_system`. A held root has no command-line equivalent.

- `URI` is a nonempty label recorded in `source.uri` (kind `local`) and the report’s `invocation.source`. Swath never resolves it.
- `Prefix` is empty for whole scope, or a directory key ending in `/` with no empty, dot, dot-dot or NUL component. With a prefix, the manifest records prefix scope and rows begin with that prefix. Include and exclude patterns match paths below it. There is no row for the held directory itself.
- Both strings must be valid UTF-8. An invalid label or prefix, a missing directory handle or giving both source forms is `command.ErrUsage` before any output, even a requested report. This validation does not quote the URI.
- Choose a destination outside the source, such as a fresh sibling directory. An output inside the tree becomes a coverage exclusion. Swath refuses the held directory itself. **You must rule out its ancestors** because Swath does not traverse upward to check them. A relative output is resolved once from the working directory as named by `$PWD` and that absolute path is checked, written and published.

## 2. Run the listing and observe progress

The example saves the metadata of the held directory in `ds`. Anyone with access there can read its rows. A cloud source would also send potentially billable listing requests. The example uses an open local directory, a sibling destination, and a context owned by the caller.

<!-- example: write -->
```go
var final command.ListProgress
r, err := command.List(ctx, command.ListOptions{
	Root:   &command.HeldRoot{Dir: root, URI: "media"},
	Output: ds, Metadata: "stat",
	Progress: func(p command.ListProgress) { final = p },
})
if err != nil {
	panic(err)
}
fmt.Println(r.Status, r.ExitCode, final.State)
```

`Progress` receives snapshots from one goroutine at a time, at the [progress file’s cadence](../reference/progress.md). A slow callback gets the latest sample, skipping intervening ones, without blocking the file writer or the stall timeout. A run that started delivers its final sample after the dataset or failure outcome and report are recorded. Only that sample says `done` or `failed`.

`List` waits for the callbacks to return. Starting another synchronous listing inside the callback deadlocks because calls are serialized. A caller waiting for its turn can cancel without starting a run. A panic from a stream writer releases the turn. Nil `Stdout` or `Stderr` discards that stream. Writers other than an `*os.File` are nonterminals. The call disables Azure SDK logging but installs no signal handlers or forced process exit. For process isolation run the call in a child.

## 3. Handle the result

Inspect `ListResult.Status`, `Class`, `Cause`, `ExitCode`, `Complete` and `Resumable`. A run that did not complete also returns a `*command.ListError`. Use `errors.Is` for stable reasons. Its message is the CLI diagnostic and can change between releases. [Typed options and reasons](../../command/list.go)

| Reason | What to do |
| --- | --- |
| `command.ErrOutputInUse` | Another run in this or another process holds the output lock. Let it finish. |
| `command.ErrSourceNotFound` | Check that the source bucket, container or local root exists. |
| `command.ErrSourceDenied` | Check source credentials, access or the ability to open the local root. |
| `command.ErrUsage` | Correct the refused options (class `usage`, exit 2). |
| `command.ErrIncomplete` | The run ended and its output is final, but lacks part of its scope (class `incomplete`, exit 3). Keep it for what it covers, or list again. |
| Context cancellation or deadline | A waiting or active call stopped by its context returns `ListCanceled` with the context error or cause. Cancellation during finalization or a progress callback after a different failure preserves that failure. |

Source errors retain their reason with local or remote output. A missing destination bucket, an uncreatable destination directory and a failed read of a seed or CA bundle do not match source-not-found or source-denied.

## Check it worked

The example reports `completed 0 done`. Read the [coverage verdict](../results.md) before using the totals. A symlink is an entry in its own right. A directory Swath cannot enter is listed without its subtree and counted in `coverage.unreadable`. A committed partial dataset exits 3 and has failed status.

A held-root result always has `Resumable == false`. Local listings keep no resume journal. To retry, reopen the directory and call `List` with the new descriptor. Set `Overwrite: true` only when you intend to replace the previous output. A CLI resume finds no journal and opens no source.

## Next

[Refresh a directory of this saved listing](refresh-a-prefix.md) or [walk entries in batches](walk-a-source.md).
