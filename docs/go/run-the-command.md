# Run the command in a host program

Embed Swath when your program needs the installed command’s arguments, streams, progress files and exit behavior. The experimental `github.com/varveio/swath/command` package links the whole command, including its providers and Parquet writer.

<a id="run-the-command-line"></a>

## 1. Start a dedicated child process

Have the host start a child for one invocation. Importing `command` leaves process policy alone. Calling `command.Main` changes that policy for the process and leaves it in effect after the call. It turns off the Azure SDK’s own log, ignores SIGPIPE and stops the run on SIGINT, SIGTERM or SIGHUP (unless SIGHUP was ignored at start).

A signal or a command timeout (`--max-duration`, `--stall-timeout` or `--spill-wait-timeout`) starts shutdown. If the run fails to stop within the shutdown grace period, Swath ends the process. Canceling the context also stops the run, without arming that forced exit. Use [typed listing options](write-a-listing.md) when the host owns cancellation. Avoid calling `Main` concurrently with `List`.

## 2. Pass the arguments and streams

Pass arguments without the executable name. Set the host name so that version output identifies your program. The standalone binary passes an empty host name. The version in the version line, run report, journal, Parquet `created_by` and User-Agent comes from the Swath module the host requires. A workspace module or local replacement reports `devel` without a revision, unless the build sets Swath’s version or revision at link time.

This child reads names from a temporary local directory and captures its output in memory. A writer other than an `*os.File` is a nonterminal. Automatic row format, color and live progress use the streams you pass.

<!-- example: host -->
```go
args := []string{"list", dir, "--format", "tsv", "--columns", "key", "--no-header", "-q"}
var stdout, stderr bytes.Buffer
code := command.Main(context.Background(), "media-host", args, &stdout, &stderr)
fmt.Printf("stdout %q\nstderr %q\nexit %d\n", stdout.String(), stderr.String(), code)
```

Rows, help, version and a report requested on standard output go to stdout. The log, progress line, statistics and outcome go to stderr. To expose the command as a child’s entry point, pass the child’s streams and give the returned code to `command.Exit`, as the [binary does](../../cmd/swath/main.go).

<!-- example: exit -->
```go
command.Exit(command.Main(context.Background(), "example-host", os.Args[1:], os.Stdout, os.Stderr))
```

For an embedded command, `command.Resume` uses the same in-process queue, result, error types and progress callback as `command.List`. Set `Report` for this attempt, or use `"-"` for `Stdout`. [Go command package](../../command/command.go)

## Check it worked

The example reads one key, `notes.txt`, with no header, and returns exit 0. Its output assertion checks the exact bytes in stdout, an empty stderr and the exit status. On Unix, `command.Exit` re-raises the signal for codes 130, 143 and 129. Other codes, and all codes on Windows, pass to `os.Exit`. [Exit codes](../reference/exit-codes.md)

## Next

[Write a listing from typed options and inspect its result](write-a-listing.md).
