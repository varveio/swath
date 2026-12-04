# Manual example fixtures

Each page owns one JSON file under `pages/`, with its path relative to the manual and
`.json` in place of `.md`. The repository README uses `root-README.json`. Pages without
fences need no file. The suite walks the publication manifest in navigation order.
The [worked sequence](foundation.md) and [its cases](foundation.json) are exercised by
the same runner as the published pages. The [Linux cases](linux.md) cover a fixed-size
terminal and a pipe, a binary name and a mode-000 subtree. Run these under an unprivileged account.

Put an HTML comment of the form `<!-- example: save -->` immediately above a fence.
Its ID selects a single record in the fixture's `cases` array. Use a new ID for each
fence on the page. Every case must be used. Keep commands in the Markdown. A fixture
provides setup and expectations. Use the fixture’s `passages` array to check a restored evidence table or an exact quotation outside a fence.

| Case field | Meaning |
| --- | --- |
| `id` | Marker ID, unique on this page |
| `fixture` | `empty` or `media` starts a fresh temporary directory, home and credentials environment. `continue` reuses that directory, its files and bound values. Bash steps continue in the last successful step’s working directory. |
| `setup` | Optional silent fixture preparation in the isolated working directory and environment. PowerShell steps use PowerShell for setup. Other steps use `sh` (Git's shell on Windows). Use it to supply stated prerequisites, set file times or move a source before reading saved rows. |
| `requires` | Each shell case names an OS or runtime from the table below. A continued fixture uses the same execution tier as its setup. A separate output fence inherits its producer’s check. Go examples run on every platform unless they declare a requirement. |
| `shell` | Defaults to the language on the fence. Use `bash`, `sh`, `zsh`, `fish`, `pwsh`, `python` or `sql` (DuckDB). A console transcript defaults to bash. |
| `exit`, `stdout`, `stderr` | Exact expected status and streams. Defaults are zero and two empty streams. Include final newlines. In a console fence, the command starts with a dollar prompt. Following lines are stdout, or stderr when prefixed with `stderr> `. |
| `from`, `stream` | A separate output fence supplies the exact stdout or stderr of the earlier case named by `from`. For a displayed excerpt, put one `{{display}}` at its position in the producer’s full expected stream. The surrounding bytes are checked too. |
| `carry` | Names of Bash variables from this step that later steps use. The runner retains their shell declarations for this fixture. |
| `exists` | File or directory the command must create inside the fixture. Use a new destination. |
| `bindings` | An array of objects with `name`, `type` and the literal `shown` value. Types are `timestamp` (UTC RFC 3339), `inventory-id`, `digest`, `elapsed` (seconds), `local-timestamp`, `interval` (the UTC listing span), `seconds-ago` and `size` (human-readable bytes). The same name must resolve to the same value throughout the fixture. In an expected stream, `{{workdir}}` stands for the fixture's absolute path. |
| `tty` | Pair of columns and rows. Linux or macOS `script` captures the fixed-size terminal's combined streams as stdout. Set `no_color` for a plain-text terminal. Give the piped case its own assertion. |
| `example` | For Go, a repository-relative test source path, a hash sign and the exact Example symbol. The displayed excerpt must occur in the function and the example's output test must run and pass. |
| `evidence` | Repository-relative path to the stored JSON run record, containing `date` (UTC YYYY-MM-DD), `build`, sanitized `command` and exact `output`. The `transcript` path and its `sha256` identify the raw file containing those output bytes. Quote the command, output or full console transcript. Record any redaction in the evidence review. |

The `media` seed contains an empty directory, a three-byte file named `song` containing
`abc`, and its hard link `copy`. The root and entries have a fixed modification time.
A listing has two file names. A deduplicated apparent-size total counts three bytes.
Use `media-inventory/` beside the source. When a claim depends on unreadable entries,
use an unprivileged fixture. When it depends on recovery, hold the fake store at a
durable part and compare the complete ordered result after resume. A local test can
exercise the format without qualifying a live service.

Choose a projection that preserves every value the text interprets, including duplicates,
nulls and the coverage verdict. A new example that needs a specific runtime must run in
a job that supplies it before publication. Use a pinned Python environment for frames,
a Spark job for Spark, Windows for PowerShell installation, the named shell for completion,
and the selected artifacts for release verification. For a Varve import use a pinned
consumer with a temporary record home and check the returned ID, source scope, external
ownership, use state and a known row.

| Requirement | Owning CI job |
| --- | --- |
| `unix` | Linux and macOS, including a fixed-size terminal or a fixture requiring hard links. |
| `sh` | Linux, macOS and Windows (Git Bash in `go-xos`). |
| `linux`, `bash`, `python` | `go-docs` on Ubuntu. Ordinary Linux package tests run these cases too. |
| `fish`, `pandas`, `duckdb` | `go-docs` provisions the declared runtime. To run this tier locally, install the required runtimes and run `scripts/ci/go-docs-tests.sh` on Linux. |
| `windows`, `pwsh` | The Windows `go-xos` leg containing the rest shard. |
| `darwin`, `zsh` | The macOS `go-xos` rest leg. |

The Linux fixtures use GNU utilities for sparse files and checksums, and an
unprivileged account for mode-000 permission errors. The Unix terminal cases
use the host's `script` syntax and bind the displayed allocation, which varies
with the filesystem. The bucket examples use Bash and jq on the three CI
platforms. Repository text fixtures use LF through `.gitattributes`. Captured
shell streams accept CRLF line endings, while evidence digests cover the stored bytes.

List the bounding marker names for generator-checked fences in the page fixture’s
`generated` array. Each name covers one fence immediately between its begin and end
comments. Its producer test must compare the displayed block in the docs tier. This includes the
Vercel fake’s prefix command and saved keys, the CLI’s nine exit-2 refusals, and the
two commands quoted by the macOS firmlink warning. The volume case checks the advice
without walking the host’s root.

The `legacy` list freezes pre-rewrite fences by language and SHA-256 of the de-indented
body including its final newline. Each fingerprint permits one occurrence on this page.
A changed or new fence needs a case. Remove the fingerprint when migrating or deleting
the old fence. An existing fence can gain a case before its page is edited by moving its
fingerprint into the case's `digest` field. The suite reports legacy fences separately.
All published pages now use cases or generated comparisons. The harness retains the original
fingerprint and word-allowance ledgers as migration baselines. Neither grants a current exception.
The publication checks reject any active legacy fence or allowance.


`docs/examples/bucket_pages_test.go` holds the bucket examples. `TestDocsBucketPages` runs the marked commands against isolated source and destination servers, interrupts a listing after a durable part and compares the recovered rows. The per-page JSON names the blocks. Additional per-page stream, status and endpoint expectations live in `testdata/bucket/`. These tests need store state and fault injection beyond the shell fixtures.

The copied-prefix case includes a valid, unlisted Parquet file. The selected manifest
determines the total. For a sliced snapshot, use the existing refresh fixture that
compares every lookup, page, walk and summary with a fresh listing after a replacement.
For resume, reuse the injected failure after the third durable part and compare the
resumed dataset with the uninterrupted run.
[Refresh fixture](../../../refresh/refresh_test.go) · [Durable-part fixture](../../../internal/inventory/crash_test.go)
