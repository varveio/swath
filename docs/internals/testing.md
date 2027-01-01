# Testing

This page maps the test methods of the Go port to what it proves, where it lives, how to run it, and when
CI runs it. The invariants the tests hold are in [contracts.md](contracts.md). The reasoning behind CI's
shape is in [docs/ops/dev/CI.md](../ops/dev/CI.md).

## Summary

**PR** is every push to a pull request (a newer push cancels the superseded run), **main** every merge to
`main`, **dispatch** a manual run of the workflow from any branch, **nightly** the 07:00 UTC schedule on `main`.
The `changes` job selects the module and tiers ([change detection](#change-detection)). All
workflows are in `.github/workflows/`. The one required check is `ci.yml` `ci-gate`.

| Method | Proves | Trigger | Runner | Workflow / job |
|---|---|---|---|---|
| Headers, links, format, vet, shard check | every `.go` file's license header, `go test ./docs` (every Markdown file's relative links and anchors; every test that reads `docs/` does so through `docs.Path`), `gofmt -l` empty, `go vet ./...`, every test in exactly one race shard, the shard table's self-test | headers and links: always; PR: format if any module selected, main vet/shards if main selected; main, dispatch: always | ubuntu-latest | `ci.yml` `go-lint` |
| Docs tier (`TestDocs*`) | the tests that read pages under `docs/`: the generated option, synopsis, log-event, run report and counter blocks, and the messages `docs/troubleshooting.md` quotes ([docs tier](#docs-tier)) | PR: pages under `docs/` changed and no main-module input; main, dispatch: always | ubuntu-latest | `ci.yml` `go-docs` |
| Race tests: `internal/inventory`, `command` | unit and law tests, oracles, the crash, kill and durable-spill matrices, under `-race` | PR: main module selected; main, dispatch: always | ubuntu-24.04-arm | `ci.yml` `go-race (crash)`, `(durable)`, `(remote-crash)`, `(inventory-rest)`, `(cmd-kill)`, `(cmd)` |
| Race tests: every other package | the same for the rest of the module | PR: main module selected; main, dispatch: always | ubuntu-latest | `ci.yml` `go-race (rest-replay)`, `(rest-source)`, `(rest)` |
| Race tests, unsharded | `go test -race ./...` on amd64: the daily amd64 race coverage of `internal/inventory` and `command` on `main`, every package beside the others | nightly; dispatch `jobs=all` or `go-race-nightly` | ubuntu-latest | `nightly.yml` `go-race-nightly` |
| Release gate | on the tag SHA: the race shards of the module, every one on amd64, each package the shards split raced whole (all its tests in one process), and the module's build and strict `go mod tidy -diff` as an outside project, `go vet` and the shard check; the six targets' builds and their exact `--version` ([RELEASING.md](../../RELEASING.md#what-gates-a-release)) | a qualifying release tag | ubuntu-latest | `release.yml` `go-tests (SHARD)`, `go-tests (whole-inventory)`, `(whole-command)`, `go-tests (vet)`, `build` |
| Release image smoke | the pushed lister digest lists a public S3 prefix over HTTPS, reads the dataset back with DuckDB and resumes it as a no-op; the replay digest serves it; the import digest loads its DuckDB extensions and imports the S3 Metadata test table with them | a qualifying release tag, when the repository is public and `PUBLIC_RELEASE_ENABLED` is `true` | ubuntu-latest | `release.yml` `publish` |
| Heap gates (`SWATH_HEAP_GATES=1`) | the writer admission covers the measured live heap | PR: main module selected; main, dispatch: always | ubuntu-latest | `ci.yml` `go-nonrace` |
| Shape suite, per push (`TestShapes`) | 21 shapes at 200,000 keys: exact keys, byte-identical Parquet at 16 and 5 workers, tenfold bounds | PR: main module selected; main, dispatch: always | ubuntu-latest | `ci.yml` `go-nonrace` |
| Shape suite, full (`bench/shapes`, 88 arms) | about 2M keys per shape behind the fake's service behaviors: output key for key; numbers against a baseline, annotated | nightly; dispatch `jobs=all` or `go-shapes` | ubuntu-latest | `nightly.yml` `go-shapes` |
| Cross-OS tier, linux/arm64 | PR: packages not already raced on arm64; full validation: every selected module without `-race`; [platform skips](#cross-os) | PR: main selected or platform escalation; main, dispatch: always | ubuntu-24.04-arm | `ci.yml` `go-xos (ubuntu-24.04-arm)` |
| Cross-OS default tier, macOS | every selected module without `-race`, in two legs ([macOS legs](#macos-legs)) | Escalated PRs; main, dispatch: always. Nightly main-module suite | macos-latest (arm64) | `ci.yml` `go-xos (macos-latest, inventory)`, `(macos-latest, rest)`; `nightly.yml` `go-xos-macos (LEG)` |
| Cross-OS default tier, Windows | every selected module without `-race` ([cross-OS](#cross-os)) | Escalated PRs; main, dispatch: always. Nightly main-module suite | windows-latest (amd64) | `ci.yml` `go-xos (windows-latest, LEG)` ([Windows legs](#windows-legs)); `nightly.yml` `go-xos-windows (LEG)` |
| Builds and the Go images | static builds for 5 targets, the version stamp, the journal's Windows test compile, the license gate; selected image builds/smokes | PR: main selected; the static builds also whenever the acceptance candidate runs (it runs these binaries), a change to the suite alone included; images on packaging/dependency/full escalation. Main, dispatch: all | ubuntu-latest | `ci.yml` `go-build` |
| Replay fixture tier (`SWATH_REPLAY_FIXTURES`) | the Go replay store and evidence replays on the fixtures `bench/replay/fixtures` writes | PR: main/reader or provider evidence; main, dispatch: always | ubuntu-latest | `ci.yml` `go-fixtures` |
| Acceptance suite, candidate | the commit's `swath`, as `go-build` built it, in the black-box scenarios of [`acceptance/`](../../acceptance/README.md) against the v0.4.0 `swath-replay`, datasets read by DuckDB; then every scenario again with the commit's `swath-replay` ([acceptance suite](#acceptance-suite)) | PR: main selected (linux-amd64); suite changes, full-scope PRs, PRs that select the cross-OS legs, main, dispatch: the six targets | ubuntu-latest; ubuntu-24.04-arm, windows-11-arm, macos-latest, macos-15-intel, windows-latest | `ci.yml` `acceptance-candidate` (`acceptance.yml`) |
| Acceptance suite, baseline | the same scenarios on the published v0.4.0 archives, with v0.4.0's expectations | PR, main: a change under `acceptance/` or to `acceptance.yml`; dispatch of `ci.yml` or `acceptance.yml` | the five above | `ci.yml` `acceptance-baseline`; `acceptance.yml` dispatched |
| Acceptance tripwire | no file under `acceptance/` added, modified, renamed or deleted without the owner's label `acceptance-change` | PR | ubuntu-latest | `ci.yml` `acceptance-tripwire` |
| Stress repeats | one test or pattern repeated N times on a chosen OS, race setting and `GOMAXPROCS` | dispatch only | input: ubuntu-latest, ubuntu-24.04-arm, macos-latest, windows-latest | `go-stress.yml` `stress` |
| S3 listing contract, local stores | `swath-s3check run --costly --junit` (a versioned bucket where the store versions) against MinIO, SILO, SeaweedFS, versitygw, LocalStack 3.8 and 4.14.0, moto, s3proxy, Garage and Apache Ozone in Docker, images pinned by digest (`scripts/ci/s3check-local.sh`), with `--expect` and the store's expectations file (`scripts/ci/s3check-expect/STORE.expect`) where it has one: a job fails when a check's outcome differs from its expectation (exit 1), on a check that could not finish or a cleanup not finished (exit 2), or a store not set up (3); a store without an expectations file passes on 0 or 1 | a pull request that changes the checker, the script, the expectations or the workflow (every store); dispatch (`stores`: all or one) | ubuntu-latest | `s3check-local.yml` `s3check (STORE)` |
| GCS emulator checks | `SWATH_GCS_EMULATOR=http://127.0.0.1:4443 go test -race -v -run 'TestGCSEmulator' ./objfile/gcs ./objfile/remote ./internal/source/gcs/client` against `fsouza/fake-gcs-server` (pinned by digest) in Docker: metadata, `alt=media` reads, `CreateOnly` multipart and resumable uploads, conditional deletes, `STORAGE_EMULATOR_HOST` routing, and listing | pull requests and `main` pushes changing `objfile/gcs/`, `objfile/remote/`, `objfile/internal/ranged/`, `internal/source/gcs/`, or the workflow; dispatch | ubuntu-latest | `gcs-emulator.yml` `fake-gcs-server` |
| Opt-in Go tiers | full-scale laws, fuzzing, replay load, the durable spill campaign, `verify.py`, the replay oracle against Java | manual only | a contributor's or a benchmark host | none ([opt-in tiers](#opt-in-tiers)) |
| Field tests (`bench/fieldtest`) | standing buckets on AWS, R2, GCS and Azure with the corpus `c1`, which any test can regenerate; the built binary lists it, or the objects of a manifest, exactly: rows, totals, the refusal without credentials ([field tests](#field-tests)) | manual only | any host, on the runner's own bucket | none |
| Live buckets and benchmark sweeps | behavior and performance on real providers | manual only, never scheduled | cloud batch hosts | none ([live runs](#live-runs)) |
| Script self-tests | the OSV image policy's self-test, the provider-conformance tools' tests and the replay benchmark runners' tests | PR, main, dispatch | ubuntu-latest | `ci.yml` `scripts` |
| OSV scan | the `swath` and `swath-replay` images (`Dockerfile`), not [`swath-import`](dependencies.md#the-import-image-is-not-scanned): the Go version and modules linked into each binary, and the lister base's packages, against published advisories | nightly; dispatch `jobs=all` or `osv-scan` | ubuntu-latest | `nightly.yml` `osv-scan` |
| Release guards | tag SHA and ancestry, the version's form and the release notes (`source`); the exact asset set, archives, signatures and attestations (`publish`, under the same condition as above) | tag push | ubuntu-latest | `release.yml` `source`, `publish` |
| Documentation wording | `docs/style.md` terminology over the root prose and `docs/**/*.md`, and `latest` as the only container image tag in the README and the manual. `go test ./docs` checks links; varve.io's build checks the published pages, their anchors and the destinations of moved bookmarks | PR, main, dispatch | ubuntu-latest | `ci.yml` `scripts`, [`check-docs.py`](../../scripts/ci/check-docs.py) |
| CodeQL (external check) | static analysis; languages and schedule are repository settings | as the setting says (on 2026-11-08: PR, push to `main`, weekly) | GitHub-hosted | code-scanning default setup, not configured in this repository (`gh api repos/varveio/swath/code-scanning/default-setup`); not in `ci-gate` |
| CodeRabbit (external check) | review comments | pull requests, by the installed app | CodeRabbit | not configured in this repository (no `.coderabbit.yaml`); not in `ci-gate` |

## The standard for a test

- **It covers behavior at a boundary someone depends on**: the command line, a dataset, a report, a public
  package, an interface between packages. A change comes with tests for the behavior it could regress. A test
  does not repeat the implementation.
- **One contract suite per interface, run for every implementation.** A provider's own test file holds only
  what is particular to that provider. The suites are [below](#shared-suites).
- **Each row of a table takes a different branch.**
- **It is deterministic by construction.** Build the state; do not wait for it: no sleeps, and no retries to
  obtain an interleaving. Every interleaving a test needs is made by a barrier or a hold, and the test fails if
  it never engages. Where all of a run is in the test's process (a scripted provider, a sink, a text
  output, requests answered in memory), it goes in a `testing/synctest` bubble: its times are exact, and a
  goroutine left behind fails it. A run over a socket cannot, and a child process cannot: the test holds a
  request or a fault point. A test of a watchdog, a deadline or a grace
  period blocks at a fault point and lets the timer fire.
- **A test that runs by default never uses the host's cloud credentials or reaches a cloud service.** What
  isolates it is a fake for every source and destination it opens (the client's endpoint, or the `Open` of a
  `RemoteOutput`), used anonymously or with credentials the test made. Clearing `GOOGLE_APPLICATION_CREDENTIALS`
  does not: a signed GCS client goes on to gcloud's file in the home directory and to the metadata server.
  `t.Setenv(NAME, "")` on that variable, or on Azure's, keeps warnings that depend on the environment out of
  the output a test asserts; it is not isolation. The exception is an opt-in live test, which is skipped unless its
  variable is set: `TestLiveAnonymous` lists the public container `AZBLOB_LIVE_ROOT` names
  ([opt-in tiers](#opt-in-tiers)).
- **It fails for the reason it names**, not because a fixture, a port or an earlier step broke.
- **It has been seen to fail, by breaking the product.** For a fix, run the test without the fix; for new
  behavior, break that behavior. The same test executes, fails because the targeted behavior is broken, then
  passes with the intended code. The pull request records the change and the failing assertion's output.

### Shared suites

| Piece | What it holds |
|---|---|
| `internal/cli` `TestRegistered*` (`registered_test.go`) | every listing mode of every registered source: optional interfaces, capabilities, schema, order, restart; the object stores' locators and endpoint refusals |
| `internal/cli` `checkResumes` (`resume_matrix_test.go`) | a folder walk's dataset run, crashed at each fault point and resumed |
| `source/all` `TestLiveParity`, `TestProtocols*`, `TestTokenBinding` | every store the live library opens: registration, options, page tokens |
| `internal/source/objhttp/objhttptest` | `Contract`, the retries and failure classes of every object-store client; `Snapshot`, its requests; `InMemory`, a handler as an HTTP client without a connection |
| `objfile/internal/objfiletest` | `Run`, what every store's `Opener` does; `RunBudget`, the requests it sends; `RunRootWriter`, a `Writer` under a prefix |
| `internal/source/keyrange/keyrangetest` | a listing API over sorted keys, with the fixture and hostile keyspaces every range-engine law runs over |
| `gcs.CommandHTTPClient`, `s3.CommandHTTPClient`, `vercel.CommandHTTPClient` | the HTTP client of an in-process run of the command: with `InMemory`, or `verceltest`'s own client, its `--stall-timeout`, `--max-duration` and retries take the bubble's time |
| `internal/porttest` | a test that needs a refused connection takes its address from `porttest.Refused(t)`, which keeps the port in use: a port freed by closing a listener may be given to another test's server |

The fake stores are under [the fake bucket](#the-fake-bucket).

## Running tests locally

```bash
go test -count=1 -run '^TestName$' ./internal/inventory    # one test: the local loop
go test -short ./...                                      # skips the binary-building and slowest arms
```

The whole gate is `go vet ./...` and `go test -race ./...`, which CI runs sharded. Full suites, whole race
shards and repeat loops do not run on a development host: CI runs them per push and
nightly, and [`go-stress.yml`](#stress-repeats) repeats a test on a runner. Locally, run the test you are
changing, `-count=1`, and at most `-count=3` to check a fix. On a shared host, run anything heavier than one
test through one lock, so two runs never contend for the cores and skew each other's timing:

```bash
flock /tmp/swath-gates.lock env GOMEMLIMIT=2GiB go test -race -count=1 -p 1 -run '^TestCrashMatrix$' ./internal/inventory
```

`BenchmarkDecode` (`internal/source/s3/client`) measures the scanner through the real SDK stack and
`BenchmarkDecodeBody` the scanner alone, per entry, over synthetic and replay-shaped pages
([measurements](measurements.md#s3-scanner-cost-2026-11-11)), and
`BenchmarkList` (`internal/source/azblob/client`, sub-benchmarks `flat` and `hierarchy`) one Azure `List` call
([measurements](measurements.md#sdk-backed-clients-2026-11-09)).

`TestOutRowsOwnership` (`internal/source/tree`) and `TestEmitDescriptorOwnership`
(`internal/source/localfs`, Linux/macOS) exercise destructive row consumers and rejected row/child
handoffs, with and without directory rows. They run in the ordinary Go suites. The existing localfs
sorted oracle and descriptor-release tests cover complete walks, chunking, cancellation and failures.

For localfs performance changes, `BenchmarkProviderEmit` measures the shared emitter through the
real localfs provider on pre-sorted file and mixed batches, including descriptor handoff and
allocations. Run the **same benchmark source** on both revisions:

```bash
flock /tmp/swath-gates.lock env GOMEMLIMIT=2GiB GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkProviderEmit$' -benchmem ./internal/source/localfs
```

The opt-in Linux harness [`bench/localfs_ab.py`](../../bench/localfs_ab.py) runs two built binaries
on identical generated wide and many-small-directory trees, native and portable readers, `list`
and apparent-size `du`. It checks listing order and selected metadata against a filesystem oracle,
checks apparent totals, and requires byte-identical output across both arms. After validating one
warmup per arm, it alternates measured runs and records wall time, process peak RSS, binary hashes
and reports. Wall time includes process startup, pipe draining and report writes. Use a fresh output
directory outside the repository; the default four repetitions balance run order:

```bash
python3 -B bench/localfs_ab.py --self-test
flock /tmp/swath-gates.lock python3 -B bench/localfs_ab.py --base /tmp/swath-base --candidate /tmp/swath-pr --out /tmp/swath-localfs-ab
```

These benchmarks are manual evidence, without timing thresholds in CI. The
[tree-extraction measurements](measurements.md#localfs-tree-extraction-2026-11-27) record a comparison
and its limits.

What a `go-race` leg runs, from the repository root (runner instructions: a whole shard belongs on a runner or `go-stress.yml`, not a development host):

```bash
mapfile -t args < <(./scripts/ci/go-race-shards.sh crash)
go test -race -count=1 -timeout 20m "${args[@]}"
```

`-short` skips the `command` tests that build the binary (the SIGKILL, forced-exit, deadline and segment
kill tests among them), the per-push shape suite and `TestWriterAdmissionCoversHeap`, and runs fewer seeds
of the `keyrange` laws. CI never passes `-short`.

## Continuous integration

### Change detection

[`scripts/ci/go-ci-policy.py`](../../scripts/ci/go-ci-policy.py) owns selection. PRs run complete
suites of the module a change touches, not a guessed subset of individual tests:

| Changed input | Selected Go tiers |
|---|---|
| `reader/**`, `objfile/**`, `cmd/**`, `command/**`, `internal/**`, `source/**`, `bench/**`, `testdata/**`, `go.mod`, `go.sum`, `verify.py` and its Python siblings, including testdata and embeds; every file under `docs/` that is not a page (the `docs` package's Go files, data) | main |
| Pages under `docs/` (`docs/**/*.md`) but the light ones below and the provider evidence | the [docs tier](#docs-tier) (`go-docs`) alone; with a main-module input, main instead, whose race shards run the same tests |
| Root prose (`README.md`, `AGENTS.md`, ...), `docs/assets/**`, `docs/style.md`, `docs/ops/**` | none; `go-lint` checks every Markdown file's links on every event |
| Main selected | main lint/race/non-race/build and replay fixture tiers |
| Provider evidence (`docs/replay-provider-*`) | main and the fixture tier (the fixtures are written from it, and client tests read it directly) |
| `acceptance/**`, `.github/workflows/acceptance.yml` | no Go tier; the [acceptance suite](#acceptance-suite)'s baseline on its five targets and candidate on the six (the workflow, as a shared workflow, also every tier) |
| Shared workflows, actions, CI scripts, toolchain changes, unknown ownership or `ci:full` label | every tier, and the acceptance candidate on the six targets |

The acceptance candidate runs on linux-amd64 whenever main is selected, on the six targets when the cross-OS legs are, and needs `go-build`'s binaries, so
`go-build` builds them whenever the candidate runs, a change to the suite alone included.

The repository is one Go module, `reader/` and `objfile/` included, so "main" below is all of it.
A new `go.mod` under the tree (a nested module, which `./...` at the root would no longer reach) fails selection until
its jobs and ownership are updated; `acceptance/go.mod`, a module that imports nothing of the repository, is the one the
policy expects beside the root's. Shared cache keys do not create dependency edges. A change to `go.mod` or `go.sum`
requests all platform tests and image builds.

Platform filenames/assembly, edits to files with build constraints (at either revision), and the journal, local-filesystem (`internal/source/localfs`, `local`), Parquet
and ordering packages request the full platform suite. Packaging inputs request
image builds and platform tests. A maintainer can add **`ci:full`** to run every Go tier before merge;
all label events reevaluate selection, so an unrelated label change also replaces the current PR run. These heuristics cannot prove a change is platform-independent.
Full main validation covers the configurations an ordinary PR defers.

Every push to **main** and every manual **dispatch** selects the Go module, platforms, fixtures,
images, the docs tier and the acceptance candidate on the six targets, even for a documentation-only change; a
dispatch also runs the acceptance baseline. PRs use `git diff --no-renames` against the base:
renames select both old and new owners, and deletions select the former owner. Missing/zero base or
an empty diff runs full validation; an unreadable git diff fails instead of silently skipping work.

Each job still runs, but an unaffected job skips its work and succeeds. `ci-gate` rejects failed,
cancelled **and skipped jobs on every event**. Matrix jobs emit a single cheap `off` leg when no
work is selected. Full-scope PRs and main/dispatch additionally emit **`go-full-gate`** only after every Go job and both
acceptance jobs pass, all Go selections are true, the acceptance candidate runs on all six targets, and both expanded
matrices match full validation. Release requires that qualification from the main push run of its
exact commit; a green PR or mere ancestry in main is insufficient.

### Docs tier

A pull request that changes only pages under `docs/`, alone or with the light files above, runs `go-lint`
(the license headers and `go test ./docs`: links, anchors and the guards below), `scripts` (whose
provider-conformance tests read `docs/replay-provider-ledger.json` and
`docs/internals/replay-provider-conformance.md`, and `check-docs.py` the wording of every page), and `go-docs`: the tests that read
pages, without the race shards, the non-race tier, the builds, the fixtures or the cross-OS legs. Those
tests are named `TestDocs*` (`docs.TestPrefix`) and reach a page only through `docs.Path(t, "commands/swath-list.md")`.
`docs.Path` fails a test of any other name, and a page under the light paths (`docs.Unread`, which
`scripts/ci/test-ci-policy.py` holds equal to the policy's `LIGHT_DOCS`): a change there selects no Go
test, so no test may read one. `docs/readers_test.go` fails any Go file in the repository that names a path
under `docs/` in a string literal (`"../../docs/x.md"`, `"docs/reference/x.md"`, or `"docs"` passed as a
path element), except the provider evidence `docs/replay-provider-*`, and any regular (non-test) file that
imports the `docs` package, since a helper calling `docs.Path` would hide its callers from discovery. Its
`TestViolations` table holds the snippets the guard accepts and rejects.
[`scripts/ci/go-docs-tests.sh`](../../scripts/ci/go-docs-tests.sh) runs `go test -run '^TestDocs'` over
the packages whose tests import `github.com/varveio/swath/docs`, found with `go list`, and fails when
`go list` fails, when no package qualifies, when one of them runs no such test, or when a test skips. No
list names the tests, so a new test that reads a page joins the tier by its name, and the full suite fails
it until it has that name.
The tests are in `command` (option blocks, command table and synopses, log events, the refusals
`docs/troubleshooting.md` quotes), `internal/inventory` (`docs/reference/run-report.md`) and
`internal/source/s3` (`docs/internals/counters.md`). Locally, `./scripts/ci/go-docs-tests.sh` from the root
runs the tier and prints its command; `UPDATE=1` with that command rewrites the generated blocks.

For the [manual examples](../examples/testdata/README.md), `go-docs` provisions
Python 3.12 and the pinned pandas and PyArrow wheels when a fixture requires
pandas. The Windows release download runs in PowerShell against a loopback HTTP
server and checks all three downloaded files. The macOS and Linux shell cases
compare local source paths against the resolved fixture directory.

### Go jobs per push

| Job | Runs | Runner |
|---|---|---|
| `go-lint` | `scripts/ci/check-spdx.sh` (every tracked `.go` file starts with the license header), `go test ./docs` (Markdown links and anchors, and the [docs tier](#docs-tier)'s guard), `gofmt -l .` (must be empty), `go vet ./...`, `go mod tidy -diff` (`go.mod` and `go.sum` match the imports), `scripts/ci/go-race-shards.sh --self-test` and `--check` | ubuntu-latest |
| `go-docs` | `scripts/ci/go-docs-tests.sh`: `go test -count=1 -v -run '^TestDocs'` on the packages whose tests import `./docs` ([docs tier](#docs-tier)); its steps skip unless the docs tier is selected | ubuntu-latest |
| `go-race (SHARD)` | `go test -race -count=1 -timeout 20m -json` on one shard, one leg per shard below; the JSON stream is the `go-race-SHARD` artifact. Without a selected main module, a single `go-race (off)` leg whose steps skip | per shard |
| `go-nonrace` | the tests that measure the process and must not run under `-race`: `SWATH_HEAP_GATES=1 go test -count=1 -timeout 15m -run '^TestWriterAdmissionCoversHeap$' ./internal/inventory` and `go test -count=1 -timeout 15m -run '^TestShapes$' ./internal/shapes`; then `scripts/ci/seekparquet-conformance.sh` ([SeekParquet conformance](#seekparquet-conformance)) | ubuntu-latest |
| `go-build` | `CGO_ENABLED=0` builds (`./build.sh`) of `swath` and `swath-replay` for linux/amd64, linux/arm64, darwin/amd64, darwin/arm64, windows/amd64 and windows/arm64, and of every package under `reader/` and `objfile/` for the same targets, each linux/amd64 `--version` naming the commit, and the same files under their installed names (`.exe` on Windows), one directory per target, as the `acceptance-candidate` artifact (one day) for the [acceptance suite](#acceptance-suite); `GOOS=windows CGO_ENABLED=0 go test -c ./internal/journal` (`go-xos (windows)` runs those tests); selected Go lister/replay/import image builds and smokes ([swath-replay.md](swath-replay.md#continuous-integration)); the [license gate](#license-gate) runs directly when image builds are deferred | ubuntu-latest |
| `go-import-arm64` | builds the import image natively for arm64 and runs `scripts/ci/smoke-import-image.sh` on it: the only place its arm64 DuckDB and extensions are started before a release; its steps skip unless image builds are selected | ubuntu-24.04-arm; ubuntu-latest when skipped |
| `go-xos (OS)` | `go vet` and `go test -count=1 -timeout 25m` on the shard table's `--arm64-extra` package list for ordinary PRs, or `./...` for full platform runs | ubuntu-24.04-arm; macos-latest for escalated PRs, main and dispatch |
| `go-xos (windows-latest, LEG)` | full platform runs on Windows, one leg per row of the [Windows legs](#windows-legs): `go test -count=1 -timeout 25m` once per race shard of the leg; the leg holding `rest` also runs `go vet ./...` | windows-latest for escalated PRs, main and dispatch |
| `go-fixtures` | `go run ./bench/replay/fixtures`, then the gated tests named in the step's `FIXTURE_TESTS` with `SWATH_REPLAY_FIXTURES` set; a named test that skips or does not run fails the job | ubuntu-latest |

Every job above sets up Go through [`.github/actions/setup-go`](../../.github/actions/setup-go/action.yml): the
version `go.mod` names, and two caches. DEPS below is one hash of `go.mod` and `go.sum`.

| Cache | Path | Key | Restores from |
|---|---|---|---|
| module | `GOMODCACHE` | `go-mod-OS-ARCH-DEPS`, one per runner OS and architecture, shared by every job | the exact key, else the newest `go-mod-OS-ARCH-` |
| build | `GOCACHE` | `go-build-OS-ARCH-JOB-DEPS-SHA`, JOB the job, or the cache the [shard table](#race-shards) names for a race shard or Windows leg | the exact key, else the job's newest with the same DEPS, else the job's newest |

Only a push to `main` saves: the module cache when the job ends, the build cache in the job's last step,
[`.github/actions/save-go-cache`](../../.github/actions/save-go-cache/action.yml); a pull request, the nightly
jobs and stress dispatches restore without saving. The build cache is saved trimmed to the entries the job
used: `setup-go` sets every restored entry's modification time a day back and `save-go-cache` deletes the
index entries the go command did not refresh by looking them up or writing them, then the outputs no
remaining index entry names ([`scripts/ci/go-build-cache.sh`](../../scripts/ci/go-build-cache.sh); the reasoning
is in [CI architecture](../ops/dev/CI.md#go-caches)). The trim runs on every event and writes the entries and
MiB it kept to the step summary; the script's `--self-test` runs in the `changes` job. A saved key is never overwritten, so concurrent saves of a shared key (the
module key, or a build key the race shards of one package share) keep the first and the rest only log a warning. A job on `main` that finds no exact module key
runs `go mod download all` before it can save one: the jobs build different packages,
and the first job to save would otherwise freeze only what it needed,
which an exact hit never repairs. `all`, not the build list alone: `go mod tidy -diff` in `go-lint` also loads
the modules only dependencies' tests import (`github.com/google/go-cmp`, for protobuf's). The download runs
on a copy of `go.mod` and `go.sum`, since it adds the hashes it fetches to
`go.sum` and the checkout must stay as committed for `go mod tidy -diff`. It is tried three times, 20 s apart. A job that fails
saves nothing.

Retention: `cache-maintenance.yml` runs [`scripts/ci/cache-prune.sh`](../../scripts/ci/cache-prune.sh)
after main CI (passed or not), on CodeQL completion events, hourly, and on manual dispatch. The
hourly pass also covers dynamic CodeQL setups that do not emit completion events. It keeps the
newest main Go build cache per job and module
cache per OS/architecture, with cache versions kept separate. It also bounds CodeQL generations
and removes CodeQL PR dependency copies, preserving scanning and main's shared caches.
Deletion uses a deduplicated snapshot and creation order, so overlapping main runs cannot delete
a newer cache just because it belongs to another commit. `ci-gate` does not need housekeeping.
See [CI architecture](../ops/dev/CI.md#caching) for the policy and trust boundary.
The DuckDB downloads of the import image and the image smokes, `release.yml` and `acceptance.yml` do not retry.
SeekParquet conformance's `pip install` retries ten times.

No per-push job races `internal/inventory` or `command` on linux/amd64 (`go-nonrace` runs one `inventory` test there, without `-race`): they are raced on arm64 when main is selected and on
amd64 nightly. Their additional non-race platform runs are full-validation work, not ordinary PR work.

### Race shards

The race shards are the table in [`scripts/ci/go-race-shards.sh`](../../scripts/ci/go-race-shards.sh); the
`changes` job expands it into the `go-race` matrix, so a shard is added there and nowhere else:

| shard | `go test -race` arguments | runner | build cache |
|---|---|---|---|
| `crash` | `-run '^TestCrashMatrix$' ./internal/inventory` | ubuntu-24.04-arm | `inventory-rest`'s |
| `durable` | `-run '^(TestDurable.*\|TestDiskFaultMatrix)$' ./internal/inventory` | ubuntu-24.04-arm | `inventory-rest`'s |
| `remote-crash` | `-run '^TestRemoteCrashMatrix$' ./internal/inventory` | ubuntu-24.04-arm | `inventory-rest`'s |
| `inventory-rest` | `-skip` the three patterns above, `./internal/inventory` | ubuntu-24.04-arm | `go-race-inventory-rest` |
| `cmd-kill` | `-run '^(TestSIGKILL.*\|TestForcedExit.*)$' ./internal/command` | ubuntu-24.04-arm | `cmd`'s |
| `cmd` | `-skip` the pattern above, `./internal/command` | ubuntu-24.04-arm | `go-race-cmd` |
| `rest-replay` | `./internal/replay/...`, `./bench/replaydiff` | ubuntu-latest | `go-race-rest-replay` |
| `rest-source` | `./internal/source/...` | ubuntu-latest | `go-race-rest-source` |
| `rest` | every package no row names (a new package lands here) | ubuntu-latest | `go-race-rest` |

The four `TestSIGKILL*` matrices and the three long subprocess-only forced-exit tests call
`t.Parallel` after building their private binaries. Each owns its fake services, child-process
environment and temporary datasets; no parent-process environment is changed. Go's `-parallel`
limit (by default `GOMAXPROCS`) bounds concurrency. Builds stay serial, and each crash matrix's
arms retain their original order and all recovery assertions. This applies both to the race shard
and the whole non-race cross-OS suite. Tests that mutate process-global state remain sequential.

The in-process crash matrices of `internal/inventory`, `TestCrashMatrix` and `TestRemoteCrashMatrix`, inject
their crashes through the `faults` hook, which is process-wide: two of their arms cannot share a process. Each
group of arms (a provider and its spill and part-interval mode) runs in a process of its own instead,
through `faultstest.Isolated`: the parent marks the group parallel and runs the test binary again for that
group alone, and the child runs the group's arms one after another, with its own fake buckets and
uninterrupted run, as the whole matrix ran before. Go's `-parallel` limit bounds the children. The group
passes only on the child's pass line for it, so a child that ran nothing fails it; the child's output is
the group's log (all of it on a failure, under `-v` otherwise). A child still running shortly before the
parent's timeout is killed and its output reported. A process that reaches an isolated test other than the
one it was started for (a nested use, or `SWATH_TEST_ISOLATED` inherited from the environment) fails it.
The child gets the parent's `-skip`, `-short`, `-failfast`, coverage directory (so `-coverprofile` counts
the children's runs) and GOMAXPROCS. Its `-run` is the group's name followed by what the parent's own
`-run` names below it, split into levels as Go splits it, so `-run '^TestCrashMatrix$/^s3$/^spill=false$/^interval=false$/^rename#4$'`
still runs one arm; only a pattern with alternation at its top level runs the whole group. Under `-json`
the parent test reports about 0 s, its groups their own time.

A row either splits one package with a `-run` pattern or runs whole packages. A package split across rows
has a remainder row that `-skip`s the union of its other rows' `-run` patterns, so the split is complete and
disjoint by construction. A whole-package row names a comma-separated list of package paths and `./x/...`
prefixes; `./x/...` selects `./x` and every package under `./x/`, never `./xy`. The script expands the
selectors against one `go list -race ./...` and passes `go test` the explicit package paths; `rest` is every
package no selector names.

`--check` (in `go-lint`) lists the packages, and the tests of each split package, built with `-race` as the
shards build them. It fails when two rows share a name, there is not exactly one `rest` or it is empty, a
selector matches no package, a package is selected twice by whole-package rows (or twice within one), a
whole-package row selects a split package, a split package has no remainder row or two, a row of a split
package (pattern or remainder) selects no test, a test of a split package is selected twice, or two split
packages, or a split package and a shard, share a release leg name. Whole-package
rows are checked for packages, not tests: a row whose packages have no tests (`./internal/faults` alone,
say) passes and runs nothing.
It also fails a row that shares the build cache of a row that is unknown, shares another's itself, or runs other
packages or on another runner: shards share a cache only when they build the same test binary (the
`command` shards' tests also build the `swath` binary with the `swathtest` tag, and `cmd`'s without it as well).
`--self-test`, also in `go-lint`, runs these table checks against synthetic package lists, with no Go. A new
package needs no edit; a new `-run` row needs its package's remainder to stay nonempty.

`--whole-matrix` (no Go) names each split package and its release leg, `whole-` and the package's last path
element: `release.yml` `go-tests` races each one whole at the tag, all its tests in one process, so state a test
leaks into a test of another shard fails before a release ships ([release](#release)).

#### Windows legs

Windows runs the suite without `-race` about three times slower than macOS. `internal/inventory` took 17
minutes alone there and 28 beside the other packages, `command` about 10 (2026-11-16), so the full
Windows run is split into legs along the race shards, one long shard per leg: with several long shards to a
leg, the slowest leg took a median 17.6 minutes and was the critical path of every `main` push. The second table in `go-race-shards.sh` names each
leg's shards; `changes` expands it into the Windows rows of the `go-xos` matrix (`--windows-matrix`), and a
leg runs one `go test` per shard, in order, with the arguments `--windows LEG` prints (the packages listed
without `-race`, which needs cgo the runner may lack):

| leg | race shards | also | build cache |
|---|---|---|---|
| `crash` | `crash` | | `go-xos-inventory-rest` |
| `durable` | `durable` | | `go-xos-inventory-rest` |
| `remote-crash` | `remote-crash` | | `go-xos-inventory-rest` |
| `inventory-rest` | `inventory-rest` | | `go-xos-inventory-rest` |
| `cmd-kill` | `cmd-kill` | | `go-xos-cmd` |
| `cmd` | `cmd` | | `go-xos-cmd` |
| `rest` | `rest-replay`, `rest-source`, `rest` | `go vet ./...` | `go-xos` |

`--check` and `--self-test` fail unless every shard is in exactly one leg and one leg holds `rest`. That
leg keeps the `go-xos` build cache, which Windows `go-stress.yml` runs restore; another leg uses
`go-xos-SHARD` when all its shards use SHARD's cache in the table above, else `go-xos-LEG`
(`--windows-matrix` names it). `nightly.yml` `go-xos-windows` runs the same legs, each restoring its leg's cache.

#### macOS legs

macOS ran its full suite in one job, `internal/inventory` and `cmd/swath` side by side on three vCPUs, and
after the Windows legs above it was the critical job of a full run (14.5 to 15.7 minutes, 2026-11-17); alone,
without `-race`, `internal/inventory` takes about 5.4 minutes of test time there and `command` 9.2. A third
table in `go-race-shards.sh` splits it in two legs, `changes` expands it into the macOS rows of the `go-xos`
matrix (`--macos-matrix`), and a leg runs the commands `--macos LEG` prints. Unlike a Windows leg, a macOS
leg runs its packages in one `go test`, side by side as the single job did, and a split package whose rows
are all in the leg runs whole, all its tests in one process:

| leg | race shards | runs | also | build cache |
|---|---|---|---|---|
| `inventory` | `crash`, `durable`, `remote-crash`, `inventory-rest` | `go test ./internal/inventory` | | `go-xos-inventory-rest` |
| `rest` | `cmd-kill`, `cmd`, `rest-replay`, `rest-source`, `rest` | `go test` of every other package | `go vet ./...` | `go-xos` |

`--check` and `--self-test` hold this table to the same rules as the Windows one. The cache keys name the
runner's OS, so the macOS and Windows `go-xos-inventory-rest` caches are separate families. `go-stress.yml` on
macOS or Windows restores `go-xos-inventory-rest` for `./internal/inventory` and `go-xos` otherwise.
`nightly.yml` `go-xos-macos` runs the same legs. The two legs print the same 80 package results as the single
job did; their times are in [measurements](measurements.md#macos-legs-and-the-releases-race-shards-2026-11-17).

The heavy packages race on arm64 only: its weaker memory model makes it the better race target, and the same
`-race` suite took about 30 % less time there than on amd64 (`internal/inventory` 490 s against 700 s). The
nightly `go-race-nightly` covers amd64, and a release races each of them whole on amd64 at the tag
([release](#release)). The three `rest*` shards stay on amd64: the arm64 gain was measured on
`internal/inventory` only, and some packages record amd64-specific results (`internal/parquetout`
`footeronly_test.go`).

### Cross-OS

Ordinary main-module PRs run the arm64 complement from `go-race-shards.sh --arm64-extra`:
packages already raced on arm64 (`internal/inventory` and `command`) are excluded. The remaining
packages, including the architecture-sensitive Parquet encoder tests, retain arm64 runtime coverage.
The list comes from the shard table rather than a second list of package names.

Escalated PRs run the module in full on Linux arm64, macOS and Windows, macOS and Windows in
the legs above. Main and dispatch
run the module on all three runners. Nightly also repeats it on macOS and
Windows. The platform rules and manual `ci:full` override are described under
[change detection](#change-detection). Cross-compilation remains on every selected module's PR.

The tradeoff is delayed detection of a platform-only regression that the escalation rules did not
anticipate. Main validation must be fixed or reverted when red; release cannot publish that commit
without a successful full Go gate. macOS remains necessary for APFS and Darwin signal behavior;
Linux arm64 alone cannot cover those differences.

Where a platform cannot run a case the test skips with
the platform behavior as its reason, never silently:

- **Windows** runs the journaled, crash-recovery, resume and durable-spill tests as Linux does
  (`TestCrashMatrix`, the `inventory` `TestDurable*` matrices, the `command` SIGKILL matrices of
  `sigkill_test.go` and `segments_durable_test.go`, where a process that kills itself exits with code 137:
  `selfKilled`). The `order` durable-spill tests' directory listings go through the `os.Root`, never
  `root.FS()`, whose slash-only paths reject `order.DurableDir` there (#301). A test that checks a directory
  is empty lists it through a helper that fails on a listing error (`readDir`, `durableEntries`), so a failed
  listing never passes as an empty one. `forcedexit_test.go` (SIGTERM, nonblocking pipes) and
  `durable_campaign_test.go` (a shell-script child; the campaign is opt-in) are not built there
  (`//go:build !windows`). Windows also refuses to rename a directory holding an open file (a running
  output cannot be replaced, the sort-fixture replacement cases), resets a connection closed with unread
  input (the replay diff's residual cases), has no permission bit that hides a directory, refuses `<` and
  `>` in names, needs privileges for symbolic links, has no SIGTERM to send, and its monotonic clock ticks
  about every 0.5 ms (a local request can time at 0 ns, which the timing checks allow).
- **macOS and Windows** refuse names that are not UTF-8 (APFS, NTFS): the byte-for-byte name cases run on
  Linux only.

macOS and Windows run the crash, durable and kill matrices without `-race`.

The object-file S3 dataset test creates an unsynced local fixture when directory sync is unavailable.
It tests remote reading, verification, ranges and listing, not durable publication; those assertions
still run on Windows. Application publication/durability behavior is unchanged.

### Acceptance suite

[`acceptance/`](../../acceptance/README.md) is a Go module of its own (`varve.io/swath-acceptance`),
whose scenarios run built binaries as a user does; [CI](../ops/dev/CI.md#the-acceptance-suite) says
why it is kept apart from the tests above. It reads `SWATH_BIN`, `SWATH_REPLAY_BIN` (absolute paths to the
executables), `SWATH_EXPECT` (`v0.4.0` or `current`) and a `duckdb` CLI on `PATH`, needs no network and no
credentials, and fails when an input is missing. [`acceptance.yml`](../../.github/workflows/acceptance.yml)
runs it in each leg, in `acceptance/` with `GOWORK=off`:

| Feeder | `SWATH_BIN` | `SWATH_REPLAY_BIN` | `SWATH_EXPECT` | Commands |
|---|---|---|---|---|
| baseline (`acceptance-baseline`) | the v0.4.0 archive's `swath` | the v0.4.0 archive's `swath-replay` | `v0.4.0` | `go test -count=1 -v -timeout 10m ./...`; on linux-amd64 also `gofmt -l .` (must be empty) and `go vet ./...` |
| candidate (`acceptance-candidate`) | `go-build`'s `swath` of the commit | the v0.4.0 archive's `swath-replay` | `current` | `go test -count=1 -v -timeout 10m ./...`, then the same with the commit's `swath-replay` |

| Target | Runner | DuckDB v2.0.0 asset |
|---|---|---|
| linux-amd64 | ubuntu-latest | `duckdb-cli-linux-amd64.tar.gz` |
| linux-arm64 | ubuntu-24.04-arm | `duckdb-cli-linux-arm64.tar.gz` |
| darwin-arm64 | macos-latest | `duckdb-cli-osx-arm64.tar.gz` |
| darwin-amd64 | macos-15-intel | `duckdb-cli-osx-amd64.tar.gz` |
| windows-amd64 | windows-latest | `duckdb-cli-windows-amd64.tar.gz` |
| windows-arm64 (candidate only) | windows-11-arm | `duckdb-cli-windows-arm64.tar.gz` |

v0.4.0 has no windows-arm64 archive, so that target has no baseline leg, and its candidate leg takes the
windows-amd64 archive's `swath-replay`, which Windows on ARM runs emulated; the second run uses the commit's own
arm64 `swath-replay`. It is the only test of the windows/arm64 build: no Go test leg runs there, since the
Windows code is tested on windows/amd64 and the arm64 code on Linux and macOS.

Each leg checks the DuckDB asset against the SHA-256 in the workflow's leg table, downloads the v0.4.0 archive of
its target (`swath-0.4.0-OS-ARCH.tar.gz`, `.zip` on Windows) with the release's `SHA256SUMS`, whose own SHA-256 the
workflow pins, checks the archive against it and requires each binary's `--version` to name its build: `0.4.0`
for the archive's, the commit for `go-build`'s. Go is the toolchain `go.mod` names, set up without a cache. Once
the tests run, the leg keeps their output as the `acceptance-FEEDER-TARGET` artifact (`scenarios.log`, and
the candidate's `replay-candidate.log`) for 14 days, whether they pass or fail; a leg that fails before them
(installing DuckDB, downloading or checking the archive, a `--version`) uploads nothing, and its step log
says why. `gh workflow run acceptance.yml --ref BRANCH` runs the baseline on its five targets (the
dispatch takes no inputs); `gh workflow run ci.yml --ref BRANCH` runs both feeders on theirs.
Locally, with the binaries built into an absolute directory DIR (`./build.sh -o DIR/swath ./cmd/swath`,
likewise `swath-replay`) and DuckDB on `PATH`:

```bash
cd acceptance && SWATH_BIN=DIR/swath SWATH_REPLAY_BIN=DIR/swath-replay SWATH_EXPECT=current \
  GOWORK=off go test -count=1 ./...
```

`acceptance-tripwire` runs `git diff --no-renames --name-status BASE...HEAD -- acceptance/` between the pull
request's base and head: any path it lists, added ones included, fails the job unless the pull request carries
the label `acceptance-change`, which the owner alone applies ([`AGENTS.md`](../../AGENTS.md#the-acceptance-suite)).
A diff that fails (a revision the clone lacks) fails the job, label or not. `scripts/ci/test-ci-policy.py` runs
the step against a real history (edits, deletions, renames, mode changes and additions, a new `TestMain` and a
vendored dependency among them, and an unknown base), and the acceptance legs' selection and the workflow's leg
table.

### Nightly

`nightly.yml` runs at 07:00 UTC on `main` with no path filter, so it also backstops the change detection.
A dispatch (`gh workflow run nightly.yml --ref BRANCH -f jobs=JOB`) takes `jobs`: `all` (the default),
`osv-scan`, `go-race-nightly`, `go-xos-macos`, `go-xos-windows` or `go-shapes`.

| Job | Runs | On dispatch |
|---|---|---|
| `go-race-nightly` | `go test -race -count=1 -timeout 40m -json ./...`; the stream is the `go-race-nightly` artifact | `all`, `go-race-nightly` |
| `go-xos-macos` | on macos-latest, the main module in `ci.yml`'s [macOS legs](#macos-legs) (`go-xos-macos (LEG)`): `go test -count=1 -timeout 25m` with the arguments of each leg, and `go vet ./...` on the leg holding `rest` | `all`, `go-xos-macos` |
| `go-xos-windows` | on windows-latest, the main module in `ci.yml`'s [Windows legs](#windows-legs) (`go-xos-windows (LEG)`): `go test -count=1 -timeout 25m` once per race shard of the leg, and `go vet ./...` on the leg holding `rest` | `all`, `go-xos-windows` |
| `go-shapes` | `go run ./bench/shapes -out shapes.json -scratch DIR -baseline bench/baselines/shapes.json`; the summary is the `go-shapes-summary` artifact ([shape suite](#shape-suite)) | `all`, `go-shapes` |
| `osv-scan` | builds the `swath` and `swath-replay` images for the runner's architecture (no push) and runs `scripts/ci/osv-scan.sh` on them; the raw reports are the `osv-image-reports` artifact | `all`, `osv-scan` |

The four Go jobs set up Go through `.github/actions/setup-go` and restore without saving: the shared module
cache, and the build cache of `go-race (rest)` (`go-race-nightly`), `go-xos` on the matching platform
(`go-xos-macos` and `go-xos-windows`, the cache of their leg) or `go-nonrace` (`go-shapes`).

`osv-scan` is the Go dependency scan: osv-scanner reads the Go version and module list embedded in each image's
binary (the archives carry the same binaries), so it covers the standard library and every linked module, and
no test-only one. The image policy (`scripts/ci/osv-image-policy.py`) fails on any advisory that is not an
Ubuntu package's or an argued exception in `config/osv/osv-scanner.toml` (Go module advisories against a package the binaries do not link).
There is no weekly Go job, no Go fuzzing, `SWATH_PERF` or `govulncheck` run in CI.

### License gate

[`notices.sh`](../../notices.sh) runs
[go-licenses](https://github.com/google/go-licenses) (version pinned in the script) over `./cmd/swath`,
`./cmd/swath-s3check` and `./cmd/swath-replay` for linux, darwin and windows. It fails when a linked module's
license is not recognized
or is not on its allow-list (SPDX identifiers: Apache-2.0, MIT, MIT-0, ISC, BSD-2-Clause, BSD-3-Clause, EPL, CDDL, CC0; no GPL, LGPL or AGPL), or when the three
targets link different modules within either archive set. It writes `swath-THIRD_PARTY_NOTICES` and
`swath-tools-THIRD_PARTY_NOTICES` under its output directory: each set's module inventory, each module's
license text, the `NOTICE` file of each linked module that ships one at its root (Apache-2.0 section 4(d)),
and the Go distribution's license. `go-build` runs it directly whenever main is selected
and packaging is deferred; otherwise the `Dockerfile`'s build stage runs it. This includes source/import
changes, not just manifest changes. Every image carries its set's file as `/licenses/THIRD_PARTY_NOTICES`;
`release-assets.sh build` runs it, so every release archive carries its set's file as `THIRD_PARTY_NOTICES`.
It needs the network: go-licenses is installed with `go install` and looks license URLs up online.

### Stress repeats

`go-stress.yml` repeats a test on a runner instead of a development host. The dispatch ref is the code under
test:

```bash
gh workflow run go-stress.yml --ref BRANCH -f package=./internal/inventory -f run='^TestX$' \
  -f count=50 -f race=true -f gomaxprocs=1 -f os=ubuntu-24.04-arm
```

| Input | Default | Meaning |
|---|---|---|
| `package` | `./...` | package pattern, relative to the repository root |
| `run` | (required) | the `-run` pattern |
| `count` | `50` | `-count` |
| `race` | `true` | `-race`; ignored on Windows |
| `gomaxprocs` | empty | `GOMAXPROCS`, unset when empty |
| `cpu` | empty | `-cpu` list (each test runs once per value, e.g. `1,2,4`), not passed when empty |
| `shuffle` | `false` | `-shuffle=on`; the seed is in the output, so `-shuffle=SEED` replays an order |
| `os` | `ubuntu-latest` | `ubuntu-latest`, `ubuntu-24.04-arm`, `macos-latest`, `windows-latest` |

It sets up Go through `.github/actions/setup-go`, restoring without saving the shared module cache and the
build cache of the `ci.yml` job on the same runner (`go-race (rest)` on `ubuntu-latest`, `go-race (inventory-rest)`
on `ubuntu-24.04-arm`, `go-xos` on macOS and Windows, a build without `-race`), and runs `go test -run RUN -count N -timeout 60m -json` in a 75-minute job, writes `run RUN x N on OS: P passed,
F failed` and the failing test names to the step summary, and keeps the JSON stream as the
`go-stress-OS-ARCH` artifact. Stress takes one package pattern and a `-run` pattern, not a race shard and not the shard table's
comma-separated selectors: to repeat a shard, pass its row's arguments from
[`scripts/ci/go-race-shards.sh`](../../scripts/ci/go-race-shards.sh), one package or `./x/...` pattern per dispatch.
A long test at a high count can exceed the job's limit: split the count across several dispatches. To cite a stress run in a pull request, link each run and give its inputs and its tally,
before and after the change when it fixes a flake, as #300 does.

### Release

`release.yml` rejects tag deletions and tags outside `vX.Y.Z` and `vX.Y.Z-rc.N`. A qualifying tag runs
`source` (release guard self-tests, tag SHA and
`main` ancestry, that the commit is one module with no `replace`, full Go qualification at that SHA,
the version read from the tag, the human release notes and the generated notes base selected from
published, non-draft releases), then side by side `go-tests` (one leg per
[race shard](#race-shards) at the tag, every one on amd64, each shard's `-json` stream the
`go-race-release-SHARD` artifact; one leg per package the shards split, `whole-inventory` and
`whole-command` from `go-race-shards.sh --whole-matrix`, that runs `go test -race` on the package alone,
all its tests in one process, its stream the `go-race-release-whole-NAME` artifact; and a `vet` leg: the module's outside-project build
(`go build ./...`, `go mod tidy -diff`; the workflow sets `GOWORK=off`), `go vet` and
`go-race-shards.sh --check`; its legs' times are in
[measurements](measurements.md#macos-legs-and-the-releases-race-shards-2026-11-17)) and `build` (`scripts/ci/release-assets.sh
build`: `build.sh` for the six targets with `SWATH_VERSION` and `SWATH_REVISION` set, each linux/amd64
`--version` exactly the tag's version and commit, every target binary's main-module build info at
the release tag, and the [license gate](#license-gate); two archive sets (`swath` and `swath-tools`) per target,
a release-wide SBOM checked for exactly
one main-module record at the release tag per built binary and no `UNKNOWN` versions,
`SHA256SUMS`; the binaries by `build`, the darwin ones signed and notarized and the windows ones
Authenticode-signed by `codesign`, which runs when `publish` does and after `go-tests` (the
`CODESIGN_DARWIN_ENABLED` and `CODESIGN_WINDOWS_ENABLED` variables set to `false` skip a platform's
signing, and both set to `false` skip `codesign`, after which `pack` and `publish` still run on the
unsigned binaries), the rest by `pack`, each job checking the
binaries it downloads against the digest the job before recorded), then `publish` (the three
`Dockerfile` images from the archived binaries, smoked by digest, assets and images signed, attested and
verified), which runs only when the repository is public and the `PUBLIC_RELEASE_ENABLED` variable is `true`.
It does not rerun `ci.yml`'s cross-OS legs, the `objfile` module or the fixture tier: `source` requires a
successful `go-full-gate` from that exact SHA's main push run ([RELEASING.md](../../RELEASING.md#what-gates-a-release)).

Dependabot raises the Go modules and the `Dockerfile`'s pinned images weekly; [CI.md](../ops/dev/CI.md) says what it leaves to hand.

## Flakes

**Policy.** Besides [the standard](#the-standard-for-a-test), a per-push test asserts structure (keys, order,
bytes, counts, the events a barrier waits for), not time or heap. Where a timing or memory number is the point, the bound sits about ten times from the
measured value, with the measurement beside it in the test, so it fails on an order-of-magnitude regression
and never on runner variance; the shape suite's bounds follow this rule. A heap bound that `-race` distorts
runs without it, behind `SWATH_HEAP_GATES` in `go-nonrace`; lighter heap checks (`inventory` `memory_test.go`,
the default arm of `TestWriterAdmissionCoversHeap`) run in every tier. A test that flakes is fixed in the test: a barrier or a
deterministic assertion replaces the sleep, the spin or the ratio (#276, #291, #296, #300, #306, #309, #313, #319, #321, #325, #326, #332, #333, #607, #609, #611, #826), not a retry or a silently
widened bound. The test runs of `go-race`, `go-nonrace`, `go-xos`, `go-race-nightly` and `go-stress.yml` pass an
explicit `-timeout`, so a hang ends in a goroutine dump; `go-fixtures` and the shard check's `go test -list` do not.

**Triage a red leg.**

1. Open the red `go-race (SHARD)` (or `go-xos (OS)`) leg. Its test step prints the exact `go test` command,
   each package's own output, then the group "output of the failed tests".
2. Download the `go-race-SHARD` artifact for the full `-json` stream: per-test starts, times and passing
   subtests (`jq 'select(.Action == "fail")'`).
3. Rerun the one test locally (`-count=1`, [above](#running-tests-locally)); to measure how often it fails,
   dispatch `go-stress.yml` on the leg's OS and, for a one-core flake, `gomaxprocs=1`.
4. A failure the change did not cause gets an issue naming the run and the test, and a fix that follows the
   policy. A rerun of the failed job proves nothing about the flake.

## Crash, kill and durable-spill matrices

| Method | Where | What it does | When it runs |
|---|---|---|---|
| `TestCrashMatrix` | `internal/inventory` | an injected crash at selected occurrences of each `faults.Points` point (S3: 1st, 4th, 12th; GCS and Azure Blob: 1st, 3rd, 7th), then resume: byte-identical to an uninterrupted run, row-identical in the arms with time cuts on | `go-race (crash)`; `go-race-nightly`; `go-xos` on macOS and Windows |
| `TestRemoteCrashMatrix` | `internal/inventory` | a dataset written to the GCS fake (`objfile/gcs/gcsfake`) to the S3 fake (`objfile/s3/s3fake`, 4 KiB parts, so each part is a multipart upload) and to the Azure fake (`objfile/azblob/azfake`, 4 KiB blocks, so each part is blocks staged and a block list), killed at the 1st and 3rd occurrence of each point of a remote run (the listing's, `allocated`, `upload-chunk`, `upload-completed`, the claim's and the record's, `candidate-saved`, `manifest-put`, `manifest-created`, `manifest`), spill off and on, then resumed: the local run's parts byte for byte, no orphan left; the other remote tests ([durability.md](durability.md#a-dataset-in-a-bucket)) beside it | `go-race (remote-crash)`, the other remote tests `(inventory-rest)`; `go-race-nightly`; `go-xos` on Windows |
| `TestRemoteResumeMovedWorkDir` | `internal/inventory` | per destination fake, a run with durable spill killed at its first retirement (parts recorded, certificates sealed), its work directory copied to another path (`os.CopyFS`) and the original removed; the resume from the copy commits the local run's parts byte for byte, leaves no object but those the crashed attempt allocated and never recorded creating (an upload in flight at the kill; at most the report's `orphans_unproven`), verifies every retained part, replays certificates (a kill that leaves none to replay is tried again, at most six times), and creates nothing at the original path | `go-race (inventory-rest)`; `go-race-nightly`; `go-xos` on Windows |
| `TestDurable*`, `TestDiskFaultMatrix` | `internal/inventory` | the durable spill's kill matrix (torn writes, lost unsynced state), repeated recovery, ledger damage, ENOSPC and EIO at each write and fsync, the run report's after the commit included | `go-race (durable)`; nightly; macOS; Windows |
| `TestVersionsDurableSpill`, `TestDurableVersions`, `TestVersionsSegmentsReadDurableFiles` | `internal/inventory` | the durable spill with `--all-versions`: kills at a seal, a ledger append, an unlink, a part claim, mid recovery; the segment tail reading durable files | `go-race (inventory-rest)` and `(durable)`; nightly; macOS |
| `TestSIGKILL*` | `command` | the real process SIGKILLs itself at 13 points, in the durable spill and in the segment tail, then `swath resume` | `go-race (cmd-kill)`; nightly; macOS; Windows, where the self-kill exits 137 |
| `TestForcedExit*` | `command` | a run that cannot stop gracefully is forced out after the grace with the right exit code, report and error record | `go-race (cmd-kill)`; nightly; macOS; `forcedexit_test.go` not built on Windows, `TestForcedExitCode` (`forensics_test.go`) skips there |
| `TestSegmentsReplayDurableFiles` | `command` | a sorted run whose segments read durable spill files, killed and resumed; resumes whose segments replay certificates, killed in their tail and resumed again | `go-race (cmd)`; nightly; macOS; Windows |
| Request-log oracle | `internal/inventory` `TestDurableSpillResume`, `TestVersionsDurableSpill`; `command` campaign | no data request of a resume starts inside a live certificate's `[max(cs, K), ce)` | in-process: with the tests' shards; campaign: [manual](#durable-spill-campaign-opt-in) |
| Durable spill campaign | `command` `TestDurableMinIO`, `TestDurableCorpus` | the kill schedule through the real binary on MinIO and production key lists | manual; skips without its endpoint |

Each test's arms are in the [invariant table](#invariant-tests) and the [§6 coverage table](#durable-spill-campaign-opt-in).

## Opt-in tiers

Each gate is an environment variable a test reads; without it the test runs a smaller arm or skips. CI sets
only the two named.

| Gate | Enables | Where | CI |
|---|---|---|---|
| `SWATH_HEAP_GATES=1` | the full arms of `TestWriterAdmissionCoversHeap` (four S3 writers and one, 24 pages each; four local writers at their declared widths); by default one S3 writer over six pages | `internal/inventory` | `go-nonrace` |
| `SWATH_REPLAY_FIXTURES=ROOT` | the replay fixture tier and the evidence replays; `TestRecordings` when recordings exist | `internal/replay/store`, `evidence`, `azure` | `go-fixtures` (not `TestRecordings`) |
| `SWATH_PERF=1` | the full-scale arm of a law that holds at a small scale (`TestAdmissionFlat`: the million-key list) | `internal/source/keyrange` | never |
| `SWATH_REPLAY_LOAD=1` | the replay server's load tests (`TestLoad*`) | `internal/replay/server` | never |
| `SWATH_REPLAY_JAVA=PATH` | the differential tests against the Java replay server | `bench/replaydiff` | never |
| `SWATH_MINIO_ENDPOINT`, `SWATH_CORPUS_ENDPOINT` | the durable spill campaign | `command` | never |
| `AZBLOB_LIVE_ROOT=az://ACCOUNT/CONTAINER` | `TestLiveAnonymous`: a public container on Azure itself, listed anonymously and compared with the official SDK's flat walk | `internal/source/azblob` | never |
| `SWATH_GROWTH=1` | the 10,000-part arm of `TestPartCountGrowth` | `internal/inventory` | never |
| `SWATH_VERIFY_DIR=DIR` | `TestVerifyThroughput` | `internal/inventory` | never |
| `SWATH_WINDOWS_MEASURE=1` | `TestMeasureAllocationSize`, which logs what a Windows directory listing says of each file's space on disk against a call per file ([measurements](measurements.md#space-on-disk-in-a-windows-directory-listing-2026-11-25)); Windows | `internal/source/localfs` | never |
| `SWATH_VERIFIER_FIXTURES=DIR` | `TestVerifierFixtures`, run by `test_dataset_readers.py` | `internal/inventory` | never |
| `UPDATE=1` | rewrites the goldens: the option blocks of `docs/commands/` and `docs/internals/diagnostics.md`, the log events of `docs/reference/log-events.md`, the completion scripts in `internal/command/testdata`, `docs/internals/counters.md`, the report schema, the `swath-s3check` report | `internal/command`, `internal/source/s3`, `internal/inventory`, `cmd/swath-s3check` | never; the comparisons run in the default suite |
| `-fuzz`, `-bench` | the fuzz targets and benchmarks | [fuzzing](#fuzzing) | never; seed corpora and `testdata/fuzz` run as tests in the default suite |

Two checks against real stores are commands rather than gated tests: [`bench/fieldtest`](#field-tests) checks `swath`, and
`cmd/swath-s3check` ([store conformance](providers/s3.md#store-conformance)) checks the store.
[Which tool for which job](#which-tool-for-which-job) tells these and the neighboring tools apart.

The heap tier exists because the full arms allocate hundreds of MiB and measure the live heap, which `-race`
distorts and slows (over three of the inventory package's six and a half minutes under `-race` at two
processors).

## Live runs

Live listings, production-corpus sweeps and recordings are launched by hand on cloud batch hosts from the
maintainers' tooling, never on a schedule; results that are kept go to [measurements.md](measurements.md) with
the run, date and command. The replay server's live matrix is recorded once and replayed offline ([replay
server oracle](#replay-server-oracle)). The one automatic real-bucket listing is the image smoke,
`scripts/ci/smoke-container.sh`, an anonymous listing of a small public prefix: of the Go release image in
`release.yml` `publish` (against the pushed digest); `go-build` runs the same smoke offline,
against `bench/s3fake`.

### Which tool for which job

| Job | Tool | Purpose | When it runs |
|---|---|---|---|
| Standing test data | [`bench/fieldtest`](fieldtest.md) `fill` and `plan -keys` | keeps the corpus `c1` in a bucket of yours on AWS, R2, GCS or Azure, and prints its keys, sizes and MD5s for any test | by hand, once for each bucket |
| Regression check of `swath` on real stores | [`bench/fieldtest`](fieldtest.md) `check` | runs a built `swath` and compares its listing and totals with `c1` or a manifest, row for row | by hand, on no schedule |
| What a store's API does | `cmd/swath-s3check` ([store conformance](providers/s3.md#store-conformance)) | sends its own requests to an S3-compatible store and judges the answers by S3's rules; it never runs `swath` | hosted stores: by hand. Local stores in Docker: `s3check-local.yml`, when the checker, its script, its expectations or the workflow change |
| Adversarial campaign | `internal/shapes` for keys, `bench/s3fill` to write them, an [independent listing](fieldtest.md#an-independent-listing-when-a-check-fails) to compare with | lists key sets that are hard for the engine or the store, and tries what no tool here does on a real store: versions, resume, chosen worker counts and page ends | by hand, for a new provider or a change to the listing engine |
| Performance | the maintainers' batch hosts for live buckets; without one, `bench/shapes` and the scripts of `bench/` | measures time, requests and memory ([measurements.md](measurements.md)) | live buckets and scripts: by hand. `bench/shapes`: nightly, on an in-process fake |

Nothing lists the standing buckets on a schedule: a fault that only a real store shows is found when someone runs a
check. A pass of `fieldtest check` does not replace a campaign. It lists a few thousand small objects, at two worker
counts.

A campaign is put together by hand. `bench/s3fill` reads a sorted file of keys, one a line, and writes an empty object
for each, to S3-compatible stores only. It counts the keys that a store refuses, goes on, and checks no listing.
`internal/shapes` is a package, and no command writes its keys to a file: that takes a few lines of Go.
`fieldtest check -manifest` can make the comparison for a set that fits its [caps](fieldtest.md#caps); `s3fill`'s objects
have size 0 and the MD5 `d41d8cd98f00b204e9800998ecf8427e`. Dated entries in [measurements.md](measurements.md) name two
commands that are no longer in the tree, `bench/shapekeys` (shapes to a key file) and `bench/s3walk` (a serial listing
with the AWS SDK). Commit `50ec2774` still has them.

Two tools look alike and do another job. `bench/replaydiff -live-endpoint` compares the **replay server** with a public
bucket ([replay server oracle](#replay-server-oracle)), and `bench/shapes` lists a fake in its own process
([shape suite](#shape-suite)).

### Field tests

`bench/fieldtest` keeps the corpus `c1` in a private bucket, as standing data for integration tests, and checks that a
built `swath` binary lists it, or the objects of a manifest, row for row ([fieldtest.md](fieldtest.md)). Anyone can run
it by hand on a bucket of their own. Its tests are in the default suite: the real binary, built once (`-short` skips
those), against a store of each kind with its whole corpus in it. S3 is gofakes3 behind a handler that adds what
gofakes3 lacks (URL-encoded listings, AWS's and R2's refusals of unsigned requests). GCS and Azure join two fakes over
the same objects: `objfile`'s for the writes and the providers' own listing fakes. On each store the tests also cut
connections, turn requests away and lose an answer, and look for the credentials' secret in what is printed.

The joined fakes make up what a real store derives: the MD5s and modification times are computed at the first list, from
the bodies written. These therefore only a live run shows:

- that Azure still lists a Content-MD5 for a blob written with a CRC64 and no MD5, as it did for the whole corpus, empty
  blobs included, on 2026-12-30; and the times that GCS and Azure give;
- Azure's Arrow listing: the fake answers in XML;
- Entra ID credentials: the tests use a SAS;
- R2's folder walk: `swath` chooses it by R2's host name, so on the fake a store of kind `r2` is listed by ranges;
- how each store refuses a listing without credentials. The refusals the check accepts are those seen live, and for GCS
  and Azure also the others that their providers can report for a private bucket.

## Invariant tests

| Invariant ([contracts.md](contracts.md)) | Test |
|---|---|
| hostile keyspaces | `source/keyrange` `TestHostileFixturesMatchSequential`: the cardinality bomb (6,000 keys after a 200-byte shared run, plus neighbors of the prefix) and the encoding minefield (percent-encoding traps, `+`, spaces, `?#&=`, control characters, NBSP, BOM, U+FFFD, non-BMP, combining marks, long runs of one byte or scalar) list row-identical to the sequential oracle, parallel and seeded, and their ranges tile the keyspace |
| metamorphic laws | `source/keyrange` `TestMetamorphicLaws`: one table over every fixture and hostile keyspace; the listing is invariant to the page size (pages capped at 3, 7, 13, random short pages), the range decomposition (seed on and off, the seed's pagination and descent at pages of 3, 1, 4, 8, 16, 64 workers, forced random splits, a seeded resume), the memory budget (20 rows to 1 M rows) |
| the seed | `source/keyrange` `TestSeedDescent`: the waves, requests, levels, folders per level and stop reason on the single-root date layout (5 waves, 16 requests, 4 levels to 336 days), a 2,300-folder top level (3 pages), 95 % of the keys under the last folder (one level; no tile over 3/(4·workers) of the keys, an empty open frontier), one folder per level 100 deep (the level budget), top-level objects (the round-trip budget) and the page cap; `TestSeedListsEveryKey`: every shape, fixture and hostile keyspace row-identical, and the seed's tiles contiguous with cuts strictly ascending, safe, real folders, inside the scope; `TestSeedResume`: a resumed scope tiled with every cut above K, row-identical under random splits, on the S3-shaped and the inclusive-start providers; `TestSeedResumeAfterCrash`: seeded runs killed at random splits and range ends (`faults.At`), resumed with the seed, row-identical to the keyspace; `TestSeedChargesEmptyPages` (empty continuing pages before the first folder are seed requests and round trips: 10 on the top level stop at 6 round trips, 40 folders behind one each stop at 64 requests; `seed.requests` equals the delimiter requests sent), `TestSeedFailurePublishesCounters` (a failing or canceled second wave still reports its requests, round trips, pages and `seed.stop.failed`) |
| dataset format contract | `inventory` `TestDatasetContract`: multi-part S3 datasets (sequential, parallel, seeded) and a local one with a non-UTF-8 name, read from the manifest alone: parts are exactly `data/` in name order, bytes and SHA-256 match, footer rows and exact base64 bounds match, keys rise strictly within and across parts, footers carry exactly the five `seekparquet.*` stamps and `sorting_columns` key ascending, and the three S3 runs hold the same keys. `TestCheckContractRefuses`: that oracle (`checkContract`, which the crash and resume tests check their datasets with) refuses, each for its own reason, a key repeated or a pair out of order inside a part (re-encoded past the writer's key check), a key repeated at a part boundary, parts out of order, a listed part gone, a file in `data/` the manifest does not list, and a part whose bytes, row count or bounds are not the manifest's; the datasets they were made from pass |
| versioned listing, every path | `source/keyrange` `TestGroupsEveryRowOnceInOrder`: every version row once, in wire order within its key and byte order across keys, through both `order.Run` and `order.Count`; pages of 1, 2, 3, 7 and 50, full or random short pages with empty continuations, three random seeds, inclusive and exclusive starts, sequential, forced and demand splits, delimiter seed with structure probes, row-weighted warm starts (including a cut at the hot key), latency-ranked splits, resume after ordinary and hot keys, and a prefix scope; a slow-folder arm requires an actual slow-range split and group buffering |
| version groups and split ownership | `source/keyrange` `TestGroupsTake` (page-by-page hold-back transitions, hot keys and empty pages), `TestGroupsSplitVetoAndRelist` (an open group vetoes a split; discarded held rows are relisted exactly once), `TestGroupsEmittedRowsOwnTheirStorage` (emitted rows release the original page arena and excluded tail headers), `TestGroupsNeedDetach` (groups require a detach function), `TestGroupsMaximumIncludesMiddleGroup`, `TestGroupMaximumAllEmissionPaths` (maximum group rows include interior groups, sequential and seed EOF), `TestGroupOverfetchRows` (rows beyond the upper key bound are counted and trimmed) |
| version token cycles and raw progress | `source/keyrange` `TestGroupsTokenCycle` (periods 2, 3 and 100 fail in range and sequential chains), `TestGroupsRejectSuppressedTokenCycle` (cycles fail even below the resume bound), `TestGroupRawProgressBounded` (repeated suppressed rows with fresh tokens eventually stop advancing the frontier), `TestGroupRawSuppressedOrder` (descending suppressed keys still fail), `TestGroupsOutOfOrder` (descending keys or an equal key at a closed seam fail) |
| version part boundaries | `parquetout` `TestGroupedRowCutsWaitForTheGroup`, `TestGroupedIntervalWaitsForTheGroup` (row, size and interval cuts wait for the next key; no group spans parts), `TestDeferredRowCutCalibratesBySize`, `TestDeferredTimerCutPromotedBySize` (a deferred row or time cut reaching the size target calibrates as a size cut, with the cut and deferred-row counters), `TestGroupedPinnedAmbiguousTail` (a pinned claim reproduces byte for byte at a group boundary; a grown tail fails with `ErrAmbiguousTail` before publication), `TestGroupedWriterAcceptsRepeatsNotDescents`; `inventory` `TestVersionsTailSeamsAtKeyChanges` (a drained tail's 5-row cuts inside hot groups move to the next key change), `TestVersionsSegmentsAtKeyChanges` (the same on the segment-parallel tail, engaged from memory: byte-identical to the one-encoder run), `TestVersionsSegmentsReadDurableFiles` (60,000 keys with hot groups, journaled, the frontier held until every other range is done and a certificate sealed: the tail engages two workers or more that read durable files, with boundaries inside their frames and deferred to key changes; byte-identical to a serial run from memory); `order` `TestSegmentsCutAtKeyChanges` (the planner moves boundaries to key changes; the parts the serial drain's), `TestSegmentsSeamInsideAGroup` (a seam inside a group is refused) |
| S3 version markers and parser captures | `source/s3` `TestVersionsRejectMissingVersionMarker` (a truncated data page cannot skip a key's remaining versions, whatever form its key marker is in; refused after one request), `TestB2VersionsMissingVersionMarker` (the same on a Backblaze B2 page, judged in S3's order after the repair), `TestRejectUnchangedMarkersOnKeyAdvance` (an unchanged marker pair fails even if returned keys advance), `TestVersionsFakeClientEndToEnd` (both markers, a prefix-only continuation and all rows in wire order), `TestVersionsFakeClientRefusals` (invalid markers and the versions permission error); `source/s3/client` `TestParseVersionsCaptures` (public captures against `encoding/xml`: versions and delete markers interleaved, literal null IDs, equal-time ties, URL encoding and common prefixes; requests and owner substitutions in `testdata/versions/PROVENANCE`), `TestParseVersionsInvalidPage`, `TestEveryVersionsTruncationFails`, `TestRequestOptions` (the versions request rows), `TestListObjectVersionsFailures` |
| GCS generation order and successor start | `source/gcs` `TestGenerationsSeamsAndEmptyPages`, `TestFetchGenerationsWithinPageOrder` (generations rise strictly for one key within and across pages, including an empty continuation, sequential and parallel), `TestFetchGenerationsResumeStart` (resume uses the key's NUL successor; a 1,024-byte key uses an inclusive start and drops its generations); `source/gcs/client` `TestRequests` (the versions selector), `TestVersionsCaptureParses` (captured generation metadata) |
| version resume, prior weights and reports | `inventory` `TestVersionsResumeAfterCrashDuringHotGroup` (only complete groups durable; resume reproduces clean parts and reports retained versus new rows), `TestResumeRefusesVersionModeSwitch` (current/all-versions schema changes refused both ways), `TestDatasetPriorCoalescesFinalVersionGroup` (a final group crossing row groups contributes its full mass), `TestVersionReportS3CountsAndFilters` (count and dataset modes, filters, zero-size versions and delete markers), `TestVersionReportGCS` (noncurrent generations), `TestVersionReportCurrentAbsent`, `TestVersionReportEmptyCountsPresent` (mode-specific fields absent for current objects, zero counts present for empty version runs); `textout` `TestVersionsTableIncludesBooleans`, `TestVersionsTableFixtures` (exact S3 and GCS version table rows), `TestVersionsJSONLAndTSV` (exact S3 and GCS version JSONL and TSV rows and headers), `TestVersionsFieldsFromRoles` (the versions fields follow the declared roles, not the grouping; malformed roles refuse the sink) |
| version roles | `reader` `TestVersionSpecs` (the versions schemas' declared role columns, each of its role's type and nullability; none on current-object schemas); `schema` `TestBindVersionsLatest`, `TestBindVersionsIntegerID` (a string ID with a latest boolean and markers; an integer ID in decimal, without markers), `TestBindVersionsMalformed` (missing, repeated, mistyped or nullable role columns, no latest column, unique keys), `TestBindCopiesVersions`, `TestBindVersionsNone`; `registry` `TestVersionRolesFollowDeclaration` (`Bound.Run` with text output and versions counts, and a count with per-prefix totals, over unconventionally named role columns beside contradictory `version_id`, `generation`, `is_latest`, `is_delete_marker` and `deleted_at` decoys: text, counts and totals follow the declaration together; markers stay out of object totals), `TestVersionRolesMalformed` (malformed roles panic in `registry.Bind`); `inventory` `TestVersionReportFollowsDeclaration` (the same kind of synthetic schema through a registered test provider: the report carries `delete_markers` and no `noncurrent` for a schema with delete markers, the reverse without), `TestVersionRolesRefusedBeforeOutput` (malformed roles are refused before a dataset, journal or text file exists) |
| independent dataset readers (manual tier) | `test_dataset_readers.py` `WholeRows.test_sequences_multiplicity_metadata_and_nulls`, `DuckDBComparison.test_actual_sql_on_both_schemas` (S3 versions and GCS generations: ordered whole-row sequences and multisets preserve duplicates, nulls and metadata), `VerifierSchema.test_complete_object_contract_in_every_part` (S3 and GCS, current and versions, and Azure), `test_verifier_rejects_missing_generation_column`, `test_s3_size_and_time_null_only_in_an_import`, `test_deleted_at_requires_utc_microseconds`, `test_azure_source_kind_must_match`, `test_azure_size_accepts_signed_int64`, `test_azure_timestamps_require_utc_microseconds`, `test_verifier_runs_from_any_working_directory`, `test_same_schemas_and_columns_as_go` (`dataset_schema.py` has every schema and column of `reader.SchemaIDs`; a failure names the one that differs); `inventory` `TestVerifierFixtures` generates the real Parquet fixtures on request; see `verify.py` below |
| no gap, no overlap; boundary to the left | `source/keyrange` T1 (random splits cover every key once, traced intervals tile the keyspace) |
| safe pivots | `source/keyrange` T2 (pivot properties over adversarial bounds: strictly between, valid UTF-8, at most 1,024 bytes, and every scalar synthesized in the pivot alphabet, with midpoints that fall in C1 and reflections onto DEL snapped to safe scalars); `FuzzPropose` checks the same through `propose` |
| guards | `source/keyrange` T3 (every clause) |
| paging, trimming, truncation errors | `source/keyrange` T4; `source/s3` `TestOutOfOrderListingFails` |
| the S3 adapter's requests | `source/s3` `TestRequests`: the scope prefix, a resume's start-after, continuations without it, 1,000-key pages, the seed's delimiter listing in its first wave (beside the first data page), a cut at a folder whose name holds `%` sent as start-after (`seed-percent`); the end check's ladder for the claim after the scope's last key (its distinct shapes, any order, max-keys 1); the engine's split decisions are covered by its laws (T1, resume, sorted output), not pinned by a hash |
| split balance (synthetic) | `source/keyrange` T6 (`p/%07d`, 200k keys, 20 ms pages, 16 workers) |
| pivot policy (synthetic) | `source/keyrange` `TestAdmissionEngages` (which also holds the admission gate's assertions on the same runs): date-partitioned, nbm-like, flat and hashed keys (about 500 pages of 100 keys, 1 ms, 64 workers) keep `split.max_depth` within 4·log2(pages)+8, with the pivot-source and engagement counters naming the paths; `TestPrefixedFrontierSplits` (a scope prefix: the frontier still splits); `TestReflectionCeiling`, `TestGallopStride`, `TestGenerationAndAnchor`, `TestSliverRefused` (refused, not unsplittable: it decides again after each page); `TestInvalidScopeCeiling` (scope `ÿ`, byte ceiling `c3 c0`: a one-key first page is refused, not made unsplittable, and the next page splits inside the scope), `TestInvalidAnchor`; `FuzzPropose` (any proposed pivot is strictly inside its bounds, valid, Safe, at most 1,024 bytes; seeded from the fixture and hostile keyspaces); `TestExtrapolateMatchesOld` (the density step returns the pivot and reason of the one it replaced on 2026-11-11, kept in `extrapolate_test.go`, over 200,000 generated calls that reach every reason, and blockchain-shaped pages; a page's spare capacity is never written); `TestStructureEngages`: with structure probes on their evidence (the command's default), date and nbm-like keep `split.max_depth` within 3·log2(pages)+8 (about 19 and 13), pivoting on folder boundaries; flat keys send at most 8 probes and none on stall evidence, hashed keys none; a split never waits for a probe, so the timed runs require the structural path or, when every probe was late (`structure.late`), the anchored reflection, and an inline arm (`probeInline`: each probe lands before the next decision) requires the structural path; `TestStructureSuppressionInherited` (children inherit the count of probes that found no folder; asserted with the probes inline, since whether a probe lands before its range splits is a race the engine never waits on), `TestStructureLevels`; `cli` `TestStructureFlag`. The metamorphic laws gain `w64/structure-on-frontier` and `w8/structure-auto/forced-splits/page=7`, T1 and `TestResumeWithSplitKills` run a share of their seeds with structure on its evidence |
| split admission | `source/keyrange` `TestGaugeEstimates` (the gauge reads a run in its own alphabet, a pivot past the page's digits as their end, and +∞ for a bound in another folder); `TestAdmissionEngages` (each gate refuses on the synthetic shapes at 64 workers, the listing is the keyspace and the ranges tile it); `TestAdmissionRedecides` (a refusal declines one page's split, not the range's); `TestAdmissionFlat` (a flat list of 1,000 pages ends with fewer than 360 ranges, within the depth bound and about 64 wide: 100,000 keys in pages of 100 by default, the million-key list in pages of 1,000 with `SWATH_PERF=1`) |
| count-only and retained bounds | `order` `TestCountCountsEveryRow`, `TestCountGuardsEachRange` (a range's own keys repeating or descending, or at or below the resume key, fail the count; overlapping ranges are not detected, by design), `TestCountStops`, `TestCountStopsOnEmptyBatches` (after a stop an empty `Rows` batch returns the cause), `TestDistinctCountsOnlyHandedRows` (distinct keys count only rows handed to the sink: rows validated by `send` but batched when the provider fails are not counted; the rows reach `send` on a range the drainer expands directly, through a child when a worker claims the root, so neither schedule waits on a gauge); `inventory` `TestCountOnlyHoldsNothing` (no file under `TMPDIR`, no spill, the order-stage peaks zero, the heap at the pages in flight) and `TestUnorderedTextHoldsNothing` (the same for text with `--no-sort`, no drain either, the heap at the pages in flight and a formatted batch a worker, each key once in the file); `textout` `TestUnorderedWritesWholeLines` (16 goroutines writing batches overwritten as each `Write` returns: the ordered sink's lines, each once and whole, the header first, in every format, plain, gzip and zstd), `TestUnorderedFailure` (a failing stream or disk fails a `Write` or the commit, `Fail` told, the previous file kept), `TestUnorderedStopDropsWaitingBatches` (64 formatted batches waiting for the lock when the run stops write nothing and return its cause); `inventory` `TestVersionCountsAgreeOnFailedWrite` (a stream that fails every write: versions plus delete markers equal rows emitted, no text rows counted); `command` `TestNoSort` (the bucket's rows once each on stdout and in a `.jsonl.zst`, the report's `features.order` false, a run stopped, as SIGINT does, by a fault hook from inside a write of its pending file exits 130 and leaves no file, and every refusal) and `TestRetainedBoundsDoNotPinPages` (real XML through the production parser behind a held-up first range: the peak live heap stays within the budget and the pages in flight; it does not see the cursor left a view of its page, which stays within that bound); `source/keyrange` `TestDetach`, `TestRetainedBoundsAreCopies` (pages whose keys are views of one buffer, as the S3 parser's, and a split: no child's bound or anchor points into a listed page; fails with the cursor left a view of its page) |
| Azure Blob provider | `source/azblob` (over `azblobtest.NewEntryStore`): `TestVersionsListing` and `TestVersionsRestart` (`--all-versions`: names with up to five entries, page seams inside names, splits, resume after names), `TestFetchFlags`, `TestFetchTagsRefused`; `order`'s `TestGroupedProperty`; `client`'s `TestGroupedPage` and `TestDeletedEquivalence` (a page recorded live with `include=deleted`). (Over `azblobtest.Serve`): `TestListReplay` (the whole hostile corpus, names at U+E000 and above through the byte-order adapter, which splits in every configuration: keys, sizes, Last-Modified, blob type and prefixes as served, sequential, 8 and 64 workers, seed and structure probes engaged, page sizes 1, 2, 7 and 5,000, the default page 1,000, a prefix scope; for three configurations the dual-route oracle: the same fixture through the replay's S3 route and the S3 provider lists the same ordered keys, sizes and Last-Modified to the second), `TestHighBounds` (cursors, bounds and scopes at names at U+E000 and above list exactly through `fetch`; blobs map to rows, roll-ups to prefixes), `TestAdmission` (a hierarchical namespace, a 403 and a 401 on Get Account Information, an unknown namespace and `--all-versions` refused before any listing request), `TestAdmissionWaitsOutABusyService` (a namespace call, on either host, whose retries are spent on 503 `ServerBusy` is asked again until it answers; never answered, the run ends with its context, not refused), `TestAdmissionFallback` (Get Account Information refused or silent, then the Data Lake host's answer false, true, absent or refused, with `--azure-assume-flat` on and off: admitted, refused or asserted, the identity's `flat_asserted` and the report's `namespace`; a custom endpoint without a Data Lake host), `client` `TestNamespaceInfo` (also: an endpoint with a path, a port, another account or `http` has no Data Lake host), `TestHighPrefixListed`, `TestSynthesizedPivotListed` (over keys below U+E000 the real engine synthesizes pivots at U+E000 and above; they are sent and the run is exact); the engine's own tests restated with Azure's order behind the adapter (an `azblobtest.Store` through the provider's `fetch`, the engine built from the provider's description with keyrange's test hooks): `TestAzureEmptyContinuingPages`, `TestAzurePageSize`, `TestFetchDropsCoveredPrefixes` (fetch from a bound returns neither the prefix equal to it nor the one it lies in; through the engine, `TestAzurePageSize` keeps `bound_drops` at zero), `TestAzureFencesHoldTheContract` (keyrange's keyspaces, its hostile ones and UTF-16 sibling pairs; random split coins, seeded, resumed), `TestAzureReuseTilesAroundSpans`, `TestAzureResumeAfterKey`, `TestAzureResumeAfterCrash` (canceled after n published rows, exactly those n taken as the journal's, every arm resumed); `TestClientCutsReported` (`retry_after_capped` through the built client on 503 `ServerBusy` with an hour's `Retry-After`), `TestBoundPolicy`, `TestParseURL` (the SAS query and its redaction, malformed queries carrying a signature refused without quoting it), `TestIdentity` (another SAS keeps the identity, another account or endpoint changes it; no SAS in the identity or the locator), `TestRedactedSASResume`, `TestEngineFlagsShared`, `TestFetchRequiresExpandAdapter` (fetch without the per-expansion context adapter is a protocol violation), `TestFallbackMatchesAdmissionPolicy` (namespace fallback keeps credential/unsupported precedence and code-sensitive classification), `TestInvalidPageClass` (an out-of-order page breaks the adapter's order check: the client's invalid page), `TestCodecRoundTripsEveryField`, `TestFaultsRequeued` (`faulttest`'s `azure` dialect: 503 `ServerBusy`, attempts past the request timeout and resets through a 3-attempt client: the same keys, throttles, timeouts and requeues counted); `command` `TestAzblobHostileCorpus` (the hostile corpus commits every key once in byte order), `TestAzblobSASNeverRecorded` (no SAS in the journal, outcome, report or on stderr with `-v`; a resume needs one again, takes another and completes; the endpoint stays frozen), `TestAzblobSASFlagThenEnvironment` (a run started with `--azure-sas-token` resumes with a rotated SAS from `AZURE_STORAGE_SAS_TOKEN`), `TestAzblobAdmissionRefusalRecordsNoSAS` (an admission refusal and malformed SAS roots with `-v` and `--report`), the `azblob`, `azblob-unseeded` and `azblob-hostile` arms of `TestSIGKILLAtEveryPoint` (the unseeded ones cross `split`; the hostile arm kills and resumes over the hostile corpus). `source/azblob` `TestLiveAnonymous` lists `AZBLOB_LIVE_ROOT` (a public container) anonymously, admitted through the Data Lake host, against the official SDK's flat walk; it is skipped without the variable and never runs in CI |
| Azure Blob byte order | `source/azblob/order` (the adapter through which the provider lists Azure's UTF-16 order in byte order), over `azblobtest.Store`: `TestWorkedExamples` (the nine queries of the specification's worked examples on its fixtures: the spans, the items and the responses 2, 3, 1, 2, 1, 1, 1, 2, 4), `TestRawPageAcrossGroups` (a page `[aS, aE, b]` with a marker: the rest takes the marker, two responses), `TestGroupsAcrossPages` (E, S and the rest on one page and every boundary across pages), `TestSameLeadScalars`, `TestEveryLeadByte` (U+E000, U+FFFF, U+10000, U+40000, U+80000, U+100000, U+10FFFF as keys and bounds), `TestAfterEqualsThrough` (no request), `TestPrefixKeys` (`a/` beside `a/b`, `Through` at the prefix, flat and rolled up), `TestRollupsAtSeeks` (a roll-up at the exclusive start and the roll-up a seek lands inside are dropped), `TestEmptySplitBranch` (the overflow transfer: four responses, one overlap row), `TestMarkerBoundToQuery`, `TestFailureRepeatsThePage` (a failed read after successful ones in the same page, and a failure at every request of a chain: the page asked again equals the fault-free one; every response charged), `TestCharging` (the specification's two worked counts, an endpoint after empty continuing pages), `TestMaximumLengthBounds` (1,024-unit bounds cut the scope into 2,044 spans: one response each, at most three items buffered), `TestStackBoundAtMaximumBounds` (the 3,070 first spans of `E×1024` to `S+E×1022` within the chain's derived stack bound), `TestSuccessorSeeksSentAsIs` (successors ending in `.` and DEL sent as `startFrom` unchanged, as a live probe showed Azure accepts), `TestTokens`, `TestCancelledRead`, `TestThroughEndsItsSpan` (an item equal to `Through` ends its span: `{a, b, c, d}`, `(a, b]`, `Max` 2 in one response), `TestInFlightChainNotEvicted` (a chain whose continuation is in flight survives 2 × `MaxChains` registrations and commits), `TestChainsEvicted` (first pages never continued keep the registry at `MaxChains`, 64, least recently used evicted and its token refused, buffers bounded; a chain continued between them is never evicted); `TestProperty` (2,000 random cases with `-short`, 50,000 otherwise, over `{a, /, é, ê, U+E000, U+FF5A, U+FFFD, U+10000, U+1F600}`: random prefix, delimiter, made-up bounds, `Max` 1, 2, 7 or 1,000, short, empty and failed responses; the pages equal the oracle, the adapter's `order_responses` never exceeds the fake's logged attempts, and every span created holds the span invariant and the seek-floor invariant, judged with `azblobtest.CompareUTF16`; a failure prints the keys, the query and the request log); `TestDualRoute` (without the engine; the provider's tests run it through the engine: the adapter over `azblobtest.Serve`'s Azure route through `*client.Client` lists `azblobtest.Keys()` as its byte order at `Max` 1, 2, 7 and 5,000, rolled up, under prefixes and between the names at U+E000 and above, and behind `faulttest`'s Azure throttles and resets); `TestAbandonedChains` (chains abandoned after every page and after a failed one: `Release` leaves none and refuses their tokens). `internal/utf16order` `TestCompareIsUTF16` (the shared comparator against UTF-16 code units around every lead-byte boundary) |
| shared transports and service rotation | `source/objhttp` `TestPoolSize` (sizing boundaries, distinct transports, shared TLS cache and redirect refusal), `TestPoolPreservesDefaultTLS` (cloned TLS settings preserved), `TestPoolSuppliedClient` (copy, timeout, transport and nil-transport fallback, original unchanged), `TestPoolSpreadsConnections` (HTTP/2 connections match the pool, equal shares at 1, 16, 64 and 128 workers); `source/gcs/client` and `source/azblob/client` `TestServicePool`, `TestServicePoolRoundRobin` (pooled client/service count and actual requests rotate through the pool) |
| order and memory bound | `source/keyrange` `TestCancelDuringRequeueBackoff` (a stop while a worker waits out the backoff before a requeued page, an hour long, ends the wait at once with the stop's cause, in a range and in the sequential chain); `order` `TestOrderedOutput`, `TestSinkFailureStopsPromptly`, `TestCancellation`, `TestFailedRangeStopsTheStream` (a failed range stops the drainer before it is seen as done: rows of later ranges already listed never reach the sink past the gap its dropped children leave; every run holds the drainer until the workers have expanded both siblings and holds the context's stop callback until the run returns, barriers rather than sleeps, so it fails on every run without the latch), `TestInterruptedRunReportsStall` (a run canceled, or failed by its provider, after 200 ms with nothing handed on reports that stall as `FrontierStuck`), `TestFinalFlushReportsStall` (one row batched until the final flush, a sink blocked until the deadline: the wait is the stall), `TestSegmentsSizedToBudget` (the segment tail with 1,000-byte keys among 220-byte ones, spilled, into stalled encoders, at a budget that holds exactly two workers: two are planned, by `row_budget`, they wait fewer than 16 times and hold within the budget), `TestSegmentsStayWithinBudget` (the same with the plan's share understated: the safety gate alone keeps the encoders' queues within a 4 MiB budget; its encoders are held until a worker waits at the gate, a `hookWait` barrier, so the gate's engagement is certain; both tests hold the frontier until every other range is done, `one-range-open`, so the segments replay every sibling after the first two parts), `TestRunBytes`, `TestSegmentsReleaseSpanStorage` (a span of a spilled frame is copied: eight segments read 28-row spans of one spilled 1,000-row frame, one after another on the test's goroutine, each decoding its own copy, every batch kept: the live heap grows within 2 MiB, about 7 without the copy), `TestSegmentUnitsDroppedByLastReader` (an in-memory unit read by three segments keeps its rows and tree charge until the last has read it, then drops both, once; no span shares its row array), `TestSegReserveIgnoresTree` (beside a tree at the full budget, reservations that fit the segments' budget are granted at once: the tree is not the segments' to wait for), `TestSegmentsCompletedPartsReleaseStorage` (finished segments keep nothing of their rows: seam keys copied, units dropped by their last reader; about 1,200 parts, spilled and in memory, within two budgets when the last segment finishes); `parquetout` `TestSegmentPastLimitCancels` (a segment refused at the part ceiling stops waiting on cancellation and returns its encoder slot), `TestRouterAdmitIsByteIdentical` (encoders admitted mid-run change no part's bytes, and the shared codec makes no more zstd states than encoders admitted, before and after `Admit`), `TestCodecLeasesFollowLimit` (leases held at once make states up to the limit, a lease past it waits, `setLimit` admits more; the overlap is forced, so it holds at GOMAXPROCS 1, and a lease that should wait is waiting once nothing else can go on), `TestLowerEncoderMemIsByteIdentical`, `TestValueLimits` (a value over its column's `MaxBytes` is the typed `schema.ErrValueTooLong`); `inventory` `TestWriterAdmissionCoversHeap` (with `SWATH_HEAP_GATES=1`: four writers, 24 pages each, at the S3 schema's longest keys, one alone, and four at the filesystem schema's declared widths, binary, 24 pages each, with six encoders before `Admit`, stay within their admission, `parquetout.EncoderBytes`) |
| deterministic output | `parquetout` `TestRouterIsDeterministicAcrossEncoders`, `TestColumnParallelEncodingIsByteIdentical`; `TestFooterOnlyChange` pins page, index and footer digests against one golden on every platform |
| publication order and gate | `dataset` `TestCheck`, `TestPublishFailureLeavesNoManifest`; `inventory` cancellation and encoder-failure tests |
| crash and resume (I1, I5, I6) | `inventory` `TestCrashMatrix`, for S3, GCS (a fake JSON API, `gcs/gcstest`) and Azure Blob (the replay fake, `azblob/azblobtest`): an injected crash (no cleanup, as a kill) at every point in `faults.Points` (split, range done, part closed, record written, rename, every part published, manifest installed), at its 1st, 4th and 12th occurrence (GCS and Azure Blob: 1st, 3rd, 7th; spill on and off for S3; a first occurrence never reached fails the test, except the points not on a provider's path, later ones skip), and the first part's journal append (`journal-append#2`: the calibrating part claimed, unrecorded), then resume (the durable spill's points, `faults.SpillPoints` and `faults.RecoveryPoints`, have their own matrices on a fixture that reaches them, failing if one is not reached: `TestDurableKillMatrix` with torn writes and lost unsynced state, `TestDurableRepeatedRecovery`, `TestSIGKILLDurableSpill`): the dataset is byte-identical to an uninterrupted run (row-identical in the arms with the part interval on, whose time cuts depend on timing). `command` `TestSIGKILLAtEveryPoint`, for S3, GCS and Azure Blob (the real process SIGKILLs itself at 13 points, including between a rename and its directory sync, before the manifest and after it, and at `journal-append:2`; every first occurrence must be reached except `split` in the seeded arms, whose ranges never split (S3 runs seeded and unseeded, the unseeded arm crossing it); byte-identical with `--part-interval=0`, since a 30 s time cut under load moves part boundaries, and row-identical in a 1 ms interval arm), `TestSegmentsReplayDurableFiles` (a journaled sorted run whose segments read durable spill files, segment boundaries inside their frames; killed after a seal, after a ledger append, and in a resume's recovery replay, each resumed: rows reconcile, fetched − filtered + replayed = emitted, and the dataset is the clean run's byte for byte; each resume, its drainer, as the clean run's, started only once listing is done (`SWATH_TEST_DRAIN_AFTER_LISTING`), engages segments that replay its reused certificates; resumes killed in their segment tail at `faults.SegmentPoints`, `spill-replay` and `spill-replay-frame` resume again to the same dataset; with the offset reader's durable path disabled the clean run fails), `TestSIGKILLInSegments` (the real process SIGKILLs itself inside the segment-parallel tail, at `faults.SegmentPoints`: the segments committed and none opened, the 1st and 2nd segment part published with later ones open, every row handed on with the last part held before the router's `Close`; the clean run must report `diagnostics.resources.drain.segments` engaged with two workers or more and every point must be reached, so a fixture that stops reaching the tail fails; GOMAXPROCS 4 in the child, `--encoders 4`, spill on, `--part-interval=0`; the resumed parts are byte-identical and the manifest identical but for its observation times; an arm with the rest in memory, three workers, and one spilled, whose segments read spill frames), `TestGCSOutageThenResume` (503 to every request from three quarters through a run: exit 75, resumable, then `swath resume` byte-identical), `TestSIGKILLResume`: a real process killed with SIGKILL after 4 parts, resumed with `swath resume` (a frozen flag on resume is a usage error, exit 2). `inventory` `TestCalibratingClaimRecoversRepeatedly`: the calibrating part claimed and unrecorded, the resume killed again (before and at the reproduction's claim, after the next record, and inside recovery while syncing the suspect directory it was moved to), a second resume byte-identical; `parquetout` `TestPinnedCalibratingPartCalibrates`. `inventory` `TestResumeChecksIdentity`: typed mismatch errors, overwrite needed for a fresh run. `TestGCSResumeRefusesAnotherRoute`: refusal of a GCS resume through another route or billed project. `TestCredentialRotationResumes`: a signed run resumes with rotated keys (credentials are not identity), rotated keys with another region are refused; `TestGCSCredentialRotationResumes` the same on GCS (bearer tokens from a rotated authorized-user credential resume; another billed project is refused). `command` `TestGCSCappedRunIsIncomplete`: a GCS run capped by `--max-keys` commits with incomplete coverage, exits 3 (`incomplete`, not resumable), keeps no journal, and `swath resume` refuses it unchanged, exit 3. `inventory` `TestDiskFaultMatrix`: a part file, a journal record and the manifest each fail at a write (half its bytes, then `ENOSPC`) and at its fsync (`EIO`): the run fails without a manifest, published parts stay, and a resume is byte-identical; the same faults on the run report (`run.json`), after the commit, are one warning: the run is committed, no `run.json` is installed, and a resume finds it complete. `TestMissingPartIsRefused`: a recorded part gone from `data/` (an earlier one, or the last with no claimed copy) refuses the resume before it changes anything. `TestTimeCutLastPartEmptyTail`: the last part with rows closed by the part interval during a tail the filters drop, so no record is final, and the run stopped before its manifest: the resume lists the tail again, routes nothing and commits the retained part, a clean run's (the tail is held until part 0 is being recorded, so the state is certain). `command` `TestResumeAtAnotherPath`: `swath resume DIR` of a run started with a relative `-o`, from another working directory, and of a moved run by a relative path, completes in DIR, never at the recorded `--output`. `TestWatchdogWriteInFlightAtRelease`: a watchdog write under way at the end of a run keeps the lock held and the run waiting; a later write is refused. `TestClaimedPartKeepsItsColumns`: a GCS run by a build without `created_at` stopped with part 1 claimed (at `journal-append`, and as a torn record) is resumed by a build with it: part 1 is reproduced byte for byte with the claimed part's columns, the later parts carry the column (`parquetout` `TestCutReproducesClaimedFooter`: the claimed part's columns and `created_by` are each needed) |
| compositions | `inventory` `TestResumeChangesPriorWorkersEncodersAndSpillFormat`: a run seeded from a cut file, spilling delta-coded zstd frames with 8 workers and 2 encoders, killed (after its third record, or with the calibrating part claimed), resumed with the prior removed or stale, 3 workers, 1 encoder and plain uncompressed frames: byte-identical to the unseeded clean run. `TestPriorSlowSplitPercentThrottleCompose`: a cut-file prior over folders named with `%`, slow-split on, one slow folder and a 503 SlowDown every seventh request: every key once, in order, with tiles from the prior, `%` bounds sent and throttles met (the slow-range reason itself does not fire on that shape). `TestTextFormattersShareTheSpillingBudget`: four formatters on the 128 KiB budget the spilling order stage shares: the file equals the one-formatter run's; a write failure is the run's error; a cancellation with spill live is the cancellation; the destination untouched and nothing left beside it |
| resume after K (I4) | `source/keyrange` `TestResumeAfterKey`: random keyspaces, split coins and K; the resume lists exactly the keys after K and its ranges tile (K, ⊤]. `TestResumeWithSplitKills`: K inside a date folder, also a `%` and a control-character key (listed from K's safe prefix), killed at random split points (`faults` "split") and resumed after the last key that reached the sink until done: exactly the keys after K, once each |
| spill | `order` `TestSpillKeepsWorkersBusy` (slow dense frontier, 56 fast siblings, 220-byte keys, 8 workers, 500-row budget; the frontier is held until every sibling has finished emitting: identical output, buffered rows within budget + one batch per worker + the frontier path, every sibling completes behind the held frontier (spill keeps them progressing; a liveness property, not a speed figure), no files left; plain and zstd), `TestSpillCleanedOnFailure`; `TestSpillDiskBudget` (a cap at a quarter of the uncapped peak holds with identical output; a reserve larger than the disk spills nothing; the same cap following a disk grown since rises once instead of refusing, with identical output), `TestSpillCapFollowsDisk` (a cap that follows the disk, all of its room or half, refuses once spill fills it; the filesystem grown, the next frame is admitted without a restart, the cap rises once and the refusal ends; a fixed cap, and a following one whose free space cannot be measured, do not rise), `TestRefusedSpillWakesOnGrowth` (an emitter refused at publish and a worker at admission, no credit returning: the filesystem grows and the follower's recheck raises the cap and wakes both, with no other stimulus), `TestWindowFollowsGrownDisk` (a stalled frontier holds the window at the cap with no frame refused and every other worker waiting; the filesystem grows and the window admits further tiles while the frontier is still held), `TestFrameRaiseWakesWaiters` (a frame that raises the cap wakes an emitter already waiting on the refusal, the recheck cadence an hour), `TestRefusedSpillRetriesOnRoomBack` (a barrier between a refused frame and the emitter retaking the lock: the disk grows and the follower raises the cap and wakes before the emitter waits; it tries again instead of sleeping); frontier and budget waits are nonzero without spill; frame formats: `order` `TestDeltaFramesRoundTrip` (every producer's random sorted rows through delta, delta+zstd, plain and plain+zstd frames: arbitrary byte, empty and mutually prefixing keys, null fields, uppercase, quoted, short and multipart ETags, times across zero and int64 overflow; the reader's buffers are overwritten after each frame, so a row still viewing them fails), `TestDeltaFrameMalformed` (prefix expansion past the declared storage, storage above any written, prefix past the previous key, suffix past the frame, trailing bytes, foreign payload coding or frame type, a zstd bomb: refused before allocating, decode-cap refusals counted), `s3` `TestDeltaCodecForms`, `inventory` `TestSpillFormatsIdentical` (spill forced in every format: Parquet byte-identical to no spill), `order` `BenchmarkSpillFormats` (bytes, CPU and allocations per row) |
| spill pressure and wait sites | `order` `TestWaitCensus` (an idle worker, an emitter whose frame the cap refused, a worker at admission: each site's waiters now and at peak, their times, publish and admission summing to the budget wait, the refused interval closed by returned credit), `TestSpillPressure` (a spell of refused spill with a worker waiting in publish or at admission; credit within 30 s keeps its start; none with spill off, uncapped, or once listing is done); `command` `TestSpillWatch` (the `spill_pressure` event at 2 minutes and every 30, and `--spill-wait-timeout` as exit 74, `spill_budget`, resumable), `TestSpillWatchRecovered` (a wait that ended is neither told nor stopped), `TestSpillWaitTimeoutResumes` (end to end: stopped at the timeout, resumed with a larger `--spill-budget`, byte-identical); `keyrange` `TestAwaitedSplitDecisions`; `parquetout` `TestWriterAccountAtListingDone` |
| frontier window (I11) | `order` `TestWindowBoundsRowsAhead`, `TestWindowSmallerThanATile`, `TestWindowGrowthGuard`, `TestWindowSpillCapHeld`, `TestWindowCancelWhileWaiting`, `TestPlanWaitWakes`, `TestPlanFailureStopsTheStream`; `keyrange` `TestPlanTilesAsTilePrior`, `TestPlanListsEveryKey` (fresh and stale priors), `TestPlanFailureFailsTheRun`, `TestPlanSplitsBehindTheWindow`, `TestPlanManyWorkersFewTiles`, `TestPlanAccountsStayBounded`; `inventory` `TestPlannedRunIsTheUnseededRun` (parts byte-identical to the unseeded run at 1, 4 and 64 workers, and under a cap at a fifth of its spill peak with no frame refused), `TestDurableResumePlannedAcrossTiles` ([ordering.md](ordering.md#the-frontier-window)) |
| durable spill limits (I11) | `order` `TestDurableLimits` (slots per 64 KiB, the metadata ceiling, H, the ledger's share of the spill), `TestDurableMetadataCharge`, `TestDurableMetadataBound`, `TestDurableRecoveryBounds`, `TestDurableRecoveryHistory`, `TestDurableRecoveryPastFixedLimits` (a planted state past the old fixed limits recovered, killed mid replay, recovered again); `inventory` `TestDurableSameDiskDefaultCap` (a same-disk resume counts its certified files as free) |
| resume tail (I5) | `order` `TestSegmentsReplayCertificates` (the segments replay every certificate, one straddling K; no certificate retired while they run), `TestSegmentsCertificateScanFails` (no segment opens), `TestSegmentsRangeWithEveryFrameRefused` (a trailer-only spill file); `command` `TestSegmentsReplayDurableFiles`; `inventory` `TestVersionsSegmentsReadDurableFiles` |
| summary semantics | `inventory` `TestSummaryDistinguishesOffFromZero`: a disabled policy's counters are absent and its feature reads false; an enabled one reports zeros |
| attempt latency percentiles | `source/objhttp` `TestLatencyBuckets` (the finite buckets tile 0 to 2^40−1 ns, each at most a quarter of its lower edge wide), `TestLatencyQuantiles`, `TestLatencySaturation` (2^40−1 ns reports the last finite edge and no overflow; 2^40 ns and a 20-minute attempt count as `inflight.latency_overflow`, and a percentile among them reads open, 9223372036854775807) |
| layering | `source` `TestImportBoundary`: the pipeline packages import nothing under `internal/source/` (transitively), `internal/source` imports no provider, nor does `command`; `cli` `TestProviderImportBoundary`: `internal/source`, `keyrange`, `objhttp`, `tokensource` and each provider reach no pflag, `registry`, `parquetout`, `textout` or `cli`, and no package of Swath's module in their closure imports parquet-go (`go list -deps`); `command` `TestCommandNamesNoProvider`, a tripwire on spellings in the command's source, not a proof, run in the command's own test binary so the providers it checks are the ones the command imports: it type-checks `command`'s non-test files (imports as empty placeholders, errors ignored) and checks the value of each constant string expression the type checker evaluates (literals, `+` chains, the package's constants with Go's scoping, iota and repeated specs, constant rune or number conversions). It fails on a registered provider's scheme (whole, or before `:`), one of its own flags typed with dashes, a word starting with its flag namespace (`gcs-`, `azblob-`: a prefix two of its flags share and no command, group or other provider flag does) or its flag name exactly; the last two pass for a path element passed directly to `filepath.Join` or `path.Join`. Run-time construction (a variable, `fmt.Sprintf`'s result, a function's return) is out of its reach, and so is a constant expression that uses another package's constant. `TestScanSpellings` pins it on adversarial spellings |
| registered sources | `cli` `TestRegisteredSources`: S3 current/versions, GCS current/generations and Azure opened with library options through the registry, optional interfaces, capabilities (parallel, sequential, capped, supplied clients), pricing on S3/GCS, and zero activity when a supplied client counts nothing. `TestRegisteredRestart` checks remaining keys and version groups across pages through `source.Resumable`, plus `Listed` and built-client activity. `TestRegisteredLocators` checks literal prefix bytes, prefix replacement and SAS redaction through library and shared flag options. `TestRegisteredEndpointRefusals` checks malformed, non-HTTP and userinfo endpoints on both paths. `TestRegisteredPoolSizeReported` checks GCS/Azure pool and attempts counters through the opened source |
| shared flags and registration | `registry` `TestGroupIdentity`, `TestSharedAccessorRefuses` (address identity, wrong or unnamed group refused), `TestRegisterDuplicate`, `TestLookupUnknownScheme`, `TestRedactSecretArgv` (both spellings, idempotence and no input mutation); `command` `TestForeignProviderFlagsRefused` and `TestHelpGroupsCoverFlags`; `cli` `TestS3EngineFlagsShared`, `TestGCSEngineFlagsShared` and `TestAzblobEngineFlagsShared` check shared group values reach the opened provider; `cli` `TestS3PathStyleFlag`, `TestS3BearerFlagConflicts` check provider-specific combinations |
| client accounting and failures | `source/objhttp` `TestMeterDefaults`, `TestMeterActivityIsLive`, `TestMeterLimiterAndRate` (defaults, counters and live account share state), `TestActivity`, `TestActivityStore` (independent optional client observations, stored only when supported), `TestLabel`, `TestTextConnectionReset`, `TestNormalizedFailureShared`, `TestNormalizePrecedence`, `TestCallerCancellationPrecedesCredentialFailure` |
| token waits and refresh | `source/objhttp` `TestWaitToken`, `TestWaitTokenContextEnded`, `TestTransientStatus` (nil source, credential error flags and shared status predicate); `source/tokensource` `TestOneRefreshInFlight`, `TestRefreshAfterInterval`, `TestSharedKeepsExpiryMargin`, `TestAbandonedWaitsShareRefresh` (coalescing, original expiry margin, abandoned waiters and refresh recovery); `TestConcurrentBearerRequests` in `source/gcs/client` and `source/azblob/client` checks client wiring |
| response guard and capture | `source/objhttp` `TestGuardCap`, `TestGuardDefaults`, `TestGuardValidateRejection`, `TestGuardCutErrorBodyKeepsAnswer` (cap/read/close mechanics); `TestCaptureDelivery`, `TestCaptureWithoutAnswer` (URL copied before send, delivered status/headers only after body validation). Each client's `TestRetryContract` runs `objhttptest.Contract` for retries, exhaustion, cancel after headers, body deadlines, cut success bodies, malformed gzip and redirects, including counters and closure. Each adapter retains cap and cap+1 wiring checks; Azure `TestDefaultBodyCap` uses the public constructor and `TestScrubbedTransportSignals` checks sanitized failure causes |
| payload helpers and schema binding | `schema` `TestNonEmpty`; `TestDeltaExtremeIntegers`, `TestDeltaRepeatMasks`, `TestDeltaMalformed`, `TestDeltaOwningBudget` (wrapping arithmetic, every repeat mask through eight strings, malformed/truncated data and owning storage); `TestDeltaHistoricalBytes` in `source/gcs` and `source/azblob` pins fixed payload vectors and round trips; `source/azblob` `TestSchemaBinding` checks the reader binding, column/accessor order, nulls, encoding hints, logical/heap bytes and codec |
| provider constructor and bounds wiring | `source/s3` `TestVersionsConstructorRefusals`; `source/gcs` `TestGenerationsConstructorRefusal`, `TestListInputBounds` (current/generation bound mapping and one omitted-end counter per request); `source/s3/client` and `source/azblob/client` `TestEndpointRefusal` checks direct client endpoint refusal |
| journal | `journal` `TestJournalRoundTripAndTornTail`, `TestCheck` (identity table: pipeline fields, and source fields added, dropped, changed or respelled) |
| overwrite safety | `dataset` `TestPrepareNeverDeletesTheTree`, `TestReplaceRemovesOnlyOwnEntries` |
| command surface and report schema | `command` `TestDocsCLIFlags` (the options of docs/commands/ are generated from the flag table as Markdown, a list per `--help` group with an anchor per flag and the `--help` text collapsed under it; the blocks of docs/internals/diagnostics.md are that text), `TestDocsLogEvents` (docs/reference/log-events.md's events), `TestHelpGroupsCoverFlags` (every flag in exactly one help group; the Diagnostics group is exactly the flags `swath list` refuses), `TestMovedFlagsNameDiag` (each flag moved to `swath diag` is refused on `swath list` and `swath du` with exit 2 naming `swath diag`, accepted by `swath diag list`), `TestCountRefusesOutputFlags`, `TestCount`, `TestOldNamesRejected` (the names of the builds of `main` before 0.4 and Java's, `--concurrency`, `--spill-max`, `--force`, `--count-only`, `--endpoint`, `--report-format`, `--one-filesystem`, `--limiter`, `--region` and `--azblob-sas`, are unknown flags, exit 2), `TestEveryHelpExitsZero`, `TestPipedToHeadExitsZero` (`swath list ... | head` as a real process: its stdout, fd 1, a pipe closed after three lines, the process exits 0 with no stack trace and its report says `downstream_closed`; it builds the binary, and skips on Windows), `TestPercentRootIsLiteral` (a `%` in an `s3://` or `gs://` root is a byte of the prefix: `web/https%3A%2F/` lists neither `web/https:/` nor a twice-encoded form); `inventory` `TestReportSchemaGolden` (`testdata/report-schema.golden`: every JSON path of the run report), `TestDocsReportSchema` (docs/reference/run-report.md names every field), `TestDocsProgressSchema` (and every progress.json field), `TestHistoryBounded` |

## Oracles

- **Filesystem:** a sorted `filepath.WalkDir` (`TestListingEqualsSortedOracle`), exact sequence, both
  engines, every tier, with and without DIR rows, reorder budgets from 1 to unbounded, tricky names.
- **S3 parallel vs sequential:** the parallel core's dataset is byte-identical to the sequential
  continuation-token listing (`inventory` `TestDatasetsMatchSDK`, on gofakes3: 12,000 keys, 4, 8 and 16 workers,
  seeded and unseeded).
- **S3 client vs the AWS SDK:** the client sends through the SDK's own service client and decodes with
  Swath's scanner. `TestScannerConformsToSDKDecoder` (`internal/source/s3/client`) holds the scanner's page
  equal, every field, to the stock SDK decoder's on every page of a fake bucket of hostile keys (whole chains,
  the request shapes the provider sends), on every captured body and on the benchmark body; for versions it
  compares entries with the SDK's `Versions` plus `DeleteMarkers` as multisets, and `TestVersionsKeepWireOrder`
  and `TestStockSDKLosesVersionsOrder` cover order (the scanner keeps wire order, the stock SDK loses it);
  `TestCrossEnvelopeIsParseFailure` makes a versions body on a current listing, and the reverse, a parse
  failure. A stock SDK client (`source/s3/s3test/sdkoracle`) behind the provider's `API`: `inventory`
  `TestDatasetsMatchSDK` requires
  byte-identical datasets (SDK sequential vs client sequential, parallel and seeded, and SDK parallel) on a
  bucket with spaces, `+`, `%`, XML metacharacters, non-ASCII and 900-byte keys. Credentials and signing
  are the SDK's own modules; `TestCredentialChain` checks Swath option precedence, anonymity and one SDK-chain wiring case;
  `TestCredentialSources` checks credential-region wiring, and `TestCredentialsRetrievedOncePerAttempt`
  freezes changing credentials per application attempt; `TestCredentialsFailClosed` that requests
  go unsigned only with `--anonymous`: a source that is slow or mounted late signs, one that is refused or
  down at start and an empty chain refuse the client with no request sent; `command` `TestPublicBucketHint`
  that the command's error then names `--anonymous` (S3 refused at construction, Azure at its first request).
- **Page parser vs encoding/xml:** `FuzzParseList` (arbitrary documents) and `FuzzParseFields` (valid
  documents from fuzzed values) require that whenever encoding/xml accepts a document, the scanner returns the
  same page, with one exception: elements the scanner skips nested more than `maxDepth` (256) deep are a syntax
  error (`errTooDeep`), where encoding/xml skips them at any depth. The oracles accept that refusal only when the
  document does nest that deep, counted by the scanner's own tokenizer; `TestSkipDepth` holds that a skipped
  element nests `maxDepth` deep and that a deeper body, however deep, fails at `maxDepth`. `TestEveryTruncationFails` holds that no proper prefix of a page parses, so a cut body is never
  taken for a shorter page; the shared contract (`TestRetryContract`) that such a body is retried and counted. The
  scanner reads the whole body before parsing, so network chunk boundaries never fall inside a token.
  `TestScannerMatchesOld` and `FuzzScannerMatchesOld` hold the scanner to the one it replaced on 2026-11-11 (kept
  as `xml_old_test.go`, and kept in step with the format decisions made since, each marked "Since:", by its own
  code: it decodes the versions key marker and refuses a bad escape itself, and shares with the new scanner only the
  page types and the syntax error's constructor): on every fixture (the saved fuzz inputs decoded to the documents they hold,
  `TestCorpusSeedDecoded`), every prefix of the short ones, 50,000 generated documents and their truncations and
  byte edits, both as a ListBucketResult and as a ListVersionsResult, the same page or the same error text, except
  `errTooDeep` on a document that nests that deep, whatever the old scanner made of the rest of it. The
  generator writes by element role: an entry's fields are its direct children and the adversarial text goes into
  the scalars the scanner reads (Key, ETag, Prefix, the markers, owner fields, numbers, times, booleans), with
  child elements inside a scalar, empty elements, attributes, namespaces, unknown elements and missing or
  mismatched end tags now and then. `TestGeneratedCoverage` asserts that in each operation every class reaches
  read fields of documents the old scanner accepts, at least 100 each: entities, character references, CDATA,
  UTF-8, valid percent escapes and `+` under `EncodingType` url, and that a malformed escape after a valid one is
  refused as one in at least 100; on the 50,000 it counts 1,712 (list) and 2,036 (versions) accepted documents with
  percent escapes in decoded fields (under the last EncodingType, the one the scanner applies), 570 and 951
  refused for a malformed escape, and decoded `&`, `<`, `é` and `~` (from `%7E`) in more than 600 page values each
  per operation.
- **GCS client vs Google's JSON API client:** the production client calls GCS's JSON API v1 directly over
  `net/http` with Swath's envelope checks. `TestClientPagesMatchGoogleClient` sends the same requests through the client and
  Google's generated `storage/v1` client (test-only oracle) to a fake JSON server and compares every field the schema keeps (names,
  prefixes, tokens, size, generation, metageneration, etag, update time, creation time, storage class, MD5,
  CRC32C, content type) across prefixes, delimiters, both offsets and keys that need escaping or hold control characters. Our
  client runs twice: on the fake's endpoint, and addressed to Google's endpoint (redirected to the fake), where
  it sends the production `fields=` selector, which the fake applies while the Google client reads full
  responses; `TestRowsCarryEveryField` checks the adapter's row mapping. The fake's page tokens are opaque
  keyed hashes bound on the server to their chain's parameters; it can serve empty continuing pages, short
  nonempty pages and a lowered page cap (`TestTokenChainsAndEmptyPages`). `TestEndOffsetOmitted` forces
  bounded ranges ending at 1,024-byte names and requires the omitted `endOffset`, the counter and the trim to
  engage; `TestDelimiterBoundaries` lists a folder marker, its descendants and its byte-order neighbors at
  page size one under every delimiter-sending policy. Credentials are tested against a local token endpoint
  (`internal/source/gcs/client`, `creds_test.go`).
- **Answers the SDKs do not judge:** each client's answers table (`TestAnswers` for S3 and GCS,
  `TestScriptedAnswers` for Azure) holds it, scripted answer by answer, to the class, retry decision, `*Error`,
  page, counters and body-close counts (every original body closed once), including a real truncation of a 403
  and a 503 (status line, headers and part of the body, then the connection closed: the status still decides).
  Each client passes the shared [response guard and retry contract](#invariant-tests) (`TestRetryContract`). See [clients.md](clients.md).
- **Java Swath on replay** (the differential oracle): see "Replay oracle" below.

## Replay oracle

The Java tool and its replay server are the reference producer. The Go tool is held to them on recorded
listings: Java-produced recordings are the differential input, and the Go dataset must hold the same rows
(`bench/diffds.py`, all 13 format-1 columns, the SeekParquet fields projected with the constants of
[../upgrade.md](https://github.com/varveio/swath/blob/a13a5d21/docs/upgrade.md)). That establishes logical value parity, not format compatibility: Java's reader
does not read SeekParquet (its sorted reader requires Java format-1 sort stamps), so a
Go dataset is accepted by the downstream reader and by an independent Parquet reader, DuckDB through
`verify.py` (below; [../upgrade.md](https://github.com/varveio/swath/blob/a13a5d21/docs/upgrade.md#gates)). In a fresh container (JDK 25 is required; the system JDK
will not run the launchers):

```bash
# 1. JDK 25 (Temurin) into its own directory; check the SHA-256 against the Adoptium API.
mkdir -p ~/jdk25 && cd ~/jdk25
curl -LO https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5%2B8/OpenJDK25U-jdk_x64_linux_hotspot_25.0.5_8.tar.gz
sha256sum OpenJDK25U-jdk_x64_linux_hotspot_25.0.5_8.tar.gz   # 68982529869257d0ee6b824ec5aa270ff8b118bb438670da0b97ebdab178d7fb
tar xzf OpenJDK25U-jdk_x64_linux_hotspot_25.0.5_8.tar.gz && export JAVA_HOME=~/jdk25/jdk-25.0.5+8 PATH=~/jdk25/jdk-25.0.5+8/bin:$PATH

# 2. Build the Java CLI and replay server at the java-final tag (about 75 s with a warm cache).
cd "$(git rev-parse --show-toplevel)" && git worktree add ../swath-java-final java-final
(cd ../swath-java-final && ./gradlew --max-workers=2 -Porg.gradle.java.installations.paths=$JAVA_HOME \
  -Porg.gradle.java.installations.auto-download=false :swath-replay:installDist :swath-cli:installDist)
J=$PWD/../swath-java-final
export PATH=$J/swath-replay/build/install/swath-replay/bin:$J/swath-cli/build/install/swath/bin:$PATH

# 3. Record a bucket with Java (sorted Parquet; anonymous for public buckets).
swath list s3://noaa-normals-pds --s3-region us-east-1 --no-sign-request --concurrency 64 \
  --format parquet --sort -o /data/rec/noaa-normals-pds --report /data/rec/noaa-normals-pds/_swath_summary.json

# 4. Serve the recording (path-style S3, no auth, plain HTTP), optionally with recorded latency.
swath-replay serve --fixture /data/rec/noaa-normals-pds/data --bucket noaa-normals-pds --host 127.0.0.1 \
  --port 19090 --serving-mode sorted --metrics-port 19192 --inject-latency worker_page=95ms &
until curl -sf http://127.0.0.1:19192/healthz >/dev/null; do sleep 1; done

# 5. List it with the Go tool and compare.
go build -o /tmp/swath ./cmd/swath
/tmp/swath list s3://noaa-normals-pds --endpoint-url http://127.0.0.1:19090 --s3-path-style --anonymous -o /tmp/go-ds
python3 bench/diffds.py /data/rec/noaa-normals-pds /tmp/go-ds       # identical: true
python3 verify.py /tmp/go-ds                                         # the swath dataset, read by DuckDB
```

- `bench/diffds.py A B` compares two datasets with DuckDB. It checks:
  - the row sets on the 13 canonical columns, in both directions;
  - the ordered row sequences, in manifest part and file-row order;
  - that both datasets are strictly ascending by key bytes;
  - the dataset's minimum and maximum key.

  It also prints part counts and sizes side by side. Two methods give the same answer (`test_dataset_readers`
  `DuckDBComparison` and `StreamingMatchesSQL` require equal reports, every count included, on columns and
  types that differ across parts and sides, null keys, empty and several parts, canonical against current,
  `--ts-ms`, and a two-million-row group of one key): `--sql` runs each check as a query over both whole
  datasets, and its `EXCEPT ALL` holds every row in memory (143 million rows exhausted 50 GiB); `--stream`
  reads each side as the SQL view reads it, cast to the two sides' common types, in sequence order (checked
  against the part index and `file_row_number`), and compares row by row in bounded memory (two
  12-million-row datasets: 0.3 GB, 87 s on the 4-vCPU dev VM; 0.8 GB with a planted difference at
  `DIFFDS_MEMORY=1500MB`). When the sequences differ it counts the
  multiset differences with `EXCEPT ALL` bucket by bucket, both sides partitioned on disk by a hash of the
  whole row under the working directory. Without either flag, inputs of more than 20 million rows together
  stream; `DIFFDS_MEMORY` bounds each streaming connection (default `4GB`) and sizes the buckets.
  Replay's S3 route renders `LastModified` in
  milliseconds; datasets listed through replay therefore agree at that precision, and `--ts-ms` compares a
  replayed listing with a direct one.
- **Java's reader on Go datasets:** not a gate since Go builds stopped writing format 1 (2026-11-05). Replay's
  sorted serving mode validates the format-1 sort stamps and refuses a SeekParquet dataset; the results of
  that check in [measurements.md](measurements.md#output-identity-with-the-java-tool) predate that and are
  historical. SeekParquet acceptance is the downstream reader's, the conformance suite's and `verify.py`'s.
- **Synthetic fixtures** are a capture sorted with `swath-replay sort-fixture --capture DIR --output DIR`. A
  result from such a fixture is synthetic and names its generator. The 1M-key fixture of
  [measurements.md](measurements.md#output-identity-with-the-java-tool) is a DuckDB capture written by
  `bench/gen_fixture_1m.py`; the replay fixture tier's synthetic captures are written with parquet-go by
  `bench/replay/fixtures` (below).
- **Replay store fixtures:** the replay store's unit tests build every fixture in the test. Its fixture
  tier (`internal/replay/store` `TestGeneratedFixtures`, `TestSortsTheAzureEvidenceCorpus`,
  `TestStartupCost`, `TestSortFixtureMemory`, and `TestRecordings` when `recordings/BUCKET/dataset/data`
  exist) runs with `SWATH_REPLAY_FIXTURES=ROOT` and skips without it. `go run ./bench/replay/fixtures
  ROOT/fixtures` (at the repository root) writes that tree: Parquet captures of the canonical 13-column schema (synthetic
  10k and 1M rows, the GCS and Azure evidence corpora from the manifests in
  `docs/replay-provider-evidence.tar.gz`), each sorted by `sortfixture` into a SeekParquet dataset except
  the Azure capture, plus the 1M capture in 1 MiB parts (`synthetic-1m/sorted-rolled`).
  `TestGeneratedFixtures` holds each sorted fixture's row count and key digest to the Java server's walk of
  the Java-written fixture of the same inputs; `bench/replay/fixtures` `TestWritesTheFixtures` holds the 10k
  and GCS fixtures to the same pins in every Go run. CI runs this tier, except `TestRecordings`, in the
  `go-fixtures` job ([swath-replay.md](swath-replay.md#continuous-integration)).
  The same variable runs the GCS evidence replay (`internal/replay/evidence`, see
  [swath-replay.md](swath-replay.md#the-gcs-evidence-replay)); it needs only the committed archive and uses
  `ROOT/fixtures/evidence-gcs/sorted` when present. The Azure evidence replay (`internal/replay/azure`
  `TestAzureEvidenceReplay`) runs on the same variable and sorts `ROOT/fixtures/evidence-azure/capture`
  itself; CI's `go-fixtures` job runs both evidence replays.
- **Policy toggles:** Java's policy layer can be switched off per mechanism with the hidden
  `--engine-toggle NAME=off`. The names are `owner_split`, `density_ewma`, `radix_bands`,
  `structure_probes`, `far_ahead`, `alphabet_pivots`, `reflect`, `confetti_feedback`, `reflect_lift`,
  `fanout_tiling`, `mass_aware_seed` and `rate_anchored_sensing`, plus `readahead=on` and
  `tail_floor=MODE`. The seed is set with `--tune seed.mode=none|shallow`.
- **Run summaries:** `bench/summaries.py PATH...` tabulates Java's `_swath_summary.json` and the Go tool's `run.json` into the same columns (the Java-to-Go
  name mapping lives there).
  Each run is one TSV row, keyed by bucket, version and configuration, with every engagement counter as a
  column.
- **Policy arms on a recording:** `bench/policy_replay.sh ARMS BUCKET LATENCY_MS PORT REPS OUT` serves one
  recording with a fixed page latency and runs the arms listed in `ARMS` (Java flags, or a Go binary and its
  `swath diag list` flags) interleaved, `REPS` times; `bench/policy_table.py OUT` prints wall, requests,
  attempts (the replay server's HTTP count), splits, empty children, overfetched keys, probes and mean active
  ranges per arm.

- **Replay load tests:** `SWATH_REPLAY_LOAD=1` runs the replay server's load tests
  (`internal/replay/server` `TestLoad*`: the request ceiling under the fault proxy, the reader-slot bound under
  256 walks, no overrun at 64 walks), a few seconds each; they serve `ROOT/fixtures/synthetic-1m/sorted-rolled`
  when `SWATH_REPLAY_FIXTURES=ROOT` is set, else a generated fixture. `bench/replayload` is the walker the
  [replay measurements](swath-replay.md#measurements) use.

## Replay server oracle

The Go `swath-replay` ([swath-replay.md](swath-replay.md)) is held to the Java one by `bench/replaydiff`: both servers on one
fixture, the same scripted matrix, token walks and seeded random requests to each, and every answer's status,
compared headers and body bytes required equal ([replay.md](replay.md#the-differential-driver);
[replay-java.md](replay-java.md) lists the documented divergences and residuals):

```bash
go build -o /tmp/replaydiff ./bench/replaydiff && ./build.sh -o swath-replay ./cmd/swath-replay
/tmp/replaydiff -java "$(command -v swath-replay)" -go ./swath-replay -fixture /data/sorted -bucket bkt \
  -report /tmp/diff.json
```

Against the providers themselves the check is a recording: the live matrix (provider cases, walks, altered and
invented tokens, the scripted matrix) is sent once through `bench/faultproxy -record` with `replaydiff
-live-record`, and `replaydiff -capture` replays the recording offline as often as needed, judging each answer by
the live comparison and its documented differences ([swath-replay.md](swath-replay.md#the-recorded-live-matrix)). A live run
is only how a recording is made. Recordings of real buckets stay local and are never committed; the tests CI
runs record fake providers in-process (`bench/replaydiff` `TestLiveMatrixRecordedReplaysOffline`,
`TestPinnedDifferencesAreDocumentedInBoth`; `bench/faultproxy` `TestRecordAnnotations`), and the provider
evidence they replay is the owned-bucket archive committed under `docs/`.

## The fake bucket

`bench/s3fake` serves a gofakes3 bucket loaded from a key list:

```bash
go run ./bench/s3fake -keys keys.tsv -bucket bench -addr 127.0.0.1:9000 &   # TSV: key, mtime (µs)
./swath list s3://bench --endpoint-url http://127.0.0.1:9000 --s3-path-style -o /tmp/ds
```

Fake-bucket numbers are synthetic:
they measure client CPU and coordination, not S3 latency.

`bench/scalefake` (package `internal/source/scalefake`) serves a lazy generated keyspace of up to billions of
keys, or a sorted key file (`-key-file`, one key per line), as S3 ListObjectsV2 and GCS objects.list, with
seek and delimiter fidelity. Every listing request waits `-latency` unless a service behavior is asked for;
each is a flag of the command and a field of `scalefake.Options` for in-process use:

| flag | `Options` | behavior |
|---|---|---|
| `-latency D` | `Latency` | every listing answer waits D |
| `-jitter D` | `Jitter` | plus a uniform draw from [0, D), the same for the same request number and seed |
| `-slow p=D,...` | `Slow` | the longest prefix matching the key a page starts at sets its latency |
| `-first-latency D` | `FirstLatency` | the first listing request waits D instead |
| `-token-latency D`, `-start-latency D` | `TokenLatency`, `StartLatency` | extra wait for requests with, or without, a continuation token |
| `-page-cap N` | `PageCap` | at most N items per page, whatever the request asks |
| `-rate N` | `Rate` | a token bucket of N requests per second (burst N/10): a request past it is throttled at once |
| `-fail503 F` | `Fail503` | a fraction F of listing requests answered 503 (S3 `SlowDown`) after the delay |

```bash
go run ./bench/scalefake -key-file keys.txt -addr 127.0.0.1:19500 -latency 50ms -fail503 0.01 -slow d/000=500ms &
./swath diag count s3://bkt --endpoint-url http://127.0.0.1:19500 --s3-path-style --anonymous --s3-region us-east-1
curl -s 127.0.0.1:19500/__scalefake/stats   # requests, pages, keys, throttled, in flight
```

**Test fixtures.** Tests build their buckets from two shared packages: `internal/source/s3/s3test` (a
gofakes3 bucket `bkt` whose bodies are the keys: `Backend` populates, `Handler` serves, `Delayed` adds
latency, `Serve` owns the server's lifecycle, `NoCredentials` hides the host's AWS credentials) and
`internal/source/gcs/gcstest` (`Strict`, the objects.list fake with opaque page tokens bound to their query,
empty and short pages and a fields selector, which the GCS provider's protocol tests run against; `Bucket`
and `Handler` serve it for run-level tests; an in-process command test in a bubble reaches a handler through
`gcs.CommandHTTPClient`). For the Azure Blob provider, `internal/source/azblob/azblobtest`
holds `Keys` (the hostile corpus for UTF-16 order, with long names and a 5,000-name filler), `Serve`
(swath-replay in-process with its S3 and Azure routes over any keys, optionally an HNS account), `PinVersion`
(for SDK oracles against the replay), `CompareUTF16` (an independent UTF-16 comparator for fakes) and `Store` (an in-memory List Blobs for the byte-order adapter and the provider's engine tests: keys in `CompareUTF16` order, inclusive `startFrom`, markers bound to their query, `maxresults`, roll-ups by Azure's rule, injected short, empty continuing and failed responses, every request recorded). For Vercel Blob,
`internal/source/vercel/verceltest` holds `Fake`, an `http.RoundTripper` that answers folded listings of a set
of blobs a test sets and changes, in reverse byte order unless told another (`Arrange`), with cursors bound to
the prefix and limit they were issued for; the live store's and the library's tests run against it, and an
in-process command test reaches it through `vercel.CommandHTTPClient`, as the command refuses `--endpoint-url`
for Vercel Blob. For HDFS, `internal/source/hdfs/hdfstest` serves a namespace through fake NameNodes over HTTP, or HTTPS,
with the paging, the order and the exceptions of Hadoop 3.4. A test
that injects faults wraps the handler; protocol oracles
and malformed-response handlers stay in their tests. `keyrangetest` (engine laws), `scalefake` (lazy large
keyspaces, key lists and service behaviors), `shapes` (bucket shapes, below) and `faulttest` (transport disturbance) keep their own purposes.

**Which fake for which job.**

| Fake | Serves | Used by | CI |
|---|---|---|---|
| gofakes3 (`s3test`, `bench/s3fake`) | a real S3 implementation: small buckets with object bodies | protocol, oracle and run-level tests; the `go-build` image smoke | the default suite: `go-race`, `go-xos`, `go-race-nightly` |
| `gcstest` | the GCS JSON API with opaque page tokens bound to their query | GCS protocol and run-level tests, the GCS arms of `TestCrashMatrix` | the default suite |
| `azblobtest` | swath-replay's Azure and S3 routes over one sorted fixture, in-process | Azure Blob provider tests, the Azure arms of `TestCrashMatrix` | the default suite |
| `azblobtest.Store` | List Blobs in UTF-16 order over a key list, with injected short, empty and failed responses | the Azure Blob byte-order adapter's tests and the provider's engine tests | the default suite |
| `scalefake` | lazy keyspaces and key files up to billions of keys, with service behaviors | the shape suite, `inventory` memory and spill-format tests, measurements | the default suite, `go-nonrace`; full scale in `go-shapes` |
| `keyfake` | a sorted production key list as ListObjectsV2 at a fixed page latency | measurements and the durable spill campaign; private, not in this repository | never |

## Fault injection

`internal/source/objhttp/faulttest` is a fault-injecting HTTP proxy for tests and benchmarks (never linked
into the binary). In front of swath-replay or a fake bucket it answers a share of the requests in a time
window, or a range of request numbers (what a test that must see its faults on a loaded host uses), with the throttle answer (503 `SlowDown` for S3, 429 `rateLimitExceeded` for GCS, 503 `ServerBusy` for Azure), delays them, or
resets their connection; a rate cap throttles requests beyond N per trailing second. Time counts from the
run's first request, and requests that arrive together with it count at its start, inside a window from 0
(`TestFirstRequestsShareTheStart`). Request n of a run gets the same faults for the same seed and plan. It records a timeline (100 ms buckets: arrivals, faults, most
requests in flight). A request counts as in flight from its arrival until the proxy releases its answer, so a
client that sends its next request on the previous answer is never seen with two; answers are forwarded
whole, not streamed, and `Plan.MaxBody` bounds what is buffered: a longer upstream body is answered `502` with
`X-Faulttest-Body-Limit` (`TestMaxBodyBoundsTheBuffer`). `bench/faultproxy` serves it:

```bash
go run ./bench/faultproxy -target http://127.0.0.1:19090 -listen 127.0.0.1:19091 \
  -window throttle:10s-25s:0.5 -window latency:0s-:0.2:300ms -timeline storm.tsv &
./swath list s3://BUCKET --endpoint-url http://127.0.0.1:19091 --s3-path-style --anonymous -o /tmp/ds
kill %1   # writes storm.tsv and prints the totals
```

## verify.py

```bash
python3 -m pip install duckdb
python3 -m unittest -v test_dataset_readers
python3 verify.py OUT [REFERENCE]
```

`verify.py` and its reader tests are a manual tier; CI and the normal Go test suite do not run the Python
tests. The full reader suite needs DuckDB and Go on `PATH` (it invokes `inventory` `TestVerifierFixtures`
to generate real Parquet datasets). Without DuckDB, only the schema-only tests run and the SQL and
verifier tests skip. The tests stay in `test_dataset_readers.py` beside `verify.py` and the shared
`dataset_schema.py`, since they cover both the verifier and `bench/diffds.py`.

`python3 /any/path/verify.py OUT [REFERENCE]` works from any working directory; its imports resolve beside
the script. It checks a Swath dataset independently of the Go code: schema dispatch, the manifest's
SeekParquet members only, its key declaration (`unique` false exactly for the versions schemas), the Swath
extension's fields and coverage, no `_SUCCESS` or `symlink.txt`, `data/` holds exactly the manifest's parts,
row counts, exact manifest bounds (`min_key_base64`/`max_key_base64`, decoded), each part's SHA-256 against
its `parts[].sha256`, and the five `seekparquet.*` footer stamps and no other `seekparquet.*` or `swath.*`
entry.
Current-object keys rise strictly; version keys may repeat within a part but parts remain strictly
key-disjoint. S3 versions retain nullable delete-marker fields; an S3 size or time is null only in an imported
dataset. S3, GCS and Azure schemas are checked
column by column in every part, extra columns aside, including types and nullability; Azure requires source kind
`azure` and UTC microsecond timestamps. GCS generations rise within each key, with `deleted_at`
in UTC microseconds and `is_latest` exactly where it is null. `TestVerifierFixtures` generates both S3 and GCS modes and Azure fixtures for the
Python tests, including mutations of missing columns, required columns and numeric/timestamp types. An optional
`REFERENCE` compares ordered whole-row sequences and multisets through `bench/diffds.py`, using
`dataset_schema.py` for the shared schema contract.

## SeekParquet conformance

The dataset is a [SeekParquet](https://github.com/varveio/seekparquet) dataset, and the replay server reads it
through the seekparquet Go module, so the format's own conformance suite is a gate. CI's `go-nonrace` job runs
`scripts/ci/seekparquet-conformance.sh` (from the repository root; under a minute, most of it installing the suite's Python
dependencies):

1. It checks out the seekparquet repository at the commit `go.mod` pins (a release's `go/vX.Y.Z` tag, today
   `go/v0.3.0`; for a pseudo-version, its revision) and runs the suite's harness, `conformance/harness/run.py`, against that module's Go adapter
   (`internal/cmd/conformance`): every target it claims must qualify, the `reader` and the four validator
   levels (`validator-structural`, `-profile`, `-full`, `-digest`), every core and generated case passing.
2. `inventory` `TestSeekParquetFixtures` (skipped unless `SWATH_SEEKPARQUET_FIXTURES` names a directory) writes
   four datasets with this build's writer and publication. S3 current objects span four parts with keys
   that roll up at several depths. S3 versions have keys repeated in groups up to 3,000 rows across pages
   and row groups (`unique` false). Filesystem keys exceed 1,024 bytes, half led by 1,100 `0xFF` bytes, with
   symlink targets as long. Vercel objects span three parts with UTC microsecond upload times and opaque ETags.
3. `scripts/ci/seekparquet_conformance.py` requires every part to declare `sha256` (so the digest level checks
   something), has the suite's reference adapter (a full pyarrow scan that checks every rule it can, page
   indexes and page bounds included) and the Go adapter's validator each validate each dataset at the `full`
   and `digest` levels, then requires the Go adapter to answer whole and
   paginated ranges, lookups, prefix reads and `/`-delimited listings over keys taken from the dataset exactly
   as the reference adapter does.

Run it locally the same way: `./scripts/ci/seekparquet-conformance.sh /tmp/spc` (Python 3 with
`venv`, network access for the checkout and the pinned wheels). Results are recorded in
[measurements.md](measurements.md#seekparquet-conformance).

## Fuzzing

```bash
go test -run XXX -fuzz FuzzParseDirents ./internal/source/localfs         # getdents record parser
go test -run XXX -fuzz FuzzParseList -fuzztime 2m ./internal/source/s3/client
go test -run XXX -fuzz FuzzParseFields -fuzztime 1m ./internal/source/s3/client
go test -run XXX -fuzz FuzzScannerMatchesOld -fuzztime 4m ./internal/source/s3/client   # scanner vs the one it replaced
go test -run XXX -fuzz FuzzPropose -fuzztime 1m ./internal/source/keyrange   # pivot policy
```

Failing inputs land in `testdata/fuzz/` and run as regular tests from then on. CI never fuzzes: the default suite (`go-race`,
`go-xos`, `go-race-nightly`) runs each target's seeds and `testdata/fuzz/` inputs as ordinary tests. A fuzzing session is a manual tier.

### Replay server targets

Each target seeds from the goldens and fixtures of its package, runs its seeds in a plain `go test`, and
states a property that holds for every input. `-fuzz` takes one target per run (a regular expression that
matches one name, from the repository root):

```bash
nice go test ./internal/replay/s3 -run XXX -fuzz '^FuzzToken$' -fuzztime 2m
```

| Target | Property |
|---|---|
| `s3` `FuzzToken` | `DecodeToken` never panics and answers a non-token with the one 400 `InvalidArgument`; an accepted string is the only spelling of its boundary; a boundary round-trips; a token with a character replaced, a decoded byte changed or padding added is refused (CRC-32 catches every error burst of 32 bits or fewer); one with one or four characters dropped or one appended is refused or is the only spelling of another boundary (the seed `four-dropped-is-a-token` is such a pair) |
| `s3` `FuzzParseRequest` | `ParseRequest` never panics; every refusal is a 400 `InvalidArgument`; an accepted request has a page of 0 to 1,000, UTF-8 bounds with no NUL where one is refused, and a token that decodes |
| `s3` `FuzzListingText` | any key, prefix and delimiter render to a listing `encoding/xml` parses; with `encoding-type=url` each echoed value decodes back to its bytes by S3's table (`+` a space); without it each reads back as the key's text with malformed UTF-8 replaced, wherever that text is representable in XML 1.0 (no CR, which the parser folds, and no control character, which S3 writes as a character reference) |
| `s3` `FuzzErrorText` | an error document carrying any value parses and reads back as the value, under the same representability |
| `s3` `FuzzRowFastPathMatchesUnits` | `TestRowFastPathMatchesUnits` for any key and text values, chunk size and cap: the same bytes, refusal, chunks and percent-encoding counts |
| `output` `FuzzEscaped`, `FuzzPercentEncoded` | `XMLEntity`'s escaping and the percent encoder write the same bytes at every chunk edge as the byte-by-byte definition; the percent encoding decodes back to the input |
| `gcs` `FuzzToken`, `FuzzTokenScope` | `decodeToken` never panics and refuses with `errToken`; an accepted token re-encodes to one that decodes alike; a round trip keeps the progress byte; another binding, or any altered character of the binding, is refused; a token is accepted exactly under the scope and fixture it was issued for |
| `gcs` `FuzzParse` | never panics; every refusal is a `*Failure`; an accepted request has a page of 1 to 1,000 and UTF-8 key parameters of at most 1,024 bytes |
| `azure` `FuzzMarker`, `FuzzMarkerScope` | the same properties for `az1.` markers, with the scope's fields (prefix, delimiter, `startFrom`, fixture identity, service version) each binding |
| `azure` `FuzzParse` | never panics; every refusal is an `*Error` with a status and code; accepted values are within the bounds |
| `azure` `FuzzCompareIsUTF16Order` | `Compare` is the comparison of UTF-16 code units for any two valid UTF-8 names, and a total order on any bytes |
| `azure` `FuzzListingOrder` | a walk over any valid names (flat or delimited, any prefix, `startFrom` and page size, native or row rollup) equals the brute-force UTF-16 listing |
| `azure` `FuzzListingXML` | a listing of any name and echoed values parses with `encoding/xml` and reads back as the input, a name sent `Encoded="true"` after percent-decoding; a name the route refuses is a `FixtureIncompatible` error |
## Durable spill campaign (opt-in)

The durable spill's crash tests above run on a 30,000-key fake bucket. The campaign repeats their schedule on
a real S3-compatible backend and on production key lists, through the real binary (`command`
`durable_campaign_test.go`). For each fixture a reference run is listed first, and then a cold run with a
slow frontier: a page below the key at 10 % of the list waits 200 ms more, so the ranges ahead of it spill
and seal certificates. Each arm then kills a run with `SWATH_TEST_KILL_AT` at one of the following,
or with SIGKILL once a given share of the keys has been served:

- a durable file's capture frames, its seal, the ledger append, the ledger sync, and the first unlink;
- after the second part record;
- mid recovery replay (killed at the third ledger sync, then the resume killed at its second replayed
  frame);
- unsynced state lost, either unrecorded durable files cut short after a kill at a seal, or the ledger's
  last append torn after a kill at its sync;
- 40 % and 70 % of the keys served;
- 50 % of the keys served, then resumed with `--seed-from` the reference dataset (the `seed-from` arm). The
  prior must engage, and it must leave the reuse and request checks holding as without it.

The arm then resumes. Each schedule runs with `--part-interval=0` and again with a 1 s interval. A kill counts
only as the fault that was asked for: a hook kill must leave its marker on stderr, and a key-count kill must
be the harness's. A run that the 20-minute watchdog ends fails (`TestCampaignRunnerFaults`). Every arm asserts
the following:

- The dataset is byte-identical to the reference (row-identical, every column, with the interval on).
- Rows reconcile: retained plus listed rows equal the dataset, and the objects emitted, less the filtered
  rows, plus the replayed rows, equal the rows listed.
- No certificate is rejected.
- No data request of any resume starts in `[max(cs, K), ce)` of a certificate that is live in the ledger's
  durable prefix when that resume starts. Every resume is checked: the killed first resume of the mid-replay
  arm, and each try and the final resume of the suspect-composition arm. A resume that made requests must
  have logged some.
- The reuse arms are the unlink, mid-replay, 40 %, 70 % and seed-from kills, all of which fall after seals. Each needs
  certificates above K, and the resume must accept and replay some. The kills before the first seal are not
  asked to reuse.

One more arm, `suspect-composition`, runs at a 3 s interval. This is §6's "time cuts on" row: the composition is
forced, and the reproduction is checked byte for byte.

1. A run with serialized seals is killed at its sixth ledger sync, so five certificates are durable. Its parts
   are 64 MiB, so the interval closes them.
2. Copies of that output are resumed, without the slow frontier, and killed at the n-th journal append,
   after the part's claim and before its record. At 1 s, or behind the frontier, MinIO's time-closed parts
   held one certificate or one gap, never both. This repeats until the claimed part holds rows from two
   certificates' intervals and rows listed live between them.
3. The next resume must take those rows from replay. It rejects no certificate, accepts every certificate live
   above K (the part's among them), and replays at least the part's certificate rows. With reuse off, the arm
   fails.
4. That resume must also reproduce the claimed file at its ordinal byte for byte. This is the suspect-part
   invariant, claimed-file reproduction. Identity with the cold run's parts is the interval-0 arms' assertion,
   whose parts are cut alike.

The reference must list exactly the key file the fixture serves (`SWATH_CAMPAIGN_KEYS`, required), which is an
oracle independent of Swath. Both tiers skip without their endpoint, so CI never runs them. The retained
results ([measurements.md](measurements.md#durable-spill)) reproduce with:

```bash
# MinIO in Docker, 250,000 keys (up, the test, then down, also on failure)
head -n 250000 noaa-nbm-grib2-pds.keys > nbm250k.keys
RESULTS=durable-minio.tsv bench/minio.sh campaign nbm250k.keys

# three production lists, each list's first 2,000,000 keys behind the private key-list fake (keyfake) at 5 ms
KEYFAKE=/path/to/keyfake MAX_KEYS=2000000 SLICE_DIR=/dev/shm RESULTS=durable-corpus.tsv \
  bench/durable_corpus.sh real-changesets.keys noaa-nbm-grib2-pds.keys argoverse-6M.keys
```

**What covers the contract's test matrix.** The durable spill contract's §6 rows, and the tier that runs each
one. "Campaign" is this tier; the in-process tests run on the 30,000-key fake and in `order` unit harnesses.

| §6 row | Covered by |
|---|---|
| kill matrix (§3.4-5, §3.8, after a part record, mid recovery replay) | campaign (all four fixtures); `inventory` `TestDurableKillMatrix` (1st and 4th occurrences); `command` `TestSIGKILLDurableSpill` (its recovery arms start from an unpublished prefix, K at ⊥, so they do not exercise recovery with K advanced; the campaign's recovery arms do) |
| ledger damage (flipped byte, foreign header) | `order` `TestDurableLedgerPrefix` |
| Sol 1 (reordered persistence, crash again in recovery) | `order` `TestDurableLedgerPrefix` (reordered); `inventory` `TestDurableRepeatedRecovery` (two snapshots built by barriers: the request after the bucket's first page, and its retries, held until a ledger sync holds eight seal records, then either killed there, every certificate above K, or the ledger frozen, the hold released and the run killed at the first recorded part whose K covers a kept certificate, lies inside another and leaves three or more uncovered (a K past every such point fails the test at once); each damaged snapshot is checked for those certificates, resumed uninterrupted on a copy to the uninterrupted dataset, and must replay three captured frames or more, so a first interruption before the second frame leaves two for the second; the lost retirement append and the mid-replay pair run from both) |
| Sol 2 (shutdown order) | `inventory` `TestDurableShutdownOrder` |
| Sol 3 (ledger failure, eviction, credit) | `order` `TestDurableLedgerFailureEvicts` (the frontier held until the append is torn; range 30 held until the flusher unlinks with the eviction count above zero, so a drained certificate has been evicted; it asserts the eviction); `inventory` `TestDurableLedgerTornWrite` |
| replaced output | `order` `TestDurableReplacedOutput`, `TestDurableReplacedMidCycle` |
| credit path | `order` `TestDurableCreditWithoutOrderLock` |
| new ancestors lost | `inventory` `TestDurableNewAncestorsLost` |
| lock order | `order` `ledgerOrder` hook, in `TestDurableCertifiesExactRows`, `TestDurableCreditWithoutOrderLock`, `TestDurableLedgerFailureEvicts` |
| seal errors | `order` `TestDurableSealErrorStopsRun` |
| slots full | `order` `TestDurableSlotsFull` |
| history race | `order` `TestDurableHistoryRace` |
| retire defer | `order` `TestDurableRetireDefer` |
| repeated recovery | `inventory` `TestDurableRepeatedRecovery` (each recovery step, on its own copy); not at every cleanup step twice |
| history across attempts | `order` `TestDurableHistoryAcrossAttempts`, `TestDurableRecoveryHistory`, `TestDurableReducedCap` |
| reuse (kill at 40 %, skewed fixture) | campaign: kills at 40 % and 70 %, slow frontier, request log; `keyrange` `TestReuseTilesAroundSpans` |
| pre-capture | `order` `TestDurableZeroRowCertificate`, `TestDurableReplayAboveK` |
| abandon | `order` `TestDurableAbandonThenSpill` |
| fence vs chunks | `order` `TestDurableCertifiesExactRows` (pages of 1, 999, 1,025, 3,000) |
| filtered | `order` `TestDurableZeroRowCertificate`; a long wholly filtered range: not covered |
| unsafe K, then crash again | `keyrange` `TestFencesHoldTheContract` (unsafe resume keys, no crash); crash again after an unsafe K: not covered |
| corruption | `order` `TestDurableCorruption`, `TestDurableFrameClaims` |
| foreign | `order` `TestDurableCorruption` (another run's file renamed into a recorded ID) |
| compression | `inventory` `TestDurableCompressionFlip` |
| versions | `inventory` `TestDurableVersions` |
| repeated keys (`--all-versions`) | `inventory` `TestVersionsDurableSpill` (hot keys, a page boundary inside a group; killed at a seal, a ledger append, an unlink, a part claim with K inside a live certificate (required: a kill that leaves K outside every certificate, 5 of 160 under `-race`, is repeated on a fresh output up to six times, then fails), and mid recovery replay; byte-identical, no fresh request or continuation inside a live certificate; the frontier held by a gate the run's own events release, not by time); `source/keyrange` `TestGroupsFencesAtCompleteKeys` (fences only at complete keys) |
| exclusion | `inventory` `TestDurableOverwrite`; a second process: the output lock's tests, not durable-specific |
| changed source | `inventory` `TestDurableChangedSource` |
| a prior (`--seed-from`) on a resume with certificates (not a §6 row; the contract's priors rule) | `keyrange` `TestReuseTilesAroundSpans` (its prior arm); campaign `seed-from` |
| time cuts on (suspect part over two replay files and a gap) | campaign `suspect-composition` (3 s interval) |
| reduced cap, ENOSPC | `order` `TestDurableReducedCap`; `inventory` `TestDurableSealENOSPC`; ENOSPC on a captured frame: not covered |
| eviction | `order` `TestDurableEviction`, `TestDurableLedgerFailureEvicts` |

On the campaign's fixtures, unsynced loss is emulated in two ways only: unrecorded files are cut short after a
kill at a seal, and the ledger's last append is torn after a kill at its sync.

`SWATH_CAMPAIGN_RESULTS` (which both wrappers set) collects one line per arm. The retained results are
in [measurements.md](measurements.md#durable-spill).

## Shape suite

`internal/shapes` generates 21 bucket shapes, each hard for the range engine in one way: the reference (200
equal folders), a long shared prefix with a counter, an unpadded counter, flat hex, hashes under 16 folders, a
Zipf folder distribution with 90 % in one folder, a folder per key, multi-byte names, 1,024-byte keys,
siblings that sort around `/`, a 50-level chain, a date layout whose newest day holds 99 %, a sparse top over
one dense folder, folder-marker objects, trailing-byte variants, `%` in every key, three tiny buckets (100,
1,000 and 10,000 keys), a top level of 200,000 folders, and a density cliff. `Shape.Keys(n)` is deterministic
(the same keys on every machine for the same shape and scale), sorted and unique; nothing is read from disk.
`shaperun.Run` (`internal/shapes/shaperun`) lists a shape through `scalefake` in process, with the command's
engine defaults and any of its flags, and returns the report's numbers: wall over ideal (`(pages/workers + 7 + seed round trips) x RTT`),
requests and HTTP attempts per 1,000 keys, `split.max_depth`, the mean of active ranges, splits, empty
children, throttles, and for a dataset arm whether its keys are the shape's.

**Default tier.** `TestShapes` lists every shape at about 200,000 keys behind a 5 ms fake to Parquet at 16
and at 5 workers: both datasets are exactly the shape's keys and their parts are byte-identical. The 16-worker
run is held to bounds an order of magnitude from what it measures, so a tenfold regression fails and no
change short of that does (the measured values are beside each bound in the test): at most 10 requests per
1,000 keys (measured 1.1 to 2.0), `split.max_depth` at most 3·(6·log2(pages)+16) (at most 34 against 55 to
61), and at least half the workers' ranges active at once (`peak_active` 14 to 17 of 16; shapes of 100 pages or
more). The mean of ranges active is logged, not gated: one request a busy runner holds for seconds leaves a lone
range active through a 0.3 s listing (Windows CI, mean 1.6), whatever the engine decided. The tiny shapes are held to 50 requests per page plus 50 instead. It takes about 15 s on the ubuntu runner (40 s
on a busy 4-core box); under `-race` it skips (ten times slower, and the code it drives is race-tested by its
own packages), so CI runs it in the `go-nonrace` job; under the race shards the package's other tests run in
`rest`:

```bash
go test -count=1 -run 'TestShapes$' -v ./internal/shapes
```

**Nightly tier.** `bench/shapes` runs the arm table in `bench/shapes/arms.go` at full scale (about 2M keys
per shape, 88 arms): every shape at 50 ms and 64 workers; a latency ladder (10 and 200 ms); 256 workers;
pages capped at 100; at 10, 50 and 200 ms on the reference shape: jitter, 1 % and 5 % throttling (with and
without the limiter), a 300 request/s cap, a slow prefix over half the keys and over one folder, slow
continuations, slow seeks and a slow first page; `--slow-split` arms; and Parquet arms. Every arm checks its
output key for key against the shape, in order: a Parquet arm reads its dataset back, every other arm writes
its rows as an ordered TSV stream compared in memory as it arrives (`shaperun.Run`), so an overlap between
ranges cannot hide behind an equal gap. It writes one JSON summary (the workflow's `go-shapes-summary`
artifact, `schema_version` 1) and compares it with `bench/baselines/shapes.json`:

```bash
go run ./bench/shapes -out shapes.json -baseline bench/baselines/shapes.json   # the nightly
go run ./bench/shapes -list                                                    # the arms
go run ./bench/shapes -run 'throttle|pq\.' -scale 200000 -out /tmp/s.json      # a subset, smaller
```

Only a wrong listing (rows that are not the shape's, an arm that fails or runs past `-arm-timeout`) fails
the job. A number (wall over ideal, requests or attempts per 1,000 keys, depth, mean active) that moved by
more than 20 % against the baseline, and by more than a small absolute floor, is annotated on the run and
tabled in its summary; so is a baseline that is missing, unreadable, of another schema version or scale, or
a summary that could not be written. None of these fails the job. Once the baselines have held steady for
about two weeks of nightlies, the comparison switches to failing the job.

**Baseline policy.** The baseline is the summary of a nightly run on GitHub's ubuntu runner (walls on another
machine are not comparable): download the `go-shapes-summary` artifact and commit it as
`bench/baselines/shapes.json`. A pull request that is meant to move a number updates the baseline in the same
pull request, from a run of its branch (`gh workflow run nightly.yml --ref BRANCH -f jobs=go-shapes`), and says
which numbers moved and why. A change that moves a number unintentionally is a regression to fix, not a
baseline to update.

## Reader benchmarks

`internal/readbudget` checks exact HTTP request and metadata-request counts for
cold reader operations over the S3, GCS and Azure fakes, before and after the
`objfile/spsource` adapter. Both geometries require the expected-count names to match the operation
names exactly before measuring; unused expectations and missing counts fail the test
(`TestCheckOperationNames` checks both refusals without listeners). Requests are recorded on arrival, before serving any
response bytes. `TestAdmissionRounds` separately checks concurrent admission:
channel barriers hold all four footer reads, then all eight first/last key-page
reads, until the entire phase has arrived. The stack without the adapter also
has a four-request metadata phase. Neither counts nor concurrency assertions use
elapsed time or timestamp overlap; a deadline fails a stalled barrier. Browse lists a page as
`reader/view` does, a SeekParquet `List` of one entry more than the page with the size/time
projection, then counts its prefixes with `PlanRows` and `Plan.Count` (counts on) and sums them
with `FoldRows` under a 4 MiB value budget (and the large fixture's 64 KiB case), with counts on
and off. Point lookup uses `Rows`; the one-part scan uses `Dataset.Scan`; prefix and whole counts
resolve the selection with `Plan`, then count its span with `PlanRows` and `Plan.Count`; prefix
sums fold that span with `FoldRows`. The same tables pin `reader/view`'s `Inventory` through its
own entry points and settings: the browsed tenant's first page (one entry for Self and one beyond
the page), the same page with `OmitValues`, the page after it from that page's token, and
`Summarize` of the tenant, of the first page's folders and of every key (locating the targets,
reading their own entries, then one fold with `CheckKeys` and `GOMAXPROCS` workers; the counts were
the same with one, two and six).
`CheckSchema` remains in the thin reader.
SeekParquet owns the generic scan, listing and fold behavior tests.
`TestCallerBulkCacheBypass` in `internal/readbudget` marks bulk reader calls with
objfile's bypass context and checks that they neither use nor fill the byte
cache, while a point lookup through the same stack fills it and a second lookup
reuses it. `TestBrowseCacheRevisit` checks cache reuse for browse counts and sums
with an unlimited value budget and requires every prefix's count and sum to be exact.
The reader chooses no cache policy; the caller marks bulk reads.

The thin reader's tests cover metadata parsing, schema checks, concrete decoders,
examples and the absence of cloud SDK dependencies (`TestNoCloudSDK`). Main-module
`inventory` tests check rows from production writers against the registered schemas
and concrete decoders. Generic execution tests and benchmarks live in
[SeekParquet](https://github.com/varveio/seekparquet/tree/go/v0.3.0/go), including
parallel scan scheduling and folds.
The former reader wrapper benchmarks were removed with those unreleased APIs;
their dated results remain in
[measurements.md](measurements.md#reader-scan-and-stream-baseline-2026-11-10).

## Measurements

The measurements, their configurations and the commands that reproduce them are in
[measurements.md](measurements.md); scripts are in `../bench/`.

### Tree-source regression checks

The tree core checks exact global order and child placement (`TestWalkerGlobalOrder`), held directories
and candidate lookups (`TestOrderedHeldAndCandidates`), and bounded empty-page token cycles
(`TestOrderedEmptyTokenCycle`). `TestWithin` and `TestWithinIgnoresFlatScope` hold directory-local ranges
to their explicit scopes. localfs tests rejected-row descriptor ownership
(`TestRejectedDirectoryRowsDoNotKeepDescriptor`). Azure checks HNS listing, scoped roots, retries,
pruning, optional columns and reports; CLI integration checks dataset keys and totals, unreadable roots,
trace refusal and safe include narrowing. These builder tests do not alter the acceptance suite.
