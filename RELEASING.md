# Releasing Swath

This is the maintainer playbook for cutting a Swath release. It covers the versioning
scheme and the per-release steps. The heavy lifting is automated by
[`.github/workflows/release.yml`](.github/workflows/release.yml); this document is the
human side of it.

A release ships the Go implementation (the module at the repository root): the `swath` lister, the `swath-replay`
server and `swath-s3check`, the S3 listing contract checker. The repository is one Go module, `github.com/varveio/swath`: the packages a program imports
on their own, `github.com/varveio/swath/reader` and `github.com/varveio/swath/objfile`, are part of
it and carry the release's version. The Java
implementation's last release was v0.3.2; it is no longer on `main` and is preserved at the tag
`java-final`.

## Versioning

- **Semantic Versioning: `X.Y.Z`, or `X.Y.Z-rc.N` for a pre-release.** No other
  pre-release identifiers (`-alpha`, `-beta.2`) and no build metadata (`+build`) — the
  release workflow rejects them. `-rc.N` is the only pre-release form the pipeline
  implements publish semantics for.
- **The tag is the one source of truth.** The workflow reads the version from the `vX.Y.Z`
  tag and stamps it into every binary (`build.sh` links `$SWATH_VERSION` into
  `internal/buildinfo`), so `swath --version`, the run report's `build.version`, the
  Parquet footer's `created_by`, the image tags and the image labels
  all carry it. There is no version file to bump. A build from a source checkout reports
  `devel`.
- **One module, one tag.** `reader/` and `objfile/` are packages of the root module, so `v0.5.0`
  versions them too: a program requires `github.com/varveio/swath v0.5.0` and imports
  `github.com/varveio/swath/reader`. It builds only the packages it imports; the reader's tests
  check that those link no cloud SDK and no other package of the module (`TestNoCloudSDK`). The
  module is at version 0: no API promise yet. In 0.4.0 and `v0.5.0-rc.1` the two were nested modules
  with tags of their own (`reader/v0.4.0`, `objfile/v0.5.0-rc.1`, ...); those tags stay, and a
  program that requires one of them drops that requirement when it moves to a later release
  (`go get github.com/varveio/swath@vX.Y.Z github.com/varveio/swath/reader@none`), or Go reports an
  ambiguous import. The release
  refuses a nested module under the root's path, `github.com/varveio/swath/...`, which the tag
  would not version. The acceptance suite's module (`acceptance/`, `varve.io/swath-acceptance`) is
  outside that path: a test-only module that the product does not import
  (`scripts/ci/verify-release-source.sh`).
- **The binaries are checked against it.** The build job fails unless each linux/amd64
  binary prints exactly `swath X.Y.Z (<commit>)`, `swath-replay X.Y.Z (<commit>)` or
  `swath-s3check X.Y.Z (<commit>)`, and the publish job checks the same of each pushed image digest.
  It also requires `vX.Y.Z` in every target binary's Go main-module build info and in the SBOM's
  `github.com/varveio/swath` packages, so scanners can match the shipped bytes to the release.

## What the pipeline produces

For each final or candidate tag, once the environment is approved:

- two flat, versionless archives per target (aligned with `varve`): `swath_OS_ARCH` holds `swath`
  alone, and `swath-tools_OS_ARCH` holds `swath-s3check` and `swath-replay`. Each extracts its
  command(s) alongside `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES` directly at the archive root.
  The targets are `linux_amd64`, `linux_arm64`, `darwin_amd64`, `darwin_arm64`, `windows_amd64` and
  `windows_arm64`; archives are `.tar.gz`, or `.zip` with `.exe` binaries on Windows. (Releases
  `0.5.0` and earlier shipped versioned `swath-X.Y.Z-OS-ARCH` directories; those published tags are
  never rewritten.) The binaries
  are static (`CGO_ENABLED=0`, `-trimpath`), built once by `scripts/ci/release-assets.sh build`.
  `scripts/ci/release-layout.sh` owns the archive-to-command table shared by staging and `notices.sh`,
  which writes one notices file per set: every linked module's license and the Go distribution's.
  The darwin binaries are signed with Varve's Developer ID certificate, hardened runtime on, and
  notarized by Apple, and the windows binaries are Authenticode-signed with the certificate of
  Varve's Azure Artifact Signing profile and timestamped, before they are packed (the `codesign`
  job, `release-assets.sh codesign-darwin` and `codesign-windows`), so the archives and everything
  below cover the signed bytes. The linux binaries are packed as built. With the repository variable
  `CODESIGN_DARWIN_ENABLED` set to `false` the darwin binaries are packed as built too, with a
  warning on the run: for a release that cannot wait for Apple's notary service, whose answer has
  no deadline. `CODESIGN_WINDOWS_ENABLED` set to `false` does the same for the windows binaries,
  for a release that cannot reach Artifact Signing; with both `false` the `codesign` job is skipped.
  Say so in that release's notes, and unset the variable afterwards;
- `swath.spdx.json`, one release-wide SPDX SBOM of the modules linked into every shipped binary.
  Both archive sets share a module version and release; keeping the union preserves the check for exactly
  one main-module record per binary, using only Syft's Go catalogers. It is attested
  to every archive of both sets;
- `SHA256SUMS` over all of them, and a keyless (cosign) signature bundle per asset;
- multi-arch (`linux/amd64`, `linux/arm64`) images `ghcr.io/varveio/swath` (the lister, on
  distroless static, for its CA certificates), `ghcr.io/varveio/swath-replay` (on
  `scratch`) and `ghcr.io/varveio/swath-import` (the lister with the DuckDB command line and extensions
  `swath import` runs, on distroless cc, for the C and C++ libraries `duckdb` links), all from the
  `Dockerfile`, signed and attested. They carry the archived linux
  binaries byte for byte, and the archives' three legal files in `/licenses/`: the publish job
  replaces the Dockerfile's build stage with the binaries and notices unpacked from the
  verified archives (`release-assets.sh image-context`): `swath` and its notices from the `swath` set,
  `swath-replay` and the tools notices from `swath-tools`. The import image's DuckDB is downloaded by
  its build, against [pinned checksums](#raising-duckdb). `swath-s3check` has no image: it runs
  from an archive against a scratch bucket, by hand or on a CI runner (`s3check-local.yml`), and its journal, the record of what it wrote, must outlive the run
  until its cleanup succeeds, which a container's filesystem does not unless a directory is mounted.
  The static binary in the archive needs only the host's CA certificates and a writable working
  directory, and an image would add a push, a smoke, a signature and attestations to the
  publish job for a tool that needs none;
- build provenance for the archives, `SHA256SUMS` and the three images, and an SBOM attestation
  for the archives;
- a GitHub release led by the repository-owned human summary, followed by generated notes
  from the merged pull requests.

## Container tags

- After the owner publishes a **final**, the owner tags the verified digests of
  `ghcr.io/varveio/swath`, `ghcr.io/varveio/swath-replay` and `ghcr.io/varveio/swath-import` with `:X.Y.Z`.
  GitHub Latest also gets `:X.Y`, `:latest` and, from major version 1 on, `:X`. The commands are in
  [Cutting a release](#cutting-a-release).
- For a **candidate**, the workflow applies only `:X.Y.Z-rc.N` to each image before it
  publishes the GitHub pre-release. To pin an image, use its digest from the release
  body, for example `ghcr.io/varveio/swath@sha256:…`.
- Main pushes and manual runs of CI build and smoke the images locally
  ([CI architecture](docs/ops/dev/CI.md#registry-and-artifacts)). The Release workflow runs on `v*` tag pushes.
- GHCR creates a newly published package as private. After the first
  `ghcr.io/varveio/swath-replay` or `ghcr.io/varveio/swath-import` publish, set that package's visibility
  to **public** and connect it to this repository before advertising or cutting its first release. Confirm all
  three packages are anonymously pullable as part of the release checklist.

## What gates a release

The `source` job first rejects tag deletions and tags outside `vX.Y.Z` and `vX.Y.Z-rc.N`.
It verifies that the root tag names the event's commit and that the commit is an
ancestor of main, and that the commit's `go.mod` is what an outside project resolves: it carries no
`replace`, and the repository holds no nested module under the root's path, so the tag versions
every package main CI validated. It then independently requires a successful
**`go-full-gate`** from that exact commit's `ci.yml` main push run. This gate certifies the Go module,
race shards, non-race checks, platforms, cross-builds, images and replay fixtures. Being on main or
having a green PR is insufficient. The verifier selects the newest run and its current attempt;
it rejects skipped/failed gates and does not accept a PR or manual dispatch in place of main.

Only a SHA that was the head of a main push can qualify. An intermediate commit in a multi-commit
push, or a PR branch commit merely reachable through a merge, has no qualifying push run: release
the validated pushed main head instead. If its main CI is pending, release waits up to ten minutes. If the gate is failed, missing after that
wait, or predates this qualification mechanism, release stops before building/publishing. For an existing qualifying main run, fix or rerun its failed checks, then rerun release. A commit
without a qualifying push run must be replaced by a validated pushed main head. A successful later commit does
not qualify an earlier tag. The release token needs read-only Actions access to verify this result.

With full validation established, release does not repeat that whole platform matrix. It checks
what guards the bytes it ships, on the tag SHA, from a cold cache:

- `go-tests`: the race tests of the module in the shards of
  `scripts/ci/go-race-shards.sh`, one leg per shard and every leg on linux/amd64; one leg per
  package the shards split, `internal/inventory` and `internal/command`, that runs all the
  package's tests in one process under the race detector, so a test that leaks state (a global, a
  goroutine, a file) into a test the table puts in another shard fails at the tag; and one more
  leg, `vet`: the module built as an outside project builds it (`go build ./...` and
  `go mod tidy -diff`), `go vet`, and the shard table's check that every test of the module runs
  in exactly one shard. A failed or
  cancelled leg stops the release before `publish`;
- `build`: the static builds for all six targets and their `--version` stamp, and the
  license gate: `notices.sh` fails on a linked module whose license go-licenses does not
  recognize or that is not on its allow-list (SPDX identifiers), or when
  the targets link different modules
  ([license gate](docs/internals/testing.md#license-gate));
- `publish`, before any tag exists: the three images' `--version` against the pushed digests,
  the image smoke (`scripts/ci/smoke-container.sh`: an anonymous listing of a
  small public S3 prefix over HTTPS into a dataset, read back with DuckDB by the manifest's
  part list, then resumed as a no-op), the replay image serving that dataset, and the import image
  loading its DuckDB extensions and importing the repository's S3 Metadata table with them
  (`scripts/ci/smoke-import-image.sh`). The runner is amd64: the arm64 import image runs in CI only.

The whole-package legs come from the shard table (`go-race-shards.sh --whole-matrix`), so a
package the table splits later is raced whole at the tag without an edit here. Nightly's
`go-race-nightly`, the unsharded `go test -race ./...` on amd64, stays the daily backstop on
`main`; the release does not wait for it.

`ci.yml` `go-build` runs the same image smoke offline on every main/dispatch run and on
packaging/dependency/full PRs. Ordinary code PRs retain native cross-builds and the license gate;
the main qualification ensures their packaged images are validated before release.

## Release candidates

A `vX.Y.Z-rc.N` tag builds and signs the assets, smokes the images by digest and verifies
the assets downloaded from the GitHub draft. The workflow then fetches the tag again,
checks that it still names the built commit, applies the candidate's exact image tags
and publishes the draft as a **pre-release**. GitHub Latest, rolling image tags and
Homebrew stay on the published final.

Use one whenever the publish path itself has changed, and for the first release from this
pipeline. Its purpose is that a failure costs an `rc` number instead of a version number:
tags are immutable, so a `vX.Y.Z` that dies half-way leaves a partial release and a version
you cannot cleanly reuse.

**An RC is not promoted.** Its binaries report `X.Y.Z-rc.N`, so shipping those bytes as
`X.Y.Z` would contradict the tag. The final tag is a fresh build. What the rehearsal proves
is the *pipeline*: credentials, signing identity, attestation subjects, the image smoke
against a real bucket, and whether the verification commands below actually work.

### Release candidate checklist

The steps for `v0.6.0-rc.1`; for another candidate, substitute its version.

1. Merge the release-notes pull request first: `docs/ops/dev/RELEASE_NOTES.md` titled
   `# swath 0.6.0-rc.1`. Wait for `ci.yml` on `main` to be green at that commit, macOS legs
   included.
2. Before the first publish, check the repository settings the `publish` job reads: the
   `PUBLIC_RELEASE_ENABLED` variable is `true`, `SWATH_SMOKE_BUCKET` is unset (the image
   smoke's default public prefix) or names a prefix it can list anonymously, and the
   `public-release` environment has its reviewers and the ten secrets the `codesign` job reads.
   Five are Apple's: `APPLE_DEVELOPER_ID_P12` (the Developer ID Application certificate and its key,
   base64), `APPLE_DEVELOPER_ID_P12_PASSWORD`, and the App Store Connect key that notarizes,
   `APPLE_NOTARY_KEY` (the `.p8`, base64), `APPLE_NOTARY_KEY_ID` and `APPLE_NOTARY_ISSUER`. Five are
   Azure's: `AZURE_TENANT_ID` and `AZURE_CLIENT_ID`, the Entra application whose federated credential
   names this repository's `public-release` environment and which holds the Artifact Signing
   Certificate Profile Signer role on the profile, and `AZURE_SIGNING_ENDPOINT` (the account's
   `https://….codesigning.azure.net/` endpoint), `AZURE_SIGNING_ACCOUNT` and `AZURE_SIGNING_PROFILE`.
   The job signs in to Azure with its own OIDC token, so no Azure secret is a credential.
3. On a clean checkout of `main` at that commit, run `just release 0.6.0-rc.1`, then
   `git push origin v0.6.0-rc.1`.
4. Approve the `public-release` environment when the `Release` run waits on it: once for
   `codesign`, unless `CODESIGN_DARWIN_ENABLED` and `CODESIGN_WINDOWS_ENABLED` are both `false`,
   and once for `publish`.
5. Wait for the run to finish and check that GitHub lists the candidate as a pre-release.
   Check that the SBOM lists the Go modules, not Java artifacts: the names include `stdlib`
   and module paths such as `github.com/aws/aws-sdk-go-v2/service/s3`, and no Maven
   coordinates.
   ```sh
   gh release download v0.6.0-rc.1 --repo varveio/swath --dir rc
   jq -r '.packages[].name' rc/swath.spdx.json | sort -u
   ```
6. Check every archive of both sets for its exact commands, flat layout, executable modes and set-specific
   `THIRD_PARTY_NOTICES` beside the binaries. After an archive-layout change, rehearse with a new
   candidate before the final release; for example, inspect the tools archive with
   `tar -tzf rc/swath-tools_linux_amd64.tar.gz`.
   Check the single SPDX file for every binary, checksums and signature bundles for both sets, and
   build provenance and SBOM attestations for every archive. Confirm the images use the verified
   archives' linux bytes and corresponding notices, pass the digest smokes, and publish only candidate
   tags. Run every command under
   [Verifying a release](#verifying-a-release) with the archive
   `swath_linux_amd64.tar.gz` and the assignments under **Release build** in the run's summary. The pinned v0.4.0
   acceptance baseline uses its original combined archives; candidate acceptance uses CI's built binaries.
7. Set a package this candidate published for the first time public and connect it to this
   repository ([Container tags](#container-tags)), then confirm the three images pull
   anonymously and name the tag:
   `docker --config "$(mktemp -d)" run --pull=always --rm ghcr.io/varveio/swath:0.6.0-rc.1 --version` (no saved
   login, no local copy) and the same for `ghcr.io/varveio/swath-replay` and `ghcr.io/varveio/swath-import` at the
   candidate's version. The import image is published from the first candidate after 0.6.0 on.

If a step fails, fix it through a pull request and cut `v0.6.0-rc.2`, retitling the notes;
do not repair the published candidate by hand.

## Cutting a release

1. Draft the human summary in
   [`docs/ops/dev/RELEASE_NOTES.md`](docs/ops/dev/RELEASE_NOTES.md): replace the version
   in its title, fill all three sections, and commit it through a pull request. Lead with
   what users will notice, then the evidence for the release and its honest limits. The
   release recipes and workflow reject an untouched or incomplete template. In the same
   pull request, rename `## Unreleased` in [`CHANGELOG.md`](CHANGELOG.md) to the version,
   as `## X.Y.Z`, and start an empty `## Unreleased` above it.
2. Make sure `main` is green and you are on a clean checkout of `main` at the commit you
   want to release, with that commit already on `origin/main`.
3. Tag the release and push the tag, which starts the release pipeline:
   ```sh
   just release 0.5.0
   git push origin v0.5.0
   ```
   The recipe checks the version's form, the branch, a clean tree, that `HEAD` is on
   `origin/main` and that `v0.5.0` is new locally and on `origin`; then that `go.mod` carries no
   `replace` and that the repository holds no nested module
   (`scripts/ci/verify-release-source.sh modules`); then the outside-project
   build and the release notes. It creates the annotated tag `v0.5.0`, makes no commit and does
   **not** push.
4. The `Release` workflow first proves that the tag names the tagged commit, that it is an
   ancestor of `origin/main`, and that the commit is one module with no `replace`,
   requires its successful full Go qualification,
   and checks the release notes, then runs the Go gate and builds the assets once on that
   exact tag SHA, and then waits on the protected `public-release` environment. **Approve it.**
   The `codesign` job signs and notarizes the darwin binaries and signs the windows ones, `pack`
   writes the archives, the SBOM and `SHA256SUMS` from them, and the run waits on the environment
   again. **Approve it.**
   The `publish` job pushes the three images by digest, smokes them, signs and attests the
   assets and creates the GitHub draft. It downloads the stored assets, verifies them
   and the image digests, and fetches the tag again to check it still names the built commit.
   A successful final stops here. If verification fails, leave the draft unpublished.
5. **Review and publish the final.** Wait for the `publish` job to succeed. Review the
   notes and assets on the draft. Copy the five assignments (`TAG`, `BUILT`, `SWATH_IMAGE`,
   `REPLAY_IMAGE` and `IMPORT_IMAGE`) from **Release build** in the draft body into Bash. Run each block
   from the Swath checkout with `origin` pointing at `varveio/swath`. The notes-base selector
   returns the current Latest tag only if its version is lower than the final being published.
   ```bash
   (
     set -euo pipefail
     : "${TAG:?}" "${BUILT:?}"
     test "$(./scripts/ci/verify-release-source.sh kind "$TAG")" = final
     gh release view "$TAG" --repo varveio/swath --json isDraft,isPrerelease |
       jq -e '.isDraft == true and .isPrerelease == false'
     latest=$(gh api repos/varveio/swath/releases/latest --jq .tag_name)
     test "$(./scripts/ci/verify-release-source.sh kind "$latest")" = final
     base=$(python3 scripts/ci/release-notes-base.py "${TAG#v}" <<< "$latest")
     make_latest=false
     if [[ $base == "$latest" ]]; then make_latest=true; fi
     ./scripts/ci/verify-release-source.sh remote-tag "$TAG" "$BUILT"
     gh release edit "$TAG" --repo varveio/swath --draft=false --latest="$make_latest"
   )
   ```
   A backport below the current stable Latest is published with `--latest=false`.
6. **Tag the final images.** Sign Docker in to GHCR as a maintainer with write access to
   the three packages. In a fresh Bash session, copy the five assignments from the release body
   again. Every published final gets its exact image tags. Only GitHub Latest gets rolling tags.
   ```bash
   (
     set -euo pipefail
     : "${TAG:?}" "${BUILT:?}" "${SWATH_IMAGE:?}" "${REPLAY_IMAGE:?}" "${IMPORT_IMAGE:?}"
     test "$(./scripts/ci/verify-release-source.sh kind "$TAG")" = final
     gh release view "$TAG" --repo varveio/swath --json isDraft,isPrerelease |
       jq -e '.isDraft == false and .isPrerelease == false'
     ./scripts/ci/verify-release-source.sh remote-tag "$TAG" "$BUILT"
     latest=$(gh api repos/varveio/swath/releases/latest --jq .tag_name)
     test "$(./scripts/ci/verify-release-source.sh kind "$latest")" = final
     version=${TAG#v}
     tags=("$version")
     if [[ $TAG == "$latest" ]]; then
       tags+=("${version%.*}" latest)
       if [[ ${version%%.*} != 0 ]]; then tags+=("${version%%.*}"); fi
     else
       test "$(python3 scripts/ci/release-notes-base.py "${latest#v}" <<< "$TAG")" = "$TAG"
     fi
     for image in "$SWATH_IMAGE" "$REPLAY_IMAGE" "$IMPORT_IMAGE"; do
       repo=${image%@*}
       args=()
       for tag in "${tags[@]}"; do args+=(--tag "$repo:$tag"); done
       docker buildx imagetools create "${args[@]}" "$image"
       for tag in "${tags[@]}"; do
         got=$(docker buildx imagetools inspect --format '{{.Manifest.Digest}}' "$repo:$tag")
         test "$got" = "${image#*@}"
       done
     done
   )
   ```
   The images take their bytes from the digests verified in this run. If a registry
   command fails, repeat this step with the same values.
7. After publishing a new Latest final, update `Formula/swath.rb` in
   [varveio/homebrew-tap](https://github.com/varveio/homebrew-tap) by hand until
   [#655](https://github.com/varveio/swath/issues/655) automates it. From `0.5.0` onward
   (`varveio/homebrew-tap#4`), `Formula/swath.rb` installs the prebuilt release archives directly
   (`bin.install "swath"`, `prefix.install "THIRD_PARTY_NOTICES"`, and shell completions, with no
   `depends_on "go"` or `bottle` block — matching `Formula/varve.rb`). Update the four release
   archive URLs (`darwin_arm64`, `darwin_amd64`, `linux_arm64`, `linux_amd64`) and their SHA-256
   digests from the release's `SHA256SUMS`, open a pull request, wait for `brew test-bot` to pass
   across macOS and Linux, and merge. Once merged, refresh the tap and check the installed
   version:
   ```sh
   brew update && brew upgrade varveio/tap/swath && swath --version   # brew install the first time
   ```

### When a step fails half way

`just release` pushes nothing and makes no commit, so a failure before the push is undone locally:
`git tag -d v0.5.0`, fix the cause and run it again. A pushed tag starts the release and the Go
module proxy keeps it; fix forward with the next version instead of moving or deleting it.

## Notes

- GitHub appends generated merged-PR notes (`--generate-notes`) after the human summary;
  write PR titles with that in mind, but do not use them as a substitute for the summary's
  user-facing changes, evidence, and limits.
  Their base is selected from published, non-draft GitHub releases: the highest lower stable
  version for a stable release, or the highest lower version (RCs included) for an RC.
  Failed tags and tags outside the project's version grammar are ignored; with no earlier
  published version the workflow omits `--notes-start-tag`.
- Choosing the version is manual by design; `just release` wraps the guards so that the tag names a
  commit the workflow will accept. It commits nothing.
- Artifact retention follows the [registry and artifacts](docs/ops/dev/CI.md#registry-and-artifacts)
  policy: `release-assets`, a hand-off between jobs, 1 day; the `go-race-release-SHARD` streams
  30 days.

## Raising DuckDB

`scripts/ci/fetch-duckdb.sh` pins the version of the import image's DuckDB and the SHA-256 of every file,
for both architectures. DuckDB can replace an extension at its address, and the image build then stops
with the message that the file has changed upstream, a release's build included. Check the new file, raise
its pin on `main` and release the next version: a tag already pushed keeps the old pin and cannot be built again.

1. Set the version in `fetch-duckdb.sh`, download each address it builds for `amd64` and `arm64`, and
   replace the pins with their `sha256sum`.
2. Raise the DuckDB that `ci.yml`, `release.yml` and `acceptance.yml` install to the same version.
3. Set the commits of DuckDB, the extensions and the libraries in `scripts/ci/duckdb-notices.sh` and rewrite
   the notices the image holds: `scripts/ci/duckdb-notices.sh > scripts/ci/duckdb-notices.txt`. A rebuilt
   extension's new pin needs this step and the next too.
4. Build the image (`docker build --target swath-import -t swath-import:dev .`) and run
   `scripts/ci/smoke-import-image.sh swath-import:dev`. It fails when an extension does not load, `orc` through
   the `.info` file `fetch-duckdb.sh` writes included, or when the notices are for another build of one.

## Verifying a release

These are the commands a user runs, and the same ones the publish job runs
against the draft (its `gh attestation verify` gives `--repo` alone). `IDENTITY` is the
workflow that produced the release — renaming `release.yml` would change it and invalidate
every published instruction, which is why the filename is frozen.

The image signatures are stored in the Sigstore bundle format, which cosign reads from v3:
cosign 2.x verifies the `SHA256SUMS` bundle but reports no signatures on the images.

Set `TAG`, `SWATH_IMAGE`, `REPLAY_IMAGE` and, for a candidate or release after 0.6.0, `IMPORT_IMAGE` first: paste the
assignments under **Release build** at the end of the release's notes.

```sh
IDENTITY="https://github.com/varveio/swath/.github/workflows/release.yml@refs/tags/${TAG}"
ISSUER=https://token.actions.githubusercontent.com

# 1. Checksums cover every asset.
sha256sum --check --ignore-missing SHA256SUMS

# 2. The checksum file itself is signed, so step 1 is trustworthy.
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER" SHA256SUMS

# 3. The images, by digest.
for image in "$SWATH_IMAGE" "$REPLAY_IMAGE" ${IMPORT_IMAGE:+"$IMPORT_IMAGE"}; do
  cosign verify --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "$image"
done

# 4. Build provenance — which workflow, at which commit, built this.
for image in "$SWATH_IMAGE" "$REPLAY_IMAGE" ${IMPORT_IMAGE:+"$IMPORT_IMAGE"}; do
  gh attestation verify "oci://$image" --repo varveio/swath --cert-identity "$IDENTITY"
done
gh attestation verify SHA256SUMS --repo varveio/swath --cert-identity "$IDENTITY"
gh attestation verify swath_linux_amd64.tar.gz --repo varveio/swath --cert-identity "$IDENTITY"
```

### The macOS signature

The pipeline signs and notarizes on Linux and has no Mac to ask, so Gatekeeper's verdict is checked by
hand, on a Mac, for a release that changes how the darwin binaries are signed (first done for
`v0.5.0-rc.4`). Download the archive with a browser, so that it carries the quarantine attribute, and
extract it by opening it in Finder: `tar` in a terminal does not pass the attribute on to the files it
extracts, and a binary without it is not checked at launch. Then, in the extracted directory:

```sh
codesign --verify --strict --verbose=2 swath       # valid on disk; satisfies its Designated Requirement
spctl --assess --type install --verbose swath      # accepted; source=Notarized Developer ID
xattr -p com.apple.quarantine swath                # prints a value; "No such xattr" means the next line proves nothing
./swath --version                                  # runs with no Gatekeeper dialog
```

A notarized command-line binary cannot carry its ticket, so the first run asks Apple and needs network
access.

### The Windows signature

The `codesign` job checks each windows binary's signature on Linux: it names the certificate subject
`CN=Varve Systems Ltd, O=Varve Systems Ltd, L=Tel Aviv, C=IL` and carries an RFC 3161 timestamp. That
check only finds a certificate with this subject and a timestamp token in the signature; it does not
verify that the certificate signed the binary or that the timestamp is valid. Whether the signature is
valid and Windows trusts it is checked by hand, on Windows, for a release that changes how the windows binaries
are signed. In PowerShell, in the directory extracted from the zip archive:

```powershell
Get-AuthenticodeSignature .\swath.exe | Format-List
```

`Status` is `Valid`, `SignerCertificate` has the subject above, issued by Microsoft, and
`TimeStamperCertificate` is present. Artifact Signing's certificates last three days; the timestamp is
what keeps the signature valid after that. A signed binary can still meet a SmartScreen warning when
downloaded with a browser: SmartScreen's reputation for the publisher builds with downloads.
