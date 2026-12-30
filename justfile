# swath development commands.
# Run `just --list` for all commands.

# List available commands
help:
    @just --list

# A release is one tag, vVERSION, on a commit of main; pushing it starts the release workflow. The
# repository is one Go module, so the tag versions every package in it (reader/ and objfile/
# included):
#
#   just release VERSION          check the module as an outside project builds it and tag it.
#
# It does not commit or push. VERSION is X.Y.Z or a X.Y.Z-rc.N release candidate; no other
# pre-release identifiers and no build metadata, matching what the release workflow enforces.
# The tag is the version's one source: the release workflow stamps it into every binary (build.sh,
# $SWATH_VERSION), the archive names and the image tags, so there is no version file to bump. It
# runs on a clean checkout of main whose HEAD is on origin/main. An -rc.N release publishes only
# its own container tags and a GitHub pre-release, and is NOT promoted: the final version is a fresh
# build. See RELEASING.md.

# Check the module as an outside project builds it, and tag it vVERSION
release VERSION: (_release-guard VERSION)
    #!/usr/bin/env bash
    set -euo pipefail
    just _require-new-tags "v{{VERSION}}"
    ./scripts/ci/verify-release-source.sh modules HEAD
    just _outside-build
    ./scripts/ci/verify-release-notes.sh "{{VERSION}}" docs/ops/dev/RELEASE_NOTES.md
    git tag -a "v{{VERSION}}" -m "swath v{{VERSION}}"
    echo
    echo "Tagged v{{VERSION}} at $(git rev-parse --short HEAD). Review it, then push it; the push"
    echo "starts the release workflow:"
    echo "  git push origin v{{VERSION}}"
    if [[ "{{VERSION}}" == *-rc.* ]]; then
        echo
        echo "This is a PRE-RELEASE: it publishes the X.Y.Z-rc.N container tags only —"
        echo "no :latest, no :X.Y — and creates a GitHub pre-release. It is a rehearsal of"
        echo "the publish path; the final tag is a separate, fresh build."
    else
        echo
        echo "After the workflow succeeds, review and publish the final draft, tag the images,"
        echo "and update Homebrew for a new Latest release. See RELEASING.md steps 5–7."
    fi

# The checks a release starts with: the version's form, and a clean checkout of main
# whose HEAD is on origin/main, the only commits the release workflow builds.
_release-guard VERSION:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ ! "{{VERSION}}" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]]; then
        echo "error: VERSION must be X.Y.Z or X.Y.Z-rc.N (no other pre-release forms, no build metadata)" >&2; exit 2
    fi
    current_branch="$(git branch --show-current)"
    if [[ "$current_branch" != "main" ]]; then
        echo "error: must be run from main (currently on '${current_branch:-detached HEAD}') -- the release workflow builds only a commit on origin/main" >&2; exit 2
    fi
    if [[ -n "$(git status --porcelain)" ]]; then
        echo "error: working tree is not clean; commit or stash first" >&2; exit 2
    fi
    git fetch --quiet origin main
    if ! git merge-base --is-ancestor HEAD origin/main; then
        echo "error: HEAD is not on origin/main; push or pull first -- the release workflow refuses a tag outside main" >&2; exit 2
    fi

# Fails unless none of TAGS exists, locally or on origin.
_require-new-tags +TAGS:
    #!/usr/bin/env bash
    set -euo pipefail
    for tag in {{TAGS}}; do
        if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
            echo "error: tag $tag already exists locally" >&2; exit 2
        fi
        if git ls-remote --exit-code --tags origin "refs/tags/$tag" >/dev/null 2>&1; then
            echo "error: tag $tag already exists on origin" >&2; exit 2
        fi
    done

# The module as an outside project builds it: with no workspace file of the developer's in
# effect, and go.mod and go.sum tidy. The release workflow runs the same check at the tag.
_outside-build:
    GOWORK=off go build ./...
    GOWORK=off go mod tidy -diff

# The field tests keep a known corpus in a bucket of yours, for any test to list, and check swath against it:
# docs/internals/fieldtest.md. Each recipe passes its arguments on, the bucket first:
#   just fieldtest-plan s3://BUCKET/PREFIX -store aws

# Print what a fill writes and what a check asks, or with -keys every object, without a request
[positional-arguments]
fieldtest-plan *ARGS:
    go run ./bench/fieldtest plan "$@"

# Write the corpus to a bucket; again, to go on after a stop
[positional-arguments]
fieldtest-fill *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    dir="$(mktemp -d)"
    trap 'rm -rf "$dir"' EXIT
    go build -o "$dir/fieldtest" ./bench/fieldtest
    "$dir/fieldtest" fill "$@"

# Build swath and check that it lists the corpus in the bucket exactly
[positional-arguments]
fieldtest-check *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    dir="$(mktemp -d)"
    trap 'rm -rf "$dir"' EXIT
    ./build.sh -o "$dir/swath"
    go build -o "$dir/fieldtest" ./bench/fieldtest
    "$dir/fieldtest" check "$@" -swath "$dir/swath"
