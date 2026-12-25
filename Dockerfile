# Copyright 2026 Varve Systems Ltd
# SPDX-License-Identifier: Apache-2.0
#
# The Go images, one target each: `swath` (the lister, the default target), `swath-replay`
# (the replay server) and `swath-import` (the lister with the DuckDB that `swath import` runs).
# Each holds its static binary and nothing it does not need:
#
#   docker build --build-arg SWATH_REVISION="$(git rev-parse HEAD)" -t swath:dev .
#   docker run --rm -v "$PWD/out:/out" swath:dev list s3://bucket/prefix/ -o /out/inventory
#   docker build --target swath-replay \
#     --build-arg SWATH_REVISION="$(git rev-parse HEAD)" -t swath-replay:dev .
#   docker run --rm -p 127.0.0.1:19090:19090 -v /data/sorted:/fixtures:ro swath-replay:dev \
#     serve --fixture /fixtures --bucket bkt --host 0.0.0.0 --port 19090
#   docker build --target swath-import \
#     --build-arg SWATH_REVISION="$(git rev-parse HEAD)" -t swath-import:dev .
#
# The build stage runs on the build platform and cross-compiles both commands for
# TARGETOS/TARGETARCH (CGO_ENABLED=0 through build.sh), so a foreign-architecture image
# needs no emulation. It writes them to /out/TARGETOS-TARGETARCH/, and their third-party notices
# (notices.sh, which fails on a disallowed license) to /out/SET-THIRD_PARTY_NOTICES. The release
# workflow replaces the stage with the contents of the swath and swath-tools archives
# (`build-contexts: build=DIR`, DIR holding out/linux-amd64/, out/linux-arm64/ and both
# sets of notices), so the images carry the archived bytes.
# Each image holds LICENSE, NOTICE and THIRD_PARTY_NOTICES in
# /licenses/, and swath-import DUCKDB_NOTICES too, for DuckDB, its extensions and what is built into them.
#
# swath-import is an image of its own because the duckdb command line links the C and C++
# libraries: its runtime is distroless cc, whose Debian packages have advisories with no fix, and
# DuckDB adds about 270 MB. A listing needs neither. The duckdb stage, which the release runs as it
# is, downloads the command line and the extensions `swath import` loads for TARGETARCH, each
# checked against its SHA-256 in scripts/ci/fetch-duckdb.sh, and runs none of them. They are in
# /opt/duckdb, not in a home directory, because the image is also run with --user:
# SWATH_DUCKDB_EXTENSION_DIR has swath load them from there.
#
# No runtime stage has a RUN, so a multi-architecture build emulates nothing. All run as
# 65532:65532, distroless's `nonroot` user, and the binary is owned by root and not writable by it. In the lister images that user has a passwd entry and a home
# directory (/home/nonroot), so credential files mounted under ~ (~/.aws, ~/.config/gcloud,
# ~/.azure) are found the same way as on a host. The replay runtime is `scratch`: the server
# speaks plain HTTP (no CA certificates), formats every time in UTC (no zone data) and needs no
# home directory or /etc/passwd, so it runs as the same numeric user, and there
# is nothing in the image but the binary to patch or for a scanner to flag, and nothing to
# exec into. The lister calls S3, GCS and Azure over HTTPS, so the `swath` runtime is distroless
# static: CA certificates, zone data and /etc/passwd, still no shell or package manager.
#
# Build arguments: SWATH_VERSION is the version `--version` prints (the release's X.Y.Z;
# without it, devel) and SWATH_REVISION the commit (the context carries no .git, so without
# it the binary names no revision). GOFLAGS passes through to the Go toolchain
# (`--build-arg GOFLAGS=-p=2` bounds the compiler's parallelism on a shared host); GOPROXY
# names a module mirror where proxy.golang.org is not reachable (go.sum still verifies every
# module).
#
# The builder's Go is the `toolchain` line of go.mod (go1.27.5), digest-pinned, so the image
# and CI compile with the same release: actions/setup-go reads that line from go-version-file.
# Raise both together. GOTOOLCHAIN=local keeps the builder from downloading another.
FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
ENV GOTOOLCHAIN=local
WORKDIR /src

# Modules first, so a source change reuses the downloaded module layer.
COPY go.mod go.sum ./
ARG GOPROXY=https://proxy.golang.org,direct
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . ./
ARG GOFLAGS=
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    mkdir -p /out && ./notices.sh /out
ARG TARGETOS
ARG TARGETARCH
ARG SWATH_VERSION=
ARG SWATH_REVISION=
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    for cmd in swath swath-replay; do \
      GOOS=$TARGETOS GOARCH=$TARGETARCH ./build.sh -o "/out/$TARGETOS-$TARGETARCH/$cmd" "./cmd/$cmd" || exit; \
    done

FROM scratch AS swath-replay
ARG TARGETOS
ARG TARGETARCH
COPY --from=build --chmod=0555 /out/${TARGETOS}-${TARGETARCH}/swath-replay /opt/swath-replay/swath-replay
COPY --chmod=0444 LICENSE NOTICE /licenses/
COPY --from=build --chmod=0444 /out/swath-tools-THIRD_PARTY_NOTICES /licenses/THIRD_PARTY_NOTICES
USER 65532:65532
WORKDIR /opt/swath-replay
ENTRYPOINT ["/opt/swath-replay/swath-replay"]

FROM --platform=$BUILDPLATFORM buildpack-deps:trixie-curl@sha256:0ef1f7985094f84de459839374fcab108f9d03dd4b324b68bdc6daf7a7905f4c AS duckdb
ARG TARGETARCH
COPY scripts/ci/fetch-duckdb.sh /
RUN /fetch-duckdb.sh "$TARGETARCH" /duckdb

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS swath-import
ARG TARGETOS
ARG TARGETARCH
COPY --from=build --chmod=0555 /out/${TARGETOS}-${TARGETARCH}/swath /opt/swath/swath
COPY --chmod=0444 LICENSE NOTICE /licenses/
COPY --from=build --chmod=0444 /out/swath-THIRD_PARTY_NOTICES /licenses/THIRD_PARTY_NOTICES
# The modes are fetch-duckdb.sh's: 0555 duckdb, 0444 the rest.
COPY --from=duckdb /duckdb/duckdb /opt/duckdb/duckdb
COPY --from=duckdb /duckdb/extensions /opt/duckdb/extensions
COPY --chmod=0444 scripts/ci/duckdb-notices.txt /licenses/DUCKDB_NOTICES
ENV PATH=/opt/duckdb:$PATH SWATH_DUCKDB_EXTENSION_DIR=/opt/duckdb/extensions
USER 65532:65532
WORKDIR /opt/swath
ENTRYPOINT ["/opt/swath/swath"]

# Last, so that a build without --target makes it.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS swath
ARG TARGETOS
ARG TARGETARCH
COPY --from=build --chmod=0555 /out/${TARGETOS}-${TARGETARCH}/swath /opt/swath/swath
COPY --chmod=0444 LICENSE NOTICE /licenses/
COPY --from=build --chmod=0444 /out/swath-THIRD_PARTY_NOTICES /licenses/THIRD_PARTY_NOTICES
USER 65532:65532
WORKDIR /opt/swath
ENTRYPOINT ["/opt/swath/swath"]
