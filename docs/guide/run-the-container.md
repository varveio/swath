# Run the container image

<a id="container-images"></a>

Use the release image to list a directory on the Docker host and save an inventory you can keep after the container exits.

## Before you begin

Use a Linux container engine on AMD64 or ARM64 and a POSIX shell. Have a readable `media` directory in the current directory. You can [make the walkthrough’s media directory](../first-inventory.md#1-make-a-directory-to-list). Bind mounts use paths on the Docker daemon’s host.

## 1. Choose the image

The release image `ghcr.io/varveio/swath:latest` contains the latest release’s archived Linux binary for each architecture. Pull it with Docker.

<!-- container-pull:begin -->
```bash
docker pull ghcr.io/varveio/swath:latest
```
<!-- container-pull:end -->

To import a store's own report, use `ghcr.io/varveio/swath-import` instead, published with each release after 0.6.0. It is the same Swath with DuckDB and the extensions the imports load, about 300 MB larger. Its tags and the commands on this page work the same way. `ghcr.io/varveio/swath` has no DuckDB. An import writes temporary files in `/tmp`: with `--read-only`, add `--tmpfs /tmp`. [What each kind of import needs](../commands/swath-import.md#ordering)

In the shell where you will run the listing, capture its immutable local image ID.

<!-- container-pin:begin -->
```bash
image=$(docker image inspect --format '{{.Id}}' ghcr.io/varveio/swath:latest)
```
<!-- container-pin:end -->

To repeat the job on another host, keep the registry digest Docker prints when pulling. Use `ghcr.io/varveio/swath@` followed by the full `sha256:…` digest there. The `latest` tag moves with each final release, and each release also has an `X.Y.Z` tag. [Verify the image signature and provenance](../../RELEASING.md#verifying-a-release).

## 2. Mount the source and save the listing

The image runs `/opt/swath/swath` as user and group 65532. Pre-create a sibling output directory you own and run the container with your UID and GID so it can write there. Otherwise a directory Docker creates for a mount can belong to root.

Mount the source read-only and the destination writable. This reads listing metadata under `media` and writes `out/media-inventory`. Anyone who can read that directory can see the saved names. Start with a fresh destination.

<!-- container-list:begin -->
```bash
mkdir -p "$PWD/out"
docker run --rm --pull=never --user "$(id -u):$(id -g)" \
  -v "$PWD/media:/data:ro" -v "$PWD/out:/out" "$image" \
  list /data -q -o /out/media-inventory
```
<!-- container-list:end -->

For a live total without saving rows, keep the read-only source mount and pass `du -d 1 /data` to the image. The output stops at depth one and the walk still reads all descendants. Give Docker a terminal with `-t` for the terminal view.

For S3, listing a bucket or prefix sends billable requests. The default container user generally cannot read your mode-0600 credential files. Replace `s3://bucket/prefix/` with your source. Run as your UID and GID, with your AWS files mounted read-only. Use a fresh `out/inventory` for the saved names.

<!-- container-aws:begin -->
```bash
mkdir -p "$PWD/out"
docker run --rm --pull=never --user "$(id -u):$(id -g)" \
  -v ~/.aws:/aws:ro -e AWS_SHARED_CREDENTIALS_FILE=/aws/credentials -e AWS_CONFIG_FILE=/aws/config \
  -v "$PWD/out:/out" "$image" \
  list s3://bucket/prefix/ -o /out/inventory
```
<!-- container-aws:end -->

Alternatively forward `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for session credentials, `AWS_SESSION_TOKEN` by name.

For a public S3 bucket, `--anonymous` sends no credentials.

The distroless image has no shell. Both `--s3-bearer-token-command` and a profile’s `credential_process` need `sh -c`. For either, use the release binary or supply a custom image containing the shell and helper. [S3 credentials and permissions](../sources/s3.md#authentication-and-permissions)

## Check it worked

Read the saved manifest with the same image. A read-only mount suffices. The first line gives the coverage verdict. Check the source path as the container saw it (`/data`), the interval, the filters and any exclusions.

<!-- container-show:begin -->
```bash
docker run --rm --pull=never --user "$(id -u):$(id -g)" \
  -v "$PWD/out:/out:ro" "$image" show /out/media-inventory
```
<!-- container-show:end -->

The directory under `out` on the host holds the inventory. A partial verdict means entries could be missing. [Check what the listing covers](../results.md).

## Next

[Query the initial listing with DuckDB](../query.md) from the host.
