# Run the checker in CI

<a id="run-it-in-ci"></a>

Fail a job when the store's behavior changes, including when a known defect is fixed. Keep the receipt so a reviewer can see the actual requests behind a change.

## Before you begin

Pin the store image and backend configuration. Start it in the job, install the checker from a checksum-verified tools archive, and prepare two scratch buckets with the permissions in the [checker quickstart](../sources/s3check.md#make-two-scratch-buckets). The example uses a versioned bucket, a local endpoint in `ENDPOINT`, and an isolated working directory for each job. Keep credentials in the runner environment.

## 1. Record the expected findings

Start with a receipt named `baseline.json` from the same selection and configuration, with successful cleanup. The command reads the receipt offline. The shell creates or truncates `s3check.expect`, so use a new file and review it before checking it in.

<!-- sample:expect-command:begin -->
```sh
./swath-s3check expect baseline.json > s3check.expect
```
<!-- sample:expect-command:end -->

The file lists nonconforming checks in catalog order. A line gives the check ID and `differs`, `skipped` or `deviates` plus its severity. A `#` starts a comment. Omit conforming checks. List a check the store made unjudgeable (skipped because it refused fixture keys or could not answer). Checks outside the selection and checks skipped for missing run prerequisites are not compared. An unknown ID, duplicate or malformed line exits 2 before any request.

## 2. Compare the next run

Requests and stored versions can incur charges for the scratch buckets' account. This run writes and deletes objects and versions in its two scratch buckets. Object Lock can leave data behind, and replication and notifications can copy or announce writes. Keep the cleanup journal until deletion is confirmed. The job writes the receipt and JUnit results locally. Choose fresh paths.

<!-- sample:ci-command:begin -->
```sh
./swath-s3check run --endpoint "$ENDPOINT" --bucket bkt --versions-bucket vbkt \
  --costly --target "$GITHUB_REPOSITORY@$GITHUB_SHA" \
  --expect s3check.expect --junit s3check.xml --receipt s3check.json
```
<!-- sample:ci-command:end -->

## 3. Keep the receipt on failure

Save this workflow under `.github/workflows/` with the reviewed `s3check.expect` at the repository root. This job starts the pinned MinIO image on loopback with disposable credentials. Record the baseline with this image and checker version. Anyone with artifact access can read the receipt. The final step also keeps the journal if cleanup fails.

<!-- sample:actions-job:begin -->
```yaml
name: S3 listing conformance
on:
  push:
    branches: [main]
  pull_request:

jobs:
  s3check:
    runs-on: ubuntu-latest
    env:
      SWATH_VERSION: 0.5.0-rc.2
      ENDPOINT: http://127.0.0.1:9000
      AWS_ACCESS_KEY_ID: local-key
      AWS_SECRET_ACCESS_KEY: s3check-secret
      AWS_REGION: us-east-1
    steps:
      - uses: actions/checkout@v7
      - name: Start MinIO
        run: |
          docker run -d -p 127.0.0.1:9000:9000 --tmpfs /data:rw,mode=1777 \
            -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
            cgr.dev/chainguard/minio@sha256:869ca3178831d9f521ea02258a0f0d4fbc1e9f84302e707514e1f861b860865d server /data
          curl -fsS --retry 60 --retry-connrefused --retry-delay 1 "$ENDPOINT/minio/health/ready"
      - name: Install swath-s3check
        run: |
          base=https://github.com/varveio/swath/releases/download/v$SWATH_VERSION
          archive=swath-tools-$SWATH_VERSION-linux-amd64.tar.gz
          curl -fsSLO "$base/$archive"
          curl -fsSLO "$base/SHA256SUMS"
          awk -v file="$archive" '$2 == file' SHA256SUMS | sha256sum --check --strict
          tar -xzf "$archive"
          cp "swath-tools-$SWATH_VERSION-linux-amd64/swath-s3check" ./swath-s3check
      - name: Make the scratch buckets
        run: |
          aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket bkt
          aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket vbkt
          aws --endpoint-url "$ENDPOINT" s3api put-bucket-versioning --bucket vbkt \
            --versioning-configuration Status=Enabled
      - name: Check the listing
        run: |
          ./swath-s3check run --endpoint "$ENDPOINT" --bucket bkt --versions-bucket vbkt \
            --costly --target "$GITHUB_REPOSITORY@$GITHUB_SHA" \
            --expect s3check.expect --junit s3check.xml --receipt s3check.json
      - name: Keep the results
        if: always()
        uses: actions/upload-artifact@v7
        with:
          name: s3check
          path: |
            s3check.xml
            s3check.json
            swath-s3check-*.journal
          if-no-files-found: ignore
```
<!-- sample:actions-job:end -->

## Check it worked

A match prints `expectations matched; N known deviations remain` and exits 0. This count includes expected differences and store-caused skips. The comparison covers the verdict and worst severity of each check that ran. A second finding of the same severity can go undetected.

A mismatch exits 1. For example, this fake fixed one of two expected deviations:

<!-- sample:expect-mismatch:begin -->
```text
against expectations (s3check.expect):
  fixed (now conforms): delimiter-paginated
receipt: s3check.json
its report: ./swath-s3check report s3check.json
JUnit report: s3check.xml
```
<!-- sample:expect-mismatch:end -->

Other labels include `regressed (now deviates silent): CHECK` and `changed (deviates stop, expected deviates silent): CHECK`. Review the receipt before updating expectations in the same change as a fix. A usage, run or cleanup error takes precedence and exits 2. To compare a saved receipt offline, use the same expectations:

<!-- sample:compare-command:begin -->
```sh
./swath-s3check expect --check s3check.expect s3check.json
```
<!-- sample:compare-command:end -->

JUnit has one case per check, grouped by the check's catalog group. Without expectations, conforms and differs pass (differences include findings), deviations fail with the first finding as the message and all findings in the body, skips give their reason, and errors count as errors. With expectations, an expected nonconformance is skipped as `expected-deviation`. Every mismatch, including an unexpected pass, fails. A `__run__` case records setup, cleanup or interruption errors.

## Next

For a working matrix of pinned local stores, see the [checker workflow](../../.github/workflows/s3check-local.yml), [store setup](../../scripts/ci/s3check-local.sh) and [reviewed expectations](../../scripts/ci/s3check-expect/). [Inspect the receipt](../reference/s3check.md#the-receipt-and-the-report)
