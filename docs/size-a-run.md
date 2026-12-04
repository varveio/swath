# Size a run

Estimate the free space for a first sorted listing before you allocate its work disk. Measure a representative prefix to learn how your keys and metadata compress and how much resident memory the process uses.

## Before you begin

Choose a prefix with typical key lengths, columns and version history. Use the output mode and provider settings you intend to use on the full bucket. You need a fresh local directory and, for the calculation below, `jq`.

<a id="measure-a-prefix-of-your-own"></a>

## 1. Measure a representative prefix

This reads the prefix's listing metadata and writes sorted Parquet to `sample` and the attempt report to `sample.json`. Listing requests may be billed to the owner, or to the requester on a requester-pays bucket. Use a fresh report name each time.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- size-prefix:begin -->
```sh
swath list s3://bkt/logs/ -o sample --report sample.json --max-duration 30m --no-stats
```
<!-- size-prefix:end -->

Read peak resident memory (RSS), output bytes per committed row and peak live spill bytes. For an empty result the ratio is undefined. Choose a nonempty prefix before extrapolating.

<!-- pilot-figures:begin -->
```sh
jq '{peak_rss_bytes: .process.peak_rss_bytes,
     bytes_per_row: (if .output.rows_committed > 0 then .output.output_bytes / .output.rows_committed else null end),
     spill_peak_bytes: .diagnostics.resources.spill.peak_bytes}' sample.json > sizing.json
```
<!-- pilot-figures:end -->

Open the resulting three-field report in `sizing.json`. A small prefix can fit entirely in memory. Zero spill on the pilot tells you little about the whole bucket. Use RSS to choose memory for that configuration, and measure again if you change concurrency or the sort buffer. A count with `swath du` needs neither output parts nor spill, but still needs memory for listing and totals.

In the earlier sizing pilot, 5,252 objects under `s3://noaa-gestofs-pds/stofs_2d_glo.20230113/` produced one 121 KiB part in 1.0 s. The source objects totaled 383 GiB. Peak RSS was 64,380,928 bytes, output was 23.62966488956588 bytes per row and peak spill was zero. This anonymous us-east-1 sample was recorded in the repository on 2026-11-17. The transcript gives neither build nor host. [Pilot command and report](examples/testdata/evidence/large-runs/sizing-pilot.txt)

<!-- example: sizing-pilot -->
```sh
swath list s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ -o sample --anonymous --s3-region us-east-1 \
  --report sample.json
jq '{peak_rss_bytes: .process.peak_rss_bytes,
     bytes_per_row: (.output.output_bytes / .output.rows_committed),
     spill_peak_bytes: .diagnostics.resources.spill.peak_bytes}' sample.json
```

<a id="disk-sizing"></a><a id="disk"></a>

## 2. Allow space for output, spill and the reserve

Multiply the expected rows by your sample's output bytes per row. Estimate peak spill separately as rows × fraction waiting ahead of the writer × compressed spill bytes per row. A first sorted listing can have almost all its rows waiting. Payload bytes in the source are a different quantity.

For a local dataset, allow the estimated output **plus twice peak spill plus the reserve**, then round up for growth and other disk users. The default cap lets spill use half the free space after the reserve. The default local reserve is the larger of 1 GiB and one target-size part per starting encoder. Read `diagnostics.resources.spill.reserve_bytes` for your run.

<a id="example-200-million-objects"></a>

### Example with 200 million objects

Assume 30 output bytes per object, 64 MiB parts, and at most 16 starting encoders. Estimates below use decimal GB. The dataset takes 6.0 GB and the 1 GiB reserve takes 1.07 GB.

| Assumed rows ahead | Assumed spill bytes per row | Estimated peak spill | Estimated local free space |
|---|---:|---:|---:|
| 71% | 30 | 4.26 GB | 6.0 + 2 × 4.26 + 1.07 = 15.59 GB |
| 94% | 30 | 5.64 GB | 6.0 + 2 × 5.64 + 1.07 = 18.35 GB |
| 100% | 53.2 | 10.64 GB | 6.0 + 2 × 10.64 + 1.07 = 28.35 GB |

Allow about 16–29 GB under those assumptions. At 32 starting encoders the reserve is 2 GiB (2.15 GB), bringing the high estimate to 29.43 GB before extra headroom. The percentages and row sizes come from different runs. The high case deliberately combines a whole bucket ahead with random identifiers and synthetic MD5 ETags. [Spill measurements and conditions](measurements/listing-runs.md#spill-across-production-runs)

<a id="other-cases"></a>

## 3. Choose the work disk

- For an unknown object count, use a disk you can grow online and set a deadline. The default spill cap grows with available space. Use the first manifest's count to plan subsequent runs.
- For a repeat with a counted seed, the ordering stage aims for about eight million rows ahead. Coarse cuts, a region that grew, keys beyond the previous last key and spill retained for recovery can all exceed that target. Read the seeded run's own peak. A file without counts only divides the work. [Replace or seed a listing](guide/repeat-a-listing.md)
- For a bucket destination, parts upload directly. On the local work disk, allow peak spill plus a 1 GiB reserve and records that grow with part count and the length of each part's first and last key. The example needs 4.26–10.64 GB of spill alone. The default cap there can use all free space after the reserve. [Write a dataset to a bucket](guide/write-to-a-bucket.md)
- For a dataset, spill goes under `.swath/spill/` in its output or work directory. A text file uses a temporary sibling directory named `.NAME.swath-ATTEMPT-RANDOM/`. After a kill remove that attempt's scratch directory and `.NAME.*.tmp`. Rows sent to stdout use `TMPDIR`. Choose disk-backed storage.

## Check it worked

Compare the actual row count, RSS, output and spill peak with your assumptions. A fixed `--spill-budget` can protect other disk users but cannot grow with the filesystem. At the cap or reserve, listing waits for output. After two minutes Swath reports the wait. A spill-wait timeout or a full disk writing a part can stop the run with exit 74. Another spill write failure also stops the run; a journaled object-store dataset run resumes, other runs start again. [Handle disk pressure](guide/tune-a-run.md#disk)

## Next

- <a id="what-a-bucket-needs"></a><a id="cost"></a>[Compare measured runs and request costs](measurements/listing-runs.md), including the two 0.4.0 machines, listing versus publication time and the earlier NOAA runs.
- <a id="workers"></a><a id="memory"></a><a id="encoders"></a><a id="part-size"></a>[Tune workers, memory, encoders and part size](guide/tune-a-run.md) after identifying what limited the pilot.
