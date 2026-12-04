# Cut file

<a id="the-cut-file"></a>

Swath's optional `cuts.txt` describes the distribution of keys in a committed listing. A later range listing can use it to divide the same scope into work from the start. This is a Swath convention outside the SeekParquet format. The manifest does not name the file. Readers ignore it, and its absence or rejection has no effect on the dataset's validity or coverage.

## Contents and bounds

Each LF-delimited line in a Swath-produced file holds the raw key, a tab and a positive decimal row count. The count covers the interval **after** the preceding cut **through** this key. The first count starts at the beginning of the listing. Keys increase in unsigned byte order without repeats. The counts sum to the manifest's rows and the last cut equals its last key.

Swath selects cuts from Parquet key-page ends, keeping same-key version groups together, and thins them to at most 262,144 lines and 16 MiB. The reader also bounds one line to 64 KiB including the line feed. The writer skips intermediate keys containing LF or too long for a line and carries their counts to the next cut. An unrepresentable last key prevents writing the file. Empty listings and sources without seed support (filesystems, folder walks and Azure hierarchical namespaces) have no cut file. Publication happens after the manifest. A stop or write warning can leave a valid dataset without cuts.

The writer reserves 22 bytes per line for the count and separators.

## Example

For a committed listing of two keys, `logs/a` and `logs/b`, inspect its local side file. This is one line with a literal tab.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- read-cuts:begin -->
```console
$ cat inventory/cuts.txt
logs/b	2
```
<!-- read-cuts:end -->

In the original NOAA example, the first five intervals count 1,024 rows each and the last counts 132. Together they cover the manifest’s 5,252 rows. The six keys, including the final boundary, are in the [recorded cut file](../examples/testdata/evidence/large-runs/counted-cuts.txt).

<!-- example: counted-cuts -->
```text
stofs_2d_glo.20230113/stofs_2d_glo.t00z.northpacific.f051.grib2	1024
stofs_2d_glo.20230113/stofs_2d_glo.t06z.guam.f141.grib2	1024
stofs_2d_glo.20230113/stofs_2d_glo.t12z.conus.west.f054.grib2	1024
stofs_2d_glo.20230113/stofs_2d_glo.t18z.alaska.f144.grib2	1024
stofs_2d_glo.20230113/stofs_2d_glo.t18z.puertori.f050.grib2	1024
stofs_2d_glo.20230113/stofs_2d_glo.t18z.puertori.swl.grib2	132
```

## Selection and fallback

With a local dataset directory, Swath checks the source kind, bucket or container and effective prefix. It reads the initial manifest. Its side file must have counts, start at or above the first part's minimum key, end at the last part's maximum and sum to the row count without exceeding it along the way. If the file is absent or unusable, Swath reads the parts' key page indexes instead. If a part index cannot supply usable cuts, its last key and row count provide a coarser boundary. A present, rejected side file warns once. In the run report, `invocation.prior.cuts_file` distinguishes `read`, `absent` and `refused`. On refusal, `cuts_refused` explains why.

A standalone file passed to `--seed-from` carries no source identity. Supply a valid UTF-8 key within the permitted key length and effective scope on every line, in strict byte order. Use counts on every line or none. Count every line if a key itself contains a tab. On counted lines the separator is the last tab. Swath interprets a nonnegative decimal integer that fits in a signed 64-bit count there as a count. Uncounted cuts divide the work without providing row estimates for spill planning. An empty file, a repeated, unsorted or out-of-scope key, mixed counts or a file over the bounds is refused (exit 2). Thin a large file by retaining every nth boundary and summing the intervals it replaces. Keep the final boundary.

For a bucket dataset, copy its own `PREFIX/cuts.txt` to a local path. If Swath warned that a different object already occupied that name, leave it out. [Replace or seed a listing](../guide/repeat-a-listing.md) · [How cuts are produced](../internals/parquet-output.md#publication-gate-and-order)
