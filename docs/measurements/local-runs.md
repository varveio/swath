# Filesystem and local test measurements

## Filesystems

Local listings and publication ran on real filesystems. Walker benchmarks used synthetic directories. On macOS arm64, native checks on 2026-11-23 covered the System/Data firmlink boundary and a mounted HFS+ image. On Windows NTFS, measurements on 2026-11-25 found stale allocation under another hard-link name and during writes. Windows treats junctions and volume mount points as links. ReFS, FAT/exFAT and online-only OneDrive allocation remain unmeasured. [macOS checks](../internals/measurements.md#macos-volume-boundary-checks-2026-11-23) · [Windows allocation](../internals/measurements.md#space-on-disk-in-a-windows-directory-listing-2026-11-25) · [Filesystem scope](../sources/local.md)

### Windows

Windows CI covers process crashes and kills. Apart from the single-directory comparison below, Windows listing performance
remains unmeasured. On 2026-11-30 a shared Windows amd64 VM with Go 1.26.11 listed
one directory of 100,000 synthetic empty files on `D:`. The test created the files before timing, passed
an open directory to `OpenDir` and timed the order stage with one worker
and an in-memory sink. It alternated stat and links three times. Stat opened zero files (0.133, 0.077 and
0.080 s). Links opened 100,000 (2.867, 2.845 and 2.849 s).
[Windows durability](../internals/durability.md#the-journal) and
[Windows measurements](../internals/measurements.md#links-tier-on-a-windows-held-directory-2026-11-30).

### macOS

On 2026-11-23, `TestDarwinVolumeWalkCost` (`fbfb8344`, Go 1.27.4, GitHub Actions `macos-latest` arm64)
listed 500 directories each holding two five-byte files. The walk covered 1,500 entries with four workers
and `--one-file-system`. Each arm ran three times, baseline first. Mean listing times were 5.638222 ms for
device only and 5.349916 ms with the containing-volume check.
This small warm-cache run on a shared runner resolves no added slowdown.
It is not evidence of a speedup or a bound on cost for large trees or network filesystems.
There is no systematic benchmark.
[Local-tree measurements](../internals/measurements.md#spill-read-handles-on-local-trees-2026-11-11)
and [macOS volume boundary checks](../internals/measurements.md#macos-volume-boundary-checks-2026-11-23).

## Workers and spill

In the 2026-11-07 tests, a 50 ms fake on an n4-highcpu-16 served 64 lists of at least 20 million keys. Median count time at 256 and 512 workers was 0.31 and 0.27 of the 64-worker time. Through the study harness on an n4-highcpu-80 with 8 vCPUs and 8 GB for the subject, sorted Parquet for 143.0 million keys took 258 s at 64 workers and 170 s at 256. On the 32-vCPU live bucket that day's 64-worker count and sorted runs both exceeded 40 minutes. Its count at 1,024 took 177 s. The 0.4.0 release has no 256-worker timing for that bucket. [Fixture configurations, builds and comparisons](../internals/measurements.md#workers-one-core-and-the-study-harness-through-the-fake) · [Live comparisons](../internals/measurements.md#a-billion-live-objects-sentinel-cogs-2026-11-07)

The sizing guide also uses three measurements from fixtures. With a fake at 50 ms on
2026-11-07, the median share of rows ahead of the output at peak over 64 lists of 20M keys
or more was 71 % at 64 workers and [94 % at 256 workers](../internals/measurements.md#workers-one-core-and-the-study-harness-through-the-fake).
The 53.2 bytes per row came from delta+zstd spill
frames with `idc-open-data` keys and a synthetic payload with random MD5 ETags.
[Sorted runs on the fake](../internals/measurements.md#engine-campaign-2026-11-07-prod-key-lists-through-a-fake-at-50-ms) · [Spill frame benchmark](../internals/measurements.md#delta-coded-spill-frames)

With an 8 MiB sort buffer and a 2 MiB fixed spill budget, the recorded local service test reported a 2m1s wait, 2.00 MiB spilled and a writer at 6,403 rows/s. Repeating with a ten-second spill-wait timeout stopped after 12.0 s with 0 saved and 1,022,591 listed. The remedy differs for a fixed cap and one that follows free space. [Exact warnings, timeout, resume commands and settings](../examples/testdata/evidence/large-runs/spill-pressure.txt) · [tmpfs warning](../examples/testdata/evidence/large-runs/tmpfs.txt)

<!-- example: spill-pressure -->
```text
swath: spill cap too small: listing has waited on the output for 2m1s: the spill cap cannot hold the rows listed ahead of it (spill 2.00 MiB, cap 2.00 MiB, free-space reserve 1.00 GiB); the output writes 6,403 rows/s; stop the run and resume it with more disk or a larger --spill-budget (swath resume sp2 --spill-budget SIZE), or let it run: it finishes, slowly
```

A loopback service returning S3 SlowDown on 30 % of requests drove the limit from two to one in ten-second samples. The 2,000,000-object listing took 1m18s with 3,479 calls, 1,062 throttles and 1,062 retries. [Samples, closing statistics and conditions](../examples/testdata/evidence/large-runs/slowdown.txt)

<!-- example: slowdown -->
```text
  complete: 2,000,000 objects, 8.18 TiB in 1m18s · 25,542 keys/s → thr (3 parts, 8.36 MiB)
  next: swath show thr · swath du --from-dataset thr
  3,479 API calls · in flight avg 1.55 · peak 63
  throttled 1,062 · retried 1,062
  peak RSS 276 MiB
```

## Retained part verification

For 10,000 retained 64 MiB parts the published estimate is roughly 30 to 45 minutes. Its test read 1 GiB in sixteen 64 MiB files on a 16 GiB, 4-vCPU VM with a virtio disk. Three cold-cache MD5 runs reached 247, 306 and 376 MiB/s, and the warm run 511 MiB/s. Journal version 9 switched to SHA-256. End-to-end verification has not been remeasured with that digest. Without SHA extensions a CPU hashes SHA-256 slower than MD5. [Recovery measurement and assumptions](../internals/measurements.md#recovery-and-part-count)

## Build cache

One tester ran the build with both directories on disk. The recorded invocation was `TMPDIR=/path/on/disk GOCACHE=/path/on/disk/.gocache ./build.sh -o swath`. It took under 4 minutes and the cache grew to about 850 MB. The machine, date, revision and starting cache contents were not recorded in the [original build note](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/install.md#build-from-source).
