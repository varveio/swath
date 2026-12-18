# NOAA prefix runs

Several guides show output from listings of one small public prefix, `s3://noaa-gestofs-pds/stofs_2d_glo.20230113/`
(5,252 objects). This page records those runs: what ran, under which conditions, and what is not known about them.
The five-second run targeted the whole NOAA bucket and stopped at its deadline with 3,603,746 objects listed and
none saved. A separate two-second progress sample has no recorded source or
command.

The [manifest, bounds and version rows](../examples/testdata/evidence/listing-runs/noaa-manifest.md) record the anonymous us-east-1 day prefix, its digest and the related local and filtered examples. The [terminal tree](../examples/testdata/evidence/totals/noaa-tree.txt) shows 5,252 objects and 383 GiB at 100 columns by 24 lines. Its run date and build are unknown.

| Run | Conditions | Observation |
|---|---|---|
| [Sizing pilot](../examples/testdata/evidence/large-runs/sizing-pilot.txt) | Anonymous day prefix, us-east-1, archived 2026-11-17. Host, build and run date unknown. | 5,252 objects, 383 GiB, one 121 KiB part in 1.0 s. Peak RSS 64,380,928 bytes, 23.62966488956588 output bytes per row, zero peak spill. |
| [Five-second deadline](../examples/testdata/evidence/large-runs/five-second-list.txt) | Anonymous whole bucket in us-east-1, 150-column terminal. | At three seconds: 2,026,002 objects, 69.2 TiB, 64 requests in flight and 2,095 calls. At the deadline: 3,603,746 listed, zero saved. |
| [Two-second sample](../examples/testdata/evidence/large-runs/two-second-sample.txt) | Separate terminal sample; source, command, build, host and date unrecorded. | 1,441,002 objects, 51.6 TiB, zero parts. |
| [Completed prefix](../examples/testdata/evidence/large-runs/complete-prefix.txt) | Anonymous day prefix in us-east-1. | 5,252 rows, 32 HTTP attempts, zero throttles, peak RSS 63,320,064 bytes, 968 ms wall time (1.0 s displayed). |
| [Deadline and resume](../examples/testdata/evidence/large-runs/resume-prefix.txt) | 2026-11-17 12:04:05 UTC, two requests/s, one-second part interval, 11-second deadline. | Exit 124 with 2,033 rows in two parts. After lifting the deadline: 5,252 rows including the saved rows, four parts, 128 KiB, 383 GiB of objects. |

<details>
<summary>Recorded commands and terminal output</summary>

<!-- example: sizing-pilot -->
```sh
swath list s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ -o sample --anonymous --s3-region us-east-1 \
  --report sample.json
jq '{peak_rss_bytes: .process.peak_rss_bytes,
     bytes_per_row: (.output.output_bytes / .output.rows_committed),
     spill_peak_bytes: .diagnostics.resources.spill.peak_bytes}' sample.json
```

<!-- example: five-second-list -->
```sh
swath list s3://noaa-gestofs-pds/ --anonymous --s3-region us-east-1 -o noaa-all --max-duration 5s
```

<!-- example: two-second-sample -->
```text
  listing · 1,441,002 objects · 51.6 TiB · 2.0s elapsed · 969,817 keys/s (avg 720,501) · 0 parts · 63 in flight · 1,510 API calls
```

<!-- example: complete-prefix -->
```text
  complete: 5,252 objects, 383 GiB in 1.0s → stofs (1 part, 121 KiB)
  next: swath show stofs · swath du --from-dataset stofs
```

<!-- example: resume-prefix -->
```text
  complete: 5,252 objects (2,033 from earlier attempts), 383 GiB in 4.0s · 795 keys/s → noaa (4 parts, 128 KiB)
  next: swath show noaa · swath du --from-dataset noaa
```

For the original 5,252-object NOAA prefix, the recorded seeded run used six counted cuts and seven requests versus 32 without a seed. See the commands, source, output, timings and report excerpt in the [recorded repeat listing](../examples/testdata/evidence/large-runs/seeded-repeat.txt).

<!-- example: seeded-repeat -->
```text
{
  "path": "noaa",
  "source": "dataset",
  "cuts": 6,
  "counted": true,
  "cuts_file": "read"
}
```

</details>
