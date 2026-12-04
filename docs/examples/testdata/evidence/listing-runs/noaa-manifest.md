# NOAA manifest and related examples

The earlier walkthrough listed `s3://noaa-gestofs-pds/stofs_2d_glo.20230113/` anonymously in
`us-east-1` to the local directory `inventory`. The unfiltered current-object listing observed
5,252 objects (410754901680 bytes, displayed as 383 GiB) from 2026-11-17T11:19:09.662564Z to
2026-11-17T11:19:10.478897Z (displayed as 0.8s). It published at 2026-11-17T11:19:10.485248Z.
The manifest recorded complete coverage, `end_of_scope`, zero unreadable, no filters, exclusions
or optional columns. The single `swath/s3-objects/v1` part was 124103 bytes (121 KiB).
The first key was `stofs_2d_glo.20230113/00/rerun/stofs_2d_glo_fcst.61.nc` and the last was
`stofs_2d_glo.20230113/stofs_2d_glo.t18z.puertori.swl.grib2`. Its SHA-256 was
`6ccf6cd5720c9ba43b9d888d58edbf11fb966a2d9da202c6afe0d0360c4b1b46`.
The pinned record retains the exact invocation, directory walk, summary, base64 bounds and manifest.
[Original command and directory layout](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/dataset.md#L11-L26) ·
[Summary and manifest](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/dataset.md#L63-L133).

Two separate illustrations accompanied that manifest. A filtered listing of the same prefix used
`--include '*.grib2' --min-size 1MiB`; the recorded rules were `include=*.grib2` and
`min_size=1MiB`. The local whole-tree example (path shortened to `…/media`, metadata tier `stat`,
optional column `link_target`) recorded 2015 committed object bytes. Its filesystem reported
206900281344 total, 33451556864 free and 33434779648 available bytes at 2026-11-17T11:15:55.994952Z.
[Original filter and local filesystem fields](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/dataset.md#L135-L154).

### A version ID of "null"

The earlier DuckDB example saved the same public NOAA prefix anonymously in `us-east-1` with
`--all-versions` to `versions/`. It read the first three rows in physical order. The bucket had
no versioning. Each of the three names ending in `fcst.61.nc`, `fcst.62.nc` and `fcst.63.nc`
had one version, with literal version ID `"null"`, latest true and delete marker false.
[Original command, query and complete rows](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/dataset.md#L336-L362).
