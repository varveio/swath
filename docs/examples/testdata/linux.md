<!-- example: sparse -->
```bash
truncate -s 3 sparse
touch -d '2026-01-02T03:04:05Z' sparse
```

<!-- example: terminal -->
```console
$ swath du sparse --apparent-size --color never
size  files  share                        newest          path
 3 B      1   100%  ████████████████████  2026-01-02 UTC  sparse
 3 B      1   100%  ████████████████████  2026-01-02        sparse
  3 B in 1 file · 0 B on disk
```

<!-- example: pipe -->
```console
$ swath du sparse --apparent-size --color never | cut -f1,3,5
row_type	objects	size
total	1	3
```

<!-- example: binary -->
```bash
touch $'raw\xff'
swath list --columns key --include 'raw*' .
```

<!-- example: unreadable -->
```bash
mkdir -p denied/locked/private
chmod 000 denied/locked
trap 'chmod 755 denied/locked' EXIT
swath list denied -q -o partial-inventory
```

<!-- example: coverage -->
```console
$ swath show partial-inventory | awk 'NR == 1 || $1 == "coverage"'
partial-inventory: partial: 1 unreadable entry
  coverage  1 entry unreadable; no filters; no exclusions
```
