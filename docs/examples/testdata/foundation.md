<!-- example: save -->
```bash
dataset=media-inventory
swath list media -q -o "$dataset"
```

<!-- example: show -->
```bash
swath show "$dataset" | awk 'NR == 1 || $1 == "coverage"'
```

<!-- example: verdict -->
```text
media-inventory: complete
  coverage  nothing unreadable; no filters; no exclusions
```

<!-- example: total -->
```console
$ swath du --apparent-size --from-dataset media-inventory -q | cut -f1,3,4,5
row_type	objects	dirs	size
total	1	1	3
```

<!-- example: rows -->
```console
$ swath list --no-dirs --columns key,size media
key	size
copy	3
song	3
```

<!-- example: refusal -->
```console
$ swath list media --format csv
stderr> swath: --format "csv": want auto, table, tsv or jsonl
stderr> See 'swath list --help'.
```

<!-- example: filtered -->
```bash
swath list media --include song -q -o filtered
swath show filtered | awk 'NR == 1 || $1 == "coverage"'
```

<!-- example: empty -->
```bash
swath list media/empty -q -o empty-inventory
swath show empty-inventory | awk 'NR == 1 || $1 == "contents" || $1 == "coverage"'
```

<!-- example: typed-list -->
```go
r, err := command.List(context.Background(), command.ListOptions{
	Source:   dir,
	Format:   "tsv",
	Columns:  []string{"key"},
	NoHeader: true,
	Stdout:   os.Stdout,
	Stderr:   os.Stderr,
})
```

<!-- example: copied-prefix -->
```bash
mkdir -p copied/data
cp media-inventory/manifest.json copied/
cp media-inventory/data/part-00000.parquet copied/data/
cp media-inventory/data/part-00000.parquet copied/data/part-orphan.parquet
swath du --apparent-size --from-dataset copied -q | cut -f1,3,4,5
```
