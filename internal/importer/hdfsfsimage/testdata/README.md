# Fixtures

One namespace of Hadoop 3.4.3 (the `apache/hadoop` image), made in a throwaway container and saved with
`hdfs dfsadmin -saveNamespace`. Its names are made up.

| File | What it is |
|---|---|
| `fsimage` | the checkpoint, uncompressed: 813 entries under the root, with names that stress the key order, symlinks, open files, and renames and deletions under snapshots |
| `VERSION` | the file beside it |
| `webhdfs.jsonl.gz` | the same namespace as the NameNode listed it over WebHDFS, one entry a line: the oracle `TestHadoopImage` compares the import with |
