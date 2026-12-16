# swath import hdfs-fsimage

`swath import hdfs-fsimage` converts an HDFS NameNode image into a Swath dataset of the namespace, without
contacting the cluster. Experimental.

## Synopsis

<!-- synopsis:begin -->
```text
swath import hdfs-fsimage IMAGE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

An HDFS NameNode image (an fsimage file) holds the namespace as the NameNode last checkpointed it. An operator
saves one with `hdfs dfsadmin -fetchImage DIR`; IMAGE is that file, on local disk, and Swath contacts no cluster. The
dataset (schema `swath/hdfs-entries/v1`) holds a row for every file, directory and symlink the root reaches, or
only those below the directory `--prefix` names (a key such as `warehouse/events/`, which must be one of the
image's directories). Keys stay relative to the namespace root, a directory's ending in `/`. An inode only a
snapshot keeps is not imported; a renamed inode a snapshot also keeps is imported under its current name.

## What the dataset holds

- `--hdfs-nameservice NAME` is required: the image does not record the namespace's name. The manifest's
  source is `hdfs://NAME`, a label Swath never resolves.
- The manifest's `origin` records the image (its file name, size and SHA-256), its layout version and codec,
  and its namespace and transaction IDs. With `--hdfs-version-file`, the VERSION file of the image's storage
  directory, it also records the cluster and block pool IDs; a VERSION file of another namespace is refused.
- An image records no time, so the manifest holds none. The transaction ID orders images of one namespace only.
- An image Hadoop's decoder would reject, or one whose namespace is not a tree of valid names, fails the
  import before anything is published. An image Swath does not read (a codec other than Hadoop's default
  or gzip codec, a layout from before Hadoop 2.7 or after 3.4) is refused, saying what to change. So is a
  key longer than 64 KiB (65,536 bytes). HDFS refuses to create a path longer than 8,000 characters,
  but renaming a directory can leave longer ones below it; the cap leaves room for those and bounds the
  memory a key takes.

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  only the keys under PREFIX (default: everything the source holds)

  The key of a directory of the image (a/b/): the dataset holds its subtree, keyed from the namespace root, and the manifest records it as the scope.

### HDFS image

- <a id="option-hdfs-blockpool-id"></a>[`--hdfs-blockpool-id ID`](#option-hdfs-blockpool-id)\
  the namespace's block pool ID (BP-...), for an image without its VERSION file; not checked against the image

  An image does not record its block pool, so Swath records the ID as given. A refresh through the NameNodes needs it to match the namespace's. Not with --hdfs-version-file, which records it.

- <a id="option-hdfs-nameservice"></a>[`--hdfs-nameservice NAME`](#option-hdfs-nameservice)\
  the namespace's name, the dataset's source hdfs://NAME (required)

  A label the manifest records: Swath never resolves or contacts it. Letters, digits, '.', '-', '\_' and ':'.

- <a id="option-hdfs-version-file"></a>[`--hdfs-version-file FILE`](#option-hdfs-version-file)\
  the VERSION file of the image's storage directory, whose cluster and block pool IDs the manifest records

  Its namespaceID must be the image's, or the import is refused.

### Output store

- <a id="option-output-azure-sas-token"></a>[`--output-azure-sas-token TOKEN`](#option-output-azure-sas-token)\
  a shared access signature for an Azure -o

- <a id="option-output-endpoint-url"></a>[`--output-endpoint-url URL`](#option-output-endpoint-url)\
  the endpoint of a bucket -o (default: the provider's)

- <a id="option-output-gcs-credentials-file"></a>[`--output-gcs-credentials-file FILE`](#option-output-gcs-credentials-file)\
  credentials for a GCS -o (default: Application Default Credentials)

- <a id="option-output-s3-profile"></a>[`--output-s3-profile NAME`](#option-output-s3-profile)\
  the shared config profile an S3 -o takes credentials (and region) from

- <a id="option-output-s3-region"></a>[`--output-s3-region NAME`](#option-output-s3-region)\
  the region of an S3 -o

### Performance

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  the encoded size a part is cut at (default `64MiB`)

- <a id="option-scratch"></a>[`--scratch DIR`](#option-scratch)\
  where temporary files go (default: in the output's workspace, or the system's for a bucket -o)

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  goroutines reading, sorting and encoding at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the import's JSON report to FILE (- for stdout)

<!-- flags:end -->

`swath import hdfs-fsimage` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

An HDFS image, with the VERSION file of its storage directory:

<!-- import-hdfs:begin -->
```sh
swath import hdfs-fsimage ./fsimage_0000000000000004242 -o warehouse --hdfs-nameservice analytics --hdfs-version-file ./VERSION
```
<!-- import-hdfs:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath list`](swath-list.md),
[`swath show`](swath-show.md), [HDFS](../sources/hdfs.md), [The Swath dataset format](../dataset.md)
