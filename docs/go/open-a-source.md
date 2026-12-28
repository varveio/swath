# Open a live source

Use the experimental `source` package to read one location while your program runs. It links the providers you import and needs neither the command, its flags nor the Parquet writer. Its pages, point lookups and walks observe the source during each call. For repeatable reads and summaries of saved rows, open an [inventory view](../../reader/README.md#the-inventory-view).

<a id="require-the-library"></a>

## 1. Require the library

In your program’s Go module, require `github.com/varveio/swath` at a revision that exports the operations you need. The four packages `reader`, `objfile`, `source` and `command` now belong to that module. Go builds the packages your program imports. This example selects the latest release.

<!-- example: require -->
```sh
go get github.com/varveio/swath@latest
```

In 0.4.0 and 0.5.0-rc.1, `reader` and `objfile` had separate module versions. An ambiguous import during migration means Go found the package in two modules. To upgrade and remove both old requirements in one step, run this command. [Module versioning](../../RELEASING.md#versioning)

<!-- example: migrate -->
```sh
go get github.com/varveio/swath@latest github.com/varveio/swath/reader@none github.com/varveio/swath/objfile@none
```

<a id="open-by-address"></a>

## 2. Open the location

Import a provider such as `github.com/varveio/swath/source/s3` for its side effect if you only use it through `source.Open`. For example, `import _ "github.com/varveio/swath/source/s3"`. Import several, or import `github.com/varveio/swath/source/all` to register them all. You can also call the provider’s own `Open` to have Go check its options. Each provider reads only its fields in `source.Options`.

Here `bucket.URL` is the endpoint of a local S3-compatible server. Options one provider alone reads are in its group: `S3`, `GCS` or `Azure`. For an AWS bucket, give only `S3.Region` (or none): credentials come from the environment as for the command ([S3 credentials](../sources/s3.md#authentication-and-permissions)). Replace `media` with your bucket name. Opening the source builds its client and can load credentials. It sends no bucket listing. A missing or inaccessible S3 bucket fails on the first read.

<!-- example: open -->
```go
src, err := source.Open(ctx, "s3://media", source.Options{
	Endpoint: bucket.URL, Anonymous: true,
	S3: source.S3Options{Region: "us-east-1", PathStyle: true},
})
if err != nil {
	panic(err)
}
defer src.Close()
```

Use `s3://BUCKET`, `gs://BUCKET`, `az://ACCOUNT/CONTAINER` or `vercel://store_ID`, optionally with one trailing slash. Supply the key prefix in each request. An unknown scheme, extra path component, missing name, NUL, query, fragment or user information in the authority returns `listing.ErrInvalidRequest`. A known provider missing from the build returns `listing.ErrUnsupported` and names the import to add. A local directory uses [a handle your program owns](local-directories.md).

### Take the options from a person or a file

A program whose users choose the store need not know each provider. `source.Protocols` describes those it links: the parts of an address, `Capabilities` (`List`, `Live` and `Refresh`), and each option’s name, type, repetition (`Repeated`), help and class. Listing-only protocols such as HDFS (`github.com/varveio/swath/source/hdfs`) have `List` true and `Live` and `Refresh` false; `Open` and `RequestURL` return `listing.ErrUnsupported` for them, while `command.ListOptions.Connection` accepts their decoded options. `Options.CanRefresh(scheme)` reports connection-effective refresh support (false for HDFS and for conflicting S3 compatibility settings such as `compat=s3` on a recognized R2 endpoint; true for R2 with default or `compat=r2`). `source.DecodeOptions` turns single-valued text options into `source.Options`, and `source.DecodeOptionValues` accepts repeated options such as HDFS `namenode` in order, for the protocol whose address has the `Scheme` you give (`s3`, `gs`, `az`, `vercel` or `hdfs`):

<!-- example: options -->
```go
opts, err := source.DecodeOptions("s3", map[string]string{"region": "eu-west-1", "profile": "archive"})
if err != nil {
	panic(err)
}
```

A refused option is a `*source.OptionError` that names it. Decoding reads no file, environment variable or network, so `Open` can still refuse the result. An `Anonymous` read and the request limits are your program’s to set.

Check each option’s `Class` before you take its value from someone else. `ClassPlain` is a fact about the store. `ClassEndpoint` chooses a host that your machine sends signed requests to, and `ClassCredentialRef` names credentials it holds. Take a `ClassLocal` option, or one whose class you do not know, only from whoever runs the machine. An option with `Destination` can change the host that requests go to, also when it is plain: an S3 `region` selects another of AWS’s. An option with `Costs` can move the charges for requests to your account, or to the project it names.

### Expand shorthand addresses

`Protocol.Aliases` lists each provider’s shorthand schemes (for S3: `b2://`, `r2://`, `t3://` and `tigris://`), their static `Defaults`, `Resolution` mode and `SupportsAnonymous` flag. `source.ExpandAlias(address, values)` expands a shorthand address and text options offline without reading the environment, configuration files or the network. `ExpandedAlias.Address` preserves any literal key suffix after the bucket byte-for-byte; `source.Open` and `source.RequestURL` still take only the bucket address, with any key prefix passed in each request. `ExpandedAlias.AnonymousSafe` is true only when expansion completed offline to a provider-owned destination supporting anonymous access, with no explicit `endpoint_url`, credential or local options.

When `ExpandedAlias.Pending` is non-nil (`b2://` without a region or endpoint, or `r2://` without an endpoint), pass the immutable `*source.AliasLookup` to `source.ResolveAlias(ctx, exp.Pending, opts)` to perform reader-side discovery (configured endpoints, `CLOUDFLARE_ACCOUNT_ID`, or Backblaze’s `b2_authorize_account`). `ResolveAlias` inherits `profile`, `credentials_file` and `ca_bundle` supplied to `ExpandAlias` and refuses contradictory values in `ResolveAliasOptions`.

## 3. Check the destination

Before opening, `source.RequestURL` resolves the scheme, host and port with the same provider registrations and endpoint settings, without retrieving credentials or sending a request. For Azure it resolves the Blob service endpoint.

After opening, `src.Describe(ctx)` returns the request URL and available placement facts. Location, placement kind and extra locations use lowercase provider spellings. Missing facts stay empty. Each placement read takes at most one attempt.

| Source | What Describe can read |
| --- | --- |
| S3 | [HeadBucket](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html) supplies the `x-amz-bucket-region` header, even on a temporary or permanent redirect without following it. General-purpose buckets require list permission. Placement kind and extra locations stay empty. |
| GCS | With `storage.buckets.get`, reads location, placement kind and custom dual-region members. |
| Azure / Vercel | Blob service destination / fixed Vercel list endpoint. Neither provides location. |
| Local | Empty description. |

Match placement errors with `errors.Is`: missing bucket, denied access and other failures map to `listing.ErrNotFound`, `ErrAuth` and `ErrUnavailable`. Cancellation returns the context error. For S3 and GCS, `source.PlacementFailureDetails` unwraps the class, transient flag and HTTP status (0 without an answer). It returns false for other errors, including cancellation. The observer also receives the failure class and available status. [Source contract](../../source/source.go)

<a id="open-page-look-up-close"></a>

## Check it worked

Read one page and look up a known key before relying on the source. The [executable example](../../source/s3/example_test.go) reads a marker, an object and a child prefix from the local server, then confirms the object is present. A source shares its client and request limits across concurrent calls. Close it after the last call.

## Next

- [Page through a level and interpret a lookup](pages-and-lookups.md).
- [Choose provider options and permissions](object-stores.md).
- [Walk all entries under a prefix](walk-a-source.md).
