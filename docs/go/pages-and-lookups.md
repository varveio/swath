# Pages and lookups

Use `Source.Page` to browse one level and `Source.Lookup` to ask what exists at one exact key. The experimental live API and the saved inventory view share the [listing contract](../../reader/README.md#the-listing-contract). The returned page and lookup entries are yours to keep. A live traversal can observe additions and removals between calls.

## Pages

Give `listing.PageRequest` a positive `Limit` and a literal `Prefix`. Object stores group on `/` only. The prefix `a` can return `a.txt`, `a/` and `a0`. Use `a/` for that folder. Children are sorted by unsigned key bytes, including the trailing slash. A child of kind `prefix` tells you only that keys begin with it. On an inventory it can also carry `SubtreeEntries`, the count of entries under it (nil when unknown), and `Self`, the object at exactly its key. An object exactly at the requested prefix appears once, in `Self` on the page that reads it. A nil `Self` proves nothing about that key. An object-store prefix with no keys pages empty.

<!-- example: page -->
```go
req := listing.PageRequest{Prefix: []byte("logs/"), Limit: 1}
for {
	page, err := src.Page(ctx, req)
	if err != nil {
		panic(err)
	}
	if page.Self != nil {
		fmt.Printf("an object at exactly %s\n", page.Self.Key)
	}
	for _, e := range page.Entries {
		fmt.Println(e.Kind, string(e.Key))
	}
	if page.Next == "" {
		break
	}
	req.Token = page.Next
}
```

The example returns the marker at `logs/` as well as a direct object and a child prefix. `Limit` counts only children. The store can count the marker toward its own limit, so its page may hold one fewer child. Even an empty page can continue. Pass `Next` unchanged until it is empty. You may change `Limit` between calls.

An S3 page sends one delimiter listing including any client retries, with no request per child. Swath asks for at least two entries because some compatible stores end a level early at one (Tigris can return the folder marker alone as final). At limit one a token can reread the same answer and skip the already returned key. See the [provider-specific page sizes and ordering limits](object-stores.md).

Tokens are opaque, versioned and unsigned. Sign tokens you hand to untrusted callers. A mismatched token returns `listing.ErrInvalidToken` before a request. Live tokens bind the prefix and location, including the endpoint and, for S3, region. A [directory token](local-directories.md) identifies the directory. A [saved token](snapshot-rules.md#select-read-or-roll-back) can continue in another snapshot of the same listing.

Swath checks the level before returning it. A child outside the prefix, below another child, empty after the prefix, containing NUL, or invalid UTF-8 on an object store is `listing.ErrInvalidPage`. The returned keys must advance across pages. A malformed answer, excess children, a truncated answer with no continuation token, or a service token repeating the one just sent also fails. Some providers have a known ordering difference with a [distinct refusal](object-stores.md).

## Lookups

Handle the call’s error first, then switch on `LookupResult.State`. Present carries an entry. Absent requires proof. Unknown can have a classified `Reason`. Persist states by their string forms. The zero state is unknown. [Lookup contract](../../reader/listing/lookup.go)

For example, this lookup of the direct child reads its metadata. An authorization failure can leave the key unknown even when the call returns a result.

<!-- example: lookup -->
```go
r, err := src.Lookup(ctx, []byte("logs/a"))
if err != nil {
	panic(err)
}
switch {
case r.State == listing.LookupPresent:
	fmt.Println("present", string(r.Entry.Key))
case r.State == listing.LookupAbsent:
	fmt.Println("absent")
case errors.Is(r.Reason, listing.ErrAuth):
	fmt.Println("unknown: not authorized to tell")
default:
	fmt.Println("unknown:", r.Reason)
}
```

On S3 a successful HeadObject proves presence. After a missing object, HeadBucket must establish that the bucket exists. Without list permission S3 can answer 403 for a missing key. The 403 leaves the key unknown with `listing.ErrAuth`. A missing bucket also leaves it unknown, with `listing.ErrNotFound`. A probe that fails for another reason also leaves it unknown, with that failure as `Reason`. If the context ends during the probe, the call returns the context error. A page requires `s3:ListBucket`; a lookup needs `s3:GetObject` and also `s3:ListBucket` to prove absence.

## Evidence and errors

Live evidence records the start and finish of the observation. An unknown lookup or unfinished walk has nil `Evidence.Unlocated`. Bound calls with your context. An expired deadline returns `context.DeadlineExceeded`, subject to the [walk validation rule](walk-a-source.md).

Use `errors.Is` to classify read failures. Credential loading and authorization failures match `listing.ErrAuth`. A missing bucket matches `ErrNotFound`. An invalid request, including using the wrong S3 region, matches `ErrInvalidRequest` (the message names the region). Exhausted retries, including throttling, match `ErrUnavailable`. Protocol, token and unsupported-operation failures have their own classes. Source diagnostics redact credentials. [Error classes](../../reader/listing/errors.go)

Two refusals that match `listing.ErrUnsupported` also say why. `listing.ErrUnorderedLevel` is a page of a level the store does not promise in byte order and that is longer than the one answer that could be sorted: walk the prefix or read an inventory instead. `listing.ErrNotFlat` is an Azure account whose namespace is hierarchical where the call takes only a flat one, or cannot be established. An error of `command.List` matches `ErrNotFlat` too, but not `ErrUnsupported`. Match these, not the message, which can change in any release.

Attach an `objfile.Observer` with `objfile.WithObserver` to count attempts, including retries. S3 pages and walk requests are lists. Lookup’s HeadObject and HeadBucket are metadata requests. Cloud attempt errors expose class, available numeric HTTP status and recognized provider code or reason. Free-form response messages and reason phrases are omitted. Redaction preserves attempt and byte counts.
