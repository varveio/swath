# Walk a source

Use the experimental `Source.Walk` to process every entry at or under a prefix without retaining the entire listing. A live walk reads the changing source over an interval. To read a saved listing, use the [inventory view](../../reader/README.md#the-inventory-view).

<a id="walks"></a>

## 1. Set the scope and deadline

[Open the source](open-a-source.md) and give the walk a context deadline. A flat bucket takes a literal prefix, including an object with exactly that key. A local or Azure hierarchical directory takes an empty prefix for the root or a directory key ending in `/`. An empty prefix on a bucket lists the whole bucket. Store requests may be billed to the bucket owner or requester-pays project.

S3 normally lists flat pages of up to 1,000 objects regardless of key depth. A worker can split a key range at a page boundary when workers are idle. One page can finish in one request. `WalkRequest.Workers` defaults to 64 on S3, GCS and Azure. One worker follows a single chain on a flat range walk. R2 and Vercel walk folder by folder, Azure hierarchical namespaces directory by directory. Concurrent walks keep independent work queues and share the source’s client and request limits. [Cloud source adapters](object-stores.md)

## 2. Consume each batch before returning

This example counts objects and their bytes under `logs/` in a loopback bucket. Each entry arrives once, in no guaranteed order. The callback runs serially on the goroutine that called `Walk`.

<!-- example: walk -->
```go
walkCtx, cancel := context.WithTimeout(ctx, time.Minute)
defer cancel()
var objects, size int64
res, err := src.Walk(walkCtx, listing.WalkRequest{Prefix: []byte("logs/")}, func(b listing.WalkBatch) error {
	for _, e := range b.Entries {
		objects++
		size += *e.Size
	}
	return nil
})
switch {
case errors.Is(err, context.DeadlineExceeded):
	fmt.Printf("not finished in a minute: at least %d objects, %d bytes\n", res.Entries, size)
case err != nil:
	panic(err)
default:
	fmt.Printf("%d objects, %d bytes, complete=%t\n", objects, size, res.Complete)
}
```

A batch is borrowed until the callback returns. Copy any keys, entries and pointed-to values you want to keep. Workers wait for the consumer. Returning an error from the callback stops the walk and returns that error unchanged after the workers stop. No callback runs after the walk returns. A worker panic becomes an error that may have no listing class. A panic in your callback propagates.

Each live entry is checked for scope, NUL in its key and required size before delivery. An S3 object without size fails with `listing.ErrInvalidPage`. The walk also checks that ranges do not overlap. A local walk can report an unreadable directory, a failed stat or a filesystem boundary as an `Unread` in its own batch. Inspect its key and classified reason before returning. The walk retains only the count. [Opened directories](local-directories.md)

## 3. Interpret the summary and error together

A nil error means traversal finished. `WalkSummary.Complete` also requires zero unread places and, for a saved listing, no unlocated gap in the covered scope. On failure the summary counts entries and unread places in batches the callback accepted before it stopped. Cancellation returns the context error even if every batch was delivered. A store entry that already failed the walk’s validation still returns `listing.ErrInvalidPage`, even if the context expired. Other store failures after cancellation yield the context error.

An object-store listing failure ends a walk. By default a page that exhausts the client’s retries returns `listing.ErrUnavailable`. To requeue exhausted pages after backoff, set `RequeueExhausted` and supply a deadline so your program bounds the wait. A page that spends its retries three times on answers that do not parse still ends the walk.

## Check it worked

The example’s three objects include the marker itself and one object in a nested folder. Their sizes sum to 25 bytes. The output assertion checks the object count, byte count and complete verdict. [Executable walk](../../source/s3/example_test.go)

## Next

[Summarize the entries by prefix and draw a size view](summarize-a-walk.md).
