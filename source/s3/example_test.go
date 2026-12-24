// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/s3"
)

// exampleBucket serves a marker, a direct child and a nested object on loopback.
func exampleBucket() *httptest.Server {
	b := s3mem.New()
	if err := b.CreateBucket("media"); err != nil {
		panic(err)
	}
	for _, key := range []string{"logs/", "logs/a", "logs/archive/b"} {
		if _, err := b.PutObject("media", key, nil, strings.NewReader(key), int64(len(key)), nil); err != nil {
			panic(err)
		}
	}
	return httptest.NewServer(s3test.Handler(b))
}

// Open a bucket, page one level of it, look up one key and close it. A
// page's token continues the level; a lookup that cannot tell is unknown,
// never absent.
func Example() {
	ctx := context.Background()
	bucket := exampleBucket()
	defer bucket.Close()
	src, err := source.Open(ctx, "s3://media", source.Options{
		Endpoint: bucket.URL, Anonymous: true,
		S3: source.S3Options{Region: "us-east-1", PathStyle: true},
	})
	if err != nil {
		panic(err)
	}
	defer src.Close()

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
	// Output:
	// an object at exactly logs/
	// object logs/a
	// prefix logs/archive/
	// present logs/a
}

// Walk everything under a prefix, in parallel, for at most a minute:
// count the objects and their bytes. A walk sets no limit of its own; the
// caller stops it by cancelling its context, and the summary says whether
// it finished.
func Example_walk() {
	ctx := context.Background()
	bucket := exampleBucket()
	defer bucket.Close()
	src, err := s3.Open(ctx, "media", s3.Options{
		Endpoint: bucket.URL, Region: "us-east-1", PathStyle: true, Anonymous: true,
	})
	if err != nil {
		panic(err)
	}
	defer src.Close()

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
	// Output:
	// 3 objects, 25 bytes, complete=true
}
