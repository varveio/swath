// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel_test

import (
	"context"
	"fmt"
	"log"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/vercel"
)

// Open a store with the token in BLOB_READ_WRITE_TOKEN, page one level of
// it, look up one key and close it. A page's token continues the level; a
// lookup that cannot tell is unknown, never absent.
func Example() {
	ctx := context.Background()
	src, err := vercel.Open(ctx, "store_AbC123xyz", vercel.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer src.Close()

	req := listing.PageRequest{Prefix: []byte("uploads/"), Limit: 100}
	for {
		page, err := src.Page(ctx, req)
		if err != nil {
			log.Fatal(err)
		}
		for _, e := range page.Entries {
			fmt.Println(e.Kind, string(e.Key))
		}
		if page.Next == "" {
			break
		}
		req.Token = page.Next
	}

	r, err := src.Lookup(ctx, []byte("uploads/avatar.png"))
	if err != nil {
		log.Fatal(err)
	}
	switch r.State {
	case listing.LookupPresent:
		fmt.Println("present,", *r.Entry.Size, "bytes")
	case listing.LookupAbsent:
		fmt.Println("absent")
	default:
		fmt.Println("unknown:", r.Reason)
	}
}
