// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs_test

import (
	"context"
	"fmt"
	"log"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/hdfs"
)

// Open a namespace through its two NameNodes, page one directory of it,
// look up one path and close it. A directory's key ends in "/".
func Example() {
	ctx := context.Background()
	src, err := hdfs.Open(ctx, "prod", hdfs.Options{NameNodes: []string{"http://nn1.example.com:9870", "http://nn2.example.com:9870"}})
	if err != nil {
		log.Fatal(err)
	}
	defer src.Close()

	req := listing.PageRequest{Prefix: []byte("warehouse/"), Limit: 100}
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

	r, err := src.Lookup(ctx, []byte("warehouse/events"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(r.State)
}
