// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"testing"
	"time"

	"github.com/varveio/swath/internal/importer/gcsinventory/inventorytest"
	"github.com/varveio/swath/internal/importer/importertest"
)

// gcsInventory is a report in two shards on bucket logs, which holds
// insightsObject's objects of the names given, in the order of their bytes.
func gcsInventory(t *testing.T, names ...string) map[string][]byte {
	t.Helper()
	shards := make([][]inventorytest.Row, 2)
	for i, n := range names {
		o := listedObject(insightsObject(i, n)) // the report has the checksums as a listing does
		text := func(field string) *string {
			if s, ok := o[field].(string); ok {
				return &s
			}
			return nil
		}
		row := insightsObject(i, n)
		r := inventorytest.Object(n, row["generation"].(int64))
		r.Size, r.Metageneration = new(uint64(row["size"].(int64))), new(row["metageneration"].(int64))
		r.TimeCreated, r.Updated = new(row["timeCreated"].(time.Time)), new(row["updated"].(time.Time))
		r.ETag, r.StorageClass, r.ContentType, r.MD5Hash, r.CRC32C = text("etag"), text("storageClass"), text("contentType"), text("md5Hash"), text("crc32c")
		shards[i%2] = append(shards[i%2], r)
	}
	return inventorytest.Report(t, nil, shards...)
}

// TestGCSInventoryParity: a report has an object's checksums as a listing
// does, and its keys spread over its shards.
func TestGCSInventoryParity(t *testing.T) {
	listingParity(t, "gcs-inventory", inventorytest.Local(t, gcsInventory(t, parityNames()...)), "--duckdb", importertest.DuckDB(t))
}
