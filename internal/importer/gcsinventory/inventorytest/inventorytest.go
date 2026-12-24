// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package inventorytest makes GCS inventory reports as Storage Insights
// writes them, of the rows a test gives (test support; nothing in the tool
// imports it).
package inventorytest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

// The bucket a report is written to, its directory there (whose bucket= is
// not a column), and its manifest there.
const (
	Dest     = "reports"
	Dir      = "logs/bucket=other/date=2026-12-01/"
	Manifest = Dir + "6b1f_2026-12-01T00:00_manifest.json"
)

// Snapshot is when the reports' listings were taken.
var Snapshot = time.Date(2026, 12, 1, 1, 51, 50, 0, time.UTC)

// Row is an object's row of a shard: every field a report can have, in its
// order and type.
type Row struct {
	Project                 *int64     `parquet:"project,optional"`
	Bucket                  *string    `parquet:"bucket,optional"`
	Name                    *string    `parquet:"name,optional"`
	Location                *string    `parquet:"location,optional"`
	Size                    *uint64    `parquet:"size,optional"`
	TimeCreated             *time.Time `parquet:"timeCreated,optional,timestamp(microsecond)"`
	TimeDeleted             *time.Time `parquet:"timeDeleted,optional,timestamp(microsecond)"`
	Updated                 *time.Time `parquet:"updated,optional,timestamp(microsecond)"`
	StorageClass            *string    `parquet:"storageClass,optional"`
	ETag                    *string    `parquet:"etag,optional"`
	RetentionExpirationTime *time.Time `parquet:"retentionExpirationTime,optional,timestamp(microsecond)"`
	CRC32C                  *string    `parquet:"crc32c,optional"`
	MD5Hash                 *string    `parquet:"md5Hash,optional"`
	Generation              *int64     `parquet:"generation,optional"`
	Metageneration          *int64     `parquet:"metageneration,optional"`
	ContentType             *string    `parquet:"contentType,optional"`
	ContentEncoding         *string    `parquet:"contentEncoding,optional"`
	TimeStorageClassUpdated *time.Time `parquet:"timeStorageClassUpdated,optional,timestamp(microsecond)"`
}

// Object is a live object's row, of bucket logs, with the values every
// object has.
func Object(name string, generation int64) Row {
	return Row{Project: new(int64(1)), Bucket: new("logs"), Name: &name, Location: new("us-east1"), Size: new(uint64(5)),
		TimeCreated: new(time.Date(2026, 11, 5, 1, 2, 3, 4e6, time.UTC)), Updated: new(time.Date(2026, 11, 6, 1, 2, 3, 456e6, time.UTC)),
		StorageClass: new("STANDARD"), ETag: new(fmt.Sprintf("e%d", generation)), Generation: &generation, Metageneration: new(int64(1)),
		TimeStorageClassUpdated: new(time.Date(2026, 11, 5, 1, 2, 3, 4e6, time.UTC))}
}

// Report is the objects, by key, of a report on bucket logs with the shards
// given, its manifest edited by edit (nil: not).
func Report(t *testing.T, edit func(m, config map[string]any), shards ...[]Row) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	names, rows := []string{}, 0
	for i, s := range shards {
		var b bytes.Buffer
		if err := parquet.Write(&b, s); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("%s6b1f_2026-12-01T01:51_%d.parquet", Dir, i)
		files[key] = b.Bytes()
		names = append([]string{"gs://" + Dest + "/" + key}, names...) // in no order
		rows += len(s)
	}
	var fields []string
	for _, c := range parquet.SchemaOf(Row{}).Columns() {
		fields = append(fields, c[0])
	}
	config := map[string]any{"metadataFields": fields, "storageFilters": map[string]any{"bucket": "logs"},
		"storageDestinationOptions": map[string]any{"bucket": Dest, "destinationPath": "logs/bucket=other/date={{date}}"}}
	m := map[string]any{
		"reportConfig":     map[string]any{"name": "projects/1/locations/us-east1/reportConfigs/6b1f", "parquetOptions": map[string]any{}, "objectMetadataReportOptions": config},
		"recordsProcessed": strconv.Itoa(rows), "snapshotTime": Snapshot.Format(time.RFC3339), "targetDatetime": map[string]any{"year": 2026, "month": 12, "day": 1},
		"reportNames": names, "shardsCount": strconv.Itoa(len(shards)),
	}
	if edit != nil {
		edit(m, config)
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	files[Manifest] = b
	return files
}

// Local writes a report's files, by their base names, to a directory whose
// name DuckDB could take for a column, and returns the manifest's path.
func Local(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "bucket=other")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for key, b := range files {
		if runtime.GOOS == "windows" { // no file name has a colon there
			key, b = strings.ReplaceAll(key, ":", "-"), bytes.ReplaceAll(b, []byte("T01:51_"), []byte("T01-51_"))
		}
		if err := os.WriteFile(filepath.Join(dir, path.Base(key)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	m, err := filepath.Glob(filepath.Join(dir, "*_manifest.json"))
	if err != nil || len(m) != 1 {
		t.Fatal(m, err)
	}
	return m[0]
}
