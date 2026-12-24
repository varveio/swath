// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer/gcsinsights/bigquerytest"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/reader"
)

var insightsSnapshot = time.Date(2026, 12, 1, 3, 4, 5, 0, time.UTC)

// insightsObject is the i-th object of a bucket as Storage Insights has it:
// the MD5 in hexadecimal, the CRC32C an integer.
func insightsObject(i int, name string) bigquerytest.Row {
	r := bigquerytest.Row{"bucket": "logs", "name": name, "size": int64(i) * 1000, "etag": fmt.Sprintf("CJ%dEAE=", i),
		"generation": int64(1700000000000000 + i), "metageneration": int64(1 + i%3), "storageClass": []string{"STANDARD", "NEARLINE"}[i%2],
		"crc32c": int64(uint32(i) * 0x9E3779B1), "timeCreated": time.UnixMilli(1764000000000 + int64(i)*1001).UTC(), "updated": time.UnixMilli(1765000000000 + int64(i)*999).UTC()}
	if i%4 != 0 { // a composed object has no MD5
		r["md5Hash"] = fmt.Sprintf("%032x", 1<<40+i*7919)
	}
	if i%3 != 0 {
		r["contentType"] = "text/plain"
	}
	return r
}

// insightsServer is a BigQuery with a Storage Insights dataset whose bucket
// logs holds objects of the names given, in the order of their bytes.
func insightsServer(t *testing.T, names ...string) *bigquerytest.Server {
	t.Helper()
	var rows []bigquerytest.Row
	for i, n := range names {
		rows = append(rows, insightsObject(i, n))
	}
	n := int64(len(rows))
	return bigquerytest.New(t, &bigquerytest.Server{PageRows: 100, Bills: 10 << 20, Results: map[string]bigquerytest.Result{
		"survey":  bigquerytest.Survey(insightsSnapshot, n, n, 0, 0),
		"objects": bigquerytest.Objects(t, false, rows...),
	}})
}

// insightsArgs is the command line, after the kind, that reads s's bucket.
func insightsArgs(s *bigquerytest.Server) []string {
	return []string{bigquerytest.Source, "--bucket", "logs", "--endpoint-url", s.Endpoint(), "--gcs-credentials-file", s.CredentialsFile()}
}

// parityNames are the names of a bucket's objects, in the order of their
// bytes.
func parityNames() []string {
	return slices.Sorted(slices.Values(append(gcstest.Keys(700), "a\uE000", "a\uFFFF", "a\U0001F600", "folder/", "with space&+%2F")))
}

// TestInsightsParity: a Storage Insights dataset spells an object's
// checksums otherwise than a listing.
func TestInsightsParity(t *testing.T) {
	listingParity(t, "gcs-insights", insightsArgs(insightsServer(t, parityNames()...))...)
}

// listingParity: a bucket's objects (insightsObject, of parityNames) listed
// by swath list gs:// and the same objects imported by kind, from what args
// give it, are the same rows in every column of the schema, and their
// manifests name the same source.
func listingParity(t *testing.T, kind string, args ...string) {
	t.Helper()
	captureStderr(t)
	names := parityNames()
	fake := gcstest.NewStrict(names)
	fake.Resource = func(i int, k string) map[string]any { return listedObject(insightsObject(i, k)) }
	dir := t.TempDir()
	listed, imported := filepath.Join(dir, "listed"), filepath.Join(dir, "imported")
	for _, args := range [][]string{
		{"list", "gs://logs", "--anonymous", "--endpoint-url", fake.Serve(t), "-o", listed, "-q"},
		append([]string{"import", kind, "-o", imported, "-q"}, args...),
	} {
		if err := dispatch(context.Background(), args, &bytes.Buffer{}); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
	}
	for _, member := range []string{"source", "scope", "collected", "committed_object_bytes"} {
		if l, i := swathMember(t, listed, member), swathMember(t, imported, member); l != i || l == "" {
			t.Errorf("%s: listed %s, imported %s", member, l, i)
		}
	}
	want, got := gcsRows(t, listed), gcsRows(t, imported)
	if len(want) != len(names) || !strings.Contains(strings.Join(want, "\n"), "crc32c=") {
		t.Fatalf("the listing has %d rows of %d", len(want), len(names))
	}
	for i := range max(len(want), len(got)) {
		if i >= len(want) || i >= len(got) || want[i] != got[i] {
			t.Fatalf("%d listed, %d imported; row %d differs:\n listed   %s\n imported %s", len(want), len(got), i, slices.Concat(want, make([]string, i+1))[i], slices.Concat(got, make([]string, i+1))[i])
		}
	}
}

// swathMember is a member of the manifest's extensions.swath, compact.
func swathMember(t *testing.T, dir, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Extensions struct {
			Swath map[string]json.RawMessage `json:"swath"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if raw := m.Extensions.Swath[name]; raw != nil {
		if err := json.Compact(&out, raw); err != nil {
			t.Fatal(err)
		}
	}
	return out.String()
}

// listedObject is r as the JSON API lists it: numbers as strings, the MD5
// and the CRC32C's four big-endian bytes in base64.
func listedObject(r bigquerytest.Row) map[string]any {
	const ms = "2006-01-02T15:04:05.000Z"
	num := func(c string) string { return strconv.FormatInt(r[c].(int64), 10) }
	o := map[string]any{"kind": "storage#object", "bucket": "logs", "name": r["name"], "size": num("size"), "etag": r["etag"], "generation": num("generation"),
		"metageneration": num("metageneration"), "storageClass": r["storageClass"], "timeCreated": r["timeCreated"].(time.Time).Format(ms), "updated": r["updated"].(time.Time).Format(ms),
		"crc32c": base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, uint32(r["crc32c"].(int64))))}
	if v, ok := r["md5Hash"].(string); ok {
		b, _ := hex.DecodeString(v)
		o["md5Hash"] = base64.StdEncoding.EncodeToString(b)
	}
	if v, ok := r["contentType"]; ok {
		o["contentType"] = v
	}
	return o
}

// gcsRows are the rows of the dataset in dir, every column of
// gcs-objects/v1, as text.
func gcsRows(t *testing.T, dir string) []string {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	spec, _ := reader.Schema(reader.GCSObjectsV1)
	var cols []string
	for _, c := range spec.Columns {
		cols = append(cols, c.Name)
	}
	var out []string
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: cols}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			r := b.Row(i)
			s := strconv.Quote(string(r.Key))
			for j, c := range r.Columns {
				if v := r.Values[j]; v.IsNull() {
					s += " " + c + " null"
				} else if v.Kind() == seekparquet.Int64Value(0).Kind() {
					s += fmt.Sprintf(" %s=%d", c, v.Int64())
				} else {
					s += fmt.Sprintf(" %s=%q", c, v.Bytes())
				}
			}
			out = append(out, s)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
