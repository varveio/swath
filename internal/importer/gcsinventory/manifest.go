// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinventory

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/objfile"
)

const scheme = "gs://"

// inventory is a report as its manifest describes it.
type inventory struct {
	manifest string // its URI or absolute path
	bucket   string // the bucket inventoried
	fields   []gcsobject.Field
	dropped  []string // the report's fields the dataset does not keep
	rows     int64
	taken    time.Time
	shards   []importer.File
}

// manifestJSON is a manifest as Storage Insights writes it. Its counts are
// strings, as protobuf's JSON has 64-bit integers.
type manifestJSON struct {
	Config struct {
		Parquet *struct{} `json:"parquetOptions"`
		Objects struct {
			Fields  []string `json:"metadataFields"`
			Filters struct {
				Bucket string `json:"bucket"`
			} `json:"storageFilters"`
		} `json:"objectMetadataReportOptions"`
	} `json:"reportConfig"`
	Records int64     `json:"recordsProcessed,string"`
	Taken   time.Time `json:"snapshotTime"`
	Names   []string  `json:"reportNames"`
	Shards  int       `json:"shardsCount,string"`
}

// needed are the fields no import can do without: the dataset's own, which
// no live object's row may lack, the bucket every row is checked to be of,
// and what tells a noncurrent generation from a live object.
var needed = []string{"bucket", "name", "size", "updated", "generation", gcsobject.TimeDeleted}

// parseManifest reads a manifest's bytes; name is where it came from.
func parseManifest(b []byte, name string) (*inventory, error) {
	var m manifestJSON
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("manifest %s: %w", name, err)
	}
	inv := &inventory{manifest: name, bucket: m.Config.Objects.Filters.Bucket, dropped: []string{}, rows: m.Records, taken: m.Taken.UTC()}
	switch {
	case inv.bucket == "" || m.Taken.IsZero() || len(m.Names) == 0:
		return nil, fmt.Errorf("manifest %s: not one this version reads: it wants reportConfig with its storageFilters.bucket, snapshotTime and reportNames", name)
	case !importer.StatesTime(inv.taken):
		return nil, fmt.Errorf("manifest %s: snapshotTime %s: want a time from 1970 to 9999", name, inv.taken.Format(time.RFC3339Nano))
	case m.Config.Parquet == nil:
		return nil, fmt.Errorf("manifest %s: the report is not in Parquet (reportConfig.parquetOptions), the one format this version reads", name)
	case m.Shards != len(m.Names):
		return nil, fmt.Errorf("manifest %s: shardsCount is %d, reportNames has %d", name, m.Shards, len(m.Names))
	}
	has := m.Config.Objects.Fields
	for _, f := range needed {
		if !slices.Contains(has, f) {
			return nil, fmt.Errorf("manifest %s: the report has no %s field (metadataFields), which the import needs", name, f)
		}
	}
	for _, f := range gcsobject.Fields {
		if slices.Contains(has, f.Name) {
			inv.fields = append(inv.fields, f)
		}
	}
	for _, h := range has {
		if h != "bucket" && !slices.ContainsFunc(inv.fields, func(f gcsobject.Field) bool { return f.Name == h }) {
			inv.dropped = append(inv.dropped, h)
		}
	}
	for _, n := range m.Names {
		inv.shards = append(inv.shards, importer.File{Key: n})
	}
	return inv, nil
}

// shardPath is where the shard named key of the local manifest is: beside it.
func shardPath(manifest, key string) string {
	return filepath.Join(filepath.Dir(manifest), filepath.Base(key))
}

// inputs are the shards of the local manifest source (importer.Kind.Inputs).
// A pipe is not read: the import could not read it again.
func inputs(source string, _ *pflag.FlagSet) []string {
	if strings.Contains(source, "://") {
		return nil
	}
	source, err := filepath.Abs(source) // as load
	if err != nil {
		return nil
	}
	if fi, err := os.Stat(source); err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	b, err := importer.ReadManifest(source)
	if err != nil {
		return nil
	}
	inv, err := parseManifest(b, source)
	if err != nil {
		return nil
	}
	var out []string
	for _, f := range inv.shards {
		out = append(out, shardPath(source, f.Key))
	}
	return out
}

// load reads the manifest src names: a local one, whose shards are beside
// it, found by their names' last element, or an object of bucket, at root,
// which has its shards too.
func load(ctx context.Context, src, root string, bucket objfile.Opener) (*inventory, error) {
	var b []byte
	var err error
	if bucket != nil {
		key := strings.TrimPrefix(src, root+"/")
		b, _, err = objfile.ReadObject(ctx, bucket, key, importer.MaxManifestBytes)
	} else {
		if _, err := importer.Stat("MANIFEST", src); err != nil {
			return nil, err
		}
		if src, err = filepath.Abs(src); err == nil {
			b, err = importer.ReadManifest(src)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", src, err)
	}
	inv, err := parseManifest(b, src)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for i := range inv.shards {
		f := &inv.shards[i]
		at := f.Key
		if bucket == nil {
			at = filepath.Base(at)
		}
		if seen[at] { // in place of another, whose rows would be missed
			return nil, fmt.Errorf("manifest %s: it names the shard %s twice", src, registry.RedactPlace(f.Key))
		}
		seen[at] = true
		if bucket != nil {
			var ok bool
			if f.Key, ok = strings.CutPrefix(f.Key, root+"/"); !ok {
				return nil, fmt.Errorf("manifest %s: its shard %s is in another bucket", src, registry.RedactPlace(f.Key))
			}
			continue
		}
		// Errors and progress name the local file, not its URI, which may
		// hold user information.
		f.Key, f.Path = at, shardPath(src, f.Key)
		fi, err := os.Stat(f.Path)
		if err != nil {
			return nil, fmt.Errorf("manifest %s: a shard is not beside it: %w", src, err)
		}
		if !fi.Mode().IsRegular() { // a directory, or a pipe that never opens
			return nil, fmt.Errorf("manifest %s: its shard %s is not a regular file", src, f.Path)
		}
		f.Size = fi.Size()
	}
	return inv, nil
}
