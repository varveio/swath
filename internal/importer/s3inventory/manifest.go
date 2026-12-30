// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/objfile"
	objs3 "github.com/varveio/swath/objfile/s3"
)

const scheme = "s3://"

// The inventory formats S3 Inventory delivers (a manifest's fileFormat).
const (
	FormatCSV     = "CSV"
	FormatParquet = "PARQUET"
	FormatORC     = "ORC"
)

// Inventory is an S3 Inventory report as its manifest.json describes it:
// the bucket it lists, its format, its columns, when it was taken and its
// data files.
type Inventory struct {
	Manifest string    // the manifest's URI or absolute path
	Bucket   string    // sourceBucket: the bucket inventoried
	Format   string    // FormatCSV, FormatParquet or FormatORC
	Columns  []string  // the file schema's column names, as given
	Created  time.Time // creationTimestamp, zero if absent
	Files    []File
	// fieldAt is each column's field (fieldOf; -1: dropped), present the
	// fields some column holds.
	fieldAt []int
	present [nFields]bool
}

// File is one inventory data file.
type File = importer.File

// Dropped are the inventory's columns that the dataset does not keep.
func (inv *Inventory) Dropped() []string {
	out := []string{}
	for i, c := range inv.Columns {
		if f := inv.fieldAt[i]; f < 0 {
			out = append(out, c)
		}
	}
	return out
}

// HasVersions reports whether the inventory holds every version
// (version_id, is_latest and is_delete_marker columns).
func (inv *Inventory) HasVersions() bool {
	return inv.present[fVersionID] && inv.present[fIsLatest] && inv.present[fIsDeleteMarker]
}

// manifestJSON is manifest.json as S3 Inventory writes it.
type manifestJSON struct {
	SourceBucket      string `json:"sourceBucket"`
	DestinationBucket string `json:"destinationBucket"`
	CreationTimestamp string `json:"creationTimestamp"`
	FileFormat        string `json:"fileFormat"`
	FileSchema        string `json:"fileSchema"`
	Files             []struct {
		Key  string `json:"key"`
		Size int64  `json:"size"`
		MD5  string `json:"MD5checksum"`
	} `json:"files"`
}

// parseManifest reads a manifest's bytes; name is where it came from.
func parseManifest(b []byte, name string) (*Inventory, error) {
	var m manifestJSON
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("manifest %s: %w", name, err)
	}
	inv := &Inventory{Manifest: name, Bucket: m.SourceBucket, Format: strings.ToUpper(strings.TrimSpace(m.FileFormat))}
	switch {
	case inv.Bucket == "":
		return nil, fmt.Errorf("manifest %s: no sourceBucket", name)
	case inv.Format != FormatCSV && inv.Format != FormatParquet && inv.Format != FormatORC:
		return nil, fmt.Errorf("manifest %s: fileFormat %q is not CSV, Parquet or ORC", name, m.FileFormat)
	case m.Files == nil: // "files": [] is an empty bucket's report, imported as an empty dataset
		return nil, fmt.Errorf("manifest %s: no files list", name)
	}
	if m.CreationTimestamp != "" {
		ms, err := strconv.ParseInt(m.CreationTimestamp, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("manifest %s: creationTimestamp %q: %w", name, m.CreationTimestamp, err)
		}
		inv.Created = time.UnixMilli(ms).UTC()
		if !importer.StatesTime(inv.Created) {
			return nil, fmt.Errorf("manifest %s: creationTimestamp %q is not a time in milliseconds", name, m.CreationTimestamp)
		}
	}
	cols, err := schemaColumns(inv.Format, m.FileSchema)
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", name, err)
	}
	inv.Columns = cols
	for _, c := range cols {
		f := fieldOf(c)
		inv.fieldAt = append(inv.fieldAt, f)
		if f >= 0 {
			if inv.present[f] {
				return nil, fmt.Errorf("manifest %s: two columns are %s", name, fields[f].name)
			}
			inv.present[f] = true
		}
	}
	if !inv.present[fKey] {
		return nil, fmt.Errorf("manifest %s: the file schema has no key column", name)
	}
	for _, f := range m.Files {
		if f.Key == "" {
			return nil, fmt.Errorf("manifest %s: a file without a key", name)
		}
		inv.Files = append(inv.Files, File{Key: f.Key, Size: f.Size, MD5: strings.ToLower(f.MD5)})
	}
	return inv, nil
}

var parquetField = regexp.MustCompile(`(?:required|optional|repeated)\s+\w+\s+([A-Za-z_][A-Za-z0-9_]*)`)

// schemaColumns are a fileSchema's column names: CSV's comma-separated
// list ("Bucket, Key, Size"), ORC's struct<name:type,...>, or Parquet's
// message s3.inventory { required binary bucket (UTF8); ... }.
func schemaColumns(format, s string) ([]string, error) {
	var cols []string
	switch format {
	case FormatCSV:
		for _, c := range strings.Split(s, ",") {
			if c = strings.TrimSpace(c); c != "" {
				cols = append(cols, c)
			}
		}
	case FormatORC:
		inner := strings.TrimSpace(s)
		inner = strings.TrimSuffix(strings.TrimPrefix(inner, "struct<"), ">")
		for _, part := range strings.Split(inner, ",") {
			if name, _, ok := strings.Cut(part, ":"); ok {
				cols = append(cols, strings.TrimSpace(name))
			}
		}
	case FormatParquet:
		for _, m := range parquetField.FindAllStringSubmatch(s, -1) {
			cols = append(cols, m[1])
		}
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("fileSchema %.80q names no columns", s)
	}
	return cols, nil
}

// SourceOptions read an inventory in S3: the bucket's region, the shared
// config profile, an S3-compatible endpoint (path-style), and anonymous
// requests for a public bucket.
type SourceOptions struct {
	Region    string
	Profile   string // the shared config profile the credentials (and, without Region, the region) come from
	Endpoint  string
	Anonymous bool
}

// manifestKey is the manifest's key for an s3:// SOURCE's key: the key of
// a .json, else the manifest.json under the prefix it names, its bytes
// kept as given (a "//" in it is part of S3's key, not a separator).
func manifestKey(key string) string {
	if strings.HasSuffix(key, ".json") {
		return key
	}
	if key != "" && !strings.HasSuffix(key, "/") {
		key += "/"
	}
	return key + "manifest.json"
}

// openBucket opens bucket at the endpoint a listing with the same
// flags and AWS settings would use, and as it does: path-style at a custom
// one, one that may carry a credential refused, unquoted, and by its rules
// for the credentials (client.SDKConfig).
func openBucket(ctx context.Context, bucket string, o SourceOptions) (objfile.Opener, error) {
	if o.Endpoint == "" {
		var err error
		if o.Endpoint, _, err = client.ConfiguredEndpoint(ctx, o.Profile, ""); err != nil {
			return nil, fmt.Errorf("S3 configuration: %w", err)
		}
	}
	base, err := client.BaseEndpoint(o.Endpoint)
	if err != nil {
		return nil, err
	}
	cfg, err := client.SDKConfig(ctx, client.Config{Endpoint: o.Endpoint, Region: o.Region, Profile: o.Profile, Anonymous: o.Anonymous})
	if err != nil {
		return nil, fmt.Errorf("S3 configuration: %w", err)
	}
	c := awss3.NewFromConfig(cfg, func(so *awss3.Options) {
		// Each file copied is checked against the manifest's MD5 itself.
		so.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		so.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		so.BaseEndpoint, so.UsePathStyle = base, base != nil
	})
	return objs3.New(c, bucket), nil
}

// localManifest is the manifest src names: a manifest.json, or a directory
// holding one.
func localManifest(src string) (string, error) {
	p, err := filepath.Abs(src)
	if err != nil {
		return "", err
	}
	if fi, err := os.Stat(p); err == nil && fi.IsDir() {
		p = filepath.Join(p, "manifest.json")
	}
	return p, nil
}

// readLocal reads the manifest src names (localManifest).
func readLocal(src string) (*Inventory, error) {
	p, err := localManifest(src)
	if err != nil {
		return nil, err
	}
	b, err := importer.ReadManifest(p)
	if err != nil {
		return nil, err
	}
	return parseManifest(b, p)
}

// beside are the places the data file of a key may be, of a local manifest:
// data/NAME, NAME, or ../data/NAME, as S3 Inventory lays out a report's date
// folder and its data folder. NAME is the key's last element, by the
// platform's separators (on Windows a \ too), so no key names a file outside
// those directories.
func (inv *Inventory) beside(key string) []string {
	dir, base := filepath.Dir(inv.Manifest), filepath.Base(key)
	return []string{filepath.Join(dir, "data", base), filepath.Join(dir, base), filepath.Join(dir, "..", "data", base)}
}

// regular is the first of paths that is a regular file; nil: none is.
func regular(paths []string) (string, os.FileInfo) {
	for _, p := range paths {
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() {
			return p, fi
		}
	}
	return "", nil
}

// inputs are the local manifest source names and the data files of its report
// (importer.Kind.Inputs). A pipe is not read: the import could not read it
// again.
func inputs(source string, _ *pflag.FlagSet) []string {
	if strings.Contains(source, "://") {
		return nil
	}
	p, err := localManifest(source)
	if err != nil {
		return nil
	}
	out := []string{p}
	if _, fi := regular(out); fi == nil {
		return out
	}
	inv, err := readLocal(source)
	if err != nil {
		return out
	}
	for _, f := range inv.Files {
		if p, fi := regular(inv.beside(f.Key)); fi != nil {
			out = append(out, p)
		}
	}
	return out
}

// load reads the manifest src names: a local one (readLocal), whose data
// files are found beside it, or in bucket, at root, a manifest.json or the
// prefix holding it, whose files are copied (job.produce).
func load(ctx context.Context, src, root string, bucket objfile.Opener) (*Inventory, error) {
	if bucket != nil {
		key := manifestKey(strings.TrimPrefix(strings.TrimPrefix(src, root), "/"))
		b, _, err := objfile.ReadObject(ctx, bucket, key, importer.MaxManifestBytes)
		if err != nil {
			return nil, fmt.Errorf("read %s/%s: %w", root, key, err)
		}
		return parseManifest(b, root+"/"+key)
	}
	inv, err := readLocal(src)
	if err != nil {
		return nil, err
	}
	// The files found, compared as files: two names may be of one. Only those
	// of one size and time can be.
	type stat struct{ size, modified int64 }
	seen := map[stat][]os.FileInfo{}
	for i := range inv.Files {
		f := &inv.Files[i]
		base := filepath.Base(f.Key)
		tried := inv.beside(f.Key)
		var found os.FileInfo
		if f.Path, found = regular(tried); found == nil {
			return nil, fmt.Errorf("manifest %s: data file %s not found (looked at %s)", inv.Manifest, base, strings.Join(tried, ", "))
		}
		if err := f.Is(found.Size()); err != nil {
			return nil, fmt.Errorf("manifest %s: data file %s: %w", inv.Manifest, f.Path, err)
		}
		at := stat{found.Size(), found.ModTime().UnixNano()}
		if slices.ContainsFunc(seen[at], func(fi os.FileInfo) bool { return os.SameFile(fi, found) }) {
			// In place of another, whose rows would be missed.
			return nil, fmt.Errorf("manifest %s: it names the data file %s twice", inv.Manifest, base)
		}
		seen[at] = append(seen[at], found)
	}
	return inv, nil
}
