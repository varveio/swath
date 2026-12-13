// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/objfile"
	objs3 "github.com/varveio/swath/objfile/s3"
)

// The inventory formats S3 Inventory delivers (a manifest's fileFormat).
const (
	FormatCSV     = "CSV"
	FormatParquet = "PARQUET"
	FormatORC     = "ORC"
)

// maxManifestBytes bounds a manifest.json read: a report of 100,000 files
// is about 20 MB.
const maxManifestBytes = 64 << 20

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
type File struct {
	Key  string // as the manifest names it: the destination bucket's key
	Size int64  // as the manifest gives it (0 when absent)
	MD5  string // MD5checksum, lowercase hex ("" when absent)
	// Path is the local file read: found beside a local manifest, or
	// staged from S3 (Stage).
	Path string
}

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

// Bytes are the data files' bytes, as the manifest gives them.
func (inv *Inventory) Bytes() int64 {
	var n int64
	for _, f := range inv.Files {
		n += f.Size
	}
	return n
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

// isS3 reports whether src is an s3:// URI.
func isS3(src string) bool { return strings.HasPrefix(src, "s3://") }

// splitS3 is an s3:// URI's bucket and key. Credentials or a query in its
// authority (s3://user:secret@bucket) are refused, never echoed, and so
// is a bucket with a space in it.
func splitS3(src string) (bucket, key string, err error) {
	rest := strings.TrimPrefix(src, "s3://")
	bucket, key, _ = strings.Cut(rest, "/")
	switch {
	case bucket == "":
		return "", "", fmt.Errorf("%s: no bucket", src)
	case strings.ContainsAny(bucket, "@?#:"):
		return "", "", fmt.Errorf("%s: not a bucket name; the s3:// SOURCE takes no credentials or query (they come from the environment)", registry.RedactPlace(src))
	case strings.ContainsFunc(bucket, unicode.IsSpace):
		return "", "", fmt.Errorf("%s: not a bucket name", registry.RedactPlace(src))
	}
	return bucket, key, nil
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

// readLocalManifest reads a local manifest, refusing one over maxManifestBytes
// as a remote read does.
func readLocalManifest(p string) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxManifestBytes {
		return nil, fmt.Errorf("manifest %s: %w: over %d bytes", p, objfile.ErrTooLarge, maxManifestBytes)
	}
	return b, nil
}

// remoteSource reads an inventory's objects in its destination bucket.
type remoteSource struct {
	bucket string
	opener objfile.Opener
}

func openRemoteSource(ctx context.Context, bucket string, o SourceOptions) (*remoteSource, error) {
	var opts []func(*config.LoadOptions) error
	if o.Region != "" {
		opts = append(opts, config.WithRegion(o.Region))
	}
	if o.Profile != "" {
		opts = append(opts, config.WithSharedConfigProfile(o.Profile))
	}
	if o.Anonymous {
		opts = append(opts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("S3 configuration: %w", err)
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	client := awss3.NewFromConfig(cfg, func(so *awss3.Options) {
		// Staging checks each file against the manifest's MD5 itself.
		so.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		so.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		if o.Endpoint != "" {
			so.BaseEndpoint = aws.String(o.Endpoint)
			so.UsePathStyle = true
		}
	})
	return &remoteSource{bucket: bucket, opener: objs3.New(client, bucket)}, nil
}

// Load reads the manifest src names: a local manifest.json, a directory
// holding one, or an s3:// URI of a manifest.json or of the prefix holding
// it. A local manifest's data files are found beside it (data/NAME, NAME,
// or ../data/NAME, as S3 Inventory lays out a report's date folder and its
// data folder); a remote one's are staged by Stage.
func Load(ctx context.Context, src string, o SourceOptions) (*Inventory, *remoteSource, error) {
	if isS3(src) {
		bucket, key, err := splitS3(src)
		if err != nil {
			return nil, nil, err
		}
		key = manifestKey(key)
		rs, err := openRemoteSource(ctx, bucket, o)
		if err != nil {
			return nil, nil, err
		}
		b, _, err := objfile.ReadObject(ctx, rs.opener, key, maxManifestBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("read s3://%s/%s: %w", bucket, key, err)
		}
		inv, err := parseManifest(b, "s3://"+bucket+"/"+key)
		return inv, rs, err
	}
	p, err := filepath.Abs(src)
	if err != nil {
		return nil, nil, err
	}
	if fi, err := os.Stat(p); err == nil && fi.IsDir() {
		p = filepath.Join(p, "manifest.json")
	}
	b, err := readLocalManifest(p)
	if err != nil {
		return nil, nil, err
	}
	inv, err := parseManifest(b, p)
	if err != nil {
		return nil, nil, err
	}
	dir := filepath.Dir(p)
	for i := range inv.Files {
		base := path.Base(inv.Files[i].Key)
		tried := []string{filepath.Join(dir, "data", base), filepath.Join(dir, base), filepath.Join(dir, "..", "data", base)}
		for _, c := range tried {
			if fi, err := os.Stat(c); err == nil && fi.Mode().IsRegular() {
				inv.Files[i].Path = c
				break
			}
		}
		if inv.Files[i].Path == "" {
			return nil, nil, fmt.Errorf("manifest %s: data file %s not found (looked at %s)", p, base, strings.Join(tried, ", "))
		}
	}
	return inv, nil, nil
}

// stageChunk is the bytes of one ranged read when staging a file.
const stageChunk = 8 << 20

// Stage copies the inventory's data files from S3 into dir, at most
// parallel at once, each checked against the manifest's size and MD5, and
// sets their Path.
func (rs *remoteSource) Stage(ctx context.Context, inv *Inventory, dir string, parallel int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sem := make(chan struct{}, max(1, parallel))
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for i := range inv.Files {
		f := &inv.Files[i]
		f.Path = filepath.Join(dir, fmt.Sprintf("%06d-%s", i, path.Base(f.Key)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			if err := rs.stageOne(ctx, f); err != nil {
				once.Do(func() { first = err; cancel(err) })
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return context.Cause(ctx)
}

func (rs *remoteSource) stageOne(ctx context.Context, f *File) error {
	obj, err := rs.opener.Open(ctx, f.Key)
	if err != nil {
		return fmt.Errorf("s3://%s/%s: %w", rs.bucket, f.Key, err)
	}
	defer obj.Close()
	if f.Size > 0 && obj.Size() != f.Size {
		return fmt.Errorf("s3://%s/%s: %d bytes, the manifest says %d", rs.bucket, f.Key, obj.Size(), f.Size)
	}
	out, err := os.Create(f.Path)
	if err != nil {
		return err
	}
	h := md5.New()
	r := io.NewSectionReader(obj.WithContext(ctx), 0, obj.Size())
	_, err = io.CopyBuffer(io.MultiWriter(out, h), r, make([]byte, max(1, min(stageChunk, obj.Size()))))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("stage s3://%s/%s: %w", rs.bucket, f.Key, err)
	}
	if sum := hex.EncodeToString(h.Sum(nil)); f.MD5 != "" && sum != f.MD5 {
		return fmt.Errorf("s3://%s/%s: MD5 %s, the manifest says %s", rs.bucket, f.Key, sum, f.MD5)
	}
	return nil
}

// errNoVersions refuses --all-versions of an inventory of current
// versions only.
var errNoVersions = errors.New("--all-versions needs an inventory of all versions (version_id, is_latest and is_delete_marker columns)")
