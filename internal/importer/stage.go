// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/objfile"
)

// MaxManifestBytes bounds a report's manifest: an S3 Inventory of 100,000
// files has one of about 20 MB.
const MaxManifestBytes = 64 << 20

// ReadManifest reads a local manifest, refusing one over MaxManifestBytes
// as a remote read does.
func ReadManifest(p string) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > MaxManifestBytes {
		return nil, fmt.Errorf("manifest %s: %w: over %d bytes", p, objfile.ErrTooLarge, MaxManifestBytes)
	}
	return b, nil
}

// File is a data file of a store's report.
type File struct {
	Key  string // its name in the bucket the report was delivered to
	Size int64  // 0 when the manifest does not give it, until Stage has
	MD5  string // lowercase hex ("" when the manifest does not give it)
	// Path is the local file read: found beside a local manifest, or
	// staged (Stage).
	Path string
}

// stageChunk is the bytes of one ranged read when staging a file.
const stageChunk = 8 << 20

// Stage copies files from the bucket at root (s3://BUCKET), which o opens,
// into dir, a few at once even with few workers, each checked against the size and MD5
// its manifest gives, and sets their Path: dir/N-NAME, NAME the key's last
// element by the platform's separators, without the colon Windows does not
// allow. The first failure stops the rest.
func Stage(ctx context.Context, root string, o objfile.Opener, files []File, dir string, workers int) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(min(16, max(4, workers)))
	for i := range files {
		f := &files[i]
		f.Path = filepath.Join(dir, fmt.Sprintf("%06d-%s", i, strings.ReplaceAll(filepath.Base(f.Key), ":", "_")))
		g.Go(func() error {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return stageOne(ctx, root, o, f)
		})
	}
	return g.Wait()
}

func stageOne(ctx context.Context, root string, o objfile.Opener, f *File) error {
	obj, err := o.Open(ctx, f.Key)
	if err != nil {
		return fmt.Errorf("%s/%s: %w", root, f.Key, err)
	}
	defer obj.Close()
	if f.Size > 0 && obj.Size() != f.Size {
		return fmt.Errorf("%s/%s: %d bytes, the manifest says %d", root, f.Key, obj.Size(), f.Size)
	}
	f.Size = obj.Size()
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
		return fmt.Errorf("stage %s/%s: %w", root, f.Key, err)
	}
	if sum := hex.EncodeToString(h.Sum(nil)); f.MD5 != "" && sum != f.MD5 {
		return fmt.Errorf("%s/%s: MD5 %s, the manifest says %s", root, f.Key, sum, f.MD5)
	}
	return nil
}
