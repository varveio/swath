// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// TestOpenDefaultsToLimits: a manifest past the module's default limit
// (64 MiB) but within Limits opens with zero OpenOptions, as a Swath
// dataset of 30,000 parts of 1,024-byte keys must; a limit the caller sets
// is kept. The manifest is a small one padded with whitespace past the
// module's default.
func TestOpenDefaultsToLimits(t *testing.T) {
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	path := filepath.Join(dir, seekparquet.ManifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const moduleDefault = 64 << 20
	padded := append(raw, bytes.Repeat([]byte(" "), moduleDefault)...)
	if int64(len(padded)) > Limits().ManifestBytes {
		t.Fatalf("a %d-byte manifest is past Limits %+v", len(padded), Limits())
	}
	if err := os.WriteFile(path, padded, 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("a %d-byte manifest with zero options: %v", len(padded), err)
	}
	if n := len(d.SeekParquet().Metadata().Parts); n != 1 {
		t.Errorf("%d parts, want 1", n)
	}
	_ = d.Close()
	src, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if d, err := Open(ctx, rootSource{src}, seekparquet.OpenOptions{}); err != nil {
		t.Fatalf("Open with zero options: %v", err)
	} else {
		_ = d.Close()
	}
	_, err = OpenDir(ctx, dir, seekparquet.OpenOptions{Limits: seekparquet.Limits{ManifestBytes: moduleDefault}})
	if !errors.Is(err, seekparquet.ErrLimitExceeded) {
		t.Fatalf("the caller's limit of %d bytes: %v, want ErrLimitExceeded", moduleDefault, err)
	}
}
