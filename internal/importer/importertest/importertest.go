// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package importertest is what tests of imports share: the duckdb command
// line they run, fixtures kept as one archive, and a dataset's rows as text.
package importertest

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer"
)

// DuckDB is the duckdb to test with, which has exts: the one
// SWATH_TEST_DUCKDB names, which must run and have them, else duckdb on
// PATH; without one that has them the test is skipped.
func DuckDB(t *testing.T, exts ...importer.Extension) string {
	t.Helper()
	bin := os.Getenv("SWATH_TEST_DUCKDB")
	give := t.Fatal
	if bin == "" {
		bin = "duckdb"
		give = t.Skip
	}
	d, err := importer.FindDuckDB(context.Background(), bin)
	if err == nil {
		d.Setup = importer.NoInstall // a test downloads nothing
		err = d.Require(context.Background(), "the test", exts...)
	}
	if err != nil {
		give(fmt.Sprintf("%v; set SWATH_TEST_DUCKDB", err))
	}
	return bin
}

// Unpack is a new directory of the test's with what the gzipped tar at
// archive holds.
func Unpack(t *testing.T, archive string) string {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	dir := t.TempDir()
	if err := untar(f, dir); err != nil {
		t.Fatalf("%s: %v", archive, err)
	}
	return dir
}

// untar unpacks a gzipped tar of directories and regular files into dir,
// refusing a name outside it.
func untar(r io.Reader, dir string) error {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !filepath.IsLocal(h.Name) || slices.Contains(strings.Split(h.Name, "/"), "..") {
			return fmt.Errorf("%q is outside the archive", h.Name)
		}
		p := filepath.Join(dir, filepath.FromSlash(h.Name))
		switch h.Typeflag {
		case tar.TypeDir:
			err = os.MkdirAll(p, 0o755)
		case tar.TypeReg:
			var b []byte
			if b, err = io.ReadAll(tr); err == nil {
				err = os.WriteFile(p, b, 0o644)
			}
		default:
			err = fmt.Errorf("%q is neither a file nor a directory", h.Name)
		}
		if err != nil {
			return err
		}
	}
}

// Completed is c as the command completes it for every kind (Common.Resolve).
func Completed(t testing.TB, c importer.Common) importer.Common {
	t.Helper()
	if err := c.Complete(); err != nil {
		t.Fatal(err)
	}
	return c
}
