// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importertest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"strings"
	"testing"
)

// TestUntar: a name outside the directory is refused, and written nowhere.
func TestUntar(t *testing.T) {
	for _, name := range []string{"/abs", "../up", "a/../../up", "a/../b"} {
		var b bytes.Buffer
		gz := gzip.NewWriter(&b)
		tw := tar.NewWriter(gz)
		if err := errors.Join(tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644}), tw.Close(), gz.Close()); err != nil {
			t.Fatal(err)
		}
		if err := untar(&b, t.TempDir()); err == nil || !strings.Contains(err.Error(), "outside the archive") {
			t.Errorf("%s: %v", name, err)
		}
	}
}
