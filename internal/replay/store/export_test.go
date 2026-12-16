// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// WriteWide is writeWide for the package's external tests.
func WriteWide(t *testing.T, dirs, perDir int) string { return writeWide(t, dirs, perDir) }

// SetPartFile sets testPartFile until the test ends.
func SetPartFile(t *testing.T, wrap func(path string, f seekparquet.SourceFile) seekparquet.SourceFile) {
	testPartFile = wrap
	t.Cleanup(func() { testPartFile = nil })
}
