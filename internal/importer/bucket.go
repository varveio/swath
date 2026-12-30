// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/varveio/swath/internal/registry"
)

// SourceError marks an error from opening or reading the import's source (as
// opposed to its output or scratch directory), so callers can classify source
// missing/denied failures without misclassifying destination errors.
type SourceError struct{ Err error }

func (e *SourceError) Error() string { return e.Err.Error() }
func (e *SourceError) Unwrap() error { return e.Err }

// WrapSource tags err as a source-side error when non-nil.
func WrapSource(err error) error {
	if err == nil {
		return nil
	}
	var se *SourceError
	if errors.As(err, &se) {
		return err
	}
	return &SourceError{Err: err}
}

// Stat is os.Stat of the local path the command line gives as what ("SOURCE",
// "--hdfs-version-file"), its error worded alike for every kind.
func Stat(what, path string) (fs.FileInfo, error) {
	fi, err := os.Stat(path)
	if pe := (*fs.PathError)(nil); errors.As(err, &pe) {
		err = pe.Err
	}
	if err != nil {
		return nil, WrapSource(fmt.Errorf("%s %s: %w", what, registry.RedactPlace(path), err))
	}
	return fi, nil
}

// HasScheme reports whether src is an address of scheme's, in any case, as a
// listing's SOURCE may be.
func HasScheme(src, scheme string) bool {
	got, _, ok := strings.Cut(src, "://")
	return ok && strings.EqualFold(got, scheme)
}
