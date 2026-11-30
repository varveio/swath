// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !darwin

package refresh

import (
	"fmt"
	"os"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader/listing"
)

// errDatasetDir: a dataset directory is written through descriptors held
// open on Linux and macOS only.
var errDatasetDir = fmt.Errorf("%w: a refresh writes a dataset directory on Linux and macOS only", listing.ErrUnsupported)

// datasetDir is a listing's directory, which is not opened here.
type datasetDir struct{}

// openDatasetDir is not supported here (listing.ErrUnsupported).
func openDatasetDir(string) (*datasetDir, error) { return nil, errDatasetDir }

// Close closes nothing.
func (*datasetDir) Close() error { return nil }

// source is not supported here.
func (*datasetDir) source() seekparquet.Source { return nil }

// child is not supported here (listing.ErrUnsupported).
func (*datasetDir) child(string, bool) (*childDir, error) { return nil, errDatasetDir }

// childDir is a directory of a dataset directory, which is not opened
// here.
type childDir struct {
	name string
}

// Close closes nothing.
func (*childDir) Close() error { return nil }

// The rest of a childDir's methods are not supported here
// (listing.ErrUnsupported).
func (*childDir) create(string) (*os.File, error) { return nil, errDatasetDir }

func (*childDir) link(string, string) error { return errDatasetDir }

func (*childDir) open(string) (*os.File, error) { return nil, errDatasetDir }

func (*childDir) remove(string) error { return errDatasetDir }

func (*childDir) names() ([]string, error) { return nil, errDatasetDir }

func (*childDir) sync() error { return errDatasetDir }

func (*childDir) removeIfEmpty() (bool, error) { return false, errDatasetDir }

// sync is not supported here (listing.ErrUnsupported).
func (*datasetDir) sync() error { return errDatasetDir }
