// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfs registers the HDFS protocol in package source for protocol
// discovery, option decoding, and listing connections through package command.
//
// HDFS supports listing only: source.Open and source.RequestURL return
// listing.ErrUnsupported for hdfs:// addresses.
//
// The API is experimental: it may change in any release.
package hdfs

import "github.com/varveio/swath/internal/live"

func init() {
	live.Register("hdfs", live.Provider{})
}
