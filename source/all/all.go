// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package all links every provider source.Open opens by address: S3, GCS,
// Azure Blob Storage, Vercel Blob and HDFS.
package all

import (
	_ "github.com/varveio/swath/source/azblob"
	_ "github.com/varveio/swath/source/gcs"
	_ "github.com/varveio/swath/source/hdfs"
	_ "github.com/varveio/swath/source/s3"
	_ "github.com/varveio/swath/source/vercel"
)
