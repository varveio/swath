// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/reader"
)

// Name is the kind's command word and the origin kind its datasets record.
const Name = reader.OriginHDFSImage

// Kind is swath import hdfs-fsimage.
var Kind = importer.Kind{
	Name:    Name,
	Summary: "an HDFS NameNode image (fsimage) on local disk (experimental)",
	Help: importer.Help{
		Operand: "IMAGE",
		Group:   "HDFS image",
		About:   "Convert an HDFS NameNode image into a sorted Parquet dataset of the namespace, without contacting the cluster. Experimental. IMAGE is an fsimage file on local disk, as hdfs dfsadmin -fetchImage saves it; OUT a dataset directory or a bucket prefix.",
		Detail: "The image becomes every file, directory and symlink under its root (hdfs-entries/v1), and none that only a snapshot keeps. " +
			"The whole namespace is indexed in memory, some 350 bytes for each inode, more where names are long. " +
			"The manifest records the image and the last transaction it has, not a time: an image states none.",
		Prefix: "The key of a directory in the image (warehouse/logs/): the dataset holds what is under it, keyed from the root, and the manifest records it as the scope.",
		Examples: []string{
			"swath import hdfs-fsimage ./fsimage_0000000000000004242 --hdfs-nameservice analytics -o analytics-namespace",
			"swath import hdfs-fsimage ./current/fsimage_0000000000000004242 --hdfs-nameservice analytics --hdfs-version-file ./current/VERSION --prefix warehouse/logs/ -o logs-namespace",
		},
	},
	Define: define,
	Origin: origin,
}

// origin names an image by its last transaction: no time dates it.
func origin(raw json.RawMessage) (string, time.Time) {
	var o struct {
		TransactionID uint64 `json:"transaction_id"`
	}
	if json.Unmarshal(raw, &o) != nil || o.TransactionID == 0 {
		return "an HDFS image", time.Time{}
	}
	return fmt.Sprintf("an HDFS image at transaction %d", o.TransactionID), time.Time{}
}

func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "hdfs-nameservice", Value: cli.Text(&o.Nameservice), Metavar: "NAME",
		Usage: "the namespace's name, for the dataset's source, hdfs://NAME (required)",
		Long:  "A label: an image does not record it, and Swath does not resolve or contact it. Letters, digits, '.', '-', '_' and ':'."})
	cli.Define(f, cli.Flag{Name: "hdfs-version-file", Value: cli.Text(&o.VersionFile), Metavar: "FILE",
		Usage: "the VERSION file beside the image, whose cluster and block pool IDs the manifest records",
		Long:  "The import is refused when the file is of another namespace than the image."})
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Image, o.Common = source, c
		return Run(ctx, o)
	}
}

// Summary is the closing line's account, with the image's last transaction.
func (r *Report) Summary() importer.Summary {
	note := ""
	if r.Image != nil {
		note = fmt.Sprintf("transaction %d", r.Image.TransactionID)
	}
	return r.Published.Summary(r.Timings.WallMs, note)
}
