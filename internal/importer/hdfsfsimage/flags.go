// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"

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
	Summary: "an HDFS NameNode image (fsimage) on local disk",
	Help: importer.Help{
		Operand: "IMAGE",
		Group:   "HDFS image",
		About:   "Convert an HDFS NameNode image into a sorted Parquet dataset of the namespace, as a listing writes it, without contacting the cluster. IMAGE is an fsimage file on local disk; OUT a dataset directory or a bucket prefix.",
		Detail: "The image becomes the namespace below its root, or the directory --prefix names (hdfs-entries/v1): every file, directory and symlink the root reaches, none only a snapshot keeps. " +
			"An operator saves an image with hdfs dfsadmin -fetchImage DIR, and names the namespace with --hdfs-nameservice. " +
			"The manifest records the image it was made from, not a listing time.",
		Prefix:   "The key of a directory of the image (a/b/): the dataset holds its subtree, keyed from the namespace root, and the manifest records it as the scope.",
		Examples: []string{"swath import hdfs-fsimage ./fsimage_0000000000000004242 -o warehouse --hdfs-nameservice analytics --hdfs-version-file ./VERSION"},
	},
	Define: define,
}

// define adds the HDFS flags to f; its run completes the Options with
// IMAGE and the shared flags.
func define(f *pflag.FlagSet) importer.RunFunc {
	var o Options
	cli.Define(f, cli.Flag{Name: "hdfs-nameservice", Value: cli.Text(&o.Nameservice), Metavar: "NAME",
		Usage: "the namespace's name, the dataset's source hdfs://NAME (required)",
		Long:  "A label the manifest records: Swath never resolves or contacts it. Letters, digits, '.', '-', '_' and ':'."})
	cli.Define(f, cli.Flag{Name: "hdfs-version-file", Value: cli.Text(&o.VersionFile), Metavar: "FILE",
		Usage: "the VERSION file of the image's storage directory, whose cluster and block pool IDs the manifest records",
		Long:  "Its namespaceID must be the image's, or the import is refused."})
	cli.Define(f, cli.Flag{Name: "hdfs-blockpool-id", Value: cli.Text(&o.BlockPoolID), Metavar: "ID",
		Usage: "the namespace's block pool ID (BP-...), for an image without its VERSION file; not checked against the image",
		Long:  "An image does not record its block pool, so Swath records the ID as given. A refresh through the NameNodes needs it to match the namespace's. Not with --hdfs-version-file, which records it."})
	return func(ctx context.Context, source string, c importer.Common) (importer.Report, error) {
		o.Image, o.Common = source, c
		return Run(ctx, o)
	}
}
