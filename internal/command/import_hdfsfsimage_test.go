// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// hdfsImage is a NameNode image Hadoop saved
// (internal/importer/hdfsfsimage/testdata/README.md).
var hdfsImage = filepath.Join("..", "importer", "hdfsfsimage", "testdata", "fsimage")

// TestImportHDFSImage: the closing lines of an import name the image's last
// transaction, and swath show calls the source a namespace and its rows
// entries, for they are not objects.
func TestImportHDFSImage(t *testing.T) {
	stderr := captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	if err := dispatch(context.Background(), []string{"import", "hdfs-fsimage", hdfsImage, "--hdfs-nameservice", "ns1", "-o", out}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr.String(), "complete: 813 entries, 8.95 MiB in ") || !strings.HasSuffix(stderr.String(), "\n  from an HDFS image at transaction 1870\n") {
		t.Errorf("stderr %s", stderr)
	}
	var show bytes.Buffer
	if err := dispatch(context.Background(), []string{"show", out}, &show); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"hdfs://ns1 (whole namespace)", "from an HDFS image at transaction 1870", "813 entries, "} {
		if !strings.Contains(show.String(), want) {
			t.Errorf("show does not say %q:\n%s", want, show.String())
		}
	}
}
